# Auspex

> *In Rome, the auspex watched the birds before any great undertaking.*

Auspex watches your canary before a deploy reaches everyone. When the canary is statistically
worse than stable, it **pauses the rollout**, an **AI agent names the PR and file that caused it**, and
a human decides in **Slack**: roll back, turn off the feature flag, or resume.

- **Statistics decide, not the AI.** Errors: two-proportion z / Fisher's exact test. Latency:
  Mann–Whitney U plus a p95 tail test. α = 0.01, at least 200 canary requests, and both a relative
  and an absolute threshold. Three "worse" checks in a row pause the Argo Rollout; crash loops and a
  Degraded canary pause at once.
- **The AI explains.** Claude Haiku 5.5 (Sonnet 5.5 when deploys overlap) investigates with 8
  read-only tools: PR diff, Prometheus metrics, window comparison, Jaeger errors and traces, service
  dependencies, recent deploys, tickets. Every claim in its verdict must cite a tool result, or it is
  dropped. If the model is down, a statistics-only verdict is posted instead.
- **A human acts.** The verdict goes to Slack with buttons. Only listed approvers can click, and a
  double click does nothing.
- **It survives itself.** Three replicas share all state in Postgres. Each watch is owned through a
  lease with a fencing token, and every action goes through an outbox with an idempotency key.
  Killing or freezing a replica mid-action never causes a missed or duplicated pause, rollback or
  Slack message.

Diagrams: [docs/diagrams.md](docs/diagrams.md) · Design: [docs/design.pdf](docs/design.pdf) ·
Every deviation from the design: [docs/decisions.md](docs/decisions.md) · Results: [docs/results.md](docs/results.md)

## How it works

```mermaid
flowchart LR
  D[deploy webhook] --> W[watch canary vs stable<br/>every minute]
  W -->|healthy| P[promoted]
  W -->|3 worse checks| X[pause rollout]
  X --> AI[AI investigates<br/>names PR + file]
  AI --> S[Slack: Roll back / Flag off / Resume]
  S --> A[action, exactly once]
```

1. GitHub sends a `deployment_status` webhook. Auspex checks the HMAC, ignores redeliveries, and
   creates a **watch**.
2. A replica claims the watch (`FOR UPDATE SKIP LOCKED`), reads the canary and stable ReplicaSets
   from Argo, and compares them every minute using Prometheus span metrics.
3. Bad canary → the **pause** is written to the outbox in the same transaction as the state change,
   then sent to Argo with a fence annotation that carries the token.
4. The **AI agent** investigates and submits a structured verdict (cause, PR, file, confidence,
   recommendation), which is validated, stored and posted to Slack.
5. A click is recorded with a conditional update (one decision per watch). The owning replica then
   aborts the rollout, turns off the flag or resumes, replies in the thread, and files a Linear bug.

## Results

20 real code changes to the OpenTelemetry Demo's product-catalog service (12 bad, 8 healthy), each shipped
as an Argo canary (5 → 25 → 50 → 100 %) under 100 simulated users and watched by 3 replicas.
Full table and every AI verdict: [docs/results.md](docs/results.md).

| | Auspex | Threshold rule (canary errors > 1 %) |
|---|---|---|
| Bad deploys caught | **9 / 12** | 4 / 12 |
| False alarms on 8 healthy deploys | **0 / 8** | 0 / 8 |
| Median time to pause (from canary start) | **5 min** | 3.5 min |
| Right PR named (when caught) | **9 / 9** | n/a |
| Right PR and file named | **7 / 12** | n/a |
| AI investigation | ~15 s, Claude Haiku 5.5 | n/a |

What the evaluation found, and changed:

- **A false alarm in the setup, not the code.** A first pass paused a healthy change (PR 117) at the
  50 % step: Argo ran 1 canary pod against 2 stable pods, so the canary carried twice the load per
  pod and looked 4× slower. Enabling Argo `dynamicStableScale` (equal per-pod load) fixed it, and
  every healthy scenario then passed. Pre-fix results: `scenarios/results/results-before-dynamic-scale.jsonl`.
- **Misses.** 107 (N+1 queries) and 109 (CPU-heavy pricing) only slow down under load: at 5 % the
  lightly loaded canary was *faster* than stable, and they ran before the fix above. 112 (lower-case
  currency codes) breaks *other* services while product-catalog itself looks healthy; catching it needs
  downstream metrics in the comparison.
- The threshold rule catches only deploys that throw errors; Auspex also catches latency regressions,
  crash loops and a slow memory leak (PR 113, paused after 13 min).

## Fault tolerance

| Failure | What happens |
|---|---|
| Owner replica killed | Its lease expires after 15 s, another replica takes over (token + 1), and checks continue on schedule. |
| Owner frozen, then wakes up (zombie) | Its writes carry the old token: Postgres refuses them (`fenced_write_rejected`), and so does Argo (fence annotation). |
| Crash after saving a decision, before acting | The outbox row survives; the next owner sends it once. |
| Crash after acting, before marking sent | The idempotency key / fence makes the resend a no-op. |
| Argo, Slack or the model is down | Retry with backoff. Auspex never decides on missing data, and a statistics-only verdict replaces the AI. |
| Duplicate webhook or double click | Deduplicated by delivery ID / `slack/<watch>/<action_ts>`. |

Covered by 94 Go tests, including chaos tests (`internal/watch/chaos_test.go`, 20 runs each) that
crash a replica at every step. Each protection was disabled once to confirm that a test fails without it.
Shown live on the cluster: `make chaos-kill`, `make chaos-pause`, `AUSPEX_FAILPOINT=after-save`.

## Run it locally

Needs Apple Silicon or x86 with ~10 GB for Docker, plus Go 1.27, kind, kubectl, helm and
kubectl-argo-rollouts (`make tools-check`).

```sh
make up              # kind cluster + OpenTelemetry Demo + Linkerd + Argo Rollouts + Grafana
make db-up           # Postgres 18 (Docker Compose)
cp .env.example .env # set GITHUB_WEBHOOK_SECRET, SLACK_SIGNING_SECRET, ANTHROPIC_API_KEY (optional)
make test            # unit + integration tests
make replicas-up     # auspex-1/2/3 on ports 8081-8083

# ship a canary and watch it
kubectl -n otel-demo set env deploy/product-catalog DEPLOY_MARKER=v2
make hook SERVICE=product-catalog PR=42
make click WATCH=1 DECISION=rollback   # signed fake Slack click (no Slack app needed)

make chaos-kill      # kill the replica that owns the newest watch; watch the takeover
make chaos-pause     # freeze it instead; its late writes are fenced
```

Shop: http://localhost:8080 · Grafana dashboard "Auspex · canary vs stable": http://localhost:8080/grafana/d/auspex-canary ·
Prometheus: http://localhost:9090. The 20 evaluation scenarios: [scenarios/README.md](scenarios/README.md).

## Layout

```
cmd/auspex/        the single binary all replicas run
cmd/scenarios/     runs the 20 scenarios and writes docs/results.md
cmd/fakehook/      signed test deploy webhooks
cmd/fakeclick/     signed test Slack clicks
internal/
  ingest/          GitHub webhook: HMAC, delivery dedupe
  queue/ lease/    claim + lease + fencing token, heartbeats
  watch/           the state machine, analysis loop, investigation, approval
  analyzer/        Fisher, two-proportion z, Mann–Whitney U, p95 tail test
  prom/ argo/      Prometheus queries; Argo status, fenced pause/abort/resume
  agent/           Claude tool loop, 8 tools, verdict validation
  executor/        outbox delivery with idempotency keys
  slackbot/ notify/ Slack messages and clicks
  flagd/ linear/ jaeger/ github/   targets and tool backends
migrations/        Postgres schema (6 tables, append-only audit_log)
deploy/            kind, Helm values, Rollout + routes, Grafana dashboard, Compose
scenarios/         the 20 scenario PRs and their builder
chaos/             replica kill / pause scripts
```

## Honest limits

- Runs on a local kind cluster with the OpenTelemetry Demo under a Locust load, not in production.
- Scenario PRs are local git branches exported as GitHub-format JSON; `get_diff` can also read real
  GitHub PRs with a token.
- Slack and Linear are fully implemented and tested against fakes. Approvals were run live with signed
  fake clicks, not yet with a real Slack workspace.
- Sentry from the design doc is replaced by Jaeger traces, already part of the demo.
- At 5 % traffic, a regression that only shows under load can hide until the canary takes more traffic
  (see [docs/decisions.md](docs/decisions.md)).
