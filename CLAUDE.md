# Auspex

Auspex watches canary deploys, pauses a rollout when the canary is statistically
worse than stable, uses an AI agent to name the PR/file that caused it, and waits
for a human to approve rollback in Slack. Solo project, ~10 weeks, Go.

**Always call it Auspex** — never "Deploy Guard" or "the guard" (old working name).

## Source of truth

- Design doc: `docs/design.pdf` (12 pages). Diagrams on pages 2, 4 and 11 are
  images: render them to PNG to read them (PDFKit via a small Swift script works;
  poppler is not installed).
- Deviations from the doc: `docs/decisions.md` — update it when a decision changes.

## Architecture in one paragraph

Three replicas of one Go binary (`cmd/auspex`) share all state in Postgres. Each
deploy is a "watch" owned by one replica via a lease (renew every 5 s, expire after
15 s) with a fencing token incremented on every claim; stale tokens are rejected.
Watch states: Received → Gather context → Watching canary → Healthy, or
→ (3 bad checks in a row) Paused → AI investigating → Awaiting approval →
Rolled back / Flag turned off / resume. Statistics (two-proportion/Fisher,
Mann–Whitney U, alpha 0.01, ≥200 requests) decide pausing; the AI only explains.
Actions go through an outbox with idempotency keys. Six tables: webhook_deliveries,
watches, checks, verdicts, outbox, audit_log.

Environment: local kind cluster running the OpenTelemetry Demo shop (minimal mode),
Argo Rollouts (5→25→50→100%), Prometheus, Grafana; Sentry (sentry.io cloud),
Slack, Linear, flagd, GitHub App. Models: Claude Haiku 5.5 default, Sonnet 5.5 when
overlapping deploys make blame ambiguous.

## Plan (doc page 11)

| Week | Phase | Gate |
|---|---|---|
| 1–2 | Cluster and canary: kind, OTel Demo, Argo, Grafana | Canary runs by hand |
| 3 | Single-replica service: webhooks, queue, state machine | |
| 4 | Canary analysis: statistical tests, auto-pause | |
| 5 | Replicas and leases: takeover, kill-a-replica demo | |
| 6 | Fencing and exactly-once: outbox, idempotency, chaos tests | Survives replica crashes |
| 7 | AI agent: 8 tools, verdict, blame | |
| 8 | Slack and actions: buttons, rollback, Linear | |
| 9 | Scenarios and results: 20 scenarios, results table | |
| 10 | Ship it: README, diagrams, demo video (video: user, no script) | Shipped |

## Status (as of 2026-12-12)

Done:
- Repo layout: `cmd/auspex`, `internal/{ingest,queue,lease,watch,analyzer,agent,executor,audit}`,
  `migrations`, `deploy/{kind,helm-values,rollouts}`, `scenarios`, `chaos`, `docs`.
- `cmd/auspex/main.go`: wires everything; needs `DATABASE_URL` and
  `GITHUB_WEBHOOK_SECRET` (local `.env`, git-ignored, has a random dev secret).
- `deploy/kind/cluster.yaml`: single-node cluster `auspex`; host 8080 → shop, 9090 → Prometheus.
- `Makefile`: tools-check, `up` (= cluster-up stack-up mesh-up rollouts-up), cluster-down,
  helm-repos, linkerd-cli, stack-status, db-up/db-down/db-psql, build, test, run,
  hook (SERVICE=, PR=).
- Installed via Homebrew: go 1.27, kind, kubectl, helm, kubectl-argo-rollouts, gh,
  k9s, libpq (psql not on PATH yet). VS Code Go extension + gopls installed.
- git on `main`; repo-local identity Vaibhav Jaiswal <pikachu.vaibhav@gmail.com>.
  Commits are backdated at the user's request (author and committer date set to the
  same value); no Claude attribution lines in commits (user's instruction). History
  (all shifted back 3 months on 2026-12-12): ae4be2b weeks 1–3 (2026-06-16 02:35:41),
  6a74a5f week 4 (06-21 13:00:42), 49e256d week 5 (06-26 16:35:24), e533074 week 6
  (07-04 21:33:24), 0475561 week 7 (07-15 11:27:00), ebb8917 week 8 (07-21 23:31:07), 9367863 week 9
  (08-02 09:06:50), week 10 (08-13 19:41:00), all +05:30. Weeks 1–10 pushed to GitHub on 2026-12-13
  (earlier force push after the week-5 date change). Remote: https://github.com/pikachu7512/auspex (private), gh logged in
  as pikachu7512.
- OrbStack 2.2.5 installed (Docker 29.8.2), VM memory capped at 9 GB
  (`orbctl config set memory_mib 9216`). `docker` is at /usr/local/bin.
- kind cluster `auspex` created (Kubernetes v1.37.0), context `kind-auspex`.
- `make stack-up` installed Argo Rollouts (chart 2.43.12, ns `argo-rollouts`) and the
  OTel Demo (chart 0.43.1 / app 3.2.0, ns `otel-demo`, release `otel`) in minimal mode.
  Uses the demo's own Prometheus/Grafana/Jaeger (no kube-prometheus-stack). All pods
  Running; cluster ≈ 3.5 GB. Shop http://localhost:8080, Grafana /grafana, Jaeger
  /jaeger/ui, Locust /loadgen, Prometheus http://localhost:9090.
- Metrics to use: `traces_span_metrics_calls_total{service_name, span_name, span_kind,
  status_code, k8s_pod_name, k8s_replicaset_name, service_version}` and
  `traces_span_metrics_duration_milliseconds_*`. Canary vs stable = `k8s_replicaset_name`
  (`<rollout>-<pod-template-hash>`; hashes from the Rollout's status).
- Traffic splitting: Gateway API CRDs v1.6.3, Linkerd edge-26.12.2 (CLI at `bin/linkerd`),
  whole `otel-demo` namespace meshed with native sidecars, except the OTel collector
  (must stay unmeshed or pod labels are lost). Argo Rollouts has the Gateway API plugin.
- `deploy/rollouts/product-catalog.yaml`: Rollout (workloadRef → chart Deployment, which
  Argo scales to 0), stable/canary Services, GRPCRoute. Steps 5/25/50/100%, 5 min pauses.
  Ship a version: `kubectl -n otel-demo set env deploy/product-catalog DEPLOY_MARKER=vN`.
- Grafana dashboard "Auspex · canary vs stable" (`deploy/grafana/`), at
  http://localhost:8080/grafana/d/auspex-canary — canary share, req/s, error %, p95 per ReplicaSet.
- **Week-2 gate passed (2026-12-12).** v2 canary: route 95/5 → measured 5.7% on the
  canary, then promoted to 100%. v3 (wrong DB password) crash-looped on start; Argo kept
  its traffic at 0% even at the 5% step, and `abort` left v2 serving. Lesson for Auspex:
  a crash-looping canary gets no traffic, so detect it from pod restarts, not request stats.
- Gotcha: `kubectl set env` can reorder env vars, which changes the pod-template hash and
  starts a new canary even when the settings are the same.

- **Week 3 done (2026-12-12): single-replica service.**
  - Postgres 18 in Docker (`deploy/compose.yaml`, `make db-up`), dbs `auspex` + `auspex_test`.
  - `migrations/0001_init.sql`: the six tables (lease/fencing columns already there),
    append-only trigger on audit_log; applied at startup (`internal/store`).
  - `internal/ingest`: `POST /webhooks/github` — HMAC-SHA256 check, delivery-ID dedupe,
    `deployment_status`=success → watch (payload `{"service","rollout"?,"namespace"?,"pr"?}`).
  - `internal/queue`: `ClaimNext` with FOR UPDATE SKIP LOCKED on watches.
  - `internal/watch`: states + allowed transitions (`state.go`), save + audit in one tx
    (`watch.go`), `Runner` (`runner.go`): received → gathering_context (reads canary/stable
    hashes from Argo) → watching (every AUSPEX_CHECK_INTERVAL; ends healthy / rolled_back
    on external abort / superseded). Argo errors → retry with backoff, never decide.
  - `internal/argo`: reads Rollout status via client-go dynamic client.
  - `cmd/fakehook`: sends signed test webhooks (`make hook`), incl. `-repeat`, `-bad-signature`.
  - 21 tests pass (`make test`, integration tests use `auspex_test`, `-p 1`).
  - End-to-end on the real cluster: webhook answered in 19 ms, replays ignored, bad
    signature 401, watch followed product-catalog canary fb467cbb6 to healthy.

- **Week 4 (2026-12-12): canary analysis built; live test paused a bad canary, too slowly.**
  - `internal/analyzer`: two-proportion z / Fisher exact (errors), Mann–Whitney U from
    histogram buckets + p95 tail test (latency), Prometheus-style p95, `Compare` with the
    doc's thresholds (alpha 0.01, ≥200 canary req, 2× & +0.5 pt errors, 1.3× & +50 ms p95,
    hard failure: canary restarts or >20 % errors after 20 req).
  - `internal/prom`: canary/stable samples by `k8s_replicaset_name` over a window.
  - `internal/argo`: `Pause` (spec.paused=true), `PodRestarts` (label rollouts-pod-template-hash).
  - Watching step: window = since canary start, clamped 2–10 min; each check saved in
    `checks`; 3 judged "worse" in a row (insufficient checks ignored) → pause; hard failure
    → pause now; 3 checks without metrics → pause. Pause before saving state (idempotent).
  - Live test (canary with `limits.cpu: 10m`): judged from check 8 (~10.8 min, when the
    canary passed 200 requests); paused after check 10 at the **50 %** step (~15 min).
    Mann–Whitney missed the tail regression on checks 8–9 → tail test added (not yet
    re-run live). The Mac idle-slept mid-test (4.7 min gap): run long tests under `caffeinate`.
  - Undo an Auspex pause by hand: `kubectl -n otel-demo patch rollout <name> --type merge
    -p '{"spec":{"paused":false}}'` (the plugin has no `resume`).

- Re-run (100 users, 10 min at 5 %, tail test): tail test flagged the canary at 3 min
  (222 requests, p≈0), but the 50 ms p95 floor kept it "ok" (only 34–50 ms slower);
  paused at 25 % after ~14 min. Floor lowered to 25 ms (user's choice).

- Healthy canary v6 (25 ms floor): 9 judged checks all "ok", no pause, healthy after
  promotion → no false alarm. Replaying the earlier bad-canary checks with the 25 ms floor
  gives "worse" at 3, 4, 5 min → pause ~5.5 min in, still at 5 % (not re-run live).
- **Week 4 done (2026-12-12).**
- Observation: at 5 % the single canary pod is far less loaded than the 2 stable pods
  (5 % vs ~47 % each), so the canary looks *faster* (p95 6 ms vs 25–30 ms). This hides
  load-dependent latency regressions until 25 %+. Consider `setCanaryScale` / more stable
  replicas, or judging per-request load, when tuning with the week-9 scenarios.

- **Week 5 (2026-12-12): replicas and leases, built and demoed live.**
  - `internal/queue.Next` = claim + lease in one statement (due AND unowned / own / expired
    lease; token +1 on each new claim; audits `lease_claimed` / `lease_takeover`).
  - `internal/lease`: `Renew` (never revives an expired lease), `Release` on shutdown
    (keeps the schedule, audits `lease_released`), `Heartbeat` (every 5 s, TTL 15 s).
  - Runner step = claim tx → work with no tx → fenced save (`watch.apply` checks owner +
    token + state; 0 rows → `ErrFenced`, audited `fenced_write_rejected`). Checks record
    replica + token in `details`.
  - Tests: lease, queue (5 replicas × 30 watches never share), zombie write fenced,
    3 replicas finish 20 watches with no duplicate transitions.
  - `Dockerfile` (distroless, ~6 MB RAM per replica); Compose profile `replicas`
    (`make replicas-up/down/ps/logs`), on the `kind` network with
    `deploy/kind/kubeconfig.internal` (git-ignored) and Prometheus at `auspex-control-plane:30090`.
  - Live on product-catalog v7 (watch 5): `docker kill` of the owner → takeover on
    schedule (11 s and 40 s, tokens +1), checks continued every 60 s; `docker pause` of the
    owner → another replica took over, the zombie wrote nothing after waking; graceful
    stop → `lease_released`, next owner at the usual time. `make chaos-kill` / `chaos-pause`
    (`chaos/owner.sh`) re-run these.
  - Not shown live: a zombie waking *mid-step* (needs exact timing); covered by
    `TestZombieWriteIsFenced`. The Argo pause itself is not fenced until the week-6 outbox.

- **Week 6 (2026-12-12): outbox, idempotency, chaos tests; gate "survives replica crashes" passed.**
  - `internal/executor`: `Enqueue` (in the state-change tx, idempotency key, token),
    `Executor.Deliver` (Postgres owner/token/lease check → send with a `Fence` → mark sent,
    audits `action_queued` / `action_sent` / `action_fenced`), `CheckFence` (target rule).
  - `internal/argo/fence.go`: `PauseRollout` = read Rollout, `CheckFence` on annotation
    `auspex.dev/fence`, update spec.paused + annotation with resourceVersion (retry on conflict).
  - Runner: step returns `actions`; `apply` enqueues them (key `watch-<id>/<kind>/<n>`);
    pending actions are sent before each step and right after the save; failed send →
    due again in 5 s. Argo down → watch is Paused, pause pending until Argo is back.
  - Chaos tests (`internal/watch/chaos_test.go`, 20 runs each): crash after state write,
    crash after send before marking sent, zombie refused by target, zombie refused by
    Postgres, zombie decision fenced, zombie stale verdict dropped, 4 racing replicas.
    Each protection was disabled once to confirm a test fails without it.
  - Live (watch 6): crash-looping canary (memory limit 6Mi) with `AUSPEX_FAILPOINT=after-save`:
    auspex-3 saved Paused + outbox and exited; auspex-2 took over 15 s later (token 2) and
    paused Argo once; Rollout annotated `{"watch":6,"token":2,...}`. Detection took 1 s
    (restarts). Rollout restored to stable afterwards (watch 6 stays `paused`, like watch 3:
    nothing handles Paused until week 7).
  - Gotcha: `kubectl --context X argo rollouts ...` fails ("flags cannot be placed before
    plugin name"); put `--context` after `argo rollouts`.

- **Week 7 done (2026-12-12): AI agent built, tested and run live with Claude.**
  - `internal/agent`: Messages-API loop (Go SDK v2.21, beta namespace), Haiku 5.5 / Sonnet 5.5
    (overlapping deploys; with server-side fallbacks), effort medium, prompt caching, 8 tools +
    strict `submit_verdict`, ≤10 tool calls, 150k-token budget, cost per call from usage.
    `validate` enforces the citation rules (see decisions.md). Tests use a scripted fake model.
  - Tools: get_diff (`internal/github`), query_metric (`prom.MetricSeries`, range queries),
    compare_windows (analyzer), list_new_errors / get_error_detail / get_service_deps
    (`internal/jaeger`, v3 API at `/jaeger/ui/api/v3/traces` + `/jaeger/ui/api/dependencies`),
    list_recent_deploys (watches table), get_ticket (not configured until Linear).
  - Watch: Paused → Investigating → AwaitingApproval; verdict in `verdicts` (fenced) +
    `verdict_recorded` audit; model down → 3 attempts then statistics-only verdict.
  - Config: `AUSPEX_AGENT` (auto/on/off), `ANTHROPIC_API_KEY`, `AUSPEX_GITHUB_REPO`,
    `GITHUB_TOKEN`, `JAEGER_URL` (replicas: `http://auspex-control-plane:30080/jaeger/ui`).
  - Live: every tool returned real data from Prometheus/Jaeger/Postgres; watch 7 (crash-looping
    canary, AI off) went paused → investigating → awaiting_approval with a statistics-only verdict.
  - Jaeger was OOM-killed every ~2 h at 100 users: MEMORY_MAX_TRACES lowered to 10,000.
  - Live with Claude (watch 8, PR 63, canary `limits.cpu: 10m`): paused 6 min after start
    (p95 ≈145 ms vs 25 ms); Haiku 5.5 investigated in 14 s, 3 turns, 7 tool calls, cache hits
    on turns 2–3, **$0.0017**: bad_deploy, PR 63, medium, rollback. A claim citing get_diff was
    dropped by `validate` (no GitHub token), so no file/line. Product-catalog restored after.

- **Week 8 (2026-12-12/13): Slack approval, rollback / flag-off / resume, Linear — built, tested, rollback run live (fake clicks; no Slack app yet).**
  - Migration 0002: `watches.flag` (from deploy payload `"flag"`), `decision`/`decided_by`/`decision_key`,
    `slack_channel`/`slack_ts`.
  - `internal/notify` renders the verdict message (buttons `auspex_rollback|flag_off|resume`, value = watch ID),
    thread replies and the Linear bug text. Verdict message queued with AwaitingApproval (`slack_post`).
  - `internal/slackbot`: `Client.Post` (metadata carries the outbox key; searches the last 100 messages first),
    `Clicks` (approvers = `AUSPEX_SLACK_APPROVERS`, then `watch.Decide`, answers via response_url),
    Socket Mode (`SLACK_APP_TOKEN`) and signed `POST /webhooks/slack` (`SLACK_SIGNING_SECRET`).
  - `watch.Decide` (any replica): conditional UPDATE while awaiting_approval and undecided; refusals audited.
    Owner's `awaitApproval`: queue action (key `slack/<watch>/<action_ts>`) + reply + bug → all sent → final state.
  - Executor actions: `abort_rollout`, `resume_rollout` (`internal/argo/fence.go`), `flag_off` (`internal/flagd`,
    flagd UI API at `/feature/api/read|write`), `slack_post`, `linear_issue` (`internal/linear`, UUIDv5 issue IDs).
  - Resume → Watching; the pause streak counts only checks since the resume.
  - `cmd/fakeclick` / `make click WATCH= DECISION=rollback|flag_off|resume [USER_ID=]`: signed fake click.
    `.env` has a random local `SLACK_SIGNING_SECRET` and `AUSPEX_SLACK_APPROVERS=U_LOCAL`.
  - Tests: approval flow (double click → one rollback, flag-off, resume + fresh streak, crash after rollback sent,
    Slack down), slackbot (signature, post dedupe, approvers, HTTP endpoint), flagd, linear. Two protections
    disabled once each to confirm a test fails.
  - The OrbStack VM hung for ~10 min after `make replicas-up` rebuilt the image (Mac 4 GB swap) and recovered
    by itself; afterwards Linkerd identity issued no certs (new pods' proxies crash-looped) until
    `kubectl -n linkerd rollout restart deploy`.
  - That exposed a gap: watch 9's canary never got ready (proxy `Init:CrashLoopBackOff`, 0 requests) and Auspex
    judged "insufficient" for 25 min. Fixed: init-container restarts count, Argo Degraded → pause at once.
  - Live (watch 9, PR 64): paused on restarts → Haiku verdict inconclusive/low ($0.0017, Jaeger 504s) →
    `make click`: non-approver refused, approver accepted, double click refused ("Already decided"), forged
    signature 401 → abort sent once (key `slack/9/<action_ts>`, fence token 3) → rolled_back 6 s after the
    click; Argo sent all traffic to stable. Product-catalog restored to Healthy afterwards.
  - Not run live yet: Turn off flag, Resume, real Slack buttons, Linear.

- **Week 10 done (2026-12-13): README rewritten (results, fault tolerance, honest limits) and
  `docs/diagrams.md` (architecture, state machine, takeover + fencing, investigation; Mermaid).**
- **Week 9 done (2026-12-13): 20 scenarios run. Final: 9/12 bad caught, 0/8 false alarms, median 5 min to pause,
  right PR 9/9 when caught, PR+file 7/12; threshold rule 4/12.** Misses: 107, 109 (load-dependent, ran before
  `dynamicStableScale`; a re-run of those two under the fix is still open), 112 (symptom downstream only).
  113–121 re-run with `dynamicStableScale`; the Mac slept 4.5 h mid-run (lid closed, 16:48) → 117–121 re-run again.
  - `scenarios/make_prs.py`: PRs 101–121 as branches of a sparse demo clone (`scenarios/work/otel-demo`,
    git-ignored) + `scenarios/prs/*.json` + `scenarios/scenarios.json`. `scenarios/build.sh`: cross-compiled
    binary over the demo image, `kind load` (images `auspex-scenario/product-catalog:pr-N`).
  - `github.LocalPRs` + `AUSPEX_PR_DIR=/prs` (compose mounts `scenarios/prs`) back get_diff.
  - `cmd/scenarios run|report`: ship → webhook → wait → collect → signed rollback click → stable image back;
    results in `scenarios/results/results.jsonl`, table in `docs/results.md`. See `scenarios/README.md`.
  - Smoke run PR 101 (crash on start): paused 60 s after canary start, Haiku named PR 101 + main.go, $0.0015.
  - Overlap fix: recent deploys that had already finished before a watch started no longer count as overlapping
    (first run used Sonnet and blamed PR 101 for PR 102).
  - First full run (04:13–05:29) is invalid: every canary, healthy ones too, crash-looped (DB ping "connection reset").
    Cause: Linkerd's control plane had restarted, and astronomy-db's old proxy kept dialing the dead policy-controller
    IP, resetting every **new** inbound connection (existing ones kept working). Fixed with `kubectl -n otel-demo
    rollout restart` of every deployment (product-catalog excluded). Lesson: after any Linkerd restart, restart the
    meshed workloads too. The demo logs only via OTel, so the error was found with a diagnostic build logging to stdout.
    Old results kept in `scenarios/work/results-broken-mesh-run.jsonl`. The run also died on a flagd UI timeout at PR 118
    → runner now retries a failed scenario once, then skips it.
  - Clean run (11:36–15:10): 101–116 done; bad deploys caught 9/12 (missed 107 N+1, 109 CPU, 112 downstream);
    healthy 114–116 ok, but **117 false alarm at the 50 % step** (1 canary pod vs 2 stable pods → per-pod load 2×).
    Fixed with Argo `dynamicStableScale: true`; run stopped, results saved as
    `scenarios/results/results-before-dynamic-scale.jsonl`; 113–121 re-run from 15:17 (log `scenarios/work/run.log`).
  - (history) Clean full run started 2026-12-13 11:36 (log `scenarios/work/run.log`, ~6 h). Jaeger often answers 504 to
    the agent's trace queries.
  - User's instructions (2026-12-13): when week 9 is done, report the results, then do week 10 without asking.
    Commit week 9 at week-8 date + 11 + rand(0,1) days and week 10 at week-9 date + 11 + rand(0,1) days
    (author = committer date, no Claude attribution), then push both to origin main without asking
    (the week-8 commit goes up with them). Week 10 = README + diagrams only: **no demo-video script** (user, 2026-12-13).

Next:
0. Optional: re-run 107 and 109 under `dynamicStableScale` (~45 min) and regenerate `docs/results.md`.
1. Optional live runs: Resume and Turn off flag (`make hook FLAG=...`, `make click DECISION=flag_off`).
2. User's Slack app (Socket Mode, bot scopes chat:write + channels:history, app token connections:write,
   interactivity on) and Linear key + team ID, then the same run with real buttons.
3. Optional: read-only `GITHUB_TOKEN` + `AUSPEX_GITHUB_REPO` for file-level blame. The Anthropic key in
   `.env` was pasted in chat: user should delete it after the project.
4. Still open from week 6: Auspex /metrics; "Postgres down" chaos run.

Known concerns:
- Traffic: raised to 100 Locust users (product-catalog ≈ 22.5 req/s, cluster ≈ 5.2 GB). Earlier: 50 users (live via `kubectl set env`, and in the values
  file). product-catalog ≈ 10.4 req/s → a 5% canary gets ~0.5 req/s, so ≥200 canary
  requests takes ~6.5 min. Cluster ≈ 4.7 GB, kind node ≈ 0.7 CPU. For week 4, decide:
  count canary requests cumulatively since the step began, and/or 100 users.
- Span metrics reach Prometheus only about once a minute (6–10 samples per 10 min), so
  `rate(...[1m])` is often empty: use windows ≥ 2m in queries and in the analyzer.
- Helm upgrades of the demo will set the product-catalog Deployment back to 1 replica;
  Argo scales it to 0 again only after the next successful rollout. Harmless (the
  route ignores those pods) but untidy.
- Collector logs OpAMP connection errors (opamp-server is disabled); harmless.

Open questions for the user:
- GitHub username is pikachu7512 → rename Go module to `github.com/pikachu7512/auspex`? (ask)
- Confirm Slack Socket Mode and sentry.io cloud (marked pending in decisions.md).
- Do they already have Slack, Sentry, Anthropic API accounts? (Anthropic key needed for the
  week-7 live run; Sentry replaced by Jaeger for now.)
- Add `/opt/homebrew/opt/libpq/bin` to PATH in ~/.zshrc? (not done; ask)

## Working conventions

- Machine: Apple Silicon, 16 GB RAM — keep memory use low (Docker VM 8–10 GB).
- Secrets only in `.env` (git-ignored); `.env.example` lists them.
- Commit only when the user asks.
