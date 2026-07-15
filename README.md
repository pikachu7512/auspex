# Auspex

> *In Rome, the auspex watched the birds before any great undertaking.*

Auspex watches your canary before any deploy reaches everyone. It pauses bad
rollouts, names the PR responsible, and waits for a human to decide.

- **Detects** a bad canary within ~5 minutes at 5% traffic, using statistics
  (two-proportion / Fisher's exact test, Mann–Whitney U), not guesswork.
- **Pauses** the Argo Rollout automatically. Rollback always needs a human click in Slack.
- **Explains** the regression with an AI agent that has read-only tools and must cite evidence.
- **Survives itself**: three replicas share work through Postgres leases and fencing
  tokens, so a crashed or frozen replica never causes a duplicate pause, alert or rollback.

Status: **week 7 — AI investigation agent built and tested (live run with Claude pending an API key).** See [docs/design.pdf](docs/design.pdf)
and [docs/decisions.md](docs/decisions.md).

## Layout

```
cmd/auspex/          the single Go binary (all replicas run this)
internal/
  ingest/            GitHub + Slack intake: HMAC check, delivery dedupe
  queue/             Postgres job queue (FOR UPDATE SKIP LOCKED)
  lease/             per-watch leases, heartbeats, fencing tokens
  watch/             the 9-state watch workflow
  analyzer/          canary vs stable statistics
  agent/             AI investigation (read-only tools)
  executor/          outbox: Argo, Slack, Linear, flagd actions
  audit/             append-only audit log
migrations/          Postgres schema
deploy/              kind cluster, Helm values, Argo Rollout manifests
scenarios/           the 20 test deploy scenarios
chaos/               chaos tests for replica failures
```

## Local setup

```
make tools-check     # verify required CLIs are installed
make cluster-up      # create the local kind cluster
make cluster-down    # delete it
make up              # cluster + OTel Demo + Linkerd + Argo Rollouts
make db-up           # Postgres (Docker Compose)
make test            # unit + integration tests
make replicas-up     # build and start auspex-1/2/3 (ports 8081-8083)
make hook PR=42      # send a signed test deploy webhook
make chaos-kill      # crash the replica that owns the newest watch; watch the takeover
make chaos-pause     # freeze it instead (zombie); its late writes are fenced
AUSPEX_FAILPOINT=after-save make replicas-up   # replicas exit right after saving a pause decision
```
