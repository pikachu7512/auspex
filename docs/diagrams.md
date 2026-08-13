# Auspex diagrams

GitHub renders these Mermaid diagrams. They match the code as of week 10.

## 1. Architecture

```mermaid
flowchart LR
  GH[GitHub<br/>deployment_status webhook] -->|HMAC-signed| ING
  SL[Slack<br/>button clicks] -->|signed / Socket Mode| CLK

  subgraph R["Auspex: 3 replicas of one Go binary"]
    ING[ingest<br/>dedupe deliveries]
    RUN[watch runner<br/>state machine]
    AN[analyzer<br/>Fisher · Mann–Whitney U · p95 tail]
    AG[AI agent<br/>Claude Haiku / Sonnet<br/>8 read-only tools]
    EX[executor<br/>outbox delivery]
    CLK[click handler<br/>approver check]
  end

  PG[(Postgres<br/>webhook_deliveries · watches · checks<br/>verdicts · outbox · audit_log)]

  ING --> PG
  CLK -->|conditional UPDATE| PG
  RUN <-->|lease + fencing token| PG
  RUN --> AN
  AN -->|canary vs stable by ReplicaSet| PROM[Prometheus]
  RUN --> AG
  AG --> PROM
  AG --> JG[Jaeger traces]
  AG --> PR[PR diffs]
  RUN -->|enqueue in same tx| PG
  EX -->|read outbox| PG
  EX -->|pause / abort / resume<br/>fence annotation| ARGO[Argo Rollouts]
  EX --> FL[flagd]
  EX --> SLK[Slack messages]
  EX --> LIN[Linear issues]
```

## 2. A watch's life (state machine)

```mermaid
stateDiagram-v2
  [*] --> received: deploy webhook
  received --> gathering_context
  gathering_context --> watching: canary found in Argo
  gathering_context --> healthy: already promoted
  gathering_context --> superseded
  watching --> healthy: promoted to 100 %
  watching --> paused: 3 worse checks in a row, or hard failure
  watching --> rolled_back: aborted outside Auspex
  watching --> superseded: newer deploy of the service
  paused --> investigating: AI agent
  paused --> awaiting_approval: AI down → statistics-only verdict
  investigating --> awaiting_approval: verdict posted to Slack
  awaiting_approval --> rolled_back: Roll back
  awaiting_approval --> flag_off: Turn off flag
  awaiting_approval --> watching: Resume (fresh streak)
  healthy --> [*]
  rolled_back --> [*]
  flag_off --> [*]
  superseded --> [*]
```

Statistics decide to pause. A human decides what happens next. The AI only explains.

## 3. Replica crash: lease takeover and fencing

```mermaid
sequenceDiagram
  participant A as auspex-1 (owner)
  participant PG as Postgres
  participant B as auspex-2
  participant ARGO as Argo Rollout

  A->>PG: claim watch 6 → token 1, lease 15 s
  loop every 5 s
    A->>PG: renew lease
  end
  A->>PG: save Paused + outbox "pause" (one tx, token 1)
  Note over A: crashes before sending
  Note over PG: lease expires after 15 s
  B->>PG: claim watch 6 → token 2 (takeover)
  B->>PG: read pending outbox row
  B->>ARGO: pause, annotation fence = {watch 6, token 2}
  B->>PG: mark sent
  Note over A: a frozen (not dead) auspex-1 wakes up
  A->>PG: save with token 1
  PG-->>A: 0 rows: fenced_write_rejected
  A->>ARGO: send with token 1
  ARGO-->>A: refused: fence has token 2
```

Each action is applied once: the outbox row and its idempotency key survive the crash, the new owner sends it,
and the stale owner is refused twice, by Postgres (owner + token check) and by the target (fence annotation).

## 4. One investigation

```mermaid
sequenceDiagram
  participant W as watch runner
  participant C as Claude (Haiku 5.5)
  participant T as tools

  W->>C: facts: p95 145 ms vs 25 ms, PR 105 deployed 6 min ago
  C->>T: get_diff(105)
  C->>T: compare_windows / query_metric
  C->>T: list_new_errors, get_error_detail
  C->>T: list_recent_deploys
  C->>W: submit_verdict(bad_deploy, PR 105, retry.go, medium, rollback)
  W->>W: validate: every claim must cite a tool result
  W->>W: save verdict (fenced), queue Slack message
```

At most 10 tool calls and a 150k-token budget; if the model fails 3 times, a statistics-only verdict is posted.
