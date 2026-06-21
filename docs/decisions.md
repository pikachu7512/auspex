# Decisions

Changes and additions to the design doc (`design.pdf`), newest last.

| Date | Decision | Why |
|---|---|---|
| 2026-12-11 | Name: **Auspex** | "Deploy Guard" is taken several times (PyPI, GitHub, MCP). An auspex watched birds to decide whether to proceed: a canary is a bird. |
| 2026-12-11 | Deploys reach the local cluster through a **self-hosted GitHub Actions runner** on the laptop, which runs `kubectl argo rollouts set image` | Cloud Actions runners cannot reach a local kind cluster. The `deployment_status` webhook then starts a watch. |
| 2026-12-11 | GitHub webhooks reach the laptop through **smee.io** (or a Cloudflare Tunnel) | GitHub cannot reach localhost. |
| 2026-12-11 | Proposed: Slack in **Socket Mode** | No public URL needed for button clicks. Replaces "Slack clicks via the Ingest API" in the doc. *Pending confirmation.* |
| 2026-12-11 | Proposed: **sentry.io cloud** (free tier) | Self-hosted Sentry needs ~16 GB RAM, the whole laptop. *Pending confirmation.* |
| 2026-12-11 | Laptop budget: Docker VM 8–10 GB, OTel Demo in minimal mode | 16 GB total. Fallback remains Docker Compose + nginx traffic splitting. |
| 2026-12-12 | Container runtime: **OrbStack**, VM memory capped at 9 GB | Lighter than Docker Desktop on a 16 GB Mac. |
| 2026-12-12 | Use the **OTel Demo's bundled Prometheus + Grafana + Jaeger**, not kube-prometheus-stack | The shop's metrics arrive in the demo's Prometheus over OTLP; a second Prometheus would cost 1–2 GB for nothing Auspex needs. Revisit if cluster-level metrics are needed. |
| 2026-12-12 | OTel Demo minimal mode: OpenSearch, AI chatbot/agent/MCP, telemetry-docs, OpAMP, accounting, fraud-detection off; load generator without browser traffic | Memory. Kafka stays (checkout publishes to it). Whole cluster ≈ 3.5 GB. Values in `deploy/helm-values/otel-demo.yaml`. |
| 2026-12-12 | Canary metrics come from collector **span metrics**: `traces_span_metrics_calls_total` / `traces_span_metrics_duration_milliseconds_*`, labels `service_name`, `span_name`, `span_kind`, `status_code`, `k8s_pod_name`, `service_version` | What the demo actually exports; the SDK `rpc_server_*` metrics are not emitted by every service. |
| 2026-12-12 | Traffic split by **Linkerd** (service mesh, GAMMA mode) + Argo's **Gateway API plugin** (v0.18.0) on a **GRPCRoute** | Shop services talk gRPC over long-lived connections, so Argo's replica-count split would send a canary all or none of a caller's traffic. Linkerd balances per request. Measured: 5% setting → 5.7% of product-catalog requests on the canary. |
| 2026-12-12 | Linkerd **edge-26.12.2**, CLI pinned in `bin/` by sha256; Gateway API CRDs **v1.6.3** (the version Linkerd asks for) | Open-source Linkerd ships only edge builds; the Homebrew "2.20" CLI points at images that don't exist. |
| 2026-12-12 | Shop pods use Linkerd **native sidecars** | Init containers such as `wait-for-kafka` run before a classic sidecar proxy starts and fail. |
| 2026-12-12 | **OTel collector stays out of the mesh** | Behind a proxy all telemetry arrives from localhost, the collector can't tell which pod sent it, and the canary/stable labels (`k8s_replicaset_name`) are lost. |
| 2026-12-12 | product-catalog is the first **Argo Rollout**, via `workloadRef` to the chart's Deployment (`scaleDown: onsuccess`), 2 replicas, steps 5 → 25 → 50 → 100% with 5-minute pauses | Leaves the Helm chart untouched. A new version = a change to the Deployment's pod template. |
| 2026-12-12 | **Postgres 18 in Docker Compose** (`deploy/compose.yaml`), not in the cluster; Auspex replicas will run there too | The chaos tests `docker kill` / `docker pause` replicas. Separate `auspex_test` database for integration tests. |
| 2026-12-12 | **The watches table is the job queue**: due = not finished and `next_run_at <= now()`, claimed with `FOR UPDATE SKIP LOCKED`; the row stays locked for the whole step | No separate jobs table needed. Leases (week 5) add ownership on top. |
| 2026-12-12 | A watch starts on `deployment_status` with state **success**; the deployment's `payload` carries `{"service", "rollout"?, "namespace"?, "pr"?}`; one watch per GitHub deployment ID | The deploy workflow reports success once the new image is set, which is when Argo starts the canary. |
| 2026-12-12 | Added a 10th state, **superseded** (a newer deploy replaced the canary), and **watching → rolled_back** when the rollout is aborted outside Auspex | Without them such watches would never finish. |
| 2026-12-12 | `audit_log` is enforced append-only by a trigger | The doc calls it append-only; now Postgres guarantees it. |
| 2026-12-12 | Migrations are numbered SQL files embedded in the binary, applied at startup under an advisory lock | No extra tool; replicas starting together can't apply a file twice. |
| 2026-12-12 | Load generator raised to **50 users** | product-catalog 1.4 → 10.4 req/s; cluster 3.9 → 4.7 GB. |
| 2026-12-12 | Each check's window is **all traffic since the canary started**, clamped to 2–10 min | At 5% the canary gets ~0.5 req/s, so a 60 s window never reaches 200 requests. Span metrics arrive about once a minute, so windows under 2 min are often empty. Consecutive checks overlap, so "3 in a row" is a weaker guard than with independent windows. |
| 2026-12-12 | Errors = server spans with `STATUS_CODE_ERROR` (gRPC/HTTP failures), not HTTP 5xx | The shop is mostly gRPC; span status covers both. |
| 2026-12-12 | Mann–Whitney U is computed from **histogram buckets** (observations in one bucket are ties) | Prometheus keeps histograms, not raw latencies. Normal approximation with tie and continuity corrections. |
| 2026-12-12 | Checks with too little data ("insufficient") neither extend nor break the 3-in-a-row streak | Only judged checks count. |
| 2026-12-12 | **No metrics for 3 checks in a row → pause** (fail closed); canary pod restarts pause even without metrics | "When in doubt, pause and ask a human"; otherwise Argo would keep promoting on its timer while Auspex is blind. |
| 2026-12-12 | Week 4 pauses Argo **directly** (`spec.paused=true`) before saving the Paused state | The outbox arrives in week 6. Pausing is idempotent, so a crash between the two just pauses again at the next check. |
| 2026-12-12 | Latency is "worse" if **Mann–Whitney U or a p95 tail test** is significant (plus the doc's 30 % / 50 ms floors). Tail test: share of requests above stable's p95 bucket edge, canary vs stable, two-proportion / Fisher | Live test: a CPU-starved canary answered many requests *faster* than stable and a tail far slower (p95 507 ms vs 29 ms), and Mann–Whitney gave p ≈ 1. U tests the overall shift, not the tail. Real buckets kept as a regression test. |
| 2026-12-12 | Load generator **100 users**; product-catalog's first canary step **10 min at 5 %** | product-catalog 22.5 req/s → canary ~1.1 req/s, 200 requests in ~3 min; cluster 5.2 GB. A bad canary should be paused before Argo reaches 25 %. |
| 2026-12-12 | p95 "worse" floor lowered from **50 ms to 25 ms** (still ≥ 1.3× and p < 0.01) | Re-run with the tail test: a CPU-starved canary at 5 % was 2–2.5× slower but only 34–50 ms, so the 50 ms floor held the verdict until 25 % traffic made it worse (paused ~14 min). Revisit with the week-9 scenarios' false-alarm counts. |
