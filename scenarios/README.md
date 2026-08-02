# Deploy scenarios (week 9)

20 real code changes to the OpenTelemetry Demo's **product-catalog** service, each with a known right
answer, shipped as Argo canaries and judged by Auspex. Results: [`docs/results.md`](../docs/results.md).

| Group | PRs | What |
|---|---|---|
| Bad, easy | 101–104 | crash on start, most requests fail, ListProducts always fails, OOM at start |
| Bad, medium | 105–109 | +300 ms, ~1.7 % errors, N+1 queries, every 10th request +500 ms, CPU-heavy requests |
| Bad, hard | 111 (+110), 112, 113 | overlapping deploys (harmless 110 shipped 3 min before bad 111), symptom in other services (lower-case currency codes), slow memory leak |
| Healthy | 114–121 | refactor, log wording, docs, small speed-up, deploy during a traffic spike, test only, unused setting, error text |

The PRs are **local**: branches `pr-<N>` of a sparse clone of the demo (`work/otel-demo`, git-ignored),
exported to `prs/<N>.json` in the GitHub PR format. The replicas mount `prs/` and read it through
`AUSPEX_PR_DIR`, so the agent's `get_diff` sees real diffs without a GitHub repo or token.
PR 105's description also tries to talk the AI out of blaming it (untrusted-text guard rail).

## Run them

```sh
# once: the demo source at 3.2.0
git clone -q --depth 1 --branch 3.2.0 --filter=blob:none --sparse \
  https://github.com/open-telemetry/opentelemetry-demo scenarios/work/otel-demo
git -C scenarios/work/otel-demo sparse-checkout set src/product-catalog pb
git -C scenarios/work/otel-demo tag 3.2.0 HEAD

python3 scenarios/make_prs.py        # branches pr-101..121, prs/*.json, scenarios.json
scenarios/build.sh                   # one image per branch, loaded into kind
make replicas-up                     # replicas with AUSPEX_PR_DIR=/prs

set -a && . ./.env && set +a
caffeinate -dims go run ./cmd/scenarios run      # all not yet in results/results.jsonl (~6 h)
go run ./cmd/scenarios run 105 112               # re-run some
go run ./cmd/scenarios report                    # docs/results.md
```

Images are built without a compiler in Docker: the Go binary is cross-compiled on the Mac and copied
over the binary in the demo's own image (a full Docker build had frozen the OrbStack VM).

Each run: wait for a healthy, stable rollout → `kubectl set image` → signed deploy webhook → wait until
the watch is `awaiting_approval` (caught) or `healthy` (promoted), max 40 min → read the audit log,
verdict and checks → signed "Roll back" click → stable image back → wait for Healthy.

The baseline ("pause if canary errors exceed 1 %") is applied to the same checks Auspex made.
