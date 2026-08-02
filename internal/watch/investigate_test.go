package watch

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"auspex/internal/agent"
	"auspex/internal/testdb"
)

// fakeAgent returns a fixed verdict (or error) and records its inputs.
type fakeAgent struct {
	verdict agent.Verdict
	err     error
	inputs  []agent.Input
	during  func() // runs inside Investigate, e.g. to simulate a freeze
}

func (f *fakeAgent) Investigate(_ context.Context, in agent.Input) (agent.Verdict, error) {
	f.inputs = append(f.inputs, in)
	if f.during != nil {
		hook := f.during
		f.during = nil
		hook()
	}
	return f.verdict, f.err
}

var badDeployVerdict = agent.Verdict{Verdict: agent.BadDeploy, Confidence: "high", Summary: "timeout cut to 5ms",
	Cause: &agent.Cause{PR: 42, File: "src/catalog.go", Line: 88}, SuggestedAction: "rollback",
	Evidence: []agent.Evidence{{Claim: "errors 12% vs 0.1%", Source: "E1"}}, Model: agent.DefaultModel, CostUSD: 0.004, ToolCalls: 4}

// pausedWatch returns a runner and a watch that has just been paused (hard failure).
func pausedWatch(t *testing.T, db *pgxpool.Pool, ag Investigator) (*Runner, *fakeRollouts, int64) {
	t.Helper()
	r, argo, id := startWatching(t, db, &fakeMetrics{canary: good, stable: stable})
	r.Agent = ag
	argo.restarts = 1
	if w := stepNow(t, r, id); w.State != Paused {
		t.Fatalf("setup: state %s", w.State)
	}
	return r, argo, id
}

type savedVerdict struct {
	verdict, confidence string
	pr                  *int
	file, model         *string
	cost                float64
	n                   int
}

func lastVerdict(t *testing.T, db *pgxpool.Pool, id int64) savedVerdict {
	t.Helper()
	var v savedVerdict
	err := db.QueryRow(context.Background(), `
		SELECT verdict, confidence, cause_pr, cause_file, model, COALESCE(cost_usd, 0)::float8,
		       (SELECT count(*) FROM verdicts WHERE watch_id = $1)
		FROM verdicts WHERE watch_id = $1 ORDER BY id DESC LIMIT 1`, id).
		Scan(&v.verdict, &v.confidence, &v.pr, &v.file, &v.model, &v.cost, &v.n)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestPausedCanaryIsInvestigated(t *testing.T) {
	db := testdb.Open(t)
	ag := &fakeAgent{verdict: badDeployVerdict}
	r, _, id := pausedWatch(t, db, ag)

	if w := stepNow(t, r, id); w.State != Investigating {
		t.Fatalf("after paused: %s", w.State)
	}
	if w := stepNow(t, r, id); w.State != AwaitingApproval {
		t.Fatalf("after investigating: %s", w.State)
	}
	v := lastVerdict(t, db, id)
	if v.verdict != agent.BadDeploy || v.pr == nil || *v.pr != 42 || v.file == nil || *v.file != "src/catalog.go" ||
		v.model == nil || *v.model != agent.DefaultModel || v.cost != 0.004 || v.n != 1 {
		t.Fatalf("saved verdict %+v", v)
	}
	in := ag.inputs[0]
	if in.PauseReason == "" || len(in.Checks) == 0 || in.CanaryHash != "v2" || in.StableHash != "v1" || in.CanaryStarted.IsZero() {
		t.Fatalf("agent input %+v", in)
	}
	ev := auditEvents(t, db, id)
	if n := len(ev); ev[n-2] != "verdict_recorded" || ev[n-1] != "state_changed:awaiting_approval" {
		t.Fatalf("audit %v", ev)
	}
}

func TestModelDownFallsBackToStatisticsAfterRetries(t *testing.T) {
	db := testdb.Open(t)
	ag := &fakeAgent{err: agent.ErrModelUnavailable}
	r, _, id := pausedWatch(t, db, ag)
	stepNow(t, r, id) // -> investigating
	for i := 1; i <= 2; i++ {
		if w := stepNow(t, r, id); w.State != Investigating || w.LastError == nil {
			t.Fatalf("attempt %d: state %s", i, w.State)
		}
	}
	if w := stepNow(t, r, id); w.State != AwaitingApproval {
		t.Fatalf("after 3 attempts: %s", w.State)
	}
	v := lastVerdict(t, db, id)
	if v.verdict != agent.Inconclusive || v.model != nil || len(ag.inputs) != 3 {
		t.Fatalf("fallback verdict %+v, attempts %d", v, len(ag.inputs))
	}
}

func TestNoAgentGivesStatisticsOnlyVerdict(t *testing.T) {
	db := testdb.Open(t)
	r, _, id := pausedWatch(t, db, nil)
	stepNow(t, r, id)
	if w := stepNow(t, r, id); w.State != AwaitingApproval {
		t.Fatalf("state %s", w.State)
	}
	if v := lastVerdict(t, db, id); v.verdict != agent.Inconclusive || v.model != nil {
		t.Fatalf("verdict %+v", v)
	}
}

// A replica freezes during the (slow) investigation; another takes over and
// records its own verdict. The zombie's verdict must not be saved.
func TestZombieVerdictIsFenced(t *testing.T) {
	db := testdb.Open(t)
	ag := &fakeAgent{verdict: badDeployVerdict}
	a, argo, id := pausedWatch(t, db, ag)
	a.setReplica("replica-a")
	expireLease(t, db, id)
	stepNow(t, a, id) // -> investigating, owned by replica-a

	b := newRunnerWithMetrics(db, argo, &fakeMetrics{})
	b.setReplica("replica-b")
	b.Agent = &fakeAgent{verdict: agent.Verdict{Verdict: agent.Inconclusive, Confidence: "low", SuggestedAction: "investigate"}}
	ag.during = func() {
		expireLease(t, db, id)
		if w := stepNow(t, b, id); w.State != AwaitingApproval {
			t.Errorf("b: state %s", w.State)
		}
	}
	stepNow(t, a, id)
	v := lastVerdict(t, db, id)
	if v.n != 1 || v.verdict != agent.Inconclusive {
		t.Fatalf("verdicts: %+v (want only b's)", v)
	}
	if auditCount(t, db, id, "fenced_write_rejected", "") != 1 {
		t.Fatal("zombie verdict not fenced")
	}
}

// A deploy rolled back before this canary started is not an overlapping
// deploy; one still running is.
func TestOnlyLiveDeploysOverlap(t *testing.T) {
	db := testdb.Open(t)
	ag := &fakeAgent{verdict: badDeployVerdict}
	r, _, id := pausedWatch(t, db, ag)
	ctx := context.Background()
	var created time.Time
	db.QueryRow(ctx, `SELECT created_at FROM watches WHERE id = $1`, id).Scan(&created)
	// Earlier deploy, rolled back 1 minute before this watch was created.
	db.Exec(ctx, `INSERT INTO watches (service, namespace, rollout, sha, state, created_at, state_changed_at)
		VALUES ('product-catalog', 'otel-demo', 'product-catalog', 'old', 'rolled_back', $1::timestamptz - interval '5 minutes', $1::timestamptz - interval '1 minute')`, created)
	// Earlier deploy, replaced only after this watch was created (still live then).
	db.Exec(ctx, `INSERT INTO watches (service, namespace, rollout, sha, state, created_at, state_changed_at)
		VALUES ('product-catalog', 'otel-demo', 'product-catalog', 'live', 'superseded', $1::timestamptz - interval '3 minutes', $1::timestamptz + interval '30 seconds')`, created)

	stepNow(t, r, id) // -> investigating
	stepNow(t, r, id) // investigates
	if len(ag.inputs) != 1 {
		t.Fatalf("investigations = %d", len(ag.inputs))
	}
	got := ag.inputs[0].OtherDeploys
	if len(got) != 1 || got[0].SHA != "live" || got[0].FinishedAt == nil {
		t.Fatalf("OtherDeploys = %+v, want only the live one", got)
	}
}
