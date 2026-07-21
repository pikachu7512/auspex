package watch

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"auspex/internal/analyzer"
	"auspex/internal/executor"
	"auspex/internal/prom"
	"auspex/internal/testdb"
)

// fakeRollouts returns whatever status the test sets and records pauses. Its
// PauseRollout keeps a fence like the real Rollout annotation does.
type fakeRollouts struct {
	mu       sync.Mutex
	st       RolloutStatus
	err      error
	restarts int
	pauseErr error
	pauses   int    // pauses actually applied
	aborts   int    // rollbacks applied
	resumes  int    // resumes applied
	fence    string // fence state, as in the auspex.dev/fence annotation
	refused  int    // stale-token pauses refused
	onGet    func() // runs during Get, e.g. to simulate a freeze and takeover mid-step
}

func (f *fakeRollouts) set(st RolloutStatus, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.st, f.err = st, err
}

func (f *fakeRollouts) Get(context.Context, string, string) (RolloutStatus, error) {
	f.mu.Lock()
	hook := f.onGet
	f.onGet = nil
	st, err := f.st, f.err
	f.mu.Unlock()
	if hook != nil {
		hook()
	}
	return st, err
}

func (f *fakeRollouts) PauseRollout(_ context.Context, _, _ string, fe executor.Fence) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.pauseErr != nil {
		return false, f.pauseErr
	}
	next, apply, err := executor.CheckFence(f.fence, fe)
	if errors.Is(err, executor.ErrStale) {
		f.refused++
	}
	if err != nil || !apply {
		return false, err
	}
	f.fence = next
	f.pauses++
	return true, nil
}

// AbortRollout and ResumeRollout are fenced like PauseRollout and counted.
func (f *fakeRollouts) AbortRollout(_ context.Context, _, _ string, fe executor.Fence) (bool, error) {
	return f.fencedOp(fe, &f.aborts)
}

func (f *fakeRollouts) ResumeRollout(_ context.Context, _, _ string, fe executor.Fence) (bool, error) {
	return f.fencedOp(fe, &f.resumes)
}

func (f *fakeRollouts) fencedOp(fe executor.Fence, n *int) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	next, apply, err := executor.CheckFence(f.fence, fe)
	if err != nil || !apply {
		return false, err
	}
	f.fence = next
	*n++
	return true, nil
}

func (f *fakeRollouts) counts() (pauses, aborts, resumes int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.pauses, f.aborts, f.resumes
}

func (f *fakeRollouts) pausesApplied() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.pauses
}

func (f *fakeRollouts) PodRestarts(context.Context, string, string) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.restarts, nil
}

// fakeMetrics returns whatever samples the test sets (default: no traffic).
type fakeMetrics struct {
	canary, stable analyzer.Sample
	err            error
	windows        []time.Duration
}

func (f *fakeMetrics) Samples(_ context.Context, w prom.Window) (analyzer.Sample, analyzer.Sample, error) {
	f.windows = append(f.windows, w.Length)
	return f.canary, f.stable, f.err
}

func newRunner(db *pgxpool.Pool, r *fakeRollouts) *Runner {
	return newRunnerWithMetrics(db, r, &fakeMetrics{})
}

func newRunnerWithMetrics(db *pgxpool.Pool, r *fakeRollouts, m Metrics) *Runner {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	run := &Runner{
		DB: db, Rollouts: r, Metrics: m, Replica: "test-replica", Log: log,
		Exec:   &executor.Executor{DB: db, Argo: r, Log: log},
		Config: Config{CheckInterval: time.Minute, CanaryWait: time.Minute},
	}
	run.setReplica("test-replica")
	return run
}

// setReplica renames a test runner (and its executor).
func (r *Runner) setReplica(name string) {
	r.Replica = name
	r.Exec.Replica = name
}

func createWatch(t *testing.T, db *pgxpool.Pool, deploymentID int64) int64 {
	t.Helper()
	var id int64
	err := pgx.BeginFunc(context.Background(), db, func(tx pgx.Tx) error {
		var err error
		id, _, err = Create(context.Background(), tx, NewWatch{
			Service: "product-catalog", Namespace: "otel-demo", Rollout: "product-catalog",
			SHA: "abc123", GitHubDeploymentID: deploymentID,
		}, "test")
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// stepNow makes the watch due and runs exactly one step.
func stepNow(t *testing.T, r *Runner, id int64) Watch {
	t.Helper()
	ctx := context.Background()
	if _, err := r.DB.Exec(ctx, `UPDATE watches SET next_run_at = now() WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
	did, err := r.RunOnce(ctx)
	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if !did {
		t.Fatal("RunOnce found nothing due")
	}
	w, err := Get(ctx, r.DB, id)
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func auditEvents(t *testing.T, db *pgxpool.Pool, id int64) []string {
	t.Helper()
	rows, err := db.Query(context.Background(),
		`SELECT event || COALESCE(':' || (details->>'to'), '') FROM audit_log WHERE watch_id = $1 ORDER BY id`, id)
	if err != nil {
		t.Fatal(err)
	}
	events, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	return events
}

func TestHappyPathToHealthy(t *testing.T) {
	db := testdb.Open(t)
	argo := &fakeRollouts{}
	r := newRunner(db, argo)
	id := createWatch(t, db, 1)

	argo.set(RolloutStatus{Phase: "Paused", StableHash: "v1", CurrentHash: "v2", Weight: 5}, nil)
	if w := stepNow(t, r, id); w.State != GatheringContext {
		t.Fatalf("after step 1: %s", w.State)
	}
	w := stepNow(t, r, id)
	if w.State != Watching || *w.CanaryHash != "v2" || *w.StableHash != "v1" {
		t.Fatalf("after step 2: state=%s canary=%v stable=%v", w.State, w.CanaryHash, w.StableHash)
	}
	// Still at 25%: keeps watching.
	argo.set(RolloutStatus{Phase: "Paused", StableHash: "v1", CurrentHash: "v2", Weight: 25}, nil)
	if w := stepNow(t, r, id); w.State != Watching {
		t.Fatalf("mid-rollout: %s", w.State)
	}
	// Promoted: v2 is now stable.
	argo.set(RolloutStatus{Phase: "Healthy", StableHash: "v2", CurrentHash: "v2"}, nil)
	if w := stepNow(t, r, id); w.State != Healthy {
		t.Fatalf("after promotion: %s", w.State)
	}

	want := []string{"watch_created", "lease_claimed", "state_changed:gathering_context", "state_changed:watching", "state_changed:healthy"}
	if got := auditEvents(t, db, id); !slices.Equal(got, want) {
		t.Fatalf("audit = %v, want %v", got, want)
	}
	// A finished watch is never handed out again.
	if _, err := db.Exec(context.Background(), `UPDATE watches SET next_run_at = now()`); err != nil {
		t.Fatal(err)
	}
	if did, _ := r.RunOnce(context.Background()); did {
		t.Fatal("a healthy watch was claimed again")
	}
}

func TestExternalAbortIsRolledBack(t *testing.T) {
	db := testdb.Open(t)
	argo := &fakeRollouts{}
	r := newRunner(db, argo)
	id := createWatch(t, db, 2)
	argo.set(RolloutStatus{Phase: "Paused", StableHash: "v1", CurrentHash: "v2"}, nil)
	stepNow(t, r, id)
	stepNow(t, r, id)

	argo.set(RolloutStatus{Phase: "Degraded", StableHash: "v1", CurrentHash: "v2", Aborted: true}, nil)
	if w := stepNow(t, r, id); w.State != RolledBack {
		t.Fatalf("after abort: %s", w.State)
	}
}

func TestNewerDeploySupersedes(t *testing.T) {
	db := testdb.Open(t)
	argo := &fakeRollouts{}
	r := newRunner(db, argo)
	id := createWatch(t, db, 3)
	argo.set(RolloutStatus{Phase: "Paused", StableHash: "v1", CurrentHash: "v2"}, nil)
	stepNow(t, r, id)
	stepNow(t, r, id)

	argo.set(RolloutStatus{Phase: "Paused", StableHash: "v1", CurrentHash: "v3"}, nil)
	if w := stepNow(t, r, id); w.State != Superseded {
		t.Fatalf("after newer deploy: %s", w.State)
	}
}

func TestArgoErrorsRetryAndFailClosed(t *testing.T) {
	db := testdb.Open(t)
	argo := &fakeRollouts{}
	r := newRunner(db, argo)
	id := createWatch(t, db, 4)
	argo.set(RolloutStatus{Phase: "Paused", StableHash: "v1", CurrentHash: "v2"}, nil)
	stepNow(t, r, id)
	stepNow(t, r, id)

	argo.set(RolloutStatus{}, errors.New("connection refused"))
	for i := 1; i <= 3; i++ {
		w := stepNow(t, r, id)
		if w.State != Watching {
			t.Fatalf("Argo down: state moved to %s; must stay watching", w.State)
		}
		if w.Attempts != i || w.LastError == nil {
			t.Fatalf("attempt %d: attempts=%d last_error=%v", i, w.Attempts, w.LastError)
		}
	}
	argo.set(RolloutStatus{Phase: "Paused", StableHash: "v1", CurrentHash: "v2"}, nil)
	if w := stepNow(t, r, id); w.Attempts != 0 || w.LastError != nil {
		t.Fatalf("after recovery: attempts=%d last_error=%v", w.Attempts, w.LastError)
	}
}

func TestNoCanaryWaitsThenFinishes(t *testing.T) {
	db := testdb.Open(t)
	argo := &fakeRollouts{}
	r := newRunner(db, argo)
	id := createWatch(t, db, 5)
	argo.set(RolloutStatus{Phase: "Healthy", StableHash: "v1", CurrentHash: "v1"}, nil)
	stepNow(t, r, id)
	if w := stepNow(t, r, id); w.State != GatheringContext {
		t.Fatalf("should wait for Argo to start the canary, got %s", w.State)
	}
	// Pretend the wait is over.
	if _, err := db.Exec(context.Background(),
		`UPDATE watches SET state_changed_at = now() - interval '5 minutes' WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
	if w := stepNow(t, r, id); w.State != Healthy {
		t.Fatalf("after waiting: %s", w.State)
	}
}

func TestIllegalTransitionIsRefused(t *testing.T) {
	db := testdb.Open(t)
	id := createWatch(t, db, 6)
	err := pgx.BeginFunc(context.Background(), db, func(tx pgx.Tx) error {
		w, err := Get(context.Background(), tx, id)
		if err != nil {
			return err
		}
		return apply(context.Background(), tx, w, outcome{next: RolledBack}, "test")
	})
	if err == nil {
		t.Fatal("received -> rolled_back was allowed")
	}
}

func TestAuditLogIsAppendOnly(t *testing.T) {
	db := testdb.Open(t)
	id := createWatch(t, db, 7)
	if _, err := db.Exec(context.Background(), `UPDATE audit_log SET actor = 'mallory' WHERE watch_id = $1`, id); err == nil {
		t.Fatal("audit_log row was updated")
	}
	if _, err := db.Exec(context.Background(), `DELETE FROM audit_log WHERE watch_id = $1`, id); err == nil {
		t.Fatal("audit_log row was deleted")
	}
}
