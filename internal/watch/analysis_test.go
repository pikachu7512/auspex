package watch

import (
	"context"
	"errors"
	"math"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"auspex/internal/analyzer"
	"auspex/internal/testdb"
)

var latBounds = []float64{5, 10, 25, 50, 100, 250, 500, math.Inf(1)}

func traffic(req, errs int64, lat []float64) analyzer.Sample {
	counts := make([]float64, len(lat))
	for i, f := range lat {
		counts[i] = math.Round(float64(req) * f)
	}
	return analyzer.Sample{Requests: req, Errors: errs,
		Latency: analyzer.Histogram{Bounds: latBounds, Counts: counts}}
}

var (
	fastLat = []float64{.4, .4, .15, .05, 0, 0, 0, 0}
	good    = traffic(400, 1, fastLat)
	stable  = traffic(8000, 16, fastLat)
	bad     = traffic(400, 40, fastLat) // 10% errors vs 0.2%
	tiny    = traffic(50, 0, fastLat)   // not enough to judge
)

// startWatching creates a watch and steps it into Watching on canary v2.
// nextDeployment keeps GitHub deployment IDs unique when a test starts
// several watches.
var nextDeployment atomic.Int64

func startWatching(t *testing.T, db *pgxpool.Pool, m *fakeMetrics) (*Runner, *fakeRollouts, int64) {
	t.Helper()
	argo := &fakeRollouts{}
	argo.set(RolloutStatus{Phase: "Paused", StableHash: "v1", CurrentHash: "v2", Weight: 5}, nil)
	r := newRunnerWithMetrics(db, argo, m)
	id := createWatch(t, db, 77+nextDeployment.Add(1))
	stepNow(t, r, id)
	if w := stepNow(t, r, id); w.State != Watching {
		t.Fatalf("setup: state %s", w.State)
	}
	return r, argo, id
}

func verdicts(t *testing.T, db *pgxpool.Pool, id int64) []string {
	t.Helper()
	rows, err := db.Query(context.Background(),
		`SELECT details->>'verdict' FROM checks WHERE watch_id = $1 ORDER BY id`, id)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for rows.Next() {
		var v string
		rows.Scan(&v)
		out = append(out, v)
	}
	return out
}

func TestThreeWorseChecksPause(t *testing.T) {
	db := testdb.Open(t)
	m := &fakeMetrics{canary: bad, stable: stable}
	r, argo, id := startWatching(t, db, m)

	for i := 1; i <= 2; i++ {
		if w := stepNow(t, r, id); w.State != Watching {
			t.Fatalf("paused after %d worse checks; needs 3", i)
		}
	}
	w := stepNow(t, r, id)
	if w.State != Paused || argo.pauses != 1 {
		t.Fatalf("after 3 worse checks: state %s, pauses %d", w.State, argo.pauses)
	}
	if got := verdicts(t, db, id); len(got) != 3 || got[2] != "worse" {
		t.Fatalf("checks = %v", got)
	}
	ev := auditEvents(t, db, id)
	if want := []string{"state_changed:paused", "action_queued", "action_sent"}; !slices.Equal(ev[len(ev)-3:], want) {
		t.Fatalf("audit ends %v, want %v", ev, want)
	}
}

func TestGoodCheckResetsStreakAndInsufficientDoesNot(t *testing.T) {
	db := testdb.Open(t)
	m := &fakeMetrics{canary: bad, stable: stable}
	r, argo, id := startWatching(t, db, m)

	stepNow(t, r, id) // worse
	stepNow(t, r, id) // worse
	m.canary = good
	stepNow(t, r, id) // ok: streak back to 0
	m.canary = bad
	stepNow(t, r, id) // worse (1)
	m.canary = tiny
	stepNow(t, r, id) // insufficient: neither breaks nor extends
	m.canary = bad
	if w := stepNow(t, r, id); w.State != Watching { // worse (2)
		t.Fatalf("paused too early: %v", verdicts(t, db, id))
	}
	if w := stepNow(t, r, id); w.State != Paused || argo.pauses != 1 { // worse (3)
		t.Fatalf("state %s pauses %d, checks %v", w.State, argo.pauses, verdicts(t, db, id))
	}
}

func TestRestartPausesImmediately(t *testing.T) {
	db := testdb.Open(t)
	m := &fakeMetrics{canary: analyzer.Sample{}, stable: stable}
	r, argo, id := startWatching(t, db, m)
	argo.restarts = 3
	if w := stepNow(t, r, id); w.State != Paused || argo.pauses != 1 {
		t.Fatalf("crash-looping canary: state %s, pauses %d", w.State, argo.pauses)
	}
	if got := verdicts(t, db, id); len(got) != 1 || got[0] != "hard_failure" {
		t.Fatalf("checks = %v", got)
	}
}

func TestRestartPausesEvenWithoutMetrics(t *testing.T) {
	db := testdb.Open(t)
	m := &fakeMetrics{err: errors.New("prometheus down")}
	r, argo, id := startWatching(t, db, m)
	argo.restarts = 1
	if w := stepNow(t, r, id); w.State != Paused {
		t.Fatalf("state %s", w.State)
	}
}

// Seen live: the canary's sidecar crash-looped, the pod never became ready,
// got no traffic, and Argo marked the rollout Degraded. Without this the
// watch judged "insufficient" forever.
func TestDegradedCanaryPausesImmediately(t *testing.T) {
	db := testdb.Open(t)
	r, argo, id := startWatching(t, db, &fakeMetrics{canary: tiny, stable: stable})
	argo.set(RolloutStatus{Phase: "Degraded", StableHash: "v1", CurrentHash: "v2",
		Message: `ProgressDeadlineExceeded: ReplicaSet "pc-v2" has timed out progressing.`}, nil)
	w := stepNow(t, r, id)
	if w.State != Paused {
		t.Fatalf("state %s, want paused", w.State)
	}
	if argo.pausesApplied() != 1 {
		t.Fatalf("pauses = %d", argo.pausesApplied())
	}
}

func TestMissingMetricsPauseAfterThreeChecks(t *testing.T) {
	db := testdb.Open(t)
	m := &fakeMetrics{err: errors.New("prometheus down")}
	r, argo, id := startWatching(t, db, m)
	for i := 1; i <= 2; i++ {
		if w := stepNow(t, r, id); w.State != Watching || w.Attempts != i {
			t.Fatalf("check %d without metrics: state %s attempts %d", i, w.State, w.Attempts)
		}
	}
	if w := stepNow(t, r, id); w.State != Paused || argo.pauses != 1 {
		t.Fatalf("3rd check without metrics: state %s pauses %d", w.State, argo.pauses)
	}
}

// Argo is down when Auspex decides to pause: the decision is saved (Paused,
// with the pause in the outbox) and the pause is sent once Argo is back.
func TestPauseWaitsInOutboxUntilArgoRecovers(t *testing.T) {
	db := testdb.Open(t)
	m := &fakeMetrics{canary: good, stable: stable}
	r, argo, id := startWatching(t, db, m)
	argo.restarts = 1
	argo.pauseErr = errors.New("argo api down")
	w := stepNow(t, r, id)
	if w.State != Paused || argo.pauses != 0 || w.LastError == nil {
		t.Fatalf("pause failed: state %s pauses %d last_error %v", w.State, argo.pauses, w.LastError)
	}
	if got := outboxStatus(t, db, id); got != "pending" {
		t.Fatalf("outbox %s, want pending", got)
	}
	var dueIn float64
	db.QueryRow(context.Background(), `SELECT extract(epoch FROM next_run_at - now()) FROM watches WHERE id = $1`, id).Scan(&dueIn)
	if dueIn > 6 {
		t.Fatalf("retry due in %.0fs, want within ActionRetry (5s)", dueIn)
	}
	stepNow(t, r, id) // still down: stays pending
	argo.pauseErr = nil
	stepNow(t, r, id)
	if argo.pauses != 1 || outboxStatus(t, db, id) != "sent" {
		t.Fatalf("after Argo recovered: pauses %d outbox %s", argo.pauses, outboxStatus(t, db, id))
	}
}

func outboxStatus(t *testing.T, db *pgxpool.Pool, watchID int64) string {
	t.Helper()
	var s string
	if err := db.QueryRow(context.Background(),
		`SELECT COALESCE(string_agg(status, ',' ORDER BY id), '') FROM outbox WHERE watch_id = $1`, watchID).Scan(&s); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestHealthyCanaryKeepsWatchingAndWindowIsClamped(t *testing.T) {
	db := testdb.Open(t)
	m := &fakeMetrics{canary: good, stable: stable}
	r, argo, id := startWatching(t, db, m)
	for i := 0; i < 5; i++ {
		if w := stepNow(t, r, id); w.State != Watching {
			t.Fatalf("healthy canary moved to %s", w.State)
		}
	}
	if argo.pauses != 0 {
		t.Fatalf("healthy canary was paused")
	}
	// The canary just started, so the window is the 2-minute minimum.
	if got := m.windows[0]; got != r.Config.WindowMin {
		t.Fatalf("window = %s, want %s", got, r.Config.WindowMin)
	}
}
