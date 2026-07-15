package watch

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"auspex/internal/executor"
	"auspex/internal/queue"
	"auspex/internal/testdb"
)

// Chaos tests (design doc, "Failure handling" and "Chaos tests"): each failure
// is injected at an exact point of the pause path and repeated 20 times. Pass
// condition: the rollout is paused exactly once, the outbox holds exactly one
// pause and it is marked sent, and the watch reached Paused exactly once.
const chaosRuns = 20

// chaosWatch sets up a watch in Watching whose next check is a hard failure
// (canary restarts), so the next step pauses. a is the replica that will make
// that step; b is a healthy second replica.
func chaosWatch(t *testing.T, db *pgxpool.Pool, run int) (a, b *Runner, argo *fakeRollouts, id int64) {
	t.Helper()
	// Park earlier runs' watches (paused ones move on to investigating) so
	// RunOnce only finds this run's watch.
	if _, err := db.Exec(context.Background(), `UPDATE watches SET next_run_at = now() + interval '1 day'`); err != nil {
		t.Fatal(err)
	}
	argo = &fakeRollouts{}
	argo.set(RolloutStatus{Phase: "Paused", StableHash: "v1", CurrentHash: "v2", Weight: 5}, nil)
	m := &fakeMetrics{canary: good, stable: stable}
	a = newRunnerWithMetrics(db, argo, m)
	a.setReplica("replica-a")
	b = newRunnerWithMetrics(db, argo, m)
	b.setReplica("replica-b")
	id = createWatch(t, db, int64(10_000+run))
	stepNow(t, a, id)
	if w := stepNow(t, a, id); w.State != Watching {
		t.Fatalf("setup: state %s", w.State)
	}
	argo.mu.Lock()
	argo.restarts = 1
	argo.mu.Unlock()
	return a, b, argo, id
}

// expireLease stands in for 15 s of silence from the owner: its lease runs
// out and the watch is due.
func expireLease(t *testing.T, db *pgxpool.Pool, id int64) {
	t.Helper()
	_, err := db.Exec(context.Background(),
		`UPDATE watches SET lease_expires_at = now() - interval '1 second', next_run_at = now() WHERE id = $1`, id)
	if err != nil {
		t.Fatal(err)
	}
}

func exactlyOnce(t *testing.T, db *pgxpool.Pool, argo *fakeRollouts, id int64) {
	t.Helper()
	ctx := context.Background()
	var rows, sent, pausedStates int
	db.QueryRow(ctx, `SELECT count(*), count(*) FILTER (WHERE status = 'sent') FROM outbox WHERE watch_id = $1`, id).Scan(&rows, &sent)
	db.QueryRow(ctx, `SELECT count(*) FROM audit_log WHERE watch_id = $1 AND event = 'state_changed' AND details->>'to' = 'paused'`, id).Scan(&pausedStates)
	if p := argo.pausesApplied(); p != 1 || rows != 1 || sent != 1 || pausedStates != 1 {
		t.Fatalf("watch %d: pauses applied %d, outbox rows %d (sent %d), paused %d times; want 1 each",
			id, p, rows, sent, pausedStates)
	}
}

func auditCount(t *testing.T, db *pgxpool.Pool, id int64, event, detail string) int {
	t.Helper()
	var n int
	q := `SELECT count(*) FROM audit_log WHERE watch_id = $1 AND event = $2`
	args := []any{id, event}
	if detail != "" {
		q += ` AND details::text LIKE $3`
		args = append(args, "%"+detail+"%")
	}
	if err := db.QueryRow(context.Background(), q, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// "Crash between saving state and posting": the owner dies right after the
// state and outbox row are committed. The next owner sends the pause once.
func TestChaosCrashAfterStateWrite(t *testing.T) {
	db := testdb.Open(t)
	for run := range chaosRuns {
		a, b, argo, id := chaosWatch(t, db, run)
		a.Failpoint = func(name string) bool { return name == "after-save" }
		if w := stepNow(t, a, id); w.State != Paused || argo.pausesApplied() != 0 {
			t.Fatalf("run %d: after crash: state %s pauses %d", run, w.State, argo.pausesApplied())
		}
		expireLease(t, db, id)
		stepNow(t, b, id) // takes over, finds the pending pause, sends it
		expireLease(t, db, id)
		a.Failpoint = nil
		stepNow(t, a, id) // the crashed replica restarts and takes it back: nothing more to send
		exactlyOnce(t, db, argo, id)
	}
}

// The owner dies after Argo applied the pause but before marking the outbox
// row sent. The next owner sends it again; the idempotency key makes that a
// no-op.
func TestChaosCrashAfterSendBeforeMarkingSent(t *testing.T) {
	db := testdb.Open(t)
	for run := range chaosRuns {
		a, b, argo, id := chaosWatch(t, db, run)
		a.Exec.AfterSend = func(executor.Fence) bool { return true }
		stepNow(t, a, id)
		if argo.pausesApplied() != 1 || outboxStatus(t, db, id) != "pending" {
			t.Fatalf("run %d: setup: pauses %d outbox %s", run, argo.pausesApplied(), outboxStatus(t, db, id))
		}
		expireLease(t, db, id)
		stepNow(t, b, id)
		exactlyOnce(t, db, argo, id)
		if auditCount(t, db, id, "action_sent", `"already_applied": true`) != 1 {
			t.Fatalf("run %d: resend not recorded as already applied", run)
		}
	}
}

// "Replica freezes, then wakes (zombie)": the owner passes the Postgres
// check, freezes beyond its lease, and another replica takes over and sends
// the pause with token N+1. When the zombie wakes and sends with token N,
// Argo's fence refuses it.
func TestChaosZombieSendIsRefusedByTarget(t *testing.T) {
	db := testdb.Open(t)
	for run := range chaosRuns {
		a, b, argo, id := chaosWatch(t, db, run)
		a.Exec.BeforeSend = func(executor.Fence) bool {
			a.Exec.BeforeSend = nil
			expireLease(t, db, id) // frozen past the lease
			stepNow(t, b, id)      // b takes over and sends
			return false           // the zombie wakes and sends anyway
		}
		stepNow(t, a, id)
		exactlyOnce(t, db, argo, id)
		if auditCount(t, db, id, "action_fenced", `"rejected_by": "target"`) != 1 {
			t.Fatalf("run %d: zombie's send not refused by the target", run)
		}
	}
}

// The zombie wakes after a takeover but before the new owner has sent the
// pause: Postgres refuses it (it is no longer the owner), and the new owner
// sends it.
func TestChaosZombieSendIsRefusedByPostgres(t *testing.T) {
	db := testdb.Open(t)
	ctx := context.Background()
	for run := range chaosRuns {
		a, b, argo, id := chaosWatch(t, db, run)
		a.Failpoint = func(name string) bool { return name == "after-save" }
		w := stepNow(t, a, id)
		expireLease(t, db, id)
		if _, ok, err := queue.Next(ctx, db, "replica-b", 15*time.Second); err != nil || !ok {
			t.Fatalf("run %d: b's claim: ok %v err %v", run, ok, err)
		}
		if _, err := a.Exec.Deliver(ctx, id, w.FencingToken); err != executor.ErrFenced {
			t.Fatalf("run %d: zombie deliver: %v, want ErrFenced", run, err)
		}
		if argo.pausesApplied() != 0 {
			t.Fatalf("run %d: zombie paused Argo", run)
		}
		stepNow(t, b, id)
		exactlyOnce(t, db, argo, id)
		if auditCount(t, db, id, "action_fenced", `"rejected_by": "postgres"`) != 1 {
			t.Fatalf("run %d: zombie's send not refused by Postgres", run)
		}
	}
}

// The owner freezes in the middle of a check that will decide to pause. The
// new owner makes the same decision and pauses; when the zombie wakes, its
// decision is fenced at the save, so no second outbox row exists.
func TestChaosZombieDecisionIsFenced(t *testing.T) {
	db := testdb.Open(t)
	for run := range chaosRuns {
		a, b, argo, id := chaosWatch(t, db, run)
		argo.mu.Lock()
		argo.onGet = func() {
			expireLease(t, db, id)
			stepNow(t, b, id) // b checks, sees the hard failure, pauses
		}
		argo.mu.Unlock()
		stepNow(t, a, id)
		exactlyOnce(t, db, argo, id)
		if auditCount(t, db, id, "fenced_write_rejected", "") != 1 {
			t.Fatalf("run %d: zombie's decision not fenced", run)
		}
	}
}

// Many replicas race on many watches that all need pausing, with leases
// expiring underneath them: still exactly one pause per watch.
func TestChaosRacingReplicasPauseOnce(t *testing.T) {
	db := testdb.Open(t)
	ctx := context.Background()
	for run := range chaosRuns {
		a, _, argo, id := chaosWatch(t, db, run)
		runners := []*Runner{a}
		for i := range 3 {
			r := newRunnerWithMetrics(db, argo, &fakeMetrics{canary: good, stable: stable})
			r.setReplica(fmt.Sprintf("racer-%d", i))
			runners = append(runners, r)
		}
		done := make(chan struct{})
		for _, r := range runners {
			go func() {
				for i := 0; i < 15; i++ {
					db.Exec(ctx, `UPDATE watches SET lease_expires_at = now() - interval '1 second', next_run_at = now() WHERE id = $1`, id)
					r.RunOnce(ctx)
				}
				done <- struct{}{}
			}()
		}
		for range runners {
			<-done
		}
		exactlyOnce(t, db, argo, id)
	}
}

// The zombie's stale verdict: the owner freezes mid-check after reading a
// bad sample; meanwhile the new owner checks, finds the canary fine, and
// keeps watching. The state has not changed, so only the fencing token tells
// the zombie's "pause" apart: it must be dropped, and nothing paused.
func TestChaosZombieStaleVerdictIsDropped(t *testing.T) {
	db := testdb.Open(t)
	for run := range chaosRuns {
		a, b, argo, id := chaosWatch(t, db, run)
		argo.mu.Lock()
		argo.onGet = func() {
			argo.mu.Lock()
			argo.restarts = 0 // the new owner sees a healthy canary
			argo.mu.Unlock()
			expireLease(t, db, id)
			if w := stepNow(t, b, id); w.State != Watching {
				t.Fatalf("run %d: new owner: state %s", run, w.State)
			}
			argo.mu.Lock()
			argo.restarts = 1 // the zombie's stale view: restarts
			argo.mu.Unlock()
		}
		argo.mu.Unlock()
		w := stepNow(t, a, id)
		if w.State != Watching || argo.pausesApplied() != 0 || outboxStatus(t, db, id) != "" {
			t.Fatalf("run %d: zombie's verdict acted: state %s pauses %d outbox %q",
				run, w.State, argo.pausesApplied(), outboxStatus(t, db, id))
		}
		if auditCount(t, db, id, "fenced_write_rejected", "") != 1 {
			t.Fatalf("run %d: zombie's verdict not fenced", run)
		}
	}
}
