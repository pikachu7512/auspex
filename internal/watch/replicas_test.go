package watch

import (
	"context"
	"sync"
	"testing"
	"time"

	"auspex/internal/queue"
	"auspex/internal/testdb"
)

// Design doc failure table: "Replica freezes, then wakes (zombie)". Replica A
// starts a step and freezes; its lease expires and B takes the watch over
// (token +1). When A wakes, its result must be rejected and nothing saved.
func TestZombieWriteIsFenced(t *testing.T) {
	db := testdb.Open(t)
	ctx := context.Background()
	argo := &fakeRollouts{}
	argo.set(RolloutStatus{Phase: "Paused", StableHash: "v1", CurrentHash: "v2"}, nil)
	a := newRunner(db, argo)
	a.setReplica("replica-a")
	id := createWatch(t, db, 900)
	stepNow(t, a, id) // received -> gathering_context, token 1

	// During A's next step (inside its Argo call), A's lease runs out and B claims.
	argo.onGet = func() {
		if _, err := db.Exec(ctx, `UPDATE watches SET lease_expires_at = now() - interval '1 second', next_run_at = now() WHERE id = $1`, id); err != nil {
			t.Error(err)
		}
		c, ok, err := queue.Next(ctx, db, "replica-b", 15*time.Second)
		if err != nil || !ok || c.Token != 2 {
			t.Errorf("B's takeover: %+v ok=%v err=%v", c, ok, err)
		}
	}
	w := stepNow(t, a, id) // A would move the watch to watching; must be refused

	var owner string
	if err := db.QueryRow(ctx, `SELECT owner_replica FROM watches WHERE id = $1`, id).Scan(&owner); err != nil {
		t.Fatal(err)
	}
	if w.State != GatheringContext || owner != "replica-b" || w.FencingToken != 2 || w.CanaryHash != nil {
		t.Fatalf("after zombie write: state %s owner %s token %d canary %v", w.State, owner, w.FencingToken, w.CanaryHash)
	}
	got := auditEvents(t, db, id)
	want := []string{"watch_created", "lease_claimed", "state_changed:gathering_context", "lease_takeover", "fenced_write_rejected"}
	if len(got) != len(want) {
		t.Fatalf("audit = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("audit = %v, want %v", got, want)
		}
	}
}

// Three replicas work the same queue at once. Every watch must finish, and no
// state change may happen twice (no duplicate actions).
func TestThreeReplicasShareWorkWithoutDuplicates(t *testing.T) {
	db := testdb.Open(t)
	ctx := context.Background()
	const watches = 20
	for i := 0; i < watches; i++ {
		createWatch(t, db, int64(1000+i))
	}
	argo := &fakeRollouts{}
	argo.set(RolloutStatus{Phase: "Healthy", StableHash: "v1", CurrentHash: "v1"}, nil) // no canary: finish fast

	var wg sync.WaitGroup
	for _, name := range []string{"r1", "r2", "r3"} {
		r := newRunner(db, argo)
		r.setReplica(name)
		r.Config.CanaryWait = time.Nanosecond
		wg.Go(func() {
			deadline := time.Now().Add(20 * time.Second)
			for time.Now().Before(deadline) {
				if _, err := db.Exec(ctx, `UPDATE watches SET next_run_at = now() WHERE owner_replica = $1`, name); err != nil {
					t.Error(err)
					return
				}
				did, err := r.RunOnce(ctx)
				if err != nil {
					t.Error(err)
					return
				}
				var left int
				db.QueryRow(ctx, `SELECT count(*) FROM watches WHERE state <> 'healthy'`).Scan(&left)
				if left == 0 {
					return
				}
				if !did {
					time.Sleep(5 * time.Millisecond)
				}
			}
		})
	}
	wg.Wait()

	var unfinished, dupes, owners int
	db.QueryRow(ctx, `SELECT count(*) FROM watches WHERE state <> 'healthy'`).Scan(&unfinished)
	db.QueryRow(ctx, `SELECT count(*) FROM (
		SELECT watch_id, details->>'to' FROM audit_log WHERE event = 'state_changed'
		GROUP BY 1, 2 HAVING count(*) > 1) d`).Scan(&dupes)
	db.QueryRow(ctx, `SELECT count(DISTINCT actor) FROM audit_log WHERE event = 'state_changed'`).Scan(&owners)
	if unfinished != 0 || dupes != 0 {
		t.Fatalf("unfinished %d, duplicated transitions %d", unfinished, dupes)
	}
	if owners < 2 {
		t.Logf("note: only %d replica did all the work this run", owners)
	}
	var held int
	db.QueryRow(ctx, `SELECT count(*) FROM watches WHERE owner_replica IS NOT NULL`).Scan(&held)
	if held != 0 {
		t.Fatalf("%d finished watches still hold a lease", held)
	}
}
