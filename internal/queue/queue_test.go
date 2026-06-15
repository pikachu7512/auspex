package queue

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"

	"auspex/internal/testdb"
)

func TestClaimSkipsLockedAndFinishedWatches(t *testing.T) {
	db := testdb.Open(t)
	ctx := context.Background()
	_, err := db.Exec(ctx, `
		INSERT INTO watches (service, namespace, rollout, sha, state, next_run_at) VALUES
		  ('a', 'ns', 'a', 's1', 'watching', now() - interval '2 minutes'),  -- most overdue
		  ('b', 'ns', 'b', 's2', 'received', now() - interval '1 minute'),
		  ('c', 'ns', 'c', 's3', 'healthy',  now() - interval '3 minutes'),  -- finished
		  ('d', 'ns', 'd', 's4', 'watching', now() + interval '1 hour')      -- not due`)
	if err != nil {
		t.Fatal(err)
	}

	// Worker 1 claims and keeps its transaction open.
	tx1, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx1.Rollback(ctx) //nolint:errcheck
	id1, ok, err := ClaimNext(ctx, tx1)
	if err != nil || !ok || id1 != 1 {
		t.Fatalf("worker 1: id=%d ok=%v err=%v, want watch 1", id1, ok, err)
	}

	// Worker 2 must not wait for worker 1, and must get a different watch.
	tx2, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx2.Rollback(ctx) //nolint:errcheck
	id2, ok, err := ClaimNext(ctx, tx2)
	if err != nil || !ok || id2 != 2 {
		t.Fatalf("worker 2: id=%d ok=%v err=%v, want watch 2", id2, ok, err)
	}

	// Worker 3 finds nothing: 1 and 2 are locked, 3 is finished, 4 isn't due.
	err = pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		id3, ok, err := ClaimNext(ctx, tx)
		if err != nil {
			return err
		}
		if ok {
			t.Fatalf("worker 3 got watch %d, want none", id3)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	// When worker 1 gives up, its watch is available again.
	if err := tx1.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	err = pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		id, ok, err := ClaimNext(ctx, tx)
		if err != nil {
			return err
		}
		if !ok || id != 1 {
			t.Fatalf("after release: id=%d ok=%v, want watch 1", id, ok)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
