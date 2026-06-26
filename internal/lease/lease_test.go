package lease

import (
	"context"
	"testing"
	"time"

	"auspex/internal/testdb"
)

func TestRenewAndRelease(t *testing.T) {
	db := testdb.Open(t)
	ctx := context.Background()
	_, err := db.Exec(ctx, `
		INSERT INTO watches (service, namespace, rollout, sha, state, owner_replica, lease_expires_at, fencing_token, next_run_at) VALUES
		  ('a', 'ns', 'a', 's', 'watching', 'r1', now() + interval '3 seconds', 4, now() + interval '1 minute'), -- live
		  ('b', 'ns', 'b', 's', 'watching', 'r1', now() - interval '1 second',  2, now() + interval '1 minute'), -- expired
		  ('c', 'ns', 'c', 's', 'watching', 'r2', now() + interval '3 seconds', 1, now() + interval '1 minute'), -- someone else's
		  ('d', 'ns', 'd', 's', 'healthy',  'r1', now() + interval '3 seconds', 1, now() + interval '1 minute')  -- finished`)
	if err != nil {
		t.Fatal(err)
	}

	n, err := Renew(ctx, db, "r1", 15*time.Second)
	if err != nil || n != 1 {
		t.Fatalf("renewed %d (err %v), want only r1's live lease", n, err)
	}
	var left float64
	db.QueryRow(ctx, `SELECT extract(epoch FROM lease_expires_at - now()) FROM watches WHERE service = 'a'`).Scan(&left)
	if left < 14 {
		t.Fatalf("lease has %.1fs left after renewal, want ~15", left)
	}
	var expiredStill bool
	db.QueryRow(ctx, `SELECT lease_expires_at < now() FROM watches WHERE service = 'b'`).Scan(&expiredStill)
	if !expiredStill {
		t.Fatal("an expired lease was revived; it must be re-claimed with a new token")
	}

	n, err = Release(ctx, db, "r1")
	if err != nil || n != 2 { // a (live) and d (finished but still marked)
		t.Fatalf("released %d (err %v), want 2", n, err)
	}
	var owner *string
	var token int64
	var due bool // still due in ~1 minute, as before the release
	db.QueryRow(ctx, `SELECT owner_replica, fencing_token, next_run_at > now() + interval '50 seconds' FROM watches WHERE service = 'a'`).Scan(&owner, &token, &due)
	if owner != nil || token != 4 || !due {
		t.Fatalf("after release: owner %v token %d due %v; want no owner, token kept, schedule kept", owner, token, due)
	}
	var audited int
	db.QueryRow(ctx, `SELECT count(*) FROM audit_log WHERE event = 'lease_released' AND actor = 'r1'`).Scan(&audited)
	if audited != 2 {
		t.Fatalf("%d lease_released audit entries, want 2", audited)
	}
}
