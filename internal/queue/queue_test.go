package queue

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"auspex/internal/testdb"
)

const ttl = 15 * time.Second

func addWatch(t *testing.T, db *pgxpool.Pool, state, due string) int64 {
	t.Helper()
	var id int64
	err := db.QueryRow(context.Background(), `
		INSERT INTO watches (service, namespace, rollout, sha, state, next_run_at)
		VALUES ('svc', 'ns', 'svc', 'abc', $1, now() + $2::interval) RETURNING id`, state, due).Scan(&id)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func exec(t *testing.T, db *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := db.Exec(context.Background(), sql, args...); err != nil {
		t.Fatal(err)
	}
}

func next(t *testing.T, db *pgxpool.Pool, replica string) (Claim, bool) {
	t.Helper()
	c, ok, err := Next(context.Background(), db, replica, ttl)
	if err != nil {
		t.Fatal(err)
	}
	return c, ok
}

func TestOrderAndFilters(t *testing.T) {
	db := testdb.Open(t)
	addWatch(t, db, "healthy", "-3 minutes")       // finished
	b := addWatch(t, db, "received", "-1 minute")  // due
	a := addWatch(t, db, "watching", "-2 minutes") // most overdue
	addWatch(t, db, "watching", "1 hour")          // not due

	if c, ok := next(t, db, "r1"); !ok || c.WatchID != a || c.Token != 1 || !c.New || c.PrevOwner != "" {
		t.Fatalf("first claim = %+v ok=%v, want watch %d token 1", c, ok, a)
	}
	if c, ok := next(t, db, "r1"); !ok || c.WatchID != b {
		t.Fatalf("second claim = %+v, want watch %d", c, b)
	}
	if c, ok := next(t, db, "r1"); ok {
		t.Fatalf("third claim got %+v, want nothing due", c)
	}
}

func TestLeaseKeepsOthersOutUntilItExpires(t *testing.T) {
	db := testdb.Open(t)
	id := addWatch(t, db, "watching", "-1 minute")
	c1, _ := next(t, db, "r1")

	// Due again, but r1's lease is live: r2 gets nothing.
	exec(t, db, `UPDATE watches SET next_run_at = now() WHERE id = $1`, id)
	if c, ok := next(t, db, "r2"); ok {
		t.Fatalf("r2 claimed %+v while r1's lease was live", c)
	}

	// r1 itself may continue, keeping its token.
	if c, ok := next(t, db, "r1"); !ok || c.Token != c1.Token || c.New {
		t.Fatalf("r1 re-claim = %+v, want same token %d, not new", c, c1.Token)
	}

	// r1 goes silent: lease expires, r2 takes over with token+1.
	exec(t, db, `UPDATE watches SET next_run_at = now(), lease_expires_at = now() - interval '1 second' WHERE id = $1`, id)
	c2, ok := next(t, db, "r2")
	if !ok || c2.Token != c1.Token+1 || c2.PrevOwner != "r1" || !c2.Takeover("r2") {
		t.Fatalf("takeover = %+v ok=%v, want token %d from r1", c2, ok, c1.Token+1)
	}
	var events []string
	rows, _ := db.Query(context.Background(), `SELECT event || ':' || actor || ':' || fencing_token FROM audit_log WHERE watch_id = $1 ORDER BY id`, id)
	for rows.Next() {
		var e string
		rows.Scan(&e)
		events = append(events, e)
	}
	if len(events) != 2 || events[0] != "lease_claimed:r1:1" || events[1] != "lease_takeover:r2:2" {
		t.Fatalf("audit = %v", events)
	}
}

func TestOwnExpiredLeaseIsReclaimedWithNewToken(t *testing.T) {
	db := testdb.Open(t)
	id := addWatch(t, db, "watching", "-1 minute")
	c1, _ := next(t, db, "r1")
	exec(t, db, `UPDATE watches SET next_run_at = now(), lease_expires_at = now() - interval '1 second' WHERE id = $1`, id)
	c, ok := next(t, db, "r1")
	if !ok || c.Token != c1.Token+1 || !c.New || c.Takeover("r1") {
		t.Fatalf("re-claim after own expiry = %+v, want token %d, not a takeover", c, c1.Token+1)
	}
}

// Many replicas racing for the same due watches: each watch goes to exactly
// one of them.
func TestConcurrentClaimsNeverShareAWatch(t *testing.T) {
	db := testdb.Open(t)
	for i := 0; i < 30; i++ {
		addWatch(t, db, "watching", "-1 minute")
	}
	var mu sync.Mutex
	owner := map[int64]string{}
	var wg sync.WaitGroup
	for r := 0; r < 5; r++ {
		replica := string(rune('A' + r))
		wg.Go(func() {
			for {
				c, ok, err := Next(context.Background(), db, replica, ttl)
				if err != nil {
					t.Error(err)
					return
				}
				if !ok {
					return
				}
				mu.Lock()
				if prev, dup := owner[c.WatchID]; dup {
					t.Errorf("watch %d claimed by %s and %s", c.WatchID, prev, replica)
				}
				owner[c.WatchID] = replica
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if len(owner) != 30 {
		t.Fatalf("claimed %d watches, want 30", len(owner))
	}
}
