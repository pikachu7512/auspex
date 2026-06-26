// Package lease keeps a replica's watch leases alive.
//
// A lease says which replica owns a watch. The owner renews all its leases
// every few seconds (the heartbeat); if it crashes or freezes, its leases
// expire and other replicas take the watches over (package queue), each
// takeover raising the watch's fencing token so the old owner's late writes
// are rejected.
package lease

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"auspex/internal/audit"
)

// Design values (doc page 2): renew every 5 s, expire after 15 s of silence.
const (
	DefaultTTL   = 15 * time.Second
	DefaultRenew = 5 * time.Second
)

// Renew extends every live lease replica holds. Expired leases are not
// revived: once a lease has run out the replica must claim the watch again,
// which raises the fencing token. It returns how many leases were renewed.
func Renew(ctx context.Context, db *pgxpool.Pool, replica string, ttl time.Duration) (int64, error) {
	tag, err := db.Exec(ctx, `
		UPDATE watches SET lease_expires_at = now() + make_interval(secs => $2)
		WHERE owner_replica = $1 AND lease_expires_at > now()
		  AND state NOT IN ('healthy', 'rolled_back', 'flag_off', 'superseded')`,
		replica, ttl.Seconds())
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// Release gives up all of replica's live leases, for a clean shutdown, so
// another replica can take each watch as soon as its next check is due
// instead of also waiting for the lease to expire. The schedule is kept: a
// restart must not add an extra check (extra checks would count towards the
// pause streak). The fencing token is kept; the next claim raises it. Each
// release is audited as lease_released.
func Release(ctx context.Context, db *pgxpool.Pool, replica string) (int64, error) {
	var n int64
	err := pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		n = 0
		rows, err := tx.Query(ctx, `
			UPDATE watches SET owner_replica = NULL, lease_expires_at = NULL
			WHERE owner_replica = $1 AND lease_expires_at > now()
			RETURNING id, fencing_token`, replica)
		if err != nil {
			return err
		}
		type released struct{ id, token int64 }
		var all []released
		for rows.Next() {
			var r released
			if err := rows.Scan(&r.id, &r.token); err != nil {
				return err
			}
			all = append(all, r)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		for _, r := range all {
			if err := audit.Record(ctx, tx, audit.Entry{
				WatchID: r.id, Event: "lease_released", Actor: replica, FencingToken: r.token,
				Details: map[string]any{"reason": "shutdown"},
			}); err != nil {
				return err
			}
		}
		n = int64(len(all))
		return nil
	})
	return n, err
}

// Heartbeat renews replica's leases every interval until ctx ends.
type Heartbeat struct {
	DB       *pgxpool.Pool
	Replica  string
	TTL      time.Duration
	Interval time.Duration
	Log      *slog.Logger
}

// Run blocks until ctx is cancelled.
func (h *Heartbeat) Run(ctx context.Context) {
	t := time.NewTicker(h.Interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if _, err := Renew(ctx, h.DB, h.Replica, h.TTL); err != nil && ctx.Err() == nil {
				// Leases will lapse if this keeps failing; other replicas then
				// take over and fencing rejects our late writes.
				h.Log.Warn("lease renewal failed", "err", err)
			}
		}
	}
}
