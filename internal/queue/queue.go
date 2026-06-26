// Package queue hands out due work from Postgres. The watches table is the
// queue: a watch is due when it is not finished and its next_run_at has passed.
//
// Taking a watch off the queue also takes its lease (see package lease): the
// replica becomes the watch's owner until the lease expires. A watch whose
// lease another replica still holds is never handed out, so each watch is
// worked on by one replica at a time, and a crashed replica's watches are
// picked up by the others once its leases run out.
package queue

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"auspex/internal/audit"
)

// Claim is a watch taken off the queue, with the lease that comes with it.
type Claim struct {
	WatchID   int64
	Token     int64  // fencing token; every write for this step must carry it
	PrevOwner string // owner before this claim ("" if none)
	New       bool   // the lease was (re)acquired, so the token went up
}

// Takeover reports whether the claim took the watch from another replica.
func (c Claim) Takeover(replica string) bool {
	return c.New && c.PrevOwner != "" && c.PrevOwner != replica
}

// Next claims the most overdue watch that replica may work on: unowned, owned
// by replica, or owned by a replica whose lease has expired.
//
// One statement, so only one replica wins each watch:
//   - FOR UPDATE SKIP LOCKED: concurrent claimers skip rows another is taking;
//   - the fencing token goes up unless replica already held a live lease;
//   - the lease and next_run_at both move ttl ahead, so the watch is not
//     handed out again while this replica works on it.
//
// ok is false when nothing is due.
func Next(ctx context.Context, db *pgxpool.Pool, replica string, ttl time.Duration) (c Claim, ok bool, err error) {
	err = pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `
			WITH next AS (
				SELECT id, owner_replica, COALESCE(owner_replica = $1 AND lease_expires_at > now(), false) AS held
				FROM watches
				WHERE state NOT IN ('healthy', 'rolled_back', 'flag_off', 'superseded')
				  AND next_run_at <= now()
				  AND (owner_replica IS NULL OR owner_replica = $1 OR lease_expires_at < now())
				ORDER BY next_run_at
				LIMIT 1
				FOR UPDATE SKIP LOCKED)
			UPDATE watches w SET
				owner_replica    = $1,
				fencing_token    = w.fencing_token + CASE WHEN next.held THEN 0 ELSE 1 END,
				lease_expires_at = now() + make_interval(secs => $2),
				next_run_at      = now() + make_interval(secs => $2)
			FROM next
			WHERE w.id = next.id
			RETURNING w.id, w.fencing_token, COALESCE(next.owner_replica, ''), NOT next.held`,
			replica, ttl.Seconds()).Scan(&c.WatchID, &c.Token, &c.PrevOwner, &c.New)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		ok = true
		if !c.New {
			return nil
		}
		event := "lease_claimed"
		if c.Takeover(replica) {
			event = "lease_takeover"
		}
		var details map[string]any
		if c.PrevOwner != "" {
			details = map[string]any{"previous_owner": c.PrevOwner}
		}
		return audit.Record(ctx, tx, audit.Entry{
			WatchID: c.WatchID, Event: event, Actor: replica, FencingToken: c.Token, Details: details,
		})
	})
	return c, ok, err
}
