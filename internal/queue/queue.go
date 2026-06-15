// Package queue hands out due work from Postgres. The watches table is the
// queue: a watch is due when it is not finished and its next_run_at has passed.
//
// SELECT … FOR UPDATE SKIP LOCKED gives each caller a different row, without
// waiting on rows other workers hold, so several workers (and later several
// replicas) can pull from the same table safely.
package queue

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

// ClaimNext locks the most overdue watch inside tx and returns its ID. The lock
// lasts until tx ends. ok is false when nothing is due.
func ClaimNext(ctx context.Context, tx pgx.Tx) (id int64, ok bool, err error) {
	err = tx.QueryRow(ctx, `
		SELECT id FROM watches
		WHERE state NOT IN ('healthy', 'rolled_back', 'flag_off', 'superseded')
		  AND next_run_at <= now()
		ORDER BY next_run_at
		LIMIT 1
		FOR UPDATE SKIP LOCKED`).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return id, true, nil
}
