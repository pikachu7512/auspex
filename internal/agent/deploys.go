package agent

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// DBDeploys lists deploys from the watches table (every deploy webhook
// creates one).
type DBDeploys struct{ DB *pgxpool.Pool }

// RecentDeploys returns watches created within window before or after around.
func (d DBDeploys) RecentDeploys(ctx context.Context, around time.Time, window time.Duration) ([]Deploy, error) {
	rows, err := d.DB.Query(ctx, `
		SELECT id, service, pr, sha, state, created_at FROM watches
		WHERE created_at BETWEEN $1 AND $2 ORDER BY created_at`,
		around.Add(-window), around.Add(window))
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Deploy, error) {
		var x Deploy
		err := r.Scan(&x.WatchID, &x.Service, &x.PR, &x.SHA, &x.State, &x.CreatedAt)
		return x, err
	})
}
