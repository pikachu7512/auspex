package watch

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"auspex/internal/audit"
)

// Watch is one watches row.
type Watch struct {
	ID                 int64
	Service            string
	Namespace          string
	Rollout            string
	PR                 *int
	SHA                string
	GitHubDeploymentID *int64
	State              State
	StateChangedAt     time.Time
	Attempts           int
	LastError          *string
	StableHash         *string
	CanaryHash         *string
	FencingToken       int64
	CreatedAt          time.Time
}

// NewWatch is what a deploy webhook knows about a deploy.
type NewWatch struct {
	Service            string
	Namespace          string
	Rollout            string
	PR                 *int
	SHA                string
	GitHubDeploymentID int64
}

// Create inserts a watch in state Received, due now, and audits it. created is
// false if a watch for the same GitHub deployment already exists.
func Create(ctx context.Context, tx pgx.Tx, n NewWatch, actor string) (id int64, created bool, err error) {
	err = tx.QueryRow(ctx, `
		INSERT INTO watches (service, namespace, rollout, pr, sha, github_deployment_id)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (github_deployment_id) DO NOTHING
		RETURNING id`,
		n.Service, n.Namespace, n.Rollout, n.PR, n.SHA, n.GitHubDeploymentID).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("insert watch: %w", err)
	}
	err = audit.Record(ctx, tx, audit.Entry{
		WatchID: id, Event: "watch_created", Actor: actor,
		Details: map[string]any{
			"service": n.Service, "namespace": n.Namespace, "rollout": n.Rollout,
			"pr": n.PR, "sha": n.SHA, "github_deployment_id": n.GitHubDeploymentID,
		},
	})
	return id, err == nil, err
}

const watchColumns = `id, service, namespace, rollout, pr, sha, github_deployment_id, state,
	state_changed_at, attempts, last_error, stable_hash, canary_hash, fencing_token, created_at`

func scanWatch(row pgx.Row) (Watch, error) {
	var w Watch
	err := row.Scan(&w.ID, &w.Service, &w.Namespace, &w.Rollout, &w.PR, &w.SHA,
		&w.GitHubDeploymentID, &w.State, &w.StateChangedAt, &w.Attempts, &w.LastError,
		&w.StableHash, &w.CanaryHash, &w.FencingToken, &w.CreatedAt)
	return w, err
}

// Get loads one watch.
func Get(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, id int64) (Watch, error) {
	return scanWatch(q.QueryRow(ctx, `SELECT `+watchColumns+` FROM watches WHERE id = $1`, id))
}

// outcome is what one step decided. It is saved by apply.
type outcome struct {
	next       State         // same as the current state to stay put
	after      time.Duration // when the watch is next due
	reason     string        // why, for the audit log
	err        error         // the step failed and will be retried
	stableHash *string
	canaryHash *string
	details    map[string]any
}

// apply saves o for w inside tx: the new state, when it is next due, and an
// audit entry for any state change. It refuses illegal transitions.
func apply(ctx context.Context, tx pgx.Tx, w Watch, o outcome, actor string) error {
	if o.next != w.State && !CanTransition(w.State, o.next) {
		return fmt.Errorf("watch %d: illegal transition %s -> %s", w.ID, w.State, o.next)
	}
	attempts := 0
	var lastErr *string
	if o.err != nil {
		attempts = w.Attempts + 1
		msg := o.err.Error()
		lastErr = &msg
	}
	tag, err := tx.Exec(ctx, `
		UPDATE watches SET
			state            = $2,
			state_changed_at = CASE WHEN state <> $2 THEN now() ELSE state_changed_at END,
			next_run_at      = now() + make_interval(secs => $3),
			attempts         = $4,
			last_error       = $5,
			stable_hash      = COALESCE($6, stable_hash),
			canary_hash      = COALESCE($7, canary_hash)
		WHERE id = $1 AND state = $8`,
		w.ID, o.next, o.after.Seconds(), attempts, lastErr, o.stableHash, o.canaryHash, w.State)
	if err != nil {
		return fmt.Errorf("save watch %d: %w", w.ID, err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("save watch %d: state changed underneath us", w.ID)
	}
	if o.next == w.State {
		return nil
	}
	details := map[string]any{"from": w.State, "to": o.next, "reason": o.reason}
	for k, v := range o.details {
		details[k] = v
	}
	return audit.Record(ctx, tx, audit.Entry{
		WatchID: w.ID, Event: "state_changed", Actor: actor,
		FencingToken: w.FencingToken, Details: details,
	})
}
