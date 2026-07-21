package watch

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"auspex/internal/agent"
	"auspex/internal/audit"
	"auspex/internal/executor"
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
	Flag               *string // feature flag the change is behind, if any
	Decision           *string // a human's decision while awaiting approval
	DecidedBy          *string
	DecisionKey        *string // idempotency key of the action the decision causes
}

// NewWatch is what a deploy webhook knows about a deploy.
type NewWatch struct {
	Service            string
	Namespace          string
	Rollout            string
	PR                 *int
	SHA                string
	GitHubDeploymentID int64
	Flag               string // optional
}

// Create inserts a watch in state Received, due now, and audits it. created is
// false if a watch for the same GitHub deployment already exists.
func Create(ctx context.Context, tx pgx.Tx, n NewWatch, actor string) (id int64, created bool, err error) {
	err = tx.QueryRow(ctx, `
		INSERT INTO watches (service, namespace, rollout, pr, sha, github_deployment_id, flag)
		VALUES ($1, $2, $3, $4, $5, $6, NULLIF($7, ''))
		ON CONFLICT (github_deployment_id) DO NOTHING
		RETURNING id`,
		n.Service, n.Namespace, n.Rollout, n.PR, n.SHA, n.GitHubDeploymentID, n.Flag).Scan(&id)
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
			"pr": n.PR, "sha": n.SHA, "github_deployment_id": n.GitHubDeploymentID, "flag": n.Flag,
		},
	})
	return id, err == nil, err
}

const watchColumns = `id, service, namespace, rollout, pr, sha, github_deployment_id, state,
	state_changed_at, attempts, last_error, stable_hash, canary_hash, fencing_token, created_at,
	flag, decision, decided_by, decision_key`

func scanWatch(row pgx.Row) (Watch, error) {
	var w Watch
	err := row.Scan(&w.ID, &w.Service, &w.Namespace, &w.Rollout, &w.PR, &w.SHA,
		&w.GitHubDeploymentID, &w.State, &w.StateChangedAt, &w.Attempts, &w.LastError,
		&w.StableHash, &w.CanaryHash, &w.FencingToken, &w.CreatedAt,
		&w.Flag, &w.Decision, &w.DecidedBy, &w.DecisionKey)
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
	check      *check            // canary check to save with the outcome
	actions    []executor.Action // queued in the outbox with the outcome
	verdict    *agent.Verdict    // investigation result, saved with the outcome
}

// ErrFenced means the write carried a stale fencing token or lease: another
// replica has taken the watch over since this step began, so its result is
// thrown away.
var ErrFenced = errors.New("fenced: watch owned by another replica or newer token")

// apply saves o for w inside tx: the new state, when it is next due, the
// step's canary check if any, and an audit entry for any state change.
//
// The write only succeeds if replica still owns the watch with the fencing
// token it claimed it with (w.FencingToken). Otherwise it returns ErrFenced
// and nothing is saved. On a terminal state the lease is released.
func apply(ctx context.Context, tx pgx.Tx, w Watch, o outcome, replica string) error {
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
			canary_hash      = COALESCE($7, canary_hash),
			-- A decision is used up once the watch leaves awaiting_approval
			-- (a resumed watch can be paused and decided on again).
			decision         = CASE WHEN state <> $2 THEN NULL ELSE decision END,
			decided_by       = CASE WHEN state <> $2 THEN NULL ELSE decided_by END,
			decision_key     = CASE WHEN state <> $2 THEN NULL ELSE decision_key END,
			owner_replica    = CASE WHEN $11 THEN NULL ELSE owner_replica END,
			lease_expires_at = CASE WHEN $11 THEN NULL ELSE lease_expires_at END
		WHERE id = $1 AND state = $8 AND owner_replica = $9 AND fencing_token = $10`,
		w.ID, o.next, o.after.Seconds(), attempts, lastErr, o.stableHash, o.canaryHash,
		w.State, replica, w.FencingToken, o.next.Terminal())
	if err != nil {
		return fmt.Errorf("save watch %d: %w", w.ID, err)
	}
	if tag.RowsAffected() != 1 {
		return ErrFenced
	}
	if o.verdict != nil {
		if err := saveVerdict(ctx, tx, w, *o.verdict, replica); err != nil {
			return err
		}
	}
	if o.check != nil {
		if err := saveCheck(ctx, tx, w.ID, *o.check, replica, w.FencingToken); err != nil {
			return err
		}
	}
	if o.next == w.State {
		return enqueue(ctx, tx, w, o, replica)
	}
	details := map[string]any{"from": w.State, "to": o.next, "reason": o.reason}
	for k, v := range o.details {
		details[k] = v
	}
	if err := audit.Record(ctx, tx, audit.Entry{
		WatchID: w.ID, Event: "state_changed", Actor: replica,
		FencingToken: w.FencingToken, Details: details,
	}); err != nil {
		return err
	}
	return enqueue(ctx, tx, w, o, replica)
}

// enqueue puts o's actions in the outbox, stamped with w's fencing token.
func enqueue(ctx context.Context, tx pgx.Tx, w Watch, o outcome, replica string) error {
	for i, a := range o.actions {
		if a.Key == "" {
			// One key per decision: the n-th action of this kind for this
			// watch. Rows are numbered under the watch's row lock (held by
			// the UPDATE above), so two decisions never share a key.
			var n int
			if err := tx.QueryRow(ctx, `SELECT count(*) FROM outbox WHERE watch_id = $1 AND action = $2`,
				w.ID, a.Kind).Scan(&n); err != nil {
				return err
			}
			a.Key = fmt.Sprintf("watch-%d/%s/%d", w.ID, a.Kind, n+1)
			o.actions[i].Key = a.Key
		}
		if _, err := executor.Enqueue(ctx, tx, w.ID, w.FencingToken, replica, a); err != nil {
			return err
		}
	}
	return nil
}
