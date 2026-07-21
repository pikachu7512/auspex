// Package executor sends Auspex's actions (pause, roll back or resume a
// rollout; turn a feature flag off; Slack messages; Linear bugs) through the
// outbox.
//
// A step never calls Argo or Slack directly. It writes an outbox row in the
// same transaction as the state change that decided the action, so the two
// are saved together or not at all. The owner then delivers the row. If it
// crashes first, the next owner finds the row still pending and delivers it.
//
// Two checks keep a delivery from going out twice or from a stale owner:
//   - Postgres: before sending, the sender must still own the watch with the
//     fencing token it claimed it with, and its lease must be live.
//   - The target: the action carries a Fence (watch, token, idempotency key).
//     The target refuses a token older than one it has already seen for the
//     watch, and does nothing for a key it has already applied.
package executor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"auspex/internal/audit"
)

// Action kinds.
const (
	PauseRollout  = "pause_rollout"
	AbortRollout  = "abort_rollout"  // roll back: Argo sends all traffic to stable
	ResumeRollout = "resume_rollout" // a human said the canary may go on
	FlagOff       = "flag_off"       // turn the deploy's feature flag off in flagd
	SlackPost     = "slack_post"     // verdict message with buttons, or a reply in its thread
	LinearIssue   = "linear_issue"   // file a bug for a rolled-back or flagged-off deploy
)

// Fence travels with every action to its target.
type Fence struct {
	WatchID int64
	Token   int64  // the sender's fencing token
	Key     string // the outbox row's idempotency key
}

// ErrStale is returned by a target that has already seen a newer fencing
// token for the watch: the sender is a zombie.
var ErrStale = errors.New("stale fencing token: a newer owner has already acted")

// ErrFenced means this replica no longer owns the watch with its token, so it
// must not send anything for it.
var ErrFenced = errors.New("fenced: not the watch's owner with this token")

// Argo is the Argo Rollouts side of the executor. Each write is fenced at
// the Rollout (annotation auspex.dev/fence). applied is false when f.Key had
// already been applied (the duplicate was suppressed).
type Argo interface {
	PauseRollout(ctx context.Context, namespace, name string, f Fence) (applied bool, err error)
	AbortRollout(ctx context.Context, namespace, name string, f Fence) (applied bool, err error)
	ResumeRollout(ctx context.Context, namespace, name string, f Fence) (applied bool, err error)
}

// Flags turns feature flags off (flagd). Turning a flag off is idempotent;
// applied is false when it was already off.
type Flags interface {
	TurnOff(ctx context.Context, flag string, f Fence) (applied bool, err error)
}

// Slack posts messages. A message carries f.Key, and Post returns the
// existing message instead of posting again when one with that key is
// already in the channel (a resend after "posted, not yet marked sent").
type Slack interface {
	Post(ctx context.Context, m SlackMessage, f Fence) (ref SlackRef, applied bool, err error)
}

// Tickets files bugs (Linear). The issue ID is derived from f.Key, so a
// resend finds the issue it created before (applied = false).
type Tickets interface {
	CreateIssue(ctx context.Context, title, description string, f Fence) (ref string, applied bool, err error)
}

// PausePayload is the outbox payload of the rollout actions (pause, abort,
// resume).
type PausePayload struct {
	Namespace string `json:"namespace"`
	Rollout   string `json:"rollout"`
	Reason    string `json:"reason"`
}

// RolloutPayload is the payload of abort_rollout and resume_rollout.
type RolloutPayload = PausePayload

// FlagPayload is the payload of flag_off.
type FlagPayload struct {
	Flag string `json:"flag"`
}

// SlackPayload is the payload of slack_post.
type SlackPayload struct {
	Text   string          `json:"text"`             // fallback text (notifications)
	Blocks json.RawMessage `json:"blocks,omitempty"` // Block Kit layout
	// Verdict: this is the watch's verdict message; its channel and ts are
	// saved on the watch so later replies go in its thread.
	Verdict bool `json:"verdict,omitempty"`
	// Thread: reply in the thread of the watch's verdict message.
	Thread bool `json:"thread,omitempty"`
}

// SlackMessage is what Slack.Post sends.
type SlackMessage struct {
	Text     string
	Blocks   json.RawMessage
	ThreadTS string // reply in this thread; empty for a new message
	Channel  string // empty: the configured channel
}

// SlackRef identifies a posted message.
type SlackRef struct {
	Channel string
	TS      string
}

// IssuePayload is the payload of linear_issue.
type IssuePayload struct {
	Title       string `json:"title"`
	Description string `json:"description"`
}

// Action is one action a step decided on.
type Action struct {
	Kind    string
	Key     string // idempotency key; unique across the outbox
	Payload any
}

// Enqueue adds an action to the outbox inside the caller's transaction,
// stamped with the fencing token of the step that decided it. A key that is
// already in the outbox is ignored (the action was decided before), so
// queued is false.
func Enqueue(ctx context.Context, tx pgx.Tx, watchID, token int64, actor string, a Action) (queued bool, err error) {
	payload, err := json.Marshal(a.Payload)
	if err != nil {
		return false, fmt.Errorf("outbox payload: %w", err)
	}
	var id int64
	err = tx.QueryRow(ctx, `
		INSERT INTO outbox (watch_id, action, payload, idempotency_key, fencing_token)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (idempotency_key) DO NOTHING
		RETURNING id`, watchID, a.Kind, payload, a.Key, token).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("enqueue %s: %w", a.Kind, err)
	}
	return true, audit.Record(ctx, tx, audit.Entry{
		WatchID: watchID, Event: "action_queued", Actor: actor, FencingToken: token,
		Details: map[string]any{"outbox_id": id, "action": a.Kind, "key": a.Key},
	})
}

// Executor delivers pending outbox rows for watches this replica owns.
type Executor struct {
	DB      *pgxpool.Pool
	Argo    Argo
	Flags   Flags   // nil: flag_off is never queued
	Slack   Slack   // nil: Slack messages are never queued
	Tickets Tickets // nil: Linear issues are never queued
	Replica string
	Log     *slog.Logger

	// BeforeSend, if set, runs after the Postgres check and before the
	// action is sent; AfterSend after it was sent and before it is marked
	// sent. Chaos tests use them to freeze or "crash" a replica at exactly
	// those points.
	BeforeSend func(Fence) (stop bool)
	AfterSend  func(Fence) (stop bool)
}

type pending struct {
	id      int64
	kind    string
	payload []byte
	key     string
}

// Deliver sends every pending outbox row of watchID, oldest first, as the
// owner holding fencing token token. It stops at the first failure: ErrFenced
// if this replica is no longer the owner (or the target saw a newer token),
// any other error if the target failed (the row stays pending for a retry).
// left is how many rows are still pending for the watch.
func (e *Executor) Deliver(ctx context.Context, watchID, token int64) (left int, err error) {
	rows, err := e.DB.Query(ctx, `
		SELECT id, action, payload, idempotency_key FROM outbox
		WHERE watch_id = $1 AND status = 'pending' ORDER BY id`, watchID)
	if err != nil {
		return 0, err
	}
	var todo []pending
	for rows.Next() {
		var p pending
		if err := rows.Scan(&p.id, &p.kind, &p.payload, &p.key); err != nil {
			rows.Close()
			return 0, err
		}
		todo = append(todo, p)
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	for i, p := range todo {
		if err := e.deliver(ctx, watchID, token, p); err != nil {
			return len(todo) - i, err
		}
	}
	return 0, nil
}

func (e *Executor) deliver(ctx context.Context, watchID, token int64, p pending) error {
	f := Fence{WatchID: watchID, Token: token, Key: p.key}

	// Check 1, Postgres: still the owner, with this token, lease live?
	var owner bool
	err := e.DB.QueryRow(ctx, `
		SELECT owner_replica = $2 AND fencing_token = $3 AND lease_expires_at > now()
		FROM watches WHERE id = $1`, watchID, e.Replica, token).Scan(&owner)
	if err != nil {
		return fmt.Errorf("outbox %d: check owner: %w", p.id, err)
	}
	if !owner {
		return e.fenced(ctx, f, p, "postgres")
	}
	if e.BeforeSend != nil && e.BeforeSend(f) {
		return errStopped
	}

	// Send. Check 2 happens at the target.
	applied, result, save, err := e.send(ctx, watchID, f, p)
	if errors.Is(err, ErrStale) {
		return e.fenced(ctx, f, p, "target")
	}
	if err != nil {
		if _, uerr := e.DB.Exec(ctx, `UPDATE outbox SET attempts = attempts + 1 WHERE id = $1`, p.id); uerr != nil {
			e.Log.Warn("outbox: count attempt", "id", p.id, "err", uerr)
		}
		return fmt.Errorf("outbox %d (%s): %w", p.id, p.kind, err)
	}
	if e.AfterSend != nil && e.AfterSend(f) {
		return errStopped
	}

	// Mark it sent. If someone else already did (it sent the same key
	// first), there is nothing to add.
	return pgx.BeginFunc(ctx, e.DB, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `
			UPDATE outbox SET status = 'sent', sent_at = now(), attempts = attempts + 1
			WHERE id = $1 AND status = 'pending'`, p.id)
		if err != nil || tag.RowsAffected() == 0 {
			return err
		}
		if save != nil {
			if err := save(tx); err != nil {
				return err
			}
		}
		e.Log.Info("action sent", "watch", watchID, "action", p.kind, "key", p.key,
			"fencing_token", token, "duplicate_suppressed", !applied, "result", result)
		details := map[string]any{"outbox_id": p.id, "action": p.kind, "key": p.key, "already_applied": !applied}
		if result != "" {
			details["result"] = result
		}
		return audit.Record(ctx, tx, audit.Entry{
			WatchID: watchID, Event: "action_sent", Actor: e.Replica, FencingToken: token,
			Details: details,
		})
	})
}

// send delivers one action to its target. result describes what was made
// (a Slack message ts, a Linear issue), and save, if set, records it in the
// same transaction that marks the row sent.
func (e *Executor) send(ctx context.Context, watchID int64, f Fence, p pending) (applied bool, result string, save func(pgx.Tx) error, err error) {
	decode := func(v any) error {
		if err := json.Unmarshal(p.payload, v); err != nil {
			return fmt.Errorf("outbox %d: payload: %w", p.id, err)
		}
		return nil
	}
	switch p.kind {
	case PauseRollout, AbortRollout, ResumeRollout:
		var pl RolloutPayload
		if err := decode(&pl); err != nil {
			return false, "", nil, err
		}
		op := map[string]func(context.Context, string, string, Fence) (bool, error){
			PauseRollout: e.Argo.PauseRollout, AbortRollout: e.Argo.AbortRollout, ResumeRollout: e.Argo.ResumeRollout,
		}[p.kind]
		applied, err = op(ctx, pl.Namespace, pl.Rollout, f)
		return applied, "", nil, err

	case FlagOff:
		var pl FlagPayload
		if err := decode(&pl); err != nil {
			return false, "", nil, err
		}
		if e.Flags == nil {
			return false, "", nil, errNotConfigured
		}
		applied, err = e.Flags.TurnOff(ctx, pl.Flag, f)
		return applied, pl.Flag, nil, err

	case SlackPost:
		var pl SlackPayload
		if err := decode(&pl); err != nil {
			return false, "", nil, err
		}
		if e.Slack == nil {
			return false, "", nil, errNotConfigured
		}
		m := SlackMessage{Text: pl.Text, Blocks: pl.Blocks}
		if pl.Thread {
			var ch, ts *string
			if err := e.DB.QueryRow(ctx, `SELECT slack_channel, slack_ts FROM watches WHERE id = $1`,
				watchID).Scan(&ch, &ts); err != nil {
				return false, "", nil, err
			}
			if ch != nil && ts != nil {
				m.Channel, m.ThreadTS = *ch, *ts
			}
		}
		ref, applied, err := e.Slack.Post(ctx, m, f)
		if err != nil {
			return false, "", nil, err
		}
		if pl.Verdict {
			save = func(tx pgx.Tx) error {
				_, err := tx.Exec(ctx, `UPDATE watches SET slack_channel = $2, slack_ts = $3 WHERE id = $1`,
					watchID, ref.Channel, ref.TS)
				return err
			}
		}
		return applied, ref.Channel + "/" + ref.TS, save, nil

	case LinearIssue:
		var pl IssuePayload
		if err := decode(&pl); err != nil {
			return false, "", nil, err
		}
		if e.Tickets == nil {
			return false, "", nil, errNotConfigured
		}
		ref, applied, err := e.Tickets.CreateIssue(ctx, pl.Title, pl.Description, f)
		return applied, ref, nil, err
	}
	return false, "", nil, fmt.Errorf("unknown action %q", p.kind)
}

var errNotConfigured = errors.New("target not configured in this Auspex installation")

// fenced records a refused delivery: proof that zombie protection worked.
// The row stays pending; its rightful owner delivers it.
func (e *Executor) fenced(ctx context.Context, f Fence, p pending, by string) error {
	e.Log.Warn("action refused: not the current owner", "watch", f.WatchID, "action", p.kind,
		"key", p.key, "fencing_token", f.Token, "rejected_by", by)
	err := pgx.BeginFunc(ctx, e.DB, func(tx pgx.Tx) error {
		return audit.Record(ctx, tx, audit.Entry{
			WatchID: f.WatchID, Event: "action_fenced", Actor: e.Replica, FencingToken: f.Token,
			Details: map[string]any{"outbox_id": p.id, "action": p.kind, "key": p.key, "rejected_by": by},
		})
	})
	if err != nil {
		return err
	}
	return ErrFenced
}

// errStopped is returned when a chaos hook stopped a delivery on purpose.
var errStopped = errors.New("stopped by chaos hook")

// IsStopped reports whether err came from a chaos hook stopping a delivery.
func IsStopped(err error) bool { return errors.Is(err, errStopped) }
