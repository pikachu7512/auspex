package watch

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"auspex/internal/audit"
	"auspex/internal/executor"
	"auspex/internal/notify"
)

// Decision is a human's choice on a paused canary, from a Slack click.
type Decision struct {
	WatchID  int64
	Choice   string // rollback, flag_off, resume
	User     string // Slack user ID
	UserName string
	// Key identifies the click (Slack's action_ts). A redelivered click has
	// the same key and is ignored; it also becomes the idempotency key of
	// the action the decision causes.
	Key string
}

// DecideResult says what happened to a click.
type DecideResult struct {
	Accepted bool
	Message  string // for the person who clicked
}

// Decide records d if the watch is awaiting approval and nobody has decided
// yet. Any replica may call it: it only writes the decision and makes the
// watch due now. The watch's owner then carries it out through the outbox,
// with its fencing token, like every other action. A second click (double
// click, or a second person) finds the decision taken and changes nothing.
func Decide(ctx context.Context, db *pgxpool.Pool, d Decision) (DecideResult, error) {
	if _, ok := map[string]bool{"rollback": true, "flag_off": true, "resume": true}[d.Choice]; !ok {
		return DecideResult{}, fmt.Errorf("unknown decision %q", d.Choice)
	}
	actionKey := fmt.Sprintf("slack/%d/%s", d.WatchID, d.Key)
	var res DecideResult
	err := pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `
			INSERT INTO webhook_deliveries (delivery_id, source, event) VALUES ($1, 'slack', 'block_actions')
			ON CONFLICT (delivery_id) DO NOTHING`, actionKey)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			res = DecideResult{Message: "This click was already received."}
			return nil
		}
		tag, err = tx.Exec(ctx, `
			UPDATE watches SET decision = $2, decided_by = $3, decision_key = $4, next_run_at = now()
			WHERE id = $1 AND state = 'awaiting_approval' AND decision IS NULL
			  AND ($2 <> 'flag_off' OR flag IS NOT NULL)`,
			d.WatchID, d.Choice, d.User, actionKey)
		if err != nil {
			return err
		}
		details := map[string]any{"decision": d.Choice, "user": d.User, "user_name": d.UserName, "key": actionKey}
		if tag.RowsAffected() == 1 {
			res = DecideResult{Accepted: true, Message: notify.Chosen(d.Choice, d.User)}
			details["accepted"] = true
		} else {
			res = DecideResult{Message: whyRefused(ctx, tx, d)}
			details["accepted"], details["why"] = false, res.Message
		}
		return audit.Record(ctx, tx, audit.Entry{
			WatchID: d.WatchID, Event: "approval_clicked", Actor: "slack:" + d.User, Details: details,
		})
	})
	return res, err
}

// RecordRefusedClick audits a click from someone who is not an approver.
func RecordRefusedClick(ctx context.Context, db *pgxpool.Pool, d Decision, why string) error {
	return pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		return audit.Record(ctx, tx, audit.Entry{
			WatchID: d.WatchID, Event: "approval_clicked", Actor: "slack:" + d.User,
			Details: map[string]any{"decision": d.Choice, "user": d.User, "user_name": d.UserName,
				"accepted": false, "why": why},
		})
	})
}

func whyRefused(ctx context.Context, tx pgx.Tx, d Decision) string {
	var state string
	var decision, by, flag *string
	err := tx.QueryRow(ctx, `SELECT state, decision, decided_by, flag FROM watches WHERE id = $1`,
		d.WatchID).Scan(&state, &decision, &by, &flag)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return fmt.Sprintf("Watch %d does not exist.", d.WatchID)
	case err != nil:
		return "Could not check the watch: " + err.Error()
	case decision != nil:
		return fmt.Sprintf("Already decided: %s, by <@%s>.", *decision, deref(by))
	case state != string(AwaitingApproval):
		return fmt.Sprintf("Watch %d is %s now, not awaiting approval.", d.WatchID, state)
	case d.Choice == "flag_off" && flag == nil:
		return "This deploy has no feature flag."
	}
	return "Not accepted."
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

// awaitApproval runs for a watch awaiting a human. With no decision it
// waits. With one, it first queues the decision's action (keyed by the
// click), plus a Slack reply and, for a rollback or flag-off, a Linear bug;
// those are sent right after the save. Once they have all been sent (they
// are delivered before every step), it moves to the final state.
func (r *Runner) awaitApproval(ctx context.Context, w Watch) outcome {
	if w.Decision == nil || w.DecisionKey == nil {
		return outcome{next: w.State, after: time.Hour}
	}
	decision, key, user := *w.Decision, *w.DecisionKey, deref(w.DecidedBy)

	var status string
	err := r.DB.QueryRow(ctx, `SELECT status FROM outbox WHERE idempotency_key = $1`, key).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return r.carryOut(ctx, w, decision, key, user)
	}
	if err != nil {
		return r.retry(w, err)
	}
	if status != "sent" {
		// Still pending: delivery failed and is retried before each step.
		return outcome{next: w.State, after: r.Config.ActionRetry}
	}
	details := map[string]any{"decision": decision, "decided_by": user}
	switch decision {
	case "rollback":
		return outcome{next: RolledBack, reason: "rollback approved in Slack", details: details}
	case "flag_off":
		return outcome{next: FlagOff, reason: "flag turned off, approved in Slack", details: details}
	default:
		return outcome{next: Watching, reason: "resumed from Slack", details: details, after: r.Config.CheckInterval}
	}
}

// carryOut queues what decision needs, in order: the action itself, then
// the Slack reply and Linear bug (delivery stops at the first failure, so
// those never go out before the action has).
func (r *Runner) carryOut(ctx context.Context, w Watch, decision, key, user string) outcome {
	rp := executor.RolloutPayload{Namespace: w.Namespace, Rollout: w.Rollout,
		Reason: fmt.Sprintf("%s approved in Slack by %s", decision, user)}
	var main executor.Action
	switch decision {
	case "rollback":
		main = executor.Action{Kind: executor.AbortRollout, Key: key, Payload: rp}
	case "resume":
		main = executor.Action{Kind: executor.ResumeRollout, Key: key, Payload: rp}
	case "flag_off":
		if w.Flag == nil || r.Exec.Flags == nil {
			return r.retry(w, errors.New("flag_off decided but no flag or flagd configured"))
		}
		main = executor.Action{Kind: executor.FlagOff, Key: key, Payload: executor.FlagPayload{Flag: *w.Flag}}
	}
	actions := []executor.Action{main}
	if r.Exec.Slack != nil {
		actions = append(actions, executor.Action{Kind: executor.SlackPost, Key: key + "/reply",
			Payload: executor.SlackPayload{Thread: true, Text: notify.Done(decision, user, deref(w.Flag), w.Service)}})
	}
	if r.Exec.Tickets != nil && decision != "resume" {
		nw, err := r.notifyWatch(ctx, w)
		if err != nil {
			return r.retry(w, err)
		}
		v, err := latestVerdict(ctx, r.DB, w.ID)
		if err != nil {
			return r.retry(w, err)
		}
		title, desc := notify.Issue(nw, v, decision, user)
		actions = append(actions, executor.Action{Kind: executor.LinearIssue, Key: key + "/linear",
			Payload: executor.IssuePayload{Title: title, Description: desc}})
	}
	return outcome{next: w.State, after: r.Config.ActionRetry, actions: actions}
}

// notifyWatch is what messages say about w.
func (r *Runner) notifyWatch(ctx context.Context, w Watch) (notify.Watch, error) {
	nw := notify.Watch{ID: w.ID, Service: w.Service, PR: w.PR, Repo: r.GitHubRepo, Flag: deref(w.Flag),
		CanaryHash: deref(w.CanaryHash), StableHash: deref(w.StableHash)}
	err := r.DB.QueryRow(ctx, `
		SELECT COALESCE((SELECT details->>'reason' FROM audit_log WHERE watch_id = $1 AND event = 'state_changed'
		                   AND details->>'to' = 'paused' ORDER BY id DESC LIMIT 1), '')`, w.ID).Scan(&nw.PauseReason)
	return nw, err
}
