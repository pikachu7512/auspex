package watch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"auspex/internal/agent"
	"auspex/internal/audit"
)

// Investigator explains a paused canary (package agent).
type Investigator interface {
	Investigate(ctx context.Context, in agent.Input) (agent.Verdict, error)
}

// investigate runs for a watch in Investigating: it asks the agent why the
// canary is worse and moves the watch to AwaitingApproval with the verdict.
// If the model can't be reached it retries with backoff, then falls back to
// a statistics-only verdict: a human still gets the evidence, without the
// AI explanation (design doc, "LLM API down or slow").
func (r *Runner) investigate(ctx context.Context, w Watch) outcome {
	in, err := r.agentInput(ctx, w)
	if err != nil {
		return r.retry(w, fmt.Errorf("gather investigation input: %w", err))
	}
	if r.Agent == nil {
		v := agent.StatisticsOnly(in, "AI investigation is not configured")
		return outcome{next: AwaitingApproval, reason: "statistics-only verdict", verdict: &v}
	}
	actx, cancel := context.WithTimeout(ctx, r.Config.InvestigationTimeout)
	defer cancel()
	v, err := r.Agent.Investigate(actx, in)
	if err != nil {
		if w.Attempts+1 < r.Config.InvestigationAttempts && ctx.Err() == nil {
			return r.retry(w, err)
		}
		why := "the AI investigation failed"
		if errors.Is(err, agent.ErrModelUnavailable) || errors.Is(err, context.DeadlineExceeded) {
			why = "the AI model could not be reached"
		}
		fb := agent.StatisticsOnly(in, fmt.Sprintf("%s after %d attempts: %v", why, w.Attempts+1, err))
		return outcome{next: AwaitingApproval, reason: "statistics-only verdict: " + why, verdict: &fb}
	}
	return outcome{next: AwaitingApproval, reason: "investigation finished: " + v.Verdict, verdict: &v,
		details: map[string]any{"verdict": v.Verdict, "model": v.Model, "cost_usd": v.CostUSD, "tool_calls": v.ToolCalls}}
}

// agentInput collects what the investigation starts from.
func (r *Runner) agentInput(ctx context.Context, w Watch) (agent.Input, error) {
	in := agent.Input{
		WatchID: w.ID, Service: w.Service, Namespace: w.Namespace, Rollout: w.Rollout,
		PR: w.PR, SHA: w.SHA, CreatedAt: w.CreatedAt,
	}
	if w.CanaryHash != nil {
		in.CanaryHash = *w.CanaryHash
	}
	if w.StableHash != nil {
		in.StableHash = *w.StableHash
	}
	// When watching started, and why it was paused, from the audit log.
	err := r.DB.QueryRow(ctx, `
		SELECT COALESCE((SELECT at FROM audit_log WHERE watch_id = $1 AND event = 'state_changed'
		                   AND details->>'to' = 'watching' ORDER BY id DESC LIMIT 1), $2),
		       COALESCE((SELECT details->>'reason' FROM audit_log WHERE watch_id = $1 AND event = 'state_changed'
		                   AND details->>'to' = 'paused' ORDER BY id DESC LIMIT 1), '')`,
		w.ID, w.CreatedAt).Scan(&in.CanaryStarted, &in.PauseReason)
	if err != nil {
		return in, err
	}

	rows, err := r.DB.Query(ctx, `
		SELECT at, details->>'verdict', canary_requests, canary_errors, stable_requests, stable_errors,
		       canary_p95_ms, stable_p95_ms, COALESCE(details->'reasons', '[]')
		FROM (SELECT * FROM checks WHERE watch_id = $1 ORDER BY id DESC LIMIT 6) c ORDER BY at`, w.ID)
	if err != nil {
		return in, err
	}
	in.Checks, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (agent.Check, error) {
		var c agent.Check
		var reasons []byte
		err := row.Scan(&c.At, &c.Verdict, &c.CanaryRequests, &c.CanaryErrors, &c.StableRequests,
			&c.StableErrors, &c.CanaryP95ms, &c.StableP95ms, &reasons)
		if err == nil {
			err = json.Unmarshal(reasons, &c.Reasons)
		}
		return c, err
	})
	if err != nil {
		return in, err
	}

	rows, err = r.DB.Query(ctx, `
		SELECT id, service, pr, sha, state, created_at FROM watches
		WHERE id <> $1 AND created_at BETWEEN $2::timestamptz - interval '30 minutes' AND $2::timestamptz + interval '30 minutes'
		ORDER BY created_at`, w.ID, w.CreatedAt)
	if err != nil {
		return in, err
	}
	in.OtherDeploys, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (agent.Deploy, error) {
		var d agent.Deploy
		err := row.Scan(&d.WatchID, &d.Service, &d.PR, &d.SHA, &d.State, &d.CreatedAt)
		return d, err
	})
	return in, err
}

// saveVerdict stores the investigation's verdict and audits it, inside the
// fenced save (apply), so a zombie's late verdict is never recorded.
func saveVerdict(ctx context.Context, tx pgx.Tx, w Watch, v agent.Verdict, replica string) error {
	evidence, _ := json.Marshal(map[string]any{
		"summary": v.Summary, "items": v.Evidence, "suggested_action": v.SuggestedAction,
		"tool_calls": v.ToolCalls, "notes": v.Notes, "cause_line": causeLine(v),
	})
	var pr *int
	var file *string
	if v.Cause != nil {
		if v.Cause.PR != 0 {
			pr = &v.Cause.PR
		}
		if v.Cause.File != "" {
			file = &v.Cause.File
		}
	}
	var model *string
	if v.Model != "" {
		model = &v.Model
	}
	var id int64
	err := tx.QueryRow(ctx, `
		INSERT INTO verdicts (watch_id, verdict, cause_pr, cause_file, confidence, evidence, model, cost_usd)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8) RETURNING id`,
		w.ID, v.Verdict, pr, file, v.Confidence, evidence, model, v.CostUSD).Scan(&id)
	if err != nil {
		return fmt.Errorf("save verdict: %w", err)
	}
	return audit.Record(ctx, tx, audit.Entry{
		WatchID: w.ID, Event: "verdict_recorded", Actor: replica, FencingToken: w.FencingToken,
		Details: map[string]any{"verdict_id": id, "verdict": v.Verdict, "confidence": v.Confidence,
			"model": v.Model, "cost_usd": v.CostUSD, "suggested_action": v.SuggestedAction},
	})
}

func causeLine(v agent.Verdict) int {
	if v.Cause == nil {
		return 0
	}
	return v.Cause.Line
}
