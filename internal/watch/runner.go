package watch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"auspex/internal/analyzer"
	"auspex/internal/audit"
	"auspex/internal/executor"
	"auspex/internal/prom"
	"auspex/internal/queue"
)

// RolloutStatus is the part of an Argo Rollout a watch needs.
type RolloutStatus struct {
	Phase       string // Healthy, Progressing, Paused, Degraded
	StableHash  string // status.stableRS
	CurrentHash string // status.currentPodHash: the newest version (the canary while one runs)
	Aborted     bool   // status.abort
	Paused      bool   // spec.paused: paused by a person or by Auspex
	Weight      int    // canary traffic weight set by the current step
	Message     string // status.message, e.g. why Argo calls it Degraded
}

// Rollouts reads Argo Rollouts and the canary's pods. Writes (pausing) go
// through the outbox and the executor, never through here.
type Rollouts interface {
	Get(ctx context.Context, namespace, name string) (RolloutStatus, error)
	PodRestarts(ctx context.Context, namespace, podTemplateHash string) (int, error)
}

// Metrics returns canary and stable traffic over a window.
type Metrics interface {
	Samples(ctx context.Context, w prom.Window) (canary, stable analyzer.Sample, err error)
}

// Config holds the runner's timing and thresholds. Zero values get defaults.
type Config struct {
	CheckInterval   time.Duration // between canary checks (design: 60 s)
	IdlePoll        time.Duration // how often to look for due work when the queue is empty
	CanaryWait      time.Duration // how long to wait for Argo to start the canary
	MaxRetryBackoff time.Duration

	// Each check looks at all traffic since the canary started, clamped to
	// [WindowMin, WindowMax]. Span metrics arrive about once a minute, so
	// windows under 2 minutes are often empty.
	WindowMin, WindowMax time.Duration

	// LeaseTTL: how long a claim lasts without renewal (design: 15 s). The
	// heartbeat in package lease renews it while this replica is alive.
	LeaseTTL time.Duration

	// ActionRetry: when a step queued an action, or sending one failed, the
	// watch is due again this soon, so a new owner (after a crash) or this
	// one (after an Argo error) sends it without waiting for the next check.
	ActionRetry time.Duration

	// InvestigationTimeout bounds one AI investigation; InvestigationAttempts
	// is how many tries (model unreachable) before the statistics-only verdict.
	InvestigationTimeout  time.Duration
	InvestigationAttempts int

	PauseStreak            int // consecutive "worse" checks before pausing (design: 3)
	MetricsFailuresToPause int // consecutive checks without metrics before pausing anyway
	Analysis               analyzer.Config
}

func (c *Config) defaults() {
	set := func(d *time.Duration, v time.Duration) {
		if *d == 0 {
			*d = v
		}
	}
	set(&c.CheckInterval, 60*time.Second)
	set(&c.IdlePoll, time.Second)
	set(&c.CanaryWait, 2*time.Minute)
	set(&c.MaxRetryBackoff, time.Minute)
	set(&c.WindowMin, 2*time.Minute)
	set(&c.WindowMax, 10*time.Minute)
	set(&c.LeaseTTL, 15*time.Second)
	set(&c.ActionRetry, 5*time.Second)
	set(&c.InvestigationTimeout, 3*time.Minute)
	if c.InvestigationAttempts == 0 {
		c.InvestigationAttempts = 3
	}
	if c.PauseStreak == 0 {
		c.PauseStreak = 3
	}
	if c.MetricsFailuresToPause == 0 {
		c.MetricsFailuresToPause = 3
	}
	if c.Analysis == (analyzer.Config{}) {
		c.Analysis = analyzer.DefaultConfig()
	}
}

// Runner takes due watches off the queue and runs one step of each.
type Runner struct {
	DB       *pgxpool.Pool
	Rollouts Rollouts
	Metrics  Metrics
	Exec     *executor.Executor // sends the actions steps put in the outbox
	Agent    Investigator       // explains paused canaries; nil = statistics-only verdicts
	Replica  string
	// GitHubRepo (owner/name) is used for PR links in Slack and Linear.
	GitHubRepo string
	Log        *slog.Logger
	Config     Config

	// Failpoint, if set, is called at named points of a step; returning true
	// stops the step there, as if the process had died. Points: "after-save"
	// (state and outbox committed, actions not yet sent). Chaos tests only.
	Failpoint func(name string) (stop bool)
}

// Run works until ctx is cancelled.
func (r *Runner) Run(ctx context.Context) {
	r.Config.defaults()
	for ctx.Err() == nil {
		did, err := r.RunOnce(ctx)
		if err != nil && ctx.Err() == nil {
			r.Log.Error("watch step failed", "err", err)
		}
		if !did || err != nil {
			select {
			case <-ctx.Done():
			case <-time.After(r.Config.IdlePoll):
			}
		}
	}
}

// RunOnce runs one step of one due watch. did is false when nothing was due.
//
// Phases, so no database transaction stays open while Argo or Prometheus is
// being called (a frozen replica must not hold row locks):
//  1. claim the watch and its lease (short transaction, fencing token T);
//  2. send any actions a previous step left in the outbox (a crash between
//     saving and sending, or a failed send);
//  3. do the step's work;
//  4. save the result and any new actions, only if this replica still owns
//     the watch with token T;
//  5. send the new actions.
//
// If another replica took the watch over in between, phase 4 is rejected
// (ErrFenced), recorded in the audit log, and the result is dropped; phases
// 2 and 5 are refused by the executor the same way.
func (r *Runner) RunOnce(ctx context.Context) (did bool, err error) {
	r.Config.defaults()
	c, ok, err := queue.Next(ctx, r.DB, r.Replica, r.Config.LeaseTTL)
	if err != nil || !ok {
		return false, err
	}
	if c.Takeover(r.Replica) {
		r.Log.Info("took over watch", "watch", c.WatchID, "from", c.PrevOwner, "fencing_token", c.Token)
	}
	w, err := Get(ctx, r.DB, c.WatchID)
	if err != nil {
		return true, fmt.Errorf("load watch %d: %w", c.WatchID, err)
	}
	w.FencingToken = c.Token // the token we claimed with, even if it has moved on since

	if !r.sendActions(ctx, w) {
		return true, nil
	}

	o := r.step(ctx, w)
	if len(o.actions) > 0 {
		o.after = min(o.after, r.Config.ActionRetry)
	}

	err = pgx.BeginFunc(ctx, r.DB, func(tx pgx.Tx) error {
		return apply(ctx, tx, w, o, r.Replica)
	})
	if errors.Is(err, ErrFenced) {
		r.Log.Warn("step result rejected: watch was taken over", "watch", w.ID,
			"state", w.State, "would_be", o.next, "fencing_token", w.FencingToken)
		return true, r.recordFenced(ctx, w, o)
	}
	if err != nil {
		return true, err
	}
	if o.err != nil {
		r.Log.Warn("watch step will be retried", "watch", w.ID, "state", w.State,
			"attempt", w.Attempts+1, "err", o.err)
	} else if o.next != w.State {
		r.Log.Info("watch state changed", "watch", w.ID, "service", w.Service,
			"from", w.State, "to", o.next, "reason", o.reason, "fencing_token", w.FencingToken)
	}
	if len(o.actions) > 0 {
		if r.Failpoint != nil && r.Failpoint("after-save") {
			return true, nil
		}
		r.sendActions(ctx, w)
	}
	return true, nil
}

// sendActions delivers w's pending outbox rows. It reports whether the step
// may go on: not if this replica turned out not to own the watch, or if an
// action could not be sent (the watch is then due again in ActionRetry).
func (r *Runner) sendActions(ctx context.Context, w Watch) bool {
	left, err := r.Exec.Deliver(ctx, w.ID, w.FencingToken)
	switch {
	case err == nil:
		return true
	case errors.Is(err, executor.ErrFenced), executor.IsStopped(err):
		return false
	}
	r.Log.Warn("action not sent; will retry", "watch", w.ID, "pending", left,
		"retry_in", r.Config.ActionRetry.String(), "err", err)
	_, uerr := r.DB.Exec(ctx, `
		UPDATE watches SET next_run_at = now() + make_interval(secs => $4),
		                   last_error = $5
		WHERE id = $1 AND owner_replica = $2 AND fencing_token = $3`,
		w.ID, r.Replica, w.FencingToken, r.Config.ActionRetry.Seconds(), err.Error())
	if uerr != nil {
		r.Log.Warn("reschedule after failed action", "watch", w.ID, "err", uerr)
	}
	return false
}

// recordFenced writes a rejected step to the audit log: proof that zombie
// protection worked.
func (r *Runner) recordFenced(ctx context.Context, w Watch, o outcome) error {
	return pgx.BeginFunc(ctx, r.DB, func(tx pgx.Tx) error {
		return audit.Record(ctx, tx, audit.Entry{
			WatchID: w.ID, Event: "fenced_write_rejected", Actor: r.Replica, FencingToken: w.FencingToken,
			Details: map[string]any{"state": w.State, "would_be": o.next, "reason": o.reason},
		})
	})
}

// step does the work for w's current state and says what happens next.
func (r *Runner) step(ctx context.Context, w Watch) outcome {
	switch w.State {
	case Received:
		return outcome{next: GatheringContext, reason: "deploy webhook received"}
	case GatheringContext:
		return r.gatherContext(ctx, w)
	case Watching:
		return r.watch(ctx, w)
	case Paused:
		return outcome{next: Investigating, reason: "investigating why the canary is worse"}
	case Investigating:
		return r.investigate(ctx, w)
	case AwaitingApproval:
		return r.awaitApproval(ctx, w)
	default:
		return outcome{next: w.State, after: time.Hour}
	}
}

// gatherContext finds which Argo ReplicaSets are stable and canary.
func (r *Runner) gatherContext(ctx context.Context, w Watch) outcome {
	st, err := r.Rollouts.Get(ctx, w.Namespace, w.Rollout)
	if err != nil {
		return r.retry(w, fmt.Errorf("read rollout %s/%s: %w", w.Namespace, w.Rollout, err))
	}
	if st.CurrentHash == "" || st.CurrentHash == st.StableHash {
		// No canary yet: Argo may not have seen the new image, or the
		// rollout already finished. Give Argo a little time.
		if time.Since(w.StateChangedAt) < r.Config.CanaryWait {
			return outcome{next: w.State, after: 5 * time.Second}
		}
		return outcome{next: Healthy, reason: "no canary appeared; rollout already complete or nothing changed",
			stableHash: &st.StableHash}
	}
	return outcome{
		next: Watching, reason: "canary found",
		stableHash: &st.StableHash, canaryHash: &st.CurrentHash,
		details: map[string]any{"stable_hash": st.StableHash, "canary_hash": st.CurrentHash, "weight": st.Weight},
	}
}

// watch follows the canary until it is promoted, aborted or replaced, and
// compares it with stable on every check.
func (r *Runner) watch(ctx context.Context, w Watch) outcome {
	if w.CanaryHash == nil || w.StableHash == nil {
		return r.retry(w, errors.New("watching without canary and stable hashes"))
	}
	canary, stable := *w.CanaryHash, *w.StableHash
	st, err := r.Rollouts.Get(ctx, w.Namespace, w.Rollout)
	if err != nil {
		// Fail closed: keep watching, never decide on missing data.
		return r.retry(w, fmt.Errorf("read rollout %s/%s: %w", w.Namespace, w.Rollout, err))
	}
	switch {
	case st.StableHash == canary && st.Phase == "Healthy":
		return outcome{next: Healthy, reason: "canary promoted to 100%"}
	case st.Aborted && st.CurrentHash == canary:
		return outcome{next: RolledBack, reason: "rollout aborted outside Auspex"}
	case st.Phase == "Degraded" && st.CurrentHash == canary:
		// Argo gave up on the canary (e.g. its pods never became ready
		// before the progress deadline). It gets no traffic, so the
		// statistics would wait forever: pause now and ask a human.
		return r.pause(w, "hard failure: Argo reports the canary Degraded: "+st.Message,
			map[string]any{"argo_message": st.Message})
	case st.CurrentHash != canary:
		return outcome{next: Superseded, reason: "a newer deploy replaced this canary",
			details: map[string]any{"new_hash": st.CurrentHash}}
	}

	restarts, err := r.Rollouts.PodRestarts(ctx, w.Namespace, canary)
	if err != nil {
		return r.retryCheck(w, fmt.Errorf("canary pod restarts: %w", err))
	}
	window := min(max(time.Since(w.StateChangedAt), r.Config.WindowMin), r.Config.WindowMax).Round(time.Second)
	c, s, err := r.Metrics.Samples(ctx, prom.Window{
		Service: w.Service, Rollout: w.Rollout, StableHash: stable, CanaryHash: canary, Length: window,
	})
	if err != nil {
		if restarts > 0 {
			// Restarts alone are enough; don't wait for metrics.
			c, s = analyzer.Sample{}, analyzer.Sample{}
		} else if w.Attempts+1 >= r.Config.MetricsFailuresToPause {
			return r.pause(w, fmt.Sprintf("no metrics for %d checks; pausing rather than guessing", w.Attempts+1),
				map[string]any{"error": err.Error()})
		} else {
			return r.retryCheck(w, fmt.Errorf("metrics: %w", err))
		}
	}

	res := analyzer.Compare(r.Config.Analysis, analyzer.Input{Canary: c, Stable: s, CanaryRestarts: restarts})
	chk := &check{window: window, restarts: restarts, canary: c, stable: s, res: res}
	r.Log.Info("canary check", "watch", w.ID, "service", w.Service, "verdict", res.Verdict,
		"window", window.String(), "canary_requests", c.Requests, "canary_errors", c.Errors,
		"stable_requests", s.Requests, "stable_errors", s.Errors,
		"canary_p95_ms", round1(res.CanaryP95), "stable_p95_ms", round1(res.StableP95), "reasons", res.Reasons)

	details := map[string]any{"reasons": res.Reasons, "error_p": res.ErrorP, "latency_p": res.LatencyP, "tail_p": res.TailP}
	var o outcome
	switch res.Verdict {
	case analyzer.HardFailure:
		o = r.pause(w, "hard failure: "+res.Reasons[0], details)
	case analyzer.Worse:
		prior, err := worseStreak(ctx, r.DB, w.ID, w.StateChangedAt, r.Config.PauseStreak-1)
		if err != nil {
			return r.retryCheck(w, err)
		}
		if streak := prior + 1; streak >= r.Config.PauseStreak {
			o = r.pause(w, fmt.Sprintf("canary worse than stable in %d checks in a row", streak), details)
		} else {
			o = outcome{next: w.State, after: r.Config.CheckInterval}
		}
	default:
		o = outcome{next: w.State, after: r.Config.CheckInterval}
	}
	o.check = chk // saved with the outcome, so a fenced step leaves no check behind
	return o
}

// pause moves the watch to Paused and queues the pause for Argo in the
// outbox, in the same transaction. The executor sends it right after the
// save; if this replica dies first, the next owner sends it.
func (r *Runner) pause(w Watch, reason string, details map[string]any) outcome {
	return outcome{next: Paused, reason: reason, details: details, after: time.Hour,
		actions: []executor.Action{{
			Kind:    executor.PauseRollout,
			Payload: executor.PausePayload{Namespace: w.Namespace, Rollout: w.Rollout, Reason: reason},
		}}}
}

// retry keeps w where it is and backs off exponentially: 1 s, 2 s, 4 s … up to MaxRetryBackoff.
func (r *Runner) retry(w Watch, err error) outcome {
	backoff := time.Second << min(w.Attempts, 10)
	return outcome{next: w.State, after: min(backoff, r.Config.MaxRetryBackoff), err: err}
}

// retryCheck keeps w watching and tries again at the next check, so that
// "N failed checks" means N check intervals, not N quick retries.
func (r *Runner) retryCheck(w Watch, err error) outcome {
	return outcome{next: w.State, after: r.Config.CheckInterval, err: err}
}

// check is one canary comparison, saved in the checks table.
type check struct {
	window         time.Duration
	restarts       int
	canary, stable analyzer.Sample
	res            analyzer.Result
}

// saveCheck stores one check, with the replica and fencing token that made it.
func saveCheck(ctx context.Context, tx pgx.Tx, watchID int64, c check, replica string, token int64) error {
	res := c.res
	pValues, _ := json.Marshal(map[string]float64{"errors": res.ErrorP, "latency": res.LatencyP, "tail": res.TailP})
	details, _ := json.Marshal(map[string]any{
		"verdict": res.Verdict, "reasons": res.Reasons, "window_s": int(c.window.Seconds()),
		"canary_restarts":   c.restarts,
		"canary_error_rate": res.CanaryErrRate, "stable_error_rate": res.StableErrRate,
		"replica": replica, "fencing_token": token,
	})
	_, err := tx.Exec(ctx, `
		INSERT INTO checks (watch_id, stable_requests, stable_errors, canary_requests, canary_errors,
		                    stable_p95_ms, canary_p95_ms, p_values, worse, details)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
		watchID, c.stable.Requests, c.stable.Errors, c.canary.Requests, c.canary.Errors,
		nullable(res.StableP95), nullable(res.CanaryP95), pValues,
		res.Verdict == analyzer.Worse || res.Verdict == analyzer.HardFailure, details)
	if err != nil {
		return fmt.Errorf("save check: %w", err)
	}
	return nil
}

// worseStreak counts how many of the latest saved judged checks since the
// watch (re)entered Watching (insufficient-data checks don't count either
// way) were "worse", stopping at the first that wasn't. Checks from before a
// resume don't count: a human looked at those and let the canary go on.
func worseStreak(ctx context.Context, db *pgxpool.Pool, watchID int64, since time.Time, limit int) (int, error) {
	if limit <= 0 {
		return 0, nil
	}
	rows, err := db.Query(ctx, `
		SELECT details->>'verdict' FROM checks
		WHERE watch_id = $1 AND details->>'verdict' <> 'insufficient' AND at >= $3
		ORDER BY id DESC LIMIT $2`, watchID, limit, since)
	if err != nil {
		return 0, err
	}
	verdicts, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return 0, err
	}
	n := 0
	for _, v := range verdicts {
		if v != string(analyzer.Worse) {
			break
		}
		n++
	}
	return n, nil
}

func nullable(v float64) *float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return nil
	}
	return &v
}

func round1(v float64) float64 {
	if math.IsNaN(v) {
		return -1
	}
	return math.Round(v*10) / 10
}
