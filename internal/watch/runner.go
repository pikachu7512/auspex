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
}

// Rollouts talks to Argo Rollouts and the canary's pods.
type Rollouts interface {
	Get(ctx context.Context, namespace, name string) (RolloutStatus, error)
	Pause(ctx context.Context, namespace, name string) error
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
	Replica  string
	Log      *slog.Logger
	Config   Config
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
// The row stays locked (FOR UPDATE) for the whole step, so no other worker
// can run the same watch at the same time. Week 5 adds leases on top.
func (r *Runner) RunOnce(ctx context.Context) (did bool, err error) {
	r.Config.defaults()
	err = pgx.BeginFunc(ctx, r.DB, func(tx pgx.Tx) error {
		id, ok, err := queue.ClaimNext(ctx, tx)
		if err != nil || !ok {
			return err
		}
		did = true
		w, err := Get(ctx, tx, id)
		if err != nil {
			return fmt.Errorf("load watch %d: %w", id, err)
		}
		o := r.step(ctx, tx, w)
		if o.err != nil {
			r.Log.Warn("watch step will be retried", "watch", w.ID, "state", w.State,
				"attempt", w.Attempts+1, "err", o.err)
		} else if o.next != w.State {
			r.Log.Info("watch state changed", "watch", w.ID, "service", w.Service,
				"from", w.State, "to", o.next, "reason", o.reason)
		}
		return apply(ctx, tx, w, o, r.Replica)
	})
	return did, err
}

// step does the work for w's current state and says what happens next.
func (r *Runner) step(ctx context.Context, tx pgx.Tx, w Watch) outcome {
	switch w.State {
	case Received:
		return outcome{next: GatheringContext, reason: "deploy webhook received"}
	case GatheringContext:
		return r.gatherContext(ctx, w)
	case Watching:
		return r.watch(ctx, tx, w)
	default:
		// Paused, Investigating, AwaitingApproval: their work (AI agent,
		// Slack) arrives in weeks 7–8. Check back occasionally.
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
func (r *Runner) watch(ctx context.Context, tx pgx.Tx, w Watch) outcome {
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
			return r.pause(ctx, w, fmt.Sprintf("no metrics for %d checks; pausing rather than guessing", w.Attempts+1),
				map[string]any{"error": err.Error()})
		} else {
			return r.retryCheck(w, fmt.Errorf("metrics: %w", err))
		}
	}

	res := analyzer.Compare(r.Config.Analysis, analyzer.Input{Canary: c, Stable: s, CanaryRestarts: restarts})
	if err := saveCheck(ctx, tx, w.ID, window, restarts, c, s, res); err != nil {
		return r.retryCheck(w, err)
	}
	r.Log.Info("canary check", "watch", w.ID, "service", w.Service, "verdict", res.Verdict,
		"window", window.String(), "canary_requests", c.Requests, "canary_errors", c.Errors,
		"stable_requests", s.Requests, "stable_errors", s.Errors,
		"canary_p95_ms", round1(res.CanaryP95), "stable_p95_ms", round1(res.StableP95), "reasons", res.Reasons)

	details := map[string]any{"reasons": res.Reasons, "error_p": res.ErrorP, "latency_p": res.LatencyP, "tail_p": res.TailP}
	switch res.Verdict {
	case analyzer.HardFailure:
		return r.pause(ctx, w, "hard failure: "+res.Reasons[0], details)
	case analyzer.Worse:
		streak, err := worseStreak(ctx, tx, w.ID, r.Config.PauseStreak)
		if err != nil {
			return r.retryCheck(w, err)
		}
		if streak >= r.Config.PauseStreak {
			return r.pause(ctx, w, fmt.Sprintf("canary worse than stable in %d checks in a row", streak), details)
		}
	}
	return outcome{next: w.State, after: r.Config.CheckInterval}
}

// pause pauses the rollout in Argo and moves the watch to Paused. If Argo
// can't be reached the watch stays in Watching and the next check tries again
// (pausing twice is harmless).
func (r *Runner) pause(ctx context.Context, w Watch, reason string, details map[string]any) outcome {
	if err := r.Rollouts.Pause(ctx, w.Namespace, w.Rollout); err != nil {
		return r.retryCheck(w, fmt.Errorf("pause rollout (%s): %w", reason, err))
	}
	return outcome{next: Paused, reason: reason, details: details}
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

func saveCheck(ctx context.Context, tx pgx.Tx, watchID int64, window time.Duration, restarts int,
	c, s analyzer.Sample, res analyzer.Result) error {
	pValues, _ := json.Marshal(map[string]float64{"errors": res.ErrorP, "latency": res.LatencyP, "tail": res.TailP})
	details, _ := json.Marshal(map[string]any{
		"verdict": res.Verdict, "reasons": res.Reasons, "window_s": int(window.Seconds()),
		"canary_restarts":   restarts,
		"canary_error_rate": res.CanaryErrRate, "stable_error_rate": res.StableErrRate,
	})
	_, err := tx.Exec(ctx, `
		INSERT INTO checks (watch_id, stable_requests, stable_errors, canary_requests, canary_errors,
		                    stable_p95_ms, canary_p95_ms, p_values, worse, details)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
		watchID, s.Requests, s.Errors, c.Requests, c.Errors,
		nullable(res.StableP95), nullable(res.CanaryP95), pValues,
		res.Verdict == analyzer.Worse || res.Verdict == analyzer.HardFailure, details)
	if err != nil {
		return fmt.Errorf("save check: %w", err)
	}
	return nil
}

// worseStreak counts how many of the latest judged checks (insufficient-data
// checks don't count either way) were "worse", stopping at the first that wasn't.
func worseStreak(ctx context.Context, tx pgx.Tx, watchID int64, limit int) (int, error) {
	rows, err := tx.Query(ctx, `
		SELECT details->>'verdict' FROM checks
		WHERE watch_id = $1 AND details->>'verdict' <> 'insufficient'
		ORDER BY id DESC LIMIT $2`, watchID, limit)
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
