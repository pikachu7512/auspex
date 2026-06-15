package watch

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"auspex/internal/queue"
)

// RolloutStatus is the part of an Argo Rollout's status a watch needs.
type RolloutStatus struct {
	Phase       string // Healthy, Progressing, Paused, Degraded
	StableHash  string // status.stableRS
	CurrentHash string // status.currentPodHash: the newest version (the canary while one runs)
	Aborted     bool   // status.abort
	Weight      int    // canary traffic weight set by the current step
}

// Rollouts reads Argo Rollouts. Read-only: actions go through the executor.
type Rollouts interface {
	Get(ctx context.Context, namespace, name string) (RolloutStatus, error)
}

// Config holds the runner's timing. Zero values get defaults.
type Config struct {
	CheckInterval   time.Duration // between canary checks while watching (design: 60 s)
	IdlePoll        time.Duration // how often to look for due work when the queue is empty
	CanaryWait      time.Duration // how long to wait for Argo to start the canary
	MaxRetryBackoff time.Duration
}

func (c *Config) defaults() {
	if c.CheckInterval == 0 {
		c.CheckInterval = 60 * time.Second
	}
	if c.IdlePoll == 0 {
		c.IdlePoll = time.Second
	}
	if c.CanaryWait == 0 {
		c.CanaryWait = 2 * time.Minute
	}
	if c.MaxRetryBackoff == 0 {
		c.MaxRetryBackoff = time.Minute
	}
}

// Runner takes due watches off the queue and runs one step of each.
type Runner struct {
	DB       *pgxpool.Pool
	Rollouts Rollouts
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
		o := r.step(ctx, w)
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
func (r *Runner) step(ctx context.Context, w Watch) outcome {
	switch w.State {
	case Received:
		return outcome{next: GatheringContext, reason: "deploy webhook received"}
	case GatheringContext:
		return r.gatherContext(ctx, w)
	case Watching:
		return r.watch(ctx, w)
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

// watch follows the canary until it is promoted, aborted or replaced.
// Week 4 adds the canary-vs-stable statistics here.
func (r *Runner) watch(ctx context.Context, w Watch) outcome {
	if w.CanaryHash == nil {
		return r.retry(w, errors.New("watching without a canary hash"))
	}
	canary := *w.CanaryHash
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
	return outcome{next: w.State, after: r.Config.CheckInterval}
}

// retry keeps w where it is and backs off exponentially: 1 s, 2 s, 4 s … up to MaxRetryBackoff.
func (r *Runner) retry(w Watch, err error) outcome {
	backoff := time.Second << min(w.Attempts, 10)
	return outcome{next: w.State, after: min(backoff, r.Config.MaxRetryBackoff), err: err}
}
