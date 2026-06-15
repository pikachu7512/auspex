// Package watch runs the per-deploy workflow: one watch per deploy, moving
// through the states below. Each state is saved in the watches row before the
// next step starts, so whoever picks the watch up next resumes where it stopped.
package watch

// State is where a watch is in its workflow.
type State string

// The design doc's 9 states, plus Superseded.
const (
	Received         State = "received"
	GatheringContext State = "gathering_context"
	Watching         State = "watching"
	Healthy          State = "healthy" // canary promoted to 100%
	Paused           State = "paused"  // statistics said the canary is worse; rollout paused
	Investigating    State = "investigating"
	AwaitingApproval State = "awaiting_approval"
	RolledBack       State = "rolled_back"
	FlagOff          State = "flag_off"
	// Superseded: a newer deploy of the same service replaced this canary
	// before it finished. Not in the design doc; without it such a watch
	// would never end.
	Superseded State = "superseded"
)

// transitions lists every allowed move. Anything else is a bug.
var transitions = map[State][]State{
	Received:         {GatheringContext},
	GatheringContext: {Watching, Healthy, Superseded},
	// RolledBack from Watching: someone aborted the rollout outside Auspex.
	Watching:         {Healthy, Paused, RolledBack, Superseded},
	// AwaitingApproval straight from Paused: the AI is down or too slow, so
	// the statistical verdict is posted without an explanation.
	Paused:           {Investigating, AwaitingApproval},
	Investigating:    {AwaitingApproval},
	AwaitingApproval: {RolledBack, FlagOff, Watching},
}

// CanTransition reports whether a watch may move from one state to another.
func CanTransition(from, to State) bool {
	for _, s := range transitions[from] {
		if s == to {
			return true
		}
	}
	return false
}

// Terminal reports whether no further work will happen for a watch in s.
func (s State) Terminal() bool {
	switch s {
	case Healthy, RolledBack, FlagOff, Superseded:
		return true
	}
	return false
}

// Valid reports whether s is one of the known states.
func (s State) Valid() bool {
	if s.Terminal() {
		return true
	}
	_, ok := transitions[s]
	return ok
}
