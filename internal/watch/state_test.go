package watch

import "testing"

var allStates = []State{Received, GatheringContext, Watching, Healthy, Paused,
	Investigating, AwaitingApproval, RolledBack, FlagOff, Superseded}

func TestTransitionsOnlyUseKnownStates(t *testing.T) {
	for from, tos := range transitions {
		if !from.Valid() {
			t.Errorf("unknown source state %q", from)
		}
		for _, to := range tos {
			if !to.Valid() {
				t.Errorf("%s -> unknown state %q", from, to)
			}
		}
	}
}

func TestTerminalStatesHaveNoWayOut(t *testing.T) {
	for _, s := range allStates {
		if s.Terminal() && len(transitions[s]) > 0 {
			t.Errorf("terminal state %s has outgoing transitions %v", s, transitions[s])
		}
	}
}

func TestEveryStateReachableFromReceived(t *testing.T) {
	seen := map[State]bool{Received: true}
	queue := []State{Received}
	for len(queue) > 0 {
		s := queue[0]
		queue = queue[1:]
		for _, next := range transitions[s] {
			if !seen[next] {
				seen[next] = true
				queue = append(queue, next)
			}
		}
	}
	for _, s := range allStates {
		if !seen[s] {
			t.Errorf("state %s cannot be reached from received", s)
		}
	}
}

func TestEveryNonTerminalStateCanFinish(t *testing.T) {
	for _, start := range allStates {
		if start.Terminal() {
			continue
		}
		seen := map[State]bool{start: true}
		queue := []State{start}
		finished := false
		for len(queue) > 0 && !finished {
			s := queue[0]
			queue = queue[1:]
			for _, next := range transitions[s] {
				if next.Terminal() {
					finished = true
				}
				if !seen[next] {
					seen[next] = true
					queue = append(queue, next)
				}
			}
		}
		if !finished {
			t.Errorf("a watch in %s can never finish", start)
		}
	}
}

func TestCanTransition(t *testing.T) {
	cases := []struct {
		from, to State
		want     bool
	}{
		{Received, GatheringContext, true},
		{Watching, Paused, true},
		{AwaitingApproval, RolledBack, true},
		{AwaitingApproval, Watching, true}, // human clicked Resume
		{Watching, Investigating, false},   // must pause first
		{Paused, RolledBack, false},        // rollback needs a human approval first
		{Healthy, Watching, false},
		{Received, Healthy, false},
	}
	for _, c := range cases {
		if got := CanTransition(c.from, c.to); got != c.want {
			t.Errorf("CanTransition(%s, %s) = %v, want %v", c.from, c.to, got, c.want)
		}
	}
}
