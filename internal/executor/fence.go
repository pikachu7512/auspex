package executor

import (
	"encoding/json"
	"fmt"
	"slices"
)

// The fence protocol every target follows. A target (a Rollout's annotation,
// later a Slack message's metadata) stores the state CheckFence returns and
// passes it back the next time.

const keepKeys = 20

type fenceState struct {
	Watch int64    `json:"watch"`
	Token int64    `json:"token"`
	Keys  []string `json:"keys"`
}

// CheckFence decides what to do with an action carrying f, given the
// fence state the target stored last time (empty if none):
//   - a newer watch, or the same watch with a newer token, has acted: ErrStale;
//   - f.Key was already applied: apply = false, nothing to do;
//   - otherwise apply = true, and next is the state to store with the action.
func CheckFence(current string, f Fence) (next string, apply bool, err error) {
	var st fenceState
	if current != "" {
		if err := json.Unmarshal([]byte(current), &st); err != nil {
			return "", false, fmt.Errorf("bad fence state: %w", err)
		}
	}
	if st.Watch > f.WatchID || (st.Watch == f.WatchID && st.Token > f.Token) {
		return "", false, fmt.Errorf("%w (target fenced at watch %d token %d, action has watch %d token %d)",
			ErrStale, st.Watch, st.Token, f.WatchID, f.Token)
	}
	if st.Watch == f.WatchID && slices.Contains(st.Keys, f.Key) {
		return "", false, nil
	}
	if st.Watch != f.WatchID {
		st.Keys = nil
	}
	st.Watch, st.Token = f.WatchID, f.Token
	st.Keys = append(st.Keys, f.Key)
	if len(st.Keys) > keepKeys {
		st.Keys = st.Keys[len(st.Keys)-keepKeys:]
	}
	b, _ := json.Marshal(st)
	return string(b), true, nil
}
