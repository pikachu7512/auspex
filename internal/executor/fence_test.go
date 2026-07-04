package executor

import (
	"errors"
	"testing"
)

func TestCheckFence(t *testing.T) {
	f := func(w, tok int64, key string) Fence { return Fence{WatchID: w, Token: tok, Key: key} }

	// First action on a rollout.
	a, apply, err := CheckFence("", f(5, 8, "watch-5/pause_rollout/1"))
	if err != nil || !apply {
		t.Fatalf("first action: apply %v err %v", apply, err)
	}
	// The same key again, even from a newer owner: already done.
	if _, apply, err := CheckFence(a, f(5, 9, "watch-5/pause_rollout/1")); err != nil || apply {
		t.Fatalf("repeated key: apply %v err %v, want no-op", apply, err)
	}
	// A newer owner with a new key: applied, fence moves to token 9.
	b, apply, err := CheckFence(a, f(5, 9, "watch-5/pause_rollout/2"))
	if err != nil || !apply {
		t.Fatalf("newer token: apply %v err %v", apply, err)
	}
	// The zombie with token 8 wakes up: refused, whatever its key.
	for _, key := range []string{"watch-5/pause_rollout/1", "watch-5/pause_rollout/3"} {
		if _, _, err := CheckFence(b, f(5, 8, key)); !errors.Is(err, ErrStale) {
			t.Fatalf("zombie with key %s: err %v, want ErrStale", key, err)
		}
	}
	// An older watch for the same rollout is refused once a newer one acted.
	if _, _, err := CheckFence(b, f(4, 50, "watch-4/pause_rollout/1")); !errors.Is(err, ErrStale) {
		t.Fatalf("older watch: err %v, want ErrStale", err)
	}
	// A newer watch starts a fresh key list.
	c, apply, err := CheckFence(b, f(6, 1, "watch-6/pause_rollout/1"))
	if err != nil || !apply || c != `{"watch":6,"token":1,"keys":["watch-6/pause_rollout/1"]}` {
		t.Fatalf("newer watch: %s apply %v err %v", c, apply, err)
	}
	if _, _, err := CheckFence("{not json", f(1, 1, "k")); err == nil {
		t.Fatal("bad annotation accepted")
	}
}
