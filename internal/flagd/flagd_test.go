package flagd

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"auspex/internal/executor"
)

// fakeUI mimics the flagd UI's read/write API.
type fakeUI struct {
	mu     sync.Mutex
	doc    string
	writes int
}

func (f *fakeUI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/feature/api/read":
		io.WriteString(w, f.doc)
	case r.Method == http.MethodPost && r.URL.Path == "/feature/api/write":
		var in struct {
			Data json.RawMessage `json:"data"`
		}
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil || len(in.Data) == 0 {
			http.Error(w, `{"errors":{"detail":"Bad Request"}}`, http.StatusBadRequest)
			return
		}
		f.doc = string(in.Data)
		f.writes++
		io.WriteString(w, "{}")
	default:
		http.NotFound(w, r)
	}
}

const flags = `{"$schema":"https://flagd.dev/schema/v0/flags.json","flags":{
 "productCatalogFailure":{"defaultVariant":"on","state":"ENABLED","variants":{"off":false,"on":true}},
 "slowness":{"defaultVariant":"enabled","state":"ENABLED","variants":{"disabled":false,"enabled":true}},
 "aiSlowResponse":{"defaultVariant":"5sec","state":"ENABLED","variants":{"10sec":10000,"5sec":5000}}}}`

func TestTurnOff(t *testing.T) {
	ui := &fakeUI{doc: flags}
	srv := httptest.NewServer(ui)
	defer srv.Close()
	c := New(srv.URL + "/feature")
	ctx := context.Background()
	f := executor.Fence{WatchID: 1, Token: 1, Key: "k"}

	applied, err := c.TurnOff(ctx, "productCatalogFailure", f)
	if err != nil || !applied {
		t.Fatalf("TurnOff = %v, %v; want applied", applied, err)
	}
	if v, _ := c.Flag(ctx, "productCatalogFailure"); v != "off" {
		t.Fatalf("defaultVariant = %q, want off", v)
	}
	// Other flags and the schema survive the whole-file write.
	if v, _ := c.Flag(ctx, "aiSlowResponse"); v != "5sec" {
		t.Fatalf("other flag changed: %q", v)
	}
	if !json.Valid([]byte(ui.doc)) || !contains(ui.doc, `"$schema"`) {
		t.Fatalf("file damaged: %s", ui.doc)
	}

	// Again: already off, nothing written.
	applied, err = c.TurnOff(ctx, "productCatalogFailure", f)
	if err != nil || applied || ui.writes != 1 {
		t.Fatalf("second TurnOff = %v, %v (writes %d); want no-op", applied, err, ui.writes)
	}

	// A flag whose false variant isn't called "off".
	if applied, err := c.TurnOff(ctx, "slowness", f); err != nil || !applied {
		t.Fatalf("slowness: %v, %v", applied, err)
	}
	if v, _ := c.Flag(ctx, "slowness"); v != "disabled" {
		t.Fatalf("slowness = %q, want disabled", v)
	}

	// No off variant, unknown flag: errors, nothing written.
	if _, err := c.TurnOff(ctx, "aiSlowResponse", f); err == nil {
		t.Fatal("aiSlowResponse: want error (no off variant)")
	}
	if _, err := c.TurnOff(ctx, "nope", f); !errors.Is(err, ErrUnknownFlag) {
		t.Fatalf("unknown flag: %v", err)
	}
	if ui.writes != 2 {
		t.Fatalf("writes = %d, want 2", ui.writes)
	}
}

func contains(s, sub string) bool { return strings.Contains(s, sub) }
