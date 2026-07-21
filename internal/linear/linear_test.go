package linear

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"auspex/internal/executor"
)

// fakeLinear keeps issues by ID and answers the three operations we use.
type fakeLinear struct {
	mu      sync.Mutex
	issues  map[string]string // id -> identifier
	creates int
	auth    string
}

func (f *fakeLinear) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.auth = r.Header.Get("Authorization")
	var req struct {
		Query     string         `json:"query"`
		Variables map[string]any `json:"variables"`
	}
	json.NewDecoder(r.Body).Decode(&req)
	enc := json.NewEncoder(w)
	switch {
	case strings.Contains(req.Query, "issueCreate"):
		in := req.Variables["input"].(map[string]any)
		id := in["id"].(string)
		f.creates++
		ident := "ENG-" + string(rune('0'+len(f.issues)+1))
		f.issues[id] = ident
		enc.Encode(map[string]any{"data": map[string]any{"issueCreate": map[string]any{
			"success": true, "issue": map[string]any{"identifier": ident, "url": "https://linear.app/x/issue/" + ident}}}})
	case strings.Contains(req.Query, "issue(id"):
		id := req.Variables["id"].(string)
		if ident, ok := f.issues[id]; ok {
			enc.Encode(map[string]any{"data": map[string]any{"issue": map[string]any{
				"identifier": ident, "url": "https://linear.app/x/issue/" + ident}}})
			return
		}
		enc.Encode(map[string]any{"data": nil, "errors": []any{map[string]any{
			"message": "Entity not found: Issue", "extensions": map[string]any{"type": "invalid input"}}}})
	case strings.Contains(req.Query, "attachmentsForURL"):
		url := req.Variables["url"].(string)
		nodes := []any{}
		if strings.HasSuffix(url, "/pull/63") {
			nodes = append(nodes, map[string]any{"issue": map[string]any{
				"identifier": "ENG-7", "title": "Faster product search", "description": "Cache the catalog",
				"state": map[string]any{"name": "In Review"}}})
		}
		enc.Encode(map[string]any{"data": map[string]any{"attachmentsForURL": map[string]any{"nodes": nodes}}})
	}
}

func TestCreateIssueIsIdempotent(t *testing.T) {
	fake := &fakeLinear{issues: map[string]string{}}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	c := New("lin_api_test", "team-1", "acme/shop")
	c.URL = srv.URL
	ctx := context.Background()
	f := executor.Fence{WatchID: 8, Token: 2, Key: "slack/8/1700000000.1/linear"}

	ref, applied, err := c.CreateIssue(ctx, "Canary rolled back", "details", f)
	if err != nil || !applied || !strings.HasPrefix(ref, "ENG-1 ") {
		t.Fatalf("first create = %q, %v, %v", ref, applied, err)
	}
	ref2, applied, err := c.CreateIssue(ctx, "Canary rolled back", "details", f)
	if err != nil || applied || ref2 != ref || fake.creates != 1 {
		t.Fatalf("resend = %q, %v, %v (creates %d); want the same issue, not a new one", ref2, applied, err, fake.creates)
	}
	if fake.auth != "lin_api_test" {
		t.Fatalf("Authorization = %q", fake.auth)
	}
	// A different key is a different issue.
	if _, applied, _ := c.CreateIssue(ctx, "t", "d", executor.Fence{Key: "other"}); !applied {
		t.Fatal("different key should create a new issue")
	}
}

func TestIssueIDIsAStableUUID(t *testing.T) {
	a, b := IssueID("k"), IssueID("k")
	if a != b || len(a) != 36 || a[14] != '5' || IssueID("j") == a {
		t.Fatalf("IssueID: %s %s", a, b)
	}
}

func TestTicket(t *testing.T) {
	srv := httptest.NewServer(&fakeLinear{issues: map[string]string{}})
	defer srv.Close()
	c := New("k", "team", "acme/shop")
	c.URL = srv.URL
	got, err := c.Ticket(context.Background(), 63)
	if err != nil || !strings.Contains(got, "ENG-7: Faster product search [In Review]") {
		t.Fatalf("Ticket(63) = %q, %v", got, err)
	}
	got, err = c.Ticket(context.Background(), 64)
	if err != nil || !strings.HasPrefix(got, "no Linear ticket") {
		t.Fatalf("Ticket(64) = %q, %v", got, err)
	}
}
