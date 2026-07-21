package slackbot

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/slack-go/slack"

	"auspex/internal/agent"
	"auspex/internal/executor"
	"auspex/internal/notify"
	"auspex/internal/testdb"
)

func TestVerify(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	body := []byte("payload=%7B%7D")
	h := http.Header{}
	h.Set("X-Slack-Request-Timestamp", "1700000000")
	h.Set("X-Slack-Signature", "v0="+fmt.Sprintf("%x", Sign("s3cret", "1700000000", body)))
	if err := Verify("s3cret", h, body, now); err != nil {
		t.Fatalf("valid request rejected: %v", err)
	}
	if Verify("other", h, body, now) == nil {
		t.Fatal("wrong secret accepted")
	}
	if Verify("s3cret", h, []byte("payload=tampered"), now) == nil {
		t.Fatal("tampered body accepted")
	}
	if Verify("s3cret", h, body, now.Add(6*time.Minute)) == nil {
		t.Fatal("replayed (old) request accepted")
	}
	if Verify("", h, body, now) == nil {
		t.Fatal("empty secret accepted")
	}
}

// fakeSlackAPI serves chat.postMessage and conversations.history like Slack,
// keeping posted messages with their metadata.
type fakeSlackAPI struct {
	mu    sync.Mutex
	msgs  []map[string]any
	posts int
}

func (f *fakeSlackAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	r.ParseForm()
	w.Header().Set("Content-Type", "application/json")
	switch {
	case strings.HasSuffix(r.URL.Path, "chat.postMessage"):
		f.posts++
		ts := fmt.Sprintf("1700000000.%06d", f.posts)
		var meta map[string]any
		json.Unmarshal([]byte(r.Form.Get("metadata")), &meta)
		f.msgs = append([]map[string]any{{"type": "message", "ts": ts, "text": r.Form.Get("text"), "metadata": meta}}, f.msgs...)
		json.NewEncoder(w).Encode(map[string]any{"ok": true, "channel": r.Form.Get("channel"), "ts": ts})
	case strings.HasSuffix(r.URL.Path, "conversations.history"), strings.HasSuffix(r.URL.Path, "conversations.replies"):
		msgs := f.msgs
		if r.Form.Get("include_all_metadata") != "1" {
			msgs = nil
		}
		json.NewEncoder(w).Encode(map[string]any{"ok": true, "messages": msgs})
	default:
		json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": "unknown_method"})
	}
}

func TestPostIsNotRepeated(t *testing.T) {
	api := &fakeSlackAPI{}
	srv := httptest.NewServer(api)
	defer srv.Close()
	c := NewClient("xoxb-test", "C1", slack.OptionAPIURL(srv.URL+"/api/"))
	pr := 63
	text, blocks := notify.Verdict(notify.Watch{ID: 8, Service: "product-catalog", PR: &pr, CanaryHash: "c", StableHash: "s"},
		agent.Verdict{Verdict: agent.BadDeploy, Confidence: "medium", Summary: "slow"})
	m := executor.SlackMessage{Text: text, Blocks: blocks}
	f := executor.Fence{WatchID: 8, Token: 2, Key: "watch-8/slack_post/1"}

	ref, applied, err := c.Post(context.Background(), m, f)
	if err != nil || !applied || ref.TS == "" {
		t.Fatalf("first post: %+v %v %v", ref, applied, err)
	}
	// Resend after "posted, crashed before marking sent": found, not posted again.
	ref2, applied, err := c.Post(context.Background(), m, f)
	if err != nil || applied || ref2 != ref || api.posts != 1 {
		t.Fatalf("resend: %+v %v %v (posts %d)", ref2, applied, err, api.posts)
	}
	// A different key is a new message.
	if _, applied, _ := c.Post(context.Background(), m, executor.Fence{Key: "other"}); !applied || api.posts != 2 {
		t.Fatal("different key not posted")
	}
}

// responses records what Auspex sent to a click's response_url.
type responses struct {
	mu   sync.Mutex
	got  []map[string]any
	srv  *httptest.Server
	hits int
}

func newResponses() *responses {
	r := &responses{}
	r.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		var m map[string]any
		json.NewDecoder(req.Body).Decode(&m)
		r.mu.Lock()
		r.got = append(r.got, m)
		r.mu.Unlock()
	}))
	return r
}

func (r *responses) last() map[string]any {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.got[len(r.got)-1]
}

func awaitingWatch(t *testing.T, db *pgxpool.Pool) int64 {
	t.Helper()
	var id int64
	err := db.QueryRow(context.Background(), `
		INSERT INTO watches (service, namespace, rollout, sha, state) VALUES ('product-catalog', 'otel-demo', 'product-catalog', 'abc', 'awaiting_approval')
		RETURNING id`).Scan(&id)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// click builds a block_actions payload as Slack sends it.
func click(t *testing.T, id int64, user, actionID, actionTS, responseURL string) slack.InteractionCallback {
	t.Helper()
	_, blocks := notify.Verdict(notify.Watch{ID: id, Service: "product-catalog"}, agent.Verdict{Verdict: agent.BadDeploy})
	raw := fmt.Sprintf(`{"type":"block_actions","user":{"id":%q,"name":"dev"},"response_url":%q,
		"message":{"type":"message","text":"paused","blocks":%s},
		"actions":[{"action_id":%q,"block_id":"auspex_decision","value":"%d","action_ts":%q,"type":"button"}]}`,
		user, responseURL, blocks, actionID, id, actionTS)
	var cb slack.InteractionCallback
	if err := json.Unmarshal([]byte(raw), &cb); err != nil {
		t.Fatal(err)
	}
	return cb
}

func TestOnlyApproversDecide(t *testing.T) {
	db := testdb.Open(t)
	id := awaitingWatch(t, db)
	resp := newResponses()
	defer resp.srv.Close()
	c := &Clicks{DB: db, Approvers: map[string]bool{"U_ALICE": true}, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	ctx := context.Background()

	c.Handle(ctx, click(t, id, "U_MALLORY", notify.ActionRollback, "1.1", resp.srv.URL))
	if got := resp.last(); got["response_type"] != "ephemeral" || !strings.Contains(got["text"].(string), "approvers") {
		t.Fatalf("non-approver answer: %v", got)
	}
	var decision *string
	db.QueryRow(ctx, `SELECT decision FROM watches WHERE id = $1`, id).Scan(&decision)
	if decision != nil {
		t.Fatalf("non-approver's click decided: %s", *decision)
	}

	c.Handle(ctx, click(t, id, "U_ALICE", notify.ActionRollback, "1.2", resp.srv.URL))
	got := resp.last()
	if got["replace_original"] != true {
		t.Fatalf("approver's click should replace the message: %v", got)
	}
	b, _ := json.Marshal(got["blocks"])
	if strings.Contains(string(b), "auspex_rollback") || !strings.Contains(string(b), `chosen by \u003c@U_ALICE\u003e`) {
		t.Fatalf("buttons not replaced: %s", b)
	}
	db.QueryRow(ctx, `SELECT decision FROM watches WHERE id = $1`, id).Scan(&decision)
	if decision == nil || *decision != "rollback" {
		t.Fatalf("decision = %v", decision)
	}

	// Alice clicks Resume on a stale copy of the message: already decided.
	c.Handle(ctx, click(t, id, "U_ALICE", notify.ActionResume, "1.3", resp.srv.URL))
	if got := resp.last(); got["response_type"] != "ephemeral" || !strings.Contains(got["text"].(string), "Already decided") {
		t.Fatalf("second decision: %v", got)
	}
}

func TestHTTPEndpointChecksSignature(t *testing.T) {
	db := testdb.Open(t)
	id := awaitingWatch(t, db)
	c := &Clicks{DB: db, Approvers: map[string]bool{"U_ALICE": true}, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	now := time.Unix(1_700_000_000, 0)
	h := &HTTP{Clicks: c, SigningSecret: "s3cret", Now: func() time.Time { return now }}

	cb := click(t, id, "U_ALICE", notify.ActionRollback, "2.1", "")
	payload, _ := json.Marshal(cb)
	body := "payload=" + url.QueryEscape(string(payload))
	send := func(secret string) int {
		req := httptest.NewRequest(http.MethodPost, "/webhooks/slack", strings.NewReader(body))
		ts := strconv.FormatInt(now.Unix(), 10)
		req.Header.Set("X-Slack-Request-Timestamp", ts)
		req.Header.Set("X-Slack-Signature", fmt.Sprintf("v0=%x", Sign(secret, ts, []byte(body))))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec.Code
	}
	if code := send("forged"); code != http.StatusUnauthorized {
		t.Fatalf("forged request: %d", code)
	}
	if code := send("s3cret"); code != http.StatusOK {
		t.Fatalf("signed request: %d", code)
	}
	var decision *string
	db.QueryRow(context.Background(), `SELECT decision FROM watches WHERE id = $1`, id).Scan(&decision)
	if decision == nil || *decision != "rollback" {
		t.Fatalf("decision = %v", decision)
	}
}
