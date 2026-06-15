package ingest

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"auspex/internal/testdb"
)

var secret = []byte("test-secret")

func TestValidSignature(t *testing.T) {
	body := []byte(`{"hello":"world"}`)
	good := "sha256=" + hex.EncodeToString(Sign(secret, body))
	cases := map[string]struct {
		secret []byte
		body   []byte
		header string
		want   bool
	}{
		"valid":            {secret, body, good, true},
		"body changed":     {secret, []byte(`{"hello":"mars"}`), good, false},
		"wrong secret":     {[]byte("other"), body, good, false},
		"missing header":   {secret, body, "", false},
		"sha1 header":      {secret, body, "sha1=abc", false},
		"not hex":          {secret, body, "sha256=zz", false},
		"empty secret":     {nil, body, "sha256=" + hex.EncodeToString(Sign(nil, body)), false},
		"truncated digest": {secret, body, good[:len(good)-2], false},
	}
	for name, c := range cases {
		if got := ValidSignature(c.secret, c.body, c.header); got != c.want {
			t.Errorf("%s: got %v, want %v", name, got, c.want)
		}
	}
}

func TestParsePayload(t *testing.T) {
	cases := map[string]struct {
		raw     string
		service string
		wantErr bool
	}{
		"object":          {`{"service":"cart","pr":7}`, "cart", false},
		"string":          {`"{\"service\":\"cart\"}"`, "cart", false},
		"missing service": {`{"pr":7}`, "", true},
		"empty":           {``, "", true},
		"null":            {`null`, "", true},
		"garbage":         {`{nope`, "", true},
	}
	for name, c := range cases {
		p, err := parsePayload(json.RawMessage(c.raw))
		if (err != nil) != c.wantErr || p.Service != c.service {
			t.Errorf("%s: got %+v, err %v", name, p, err)
		}
	}
}

// --- integration tests (need TEST_DATABASE_URL) ---

func newHandler(db *pgxpool.Pool) *GitHub {
	return &GitHub{DB: db, Secret: secret, DefaultNamespace: "otel-demo",
		Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
}

type hook struct {
	delivery   string
	state      string
	deployment int64
	payload    any
	badSig     bool
	event      string
}

func send(t *testing.T, h http.Handler, k hook) (int, string) {
	t.Helper()
	if k.state == "" {
		k.state = "success"
	}
	if k.event == "" {
		k.event = "deployment_status"
	}
	if k.payload == nil {
		k.payload = map[string]any{"service": "product-catalog", "pr": 42}
	}
	body, _ := json.Marshal(map[string]any{
		"deployment_status": map[string]any{"id": 1, "state": k.state},
		"deployment":        map[string]any{"id": k.deployment, "sha": "abc123", "payload": k.payload},
	})
	key := secret
	if k.badSig {
		key = []byte("wrong")
	}
	req := httptest.NewRequest(http.MethodPost, "/webhooks/github", bytes.NewReader(body))
	req.Header.Set("X-GitHub-Event", k.event)
	req.Header.Set("X-GitHub-Delivery", k.delivery)
	req.Header.Set("X-Hub-Signature-256", "sha256="+hex.EncodeToString(Sign(key, body)))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec.Code, rec.Body.String()
}

func count(t *testing.T, db *pgxpool.Pool, sql string) int {
	t.Helper()
	var n int
	if err := db.QueryRow(context.Background(), sql).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestDeployWebhookCreatesWatch(t *testing.T) {
	db := testdb.Open(t)
	code, body := send(t, newHandler(db), hook{delivery: "d1", deployment: 100})
	if code != http.StatusAccepted {
		t.Fatalf("status %d: %s", code, body)
	}
	var service, ns, rollout, state string
	var pr int
	err := db.QueryRow(context.Background(),
		`SELECT service, namespace, rollout, pr, state FROM watches WHERE github_deployment_id = 100`).
		Scan(&service, &ns, &rollout, &pr, &state)
	if err != nil {
		t.Fatal(err)
	}
	if service != "product-catalog" || ns != "otel-demo" || rollout != "product-catalog" || pr != 42 || state != "received" {
		t.Fatalf("watch = %s %s %s %d %s", service, ns, rollout, pr, state)
	}
	if n := count(t, db, `SELECT count(*) FROM audit_log WHERE event = 'watch_created' AND actor = 'github'`); n != 1 {
		t.Fatalf("audit rows = %d", n)
	}
}

// Design doc failure table: "GitHub resends a webhook" → replay the same webhook 5 times.
func TestReplayedDeliveryCreatesOneWatch(t *testing.T) {
	db := testdb.Open(t)
	h := newHandler(db)
	for i := 0; i < 5; i++ {
		code, body := send(t, h, hook{delivery: "same", deployment: 200})
		want := http.StatusOK
		if i == 0 {
			want = http.StatusAccepted
		}
		if code != want {
			t.Fatalf("send %d: status %d (%s), want %d", i+1, code, body, want)
		}
	}
	if n := count(t, db, `SELECT count(*) FROM watches`); n != 1 {
		t.Fatalf("watches = %d, want 1", n)
	}
}

func TestSameDeploymentNewDeliveryCreatesOneWatch(t *testing.T) {
	db := testdb.Open(t)
	h := newHandler(db)
	send(t, h, hook{delivery: "x1", deployment: 300})
	code, _ := send(t, h, hook{delivery: "x2", deployment: 300})
	if code != http.StatusOK {
		t.Fatalf("second delivery status %d", code)
	}
	if n := count(t, db, `SELECT count(*) FROM watches`); n != 1 {
		t.Fatalf("watches = %d, want 1", n)
	}
}

func TestBadSignatureIsRejectedAndNotRecorded(t *testing.T) {
	db := testdb.Open(t)
	code, _ := send(t, newHandler(db), hook{delivery: "evil", deployment: 400, badSig: true})
	if code != http.StatusUnauthorized {
		t.Fatalf("status %d, want 401", code)
	}
	if n := count(t, db, `SELECT count(*) FROM webhook_deliveries`); n != 0 {
		t.Fatalf("deliveries = %d, want 0", n)
	}
}

func TestOtherStatesAndEventsAreIgnored(t *testing.T) {
	db := testdb.Open(t)
	h := newHandler(db)
	if code, _ := send(t, h, hook{delivery: "p1", deployment: 500, state: "in_progress"}); code != http.StatusOK {
		t.Fatalf("in_progress: %d", code)
	}
	if code, _ := send(t, h, hook{delivery: "p2", deployment: 500, event: "push"}); code != http.StatusOK {
		t.Fatalf("push: %d", code)
	}
	if n := count(t, db, `SELECT count(*) FROM watches`); n != 0 {
		t.Fatalf("watches = %d, want 0", n)
	}
}

func TestUnusablePayloadIsRejectedAndCanBeRedelivered(t *testing.T) {
	db := testdb.Open(t)
	h := newHandler(db)
	code, _ := send(t, h, hook{delivery: "fixme", deployment: 600, payload: map[string]any{"pr": 1}})
	if code != http.StatusBadRequest {
		t.Fatalf("status %d, want 400", code)
	}
	// Not recorded, so the same delivery ID can be redelivered once fixed.
	if code, body := send(t, h, hook{delivery: "fixme", deployment: 600}); code != http.StatusAccepted {
		t.Fatalf("redelivery status %d: %s", code, body)
	}
}
