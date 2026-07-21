package watch

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"auspex/internal/executor"
	"auspex/internal/testdb"
)

// fakeSlack keeps posted messages and, like the real client, returns the
// earlier message when a key was already posted.
type fakeSlack struct {
	mu    sync.Mutex
	posts []executor.SlackMessage
	keys  map[string]string // key -> ts
	err   error
}

func (f *fakeSlack) Post(_ context.Context, m executor.SlackMessage, fe executor.Fence) (executor.SlackRef, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return executor.SlackRef{}, false, f.err
	}
	if f.keys == nil {
		f.keys = map[string]string{}
	}
	if ts, ok := f.keys[fe.Key]; ok {
		return executor.SlackRef{Channel: "C1", TS: ts}, false, nil
	}
	ts := fmt.Sprintf("1700000000.%06d", len(f.posts)+1)
	f.keys[fe.Key] = ts
	f.posts = append(f.posts, m)
	return executor.SlackRef{Channel: "C1", TS: ts}, true, nil
}

func (f *fakeSlack) all() []executor.SlackMessage {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]executor.SlackMessage(nil), f.posts...)
}

type fakeFlags struct {
	mu  sync.Mutex
	off map[string]int
}

func (f *fakeFlags) TurnOff(_ context.Context, flag string, _ executor.Fence) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.off == nil {
		f.off = map[string]int{}
	}
	f.off[flag]++
	return f.off[flag] == 1, nil
}

type fakeTickets struct {
	mu     sync.Mutex
	issues map[string]string // key -> title
}

func (f *fakeTickets) CreateIssue(_ context.Context, title, _ string, fe executor.Fence) (string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.issues == nil {
		f.issues = map[string]string{}
	}
	if _, ok := f.issues[fe.Key]; ok {
		return "ENG-1", false, nil
	}
	f.issues[fe.Key] = title
	return "ENG-1", true, nil
}

func (f *fakeTickets) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.issues)
}

type targets struct {
	slack   *fakeSlack
	flags   *fakeFlags
	tickets *fakeTickets
}

// awaitingWatch takes a watch through pause and investigation to
// AwaitingApproval, with Slack, flagd and Linear fakes wired in.
func awaitingWatch(t *testing.T, db *pgxpool.Pool, flag string) (*Runner, *fakeRollouts, targets, int64) {
	t.Helper()
	r, argo, id := pausedWatch(t, db, &fakeAgent{verdict: badDeployVerdict})
	tg := targets{&fakeSlack{}, &fakeFlags{}, &fakeTickets{}}
	r.Exec.Slack, r.Exec.Flags, r.Exec.Tickets = tg.slack, tg.flags, tg.tickets
	if flag != "" {
		if _, err := db.Exec(context.Background(), `UPDATE watches SET flag = $2 WHERE id = $1`, id, flag); err != nil {
			t.Fatal(err)
		}
	}
	stepNow(t, r, id) // -> investigating
	if w := stepNow(t, r, id); w.State != AwaitingApproval {
		t.Fatalf("setup: state %s", w.State)
	}
	return r, argo, tg, id
}

func decide(t *testing.T, db *pgxpool.Pool, id int64, choice, user, key string) DecideResult {
	t.Helper()
	res, err := Decide(context.Background(), db, Decision{WatchID: id, Choice: choice, User: user, Key: key})
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func TestVerdictIsPostedToSlackWithButtons(t *testing.T) {
	db := testdb.Open(t)
	_, _, tg, id := awaitingWatch(t, db, "productCatalogFailure")

	posts := tg.slack.all()
	if len(posts) != 1 {
		t.Fatalf("slack posts = %d, want 1", len(posts))
	}
	b := string(posts[0].Blocks)
	for _, want := range []string{"auspex_rollback", "auspex_flag_off", "auspex_resume", "productCatalogFailure",
		"bad deploy", "src/catalog.go:88", "errors 12% vs 0.1%"} {
		if !strings.Contains(b, want) {
			t.Errorf("verdict message lacks %q", want)
		}
	}
	var ch, ts *string
	db.QueryRow(context.Background(), `SELECT slack_channel, slack_ts FROM watches WHERE id = $1`, id).Scan(&ch, &ts)
	if ch == nil || ts == nil || *ts != "1700000000.000001" {
		t.Fatalf("verdict message not saved on the watch: %v %v", ch, ts)
	}
}

func TestNoFlagNoFlagButton(t *testing.T) {
	db := testdb.Open(t)
	_, _, tg, id := awaitingWatch(t, db, "")
	if strings.Contains(string(tg.slack.all()[0].Blocks), "auspex_flag_off") {
		t.Fatal("flag button shown for a deploy without a flag")
	}
	if res := decide(t, db, id, "flag_off", "U1", "1.1"); res.Accepted || !strings.Contains(res.Message, "no feature flag") {
		t.Fatalf("flag_off without a flag: %+v", res)
	}
}

// "Engineer double-clicks Roll back": one decision, one rollback, one reply,
// one bug.
func TestRollbackApprovedOnce(t *testing.T) {
	db := testdb.Open(t)
	r, argo, tg, id := awaitingWatch(t, db, "")

	if res := decide(t, db, id, "rollback", "U1", "1.1"); !res.Accepted {
		t.Fatalf("first click refused: %s", res.Message)
	}
	if res := decide(t, db, id, "rollback", "U1", "1.2"); res.Accepted || !strings.Contains(res.Message, "Already decided") {
		t.Fatalf("double click: %+v", res)
	}
	if res := decide(t, db, id, "rollback", "U1", "1.1"); res.Accepted || !strings.Contains(res.Message, "already received") {
		t.Fatalf("redelivered click: %+v", res)
	}

	w := stepNow(t, r, id) // queues and sends abort, reply, bug
	if w.State != AwaitingApproval {
		t.Fatalf("state %s", w.State)
	}
	w = stepNow(t, r, id)
	if w.State != RolledBack {
		t.Fatalf("state %s, want rolled_back", w.State)
	}
	if _, aborts, _ := argo.counts(); aborts != 1 {
		t.Fatalf("aborts = %d", aborts)
	}
	posts := tg.slack.all()
	if len(posts) != 2 || posts[1].ThreadTS != "1700000000.000001" || !strings.Contains(posts[1].Text, "Rolled back") {
		t.Fatalf("thread reply wrong: %+v", posts)
	}
	if tg.tickets.count() != 1 {
		t.Fatalf("linear issues = %d", tg.tickets.count())
	}
	if w.Decision != nil {
		t.Fatal("decision not cleared after leaving awaiting_approval")
	}
	// The abort's idempotency key is the click.
	var key string
	db.QueryRow(context.Background(), `SELECT idempotency_key FROM outbox WHERE watch_id = $1 AND action = 'abort_rollout'`, id).Scan(&key)
	if key != fmt.Sprintf("slack/%d/1.1", id) {
		t.Fatalf("abort key = %q", key)
	}
	// The double click is audited as refused; the redelivery is dropped as a duplicate.
	if n := auditCount(t, db, id, "approval_clicked", `"accepted": false`); n != 1 {
		t.Fatalf("refused clicks audited = %d, want 1", n)
	}
}

func TestFlagOffApproved(t *testing.T) {
	db := testdb.Open(t)
	r, argo, tg, id := awaitingWatch(t, db, "productCatalogFailure")
	decide(t, db, id, "flag_off", "U1", "2.1")
	stepNow(t, r, id)
	if w := stepNow(t, r, id); w.State != FlagOff {
		t.Fatalf("state %s, want flag_off", w.State)
	}
	if tg.flags.off["productCatalogFailure"] != 1 {
		t.Fatalf("flag turned off %d times", tg.flags.off["productCatalogFailure"])
	}
	if _, aborts, resumes := argo.counts(); aborts+resumes != 0 {
		t.Fatal("flag-off touched the rollout")
	}
	if tg.tickets.count() != 1 {
		t.Fatal("no Linear bug for a flag-off")
	}
}

// Resume: the rollout goes on, the watch watches again, and the checks that
// led to the first pause don't count towards the next one.
func TestResumeWatchesAgainWithAFreshStreak(t *testing.T) {
	db := testdb.Open(t)
	m := &fakeMetrics{canary: bad, stable: stable}
	r, argo, id := startWatching(t, db, m)
	r.Agent = &fakeAgent{verdict: badDeployVerdict}
	tg := targets{&fakeSlack{}, &fakeFlags{}, &fakeTickets{}}
	r.Exec.Slack = tg.slack
	for range 3 {
		stepNow(t, r, id)
	}
	stepNow(t, r, id) // -> investigating
	if w := stepNow(t, r, id); w.State != AwaitingApproval {
		t.Fatalf("setup: %s", w.State)
	}

	decide(t, db, id, "resume", "U1", "3.1")
	stepNow(t, r, id)
	w := stepNow(t, r, id)
	if w.State != Watching || w.Decision != nil {
		t.Fatalf("after resume: %s decision %v", w.State, w.Decision)
	}
	if _, _, resumes := argo.counts(); resumes != 1 {
		t.Fatalf("resumes = %d", resumes)
	}
	if tg.tickets.count() != 0 {
		t.Fatal("a resume filed a bug")
	}

	// Still bad: two checks don't pause (the old streak is forgotten), the third does.
	if w := stepNow(t, r, id); w.State != Watching {
		t.Fatalf("paused after 1 check post-resume")
	}
	if w := stepNow(t, r, id); w.State != Watching {
		t.Fatalf("paused after 2 checks post-resume")
	}
	if w := stepNow(t, r, id); w.State != Paused {
		t.Fatalf("not paused after 3 bad checks post-resume: %s", w.State)
	}
	if pauses, _, _ := argo.counts(); pauses != 2 {
		t.Fatalf("pauses = %d, want 2", pauses)
	}
	// A new decision is possible on the second pause.
	stepNow(t, r, id)
	stepNow(t, r, id)
	if res := decide(t, db, id, "rollback", "U1", "3.2"); !res.Accepted {
		t.Fatalf("second decision refused: %s", res.Message)
	}
}

// The owner crashes after Argo aborted the rollout, before marking it sent.
// The next owner resends with the same key: Argo does nothing new, and the
// reply and bug still go out once.
func TestChaosCrashAfterRollbackSent(t *testing.T) {
	db := testdb.Open(t)
	for run := range chaosRuns {
		db.Exec(context.Background(), `UPDATE watches SET next_run_at = now() + interval '1 day'`)
		a, argo, tg, id := awaitingWatch(t, db, "")
		b := newRunnerWithMetrics(db, argo, a.Metrics)
		b.setReplica("replica-b")
		b.Exec.Slack, b.Exec.Tickets = tg.slack, tg.tickets
		decide(t, db, id, "rollback", "U1", fmt.Sprintf("4.%d", run))

		a.Exec.AfterSend = func(f executor.Fence) bool { return strings.HasPrefix(f.Key, "slack/") }
		stepNow(t, a, id)
		if _, aborts, _ := argo.counts(); aborts != 1 {
			t.Fatalf("run %d: setup: aborts %d", run, aborts)
		}
		expireLease(t, db, id)
		// One step: it resends the abort (a no-op at Argo), sends the reply
		// and the bug, then finishes the watch.
		w := stepNow(t, b, id)
		if w.State != RolledBack {
			t.Fatalf("run %d: state %s", run, w.State)
		}
		if _, aborts, _ := argo.counts(); aborts != 1 {
			t.Fatalf("run %d: aborts = %d, want 1", run, aborts)
		}
		if len(tg.slack.all()) != 2 || tg.tickets.count() != 1 {
			t.Fatalf("run %d: slack %d, linear %d", run, len(tg.slack.all()), tg.tickets.count())
		}
		var states int
		db.QueryRow(context.Background(), `SELECT count(*) FROM audit_log WHERE watch_id = $1
			AND event = 'state_changed' AND details->>'to' = 'rolled_back'`, id).Scan(&states)
		if states != 1 {
			t.Fatalf("run %d: rolled_back recorded %d times", run, states)
		}
	}
}

// Slack down when the verdict is ready: the watch still reaches
// AwaitingApproval (the verdict is saved), and the message goes out once
// Slack is back.
func TestSlackDownVerdictPostedLater(t *testing.T) {
	db := testdb.Open(t)
	r, _, id := pausedWatch(t, db, &fakeAgent{verdict: badDeployVerdict})
	sl := &fakeSlack{err: errors.New("slack: 503")}
	r.Exec.Slack = sl
	stepNow(t, r, id)
	if w := stepNow(t, r, id); w.State != AwaitingApproval {
		t.Fatalf("state %s", w.State)
	}
	if outboxStatusOf(t, db, id, executor.SlackPost) != "pending" {
		t.Fatal("verdict message should be pending while Slack is down")
	}
	sl.mu.Lock()
	sl.err = nil
	sl.mu.Unlock()
	stepNow(t, r, id)
	if len(sl.all()) != 1 || outboxStatusOf(t, db, id, executor.SlackPost) != "sent" {
		t.Fatalf("verdict not posted after Slack came back: %d posts", len(sl.all()))
	}
}

func outboxStatusOf(t *testing.T, db *pgxpool.Pool, id int64, kind string) string {
	t.Helper()
	var s string
	if err := db.QueryRow(context.Background(),
		`SELECT status FROM outbox WHERE watch_id = $1 AND action = $2 ORDER BY id DESC LIMIT 1`, id, kind).Scan(&s); err != nil {
		t.Fatal(err)
	}
	return s
}
