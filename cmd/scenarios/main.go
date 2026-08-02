// Command scenarios runs the week-9 deploy scenarios against the live
// cluster and Auspex replicas, one at a time, and writes the results table.
//
//	go run ./cmd/scenarios run            # every scenario not yet in results.jsonl
//	go run ./cmd/scenarios run 105 112    # just these (re-runs them)
//	go run ./cmd/scenarios report         # docs/results.md from results.jsonl
//
// Each run: ship the scenario's image as a canary (kubectl set image), send
// the signed deploy webhook, wait for Auspex to finish (paused and awaiting
// approval, or healthy), read what it did from Postgres, then put the
// rollout back on stable (a signed "Roll back" click, then the stable image).
// Needs: make db-up replicas-up, images from scenarios/build.sh, .env.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"auspex/internal/flagd"
	"auspex/internal/ingest"
	"auspex/internal/notify"
	"auspex/internal/slackbot"
)

const (
	kubeContext = "kind-auspex"
	namespace   = "otel-demo"
	rollout     = "product-catalog"
	container   = "product-catalog"
	imageRepo   = "auspex-scenario/product-catalog:pr-"
	spikeFlag   = "loadGeneratorFloodHomepage"
	resultsFile = "scenarios/results/results.jsonl"
	reportFile  = "docs/results.md"
)

// Scenario is one entry of scenarios/scenarios.json (scenarios/make_prs.py).
type Scenario struct {
	PR    int    `json:"pr"`
	Group string `json:"group"`
	Kind  string `json:"kind"` // bad | healthy
	Cause string `json:"cause"`
	Title string `json:"title"`
	Note  string `json:"note"`
	After *int   `json:"after"` // ship this PR first (overlapping deploys)
	Spike bool   `json:"spike"` // traffic spike during the canary
}

// Check is one canary check Auspex made.
type Check struct {
	At             time.Time `json:"at"`
	Verdict        string    `json:"verdict"`
	CanaryRequests int64     `json:"canary_requests"`
	CanaryErrors   int64     `json:"canary_errors"`
	CanaryP95      *float64  `json:"canary_p95_ms"`
	StableP95      *float64  `json:"stable_p95_ms"`
}

// Result is what one scenario run produced.
type Result struct {
	Scenario
	Watch       int64     `json:"watch"`
	Started     time.Time `json:"started"`
	FinalState  string    `json:"final_state"` // awaiting_approval, healthy, ... or timeout
	Paused      bool      `json:"paused"`
	PauseReason string    `json:"pause_reason,omitempty"`
	PauseSecs   float64   `json:"pause_secs,omitempty"` // canary start -> pause
	PauseWeight int       `json:"pause_weight,omitempty"`
	Verdict     string    `json:"verdict,omitempty"`
	Confidence  string    `json:"confidence,omitempty"`
	CausePR     *int      `json:"cause_pr,omitempty"`
	CauseFile   string    `json:"cause_file,omitempty"`
	Model       string    `json:"model,omitempty"`
	CostUSD     float64   `json:"cost_usd,omitempty"`
	ToolCalls   int       `json:"tool_calls,omitempty"`
	Summary     string    `json:"summary,omitempty"`
	Checks      []Check   `json:"checks"`
	// The plain threshold rule ("pause if canary errors exceed 1%"),
	// applied to the same checks.
	ThresholdPaused    bool     `json:"threshold_paused"`
	ThresholdPauseSecs float64  `json:"threshold_pause_secs,omitempty"`
	Notes              []string `json:"notes,omitempty"`
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: scenarios run [PR...] | report")
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "run":
		err = run(os.Args[2:])
	case "report":
		err = report()
	default:
		err = fmt.Errorf("unknown command %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "scenarios:", err)
		os.Exit(1)
	}
}

type runner struct {
	db        *pgxpool.Pool
	ghSecret  []byte
	slackKey  string
	approver  string
	flags     *flagd.Client
	scenarios map[int]Scenario
}

func run(only []string) error {
	ctx := context.Background()
	all, err := loadScenarios()
	if err != nil {
		return err
	}
	r := &runner{
		ghSecret: []byte(os.Getenv("GITHUB_WEBHOOK_SECRET")),
		slackKey: os.Getenv("SLACK_SIGNING_SECRET"),
		approver: strings.Split(os.Getenv("AUSPEX_SLACK_APPROVERS"), ",")[0],
		flags:    flagd.New(envOr("FLAGD_UI_URL", "http://localhost:8080/feature")),
	}
	if len(r.ghSecret) == 0 || r.slackKey == "" || r.approver == "" {
		return fmt.Errorf("need GITHUB_WEBHOOK_SECRET, SLACK_SIGNING_SECRET and AUSPEX_SLACK_APPROVERS (source .env)")
	}
	r.db, err = pgxpool.New(ctx, envOr("SCENARIO_DATABASE_URL", "postgres://auspex:auspex@localhost:5432/auspex?sslmode=disable"))
	if err != nil {
		return err
	}
	defer r.db.Close()
	r.scenarios = map[int]Scenario{}
	for _, s := range all {
		r.scenarios[s.PR] = s
	}

	done := map[int]bool{}
	if prev, err := readResults(); err == nil {
		for _, res := range prev {
			done[res.PR] = true
		}
	}
	var todo []Scenario
	for _, s := range all {
		if s.Group == "companion" {
			continue // shipped as part of the scenario that names it in "after"
		}
		if len(only) > 0 {
			if slices.Contains(only, strconv.Itoa(s.PR)) {
				todo = append(todo, s)
			}
		} else if !done[s.PR] {
			todo = append(todo, s)
		}
	}
	logf("%d scenarios to run", len(todo))
	for i, s := range todo {
		logf("=== [%d/%d] PR %d (%s): %s", i+1, len(todo), s.PR, s.Group, s.Title)
		res, err := r.one(ctx, s)
		if err != nil {
			// A flaky cluster call (flagd, kubectl) should not end a 6-hour run:
			// try the scenario once more, then skip it and go on.
			logf("PR %d failed: %v; retrying in 2m", s.PR, err)
			time.Sleep(2 * time.Minute)
			if res, err = r.one(ctx, s); err != nil {
				logf("PR %d failed again, skipped (re-run with: go run ./cmd/scenarios run %d): %v", s.PR, s.PR, err)
				continue
			}
		}
		if err := appendResult(res); err != nil {
			return err
		}
		logf("PR %d: %s, paused=%v (%.0fs), verdict=%s cause=%v file=%s cost=$%.4f",
			s.PR, res.FinalState, res.Paused, res.PauseSecs, res.Verdict, deref(res.CausePR), res.CauseFile, res.CostUSD)
	}
	return report()
}

// one runs a scenario and puts the rollout back on stable afterwards.
func (r *runner) one(ctx context.Context, s Scenario) (Result, error) {
	res := Result{Scenario: s}
	stableImage, err := r.waitStable(ctx, 15*time.Minute)
	if err != nil {
		return res, fmt.Errorf("rollout not stable before the run: %w", err)
	}
	if s.After != nil {
		comp := r.scenarios[*s.After]
		logf("shipping companion PR %d first: %s", comp.PR, comp.Title)
		if _, err := r.ship(ctx, comp); err != nil {
			return res, err
		}
		time.Sleep(3 * time.Minute)
	}
	if s.Spike {
		if err := r.setFlag(ctx, spikeFlag, "on"); err != nil {
			return res, err
		}
		logf("traffic spike on (%s)", spikeFlag)
		defer r.setFlag(context.Background(), spikeFlag, "off") //nolint:errcheck
		go func() {
			time.Sleep(8 * time.Minute)
			if err := r.setFlag(context.Background(), spikeFlag, "off"); err == nil {
				logf("traffic spike off")
			}
		}()
	}
	res.Started = time.Now()
	res.Watch, err = r.ship(ctx, s)
	if err != nil {
		return res, err
	}

	final, err := r.waitWatch(ctx, res.Watch, 40*time.Minute)
	if err != nil {
		return res, err
	}
	res.FinalState = final
	if err := r.collect(ctx, &res); err != nil {
		return res, err
	}

	// Back to stable.
	if final == "awaiting_approval" {
		if err := r.click(res.Watch); err != nil {
			return res, err
		}
		if _, err := r.waitState(ctx, res.Watch, []string{"rolled_back"}, 2*time.Minute); err != nil {
			res.Notes = append(res.Notes, "rollback click did not finish: "+err.Error())
		}
	}
	if final != "healthy" {
		if err := kubectl("set", "image", "deploy/"+rollout, container+"="+stableImage); err != nil {
			return res, err
		}
		if err := kubectl("patch", "rollout", rollout, "--type", "merge", "-p", `{"spec":{"paused":false}}`); err != nil {
			return res, err
		}
	}
	if _, err := r.waitStable(ctx, 15*time.Minute); err != nil {
		res.Notes = append(res.Notes, "restore: "+err.Error())
	}
	return res, nil
}

// ship sets the scenario's image and sends its deploy webhook.
func (r *runner) ship(ctx context.Context, s Scenario) (int64, error) {
	if err := kubectl("set", "image", "deploy/"+rollout, fmt.Sprintf("%s=%s%d", container, imageRepo, s.PR)); err != nil {
		return 0, err
	}
	time.Sleep(3 * time.Second) // let Argo see the new template
	return r.webhook(s.PR)
}

var createdRE = regexp.MustCompile(`watch (\d+) created`)

func (r *runner) webhook(pr int) (int64, error) {
	dep := time.Now().UnixNano() % 1e9
	body, _ := json.Marshal(map[string]any{
		"action":            "created",
		"deployment_status": map[string]any{"id": dep*10 + 1, "state": "success"},
		"deployment": map[string]any{"id": dep, "sha": fmt.Sprintf("%040x", dep), "environment": "production",
			"payload": ingest.DeployPayload{Service: rollout, PR: &pr}},
	})
	req, _ := http.NewRequest(http.MethodPost, envOr("AUSPEX_URL", "http://localhost:8081")+"/webhooks/github", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-GitHub-Event", "deployment_status")
	req.Header.Set("X-GitHub-Delivery", fmt.Sprintf("scenario-%d-%d", pr, dep))
	req.Header.Set("X-Hub-Signature-256", fmt.Sprintf("sha256=%x", ingest.Sign(r.ghSecret, body)))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	m := createdRE.FindSubmatch(out)
	if m == nil {
		return 0, fmt.Errorf("webhook: %d %s", resp.StatusCode, out)
	}
	id, _ := strconv.ParseInt(string(m[1]), 10, 64)
	logf("PR %d -> watch %d", pr, id)
	return id, nil
}

// click sends a signed Slack "Roll back" click from the approver.
func (r *runner) click(watchID int64) error {
	now := time.Now()
	payload, _ := json.Marshal(map[string]any{
		"type": "block_actions", "user": map[string]any{"id": r.approver, "name": "scenario-runner"},
		"actions": []any{map[string]any{"type": "button", "action_id": notify.ActionRollback,
			"block_id": notify.ActionsBlockID, "value": strconv.FormatInt(watchID, 10),
			"action_ts": fmt.Sprintf("%d.%06d", now.Unix(), now.Nanosecond()/1000)}},
	})
	body := []byte("payload=" + url.QueryEscape(string(payload)))
	ts := strconv.FormatInt(now.Unix(), 10)
	req, _ := http.NewRequest(http.MethodPost, envOr("AUSPEX_URL", "http://localhost:8081")+"/webhooks/slack", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("X-Slack-Request-Timestamp", ts)
	req.Header.Set("X-Slack-Signature", fmt.Sprintf("v0=%x", slackbot.Sign(r.slackKey, ts, body)))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("rollback click: HTTP %d", resp.StatusCode)
	}
	logf("watch %d: rollback clicked", watchID)
	return nil
}

func (r *runner) setFlag(ctx context.Context, flag, variant string) error {
	if variant == "off" {
		_, err := r.flags.TurnOff(ctx, flag, executorFence())
		return err
	}
	return r.flags.Set(ctx, flag, variant)
}

// waitWatch waits until the watch needs a human or is finished.
func (r *runner) waitWatch(ctx context.Context, id int64, limit time.Duration) (string, error) {
	st, err := r.waitState(ctx, id, []string{"awaiting_approval", "healthy", "rolled_back", "flag_off", "superseded"}, limit)
	if err != nil && strings.HasPrefix(err.Error(), "timeout") {
		return "timeout", nil
	}
	return st, err
}

func (r *runner) waitState(ctx context.Context, id int64, want []string, limit time.Duration) (string, error) {
	deadline := time.Now().Add(limit)
	last := ""
	for time.Now().Before(deadline) {
		var st string
		if err := r.db.QueryRow(ctx, `SELECT state FROM watches WHERE id = $1`, id).Scan(&st); err != nil {
			return "", err
		}
		if st != last {
			logf("watch %d: %s", id, st)
			last = st
		}
		if slices.Contains(want, st) {
			return st, nil
		}
		time.Sleep(10 * time.Second)
	}
	return last, fmt.Errorf("timeout after %s in state %s", limit, last)
}

// waitStable waits until the rollout is Healthy on its stable version and
// returns the stable image.
func (r *runner) waitStable(ctx context.Context, limit time.Duration) (string, error) {
	deadline := time.Now().Add(limit)
	var out string
	for time.Now().Before(deadline) {
		b, err := kubectlOut("get", "rollout", rollout, "-o",
			`jsonpath={.status.phase} {.status.currentPodHash} {.status.stableRS} {.spec.paused}`)
		if err == nil {
			out = strings.TrimSpace(b)
			f := strings.Fields(out)
			if len(f) >= 3 && f[0] == "Healthy" && f[1] == f[2] && (len(f) < 4 || f[3] != "true") {
				img, err := kubectlOut("get", "deploy", rollout, "-o",
					fmt.Sprintf(`jsonpath={.spec.template.spec.containers[?(@.name=="%s")].image}`, container))
				return strings.TrimSpace(img), err
			}
		}
		time.Sleep(10 * time.Second)
	}
	return "", fmt.Errorf("timeout waiting for a healthy, stable rollout (last: %s)", out)
}

// collect reads what Auspex did from Postgres.
func (r *runner) collect(ctx context.Context, res *Result) error {
	var watching, paused *time.Time
	var reason *string
	var weight *int
	err := r.db.QueryRow(ctx, `
		SELECT (SELECT at FROM audit_log WHERE watch_id = $1 AND event = 'state_changed' AND details->>'to' = 'watching' ORDER BY id LIMIT 1),
		       (SELECT at FROM audit_log WHERE watch_id = $1 AND event = 'state_changed' AND details->>'to' = 'paused' ORDER BY id LIMIT 1),
		       (SELECT details->>'reason' FROM audit_log WHERE watch_id = $1 AND event = 'state_changed' AND details->>'to' = 'paused' ORDER BY id LIMIT 1),
		       (SELECT (details->>'weight')::int FROM audit_log WHERE watch_id = $1 AND event = 'state_changed' AND details->>'to' = 'watching' ORDER BY id LIMIT 1)`,
		res.Watch).Scan(&watching, &paused, &reason, &weight)
	if err != nil {
		return err
	}
	start := res.Started
	if watching != nil {
		start = *watching
	}
	if paused != nil {
		res.Paused = true
		res.PauseSecs = paused.Sub(start).Seconds()
		res.PauseReason = deref(reason)
		if w, err := kubectlOut("get", "rollout", rollout, "-o", `jsonpath={.status.canary.weights.canary.weight}`); err == nil {
			res.PauseWeight, _ = strconv.Atoi(strings.TrimSpace(w))
		}
	}

	var evidence []byte
	var model *string
	var cost *float64
	err = r.db.QueryRow(ctx, `
		SELECT verdict, COALESCE(confidence, ''), cause_pr, COALESCE(cause_file, ''), model, cost_usd::float8, evidence
		FROM verdicts WHERE watch_id = $1 ORDER BY id DESC LIMIT 1`, res.Watch).
		Scan(&res.Verdict, &res.Confidence, &res.CausePR, &res.CauseFile, &model, &cost, &evidence)
	if err != nil && err != pgx.ErrNoRows {
		return err
	}
	if err == nil {
		res.Model, res.CostUSD = deref(model), derefF(cost)
		var e struct {
			Summary   string `json:"summary"`
			ToolCalls int    `json:"tool_calls"`
		}
		json.Unmarshal(evidence, &e) //nolint:errcheck
		res.Summary, res.ToolCalls = e.Summary, e.ToolCalls
	}

	rows, err := r.db.Query(ctx, `
		SELECT at, details->>'verdict', COALESCE(canary_requests, 0), COALESCE(canary_errors, 0), canary_p95_ms, stable_p95_ms
		FROM checks WHERE watch_id = $1 ORDER BY id`, res.Watch)
	if err != nil {
		return err
	}
	for rows.Next() {
		var c Check
		if err := rows.Scan(&c.At, &c.Verdict, &c.CanaryRequests, &c.CanaryErrors, &c.CanaryP95, &c.StableP95); err != nil {
			return err
		}
		res.Checks = append(res.Checks, c)
		if !res.ThresholdPaused && c.CanaryRequests > 0 && float64(c.CanaryErrors)/float64(c.CanaryRequests) > 0.01 {
			res.ThresholdPaused = true
			res.ThresholdPauseSecs = c.At.Sub(start).Seconds()
		}
	}
	return rows.Err()
}

func loadScenarios() ([]Scenario, error) {
	b, err := os.ReadFile("scenarios/scenarios.json")
	if err != nil {
		return nil, fmt.Errorf("%w (run scenarios/make_prs.py)", err)
	}
	var s []Scenario
	return s, json.Unmarshal(b, &s)
}

func readResults() ([]Result, error) {
	f, err := os.Open(resultsFile)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	latest := map[int]Result{}
	var order []int
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 8<<20)
	for sc.Scan() {
		var r Result
		if err := json.Unmarshal(sc.Bytes(), &r); err != nil {
			return nil, err
		}
		if _, ok := latest[r.PR]; !ok {
			order = append(order, r.PR)
		}
		latest[r.PR] = r // a re-run replaces the earlier result
	}
	out := make([]Result, 0, len(order))
	for _, pr := range order {
		out = append(out, latest[pr])
	}
	return out, sc.Err()
}

func appendResult(r Result) error {
	if err := os.MkdirAll("scenarios/results", 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(resultsFile, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	b, _ := json.Marshal(r)
	_, err = f.Write(append(b, '\n'))
	return err
}

func kubectl(args ...string) error {
	_, err := kubectlOut(args...)
	return err
}

func kubectlOut(args ...string) (string, error) {
	cmd := exec.Command("kubectl", append([]string{"--context", kubeContext, "-n", namespace}, args...)...)
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("kubectl %s: %v: %s", strings.Join(args, " "), err, strings.TrimSpace(errb.String()))
	}
	return out.String(), nil
}

func logf(format string, args ...any) {
	fmt.Printf("%s  %s\n", time.Now().Format("15:04:05"), fmt.Sprintf(format, args...))
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func deref[T any](p *T) T {
	var zero T
	if p == nil {
		return zero
	}
	return *p
}

func derefF(p *float64) float64 { return deref(p) }
