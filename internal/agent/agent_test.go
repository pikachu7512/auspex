package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/anthropics/anthropic-sdk-go/v2"
	"github.com/anthropics/anthropic-sdk-go/v2/option"

	"auspex/internal/analyzer"
	"auspex/internal/github"
	"auspex/internal/jaeger"
	"auspex/internal/prom"
)

// scripted plays back canned model responses and records every request.
type scripted struct {
	responses []string // BetaMessage JSON
	err       error
	requests  []anthropic.BetaMessageNewParams
}

func (s *scripted) New(_ context.Context, p anthropic.BetaMessageNewParams, _ ...option.RequestOption) (*anthropic.BetaMessage, error) {
	// Copy the messages: the agent appends to the same slice afterwards.
	p.Messages = append([]anthropic.BetaMessageParam(nil), p.Messages...)
	s.requests = append(s.requests, p)
	if s.err != nil {
		return nil, s.err
	}
	if len(s.responses) == 0 {
		return nil, errors.New("script ran out")
	}
	var m anthropic.BetaMessage
	if err := json.Unmarshal([]byte(s.responses[0]), &m); err != nil {
		return nil, err
	}
	s.responses = s.responses[1:]
	return &m, nil
}

type use struct {
	name  string
	input string
}

// reply builds one assistant response that calls the given tools.
func reply(uses ...use) string {
	var blocks []string
	for i, u := range uses {
		blocks = append(blocks, fmt.Sprintf(`{"type":"tool_use","id":"toolu_%d_%s","name":%q,"input":%s}`, i, u.name, u.name, u.input))
	}
	stop := "tool_use"
	if len(uses) == 0 {
		blocks = []string{`{"type":"text","text":"I think it is fine."}`}
		stop = "end_turn"
	}
	return fmt.Sprintf(`{"id":"msg","type":"message","role":"assistant","model":"claude-haiku-5-5","stop_reason":%q,
		"content":[%s],"usage":{"input_tokens":2000,"output_tokens":300,"cache_read_input_tokens":1000,"cache_creation_input_tokens":0}}`,
		stop, strings.Join(blocks, ","))
}

func verdictJSON(verdict, conf string, pr int, file string, line int, evidence ...[2]string) string {
	var ev []string
	for _, e := range evidence {
		ev = append(ev, fmt.Sprintf(`{"claim":%q,"source":%q}`, e[0], e[1]))
	}
	return fmt.Sprintf(`{"verdict":%q,"summary":"s","cause":{"pr":%d,"file":%q,"line":%d},"confidence":%q,
		"evidence":[%s],"suggested_action":"rollback"}`, verdict, pr, file, line, conf, strings.Join(ev, ","))
}

type fakeMetrics struct{}

func (fakeMetrics) MetricSeries(context.Context, prom.MetricQuery) (map[string][]prom.Point, error) {
	return map[string][]prom.Point{"canary": {{Value: 0.12}}, "stable": {{Value: 0.001}}}, nil
}
func (fakeMetrics) Samples(context.Context, prom.Window) (analyzer.Sample, analyzer.Sample, error) {
	return analyzer.Sample{Requests: 400, Errors: 48}, analyzer.Sample{Requests: 8000, Errors: 8}, nil
}

type fakeTraces struct{ err error }

func (f fakeTraces) ErrorGroups(context.Context, string, string, string, time.Duration) ([]jaeger.ErrorGroup, error) {
	return []jaeger.ErrorGroup{{ID: "err-1", Operation: "GetProduct", Message: "db timeout", CanaryCount: 48, CanaryOnly: true,
		Sample: jaeger.Detail{Operation: "GetProduct", Exception: map[string]string{"stacktrace": "catalog.go:88"}}}}, f.err
}
func (f fakeTraces) Dependencies(context.Context, string, time.Duration) (map[string]int, map[string]int, error) {
	return map[string]int{"frontend": 100}, map[string]int{}, f.err
}

type fakeCode struct{ body string }

func (f fakeCode) PullRequest(_ context.Context, n int) (github.PR, error) {
	return github.PR{Number: n, Title: "faster catalog", Body: f.body,
		Files: []github.File{{Path: "src/catalog.go", Patch: "@@ -80,3 +80,3 @@\n-timeout := 5*time.Second\n+timeout := 5*time.Millisecond"}}}, nil
}

func pr(n int) *int { return &n }

func newInvestigator(m Messages) *Investigator {
	return &Investigator{Messages: m, Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Backends: Backends{Metrics: fakeMetrics{}, Traces: fakeTraces{}, Code: fakeCode{}}}
}

var baseInput = Input{WatchID: 7, Service: "product-catalog", Namespace: "otel-demo", Rollout: "product-catalog",
	PR: pr(42), SHA: "abc", CanaryHash: "c1", StableHash: "s1", CanaryStarted: time.Now().Add(-6 * time.Minute),
	CreatedAt: time.Now().Add(-7 * time.Minute), PauseReason: "canary worse than stable in 3 checks in a row"}

func TestBadDeployWithCitedEvidence(t *testing.T) {
	m := &scripted{responses: []string{
		reply(use{"compare_windows", `{"service":"product-catalog","metric":"errors"}`}, use{"list_new_errors", `{"release":"canary"}`}),
		reply(use{"get_error_detail", `{"id":"err-1"}`}, use{"get_diff", `{"pr":42}`}),
		reply(use{submitVerdict, verdictJSON(BadDeploy, "high", 42, "src/catalog.go", 88,
			[2]string{"canary errors 12% vs 0.1%, p<0.001", "E1"},
			[2]string{"DB timeouts only on the canary, at catalog.go:88", "E3"},
			[2]string{"PR 42 cut the timeout to 5ms", "E4"})}),
	}}
	v, err := newInvestigator(m).Investigate(context.Background(), baseInput)
	if err != nil {
		t.Fatal(err)
	}
	if v.Verdict != BadDeploy || v.Confidence != "high" || v.Cause == nil || v.Cause.File != "src/catalog.go" ||
		v.Cause.Line != 88 || len(v.Evidence) != 3 || v.ToolCalls != 4 || len(v.Notes) != 0 {
		t.Fatalf("verdict = %+v", v)
	}
	if v.Model != DefaultModel || v.CostUSD <= 0 || v.CostUSD > 0.01 {
		t.Fatalf("model %s cost %v", v.Model, v.CostUSD)
	}
	// The second request carried both tool results, labelled E1 and E2, in one user turn.
	req := m.requests[1]
	last, _ := json.Marshal(req.Messages[len(req.Messages)-1])
	if !strings.Contains(string(last), `\"ref\":\"E1\"`) || !strings.Contains(string(last), `\"ref\":\"E2\"`) {
		t.Fatalf("tool results not labelled: %s", last)
	}
	if b, _ := json.Marshal(req); req.Model != DefaultModel || strings.Contains(string(b), "fallbacks") {
		t.Fatalf("default request: model %s: %s", req.Model, b)
	}
}

func TestUncitedEvidenceIsDroppedAndVerdictDowngraded(t *testing.T) {
	m := &scripted{responses: []string{
		reply(use{"get_service_deps", `{"service":"product-catalog"}`}),
		reply(use{submitVerdict, verdictJSON(BadDeploy, "high", 42, "src/catalog.go", 88,
			[2]string{"I am sure", "E7"}, [2]string{"the stats said so", "statistics"})}),
	}}
	v, _ := newInvestigator(m).Investigate(context.Background(), baseInput)
	if v.Verdict != Inconclusive || v.Cause != nil || len(v.Evidence) != 0 || v.SuggestedAction != "investigate" {
		t.Fatalf("verdict = %+v", v)
	}
	if len(v.Notes) < 3 {
		t.Fatalf("notes = %v", v.Notes)
	}
}

func TestCauseFileMustBeInADiffItRead(t *testing.T) {
	m := &scripted{responses: []string{
		reply(use{"get_diff", `{"pr":42}`}, use{"compare_windows", `{"service":"product-catalog","metric":"errors"}`}),
		reply(use{submitVerdict, verdictJSON(BadDeploy, "medium", 42, "src/other.go", 10,
			[2]string{"errors up", "E2"})}),
	}}
	v, _ := newInvestigator(m).Investigate(context.Background(), baseInput)
	if v.Verdict != BadDeploy || v.Cause == nil || v.Cause.PR != 42 || v.Cause.File != "" || v.Cause.Line != 0 {
		t.Fatalf("verdict = %+v", v)
	}
}

func TestCauseMustBeAKnownDeploy(t *testing.T) {
	m := &scripted{responses: []string{
		reply(use{"compare_windows", `{"service":"product-catalog","metric":"errors"}`}),
		reply(use{submitVerdict, verdictJSON(BadDeploy, "medium", 999, "", 0, [2]string{"errors up", "E1"})}),
	}}
	v, _ := newInvestigator(m).Investigate(context.Background(), baseInput)
	if v.Cause != nil || v.Verdict != BadDeploy {
		t.Fatalf("verdict = %+v", v)
	}
}

func TestHighConfidenceNeedsTwoSources(t *testing.T) {
	m := &scripted{responses: []string{
		reply(use{"compare_windows", `{"service":"product-catalog","metric":"errors"}`}),
		reply(use{submitVerdict, verdictJSON(BadDeploy, "high", 42, "", 0, [2]string{"a", "E1"}, [2]string{"b", "E1"})}),
	}}
	v, _ := newInvestigator(m).Investigate(context.Background(), baseInput)
	if v.Confidence != "medium" {
		t.Fatalf("confidence %s", v.Confidence)
	}
}

func TestAtMostTenToolCalls(t *testing.T) {
	var many []use
	for range 12 {
		many = append(many, use{"get_service_deps", `{"service":"cart"}`})
	}
	m := &scripted{responses: []string{
		reply(many...),
		reply(use{"get_service_deps", `{"service":"cart"}`}),
		reply(use{submitVerdict, verdictJSON(Inconclusive, "low", 0, "", 0)}),
	}}
	v, _ := newInvestigator(m).Investigate(context.Background(), baseInput)
	if v.ToolCalls != 10 || v.Verdict != Inconclusive {
		t.Fatalf("tool calls %d verdict %s", v.ToolCalls, v.Verdict)
	}
	second, _ := json.Marshal(m.requests[1].Messages[len(m.requests[1].Messages)-1])
	if strings.Count(string(second), "Budget used up") != 2 || !strings.Contains(string(second), "Call submit_verdict next") {
		t.Fatalf("budget not enforced: %s", second)
	}
	third, _ := json.Marshal(m.requests[2].Messages[len(m.requests[2].Messages)-1])
	if !strings.Contains(string(third), "Budget used up") {
		t.Fatalf("call after the budget ran: %s", third)
	}
}

func TestOverlappingDeploysUseSonnetWithFallbacks(t *testing.T) {
	in := baseInput
	in.OtherDeploys = []Deploy{{WatchID: 8, Service: "cart", PR: pr(43)}}
	m := &scripted{responses: []string{reply(use{submitVerdict, verdictJSON(Inconclusive, "low", 0, "", 0)})}}
	if _, err := newInvestigator(m).Investigate(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	req := m.requests[0]
	b, _ := json.Marshal(req)
	if req.Model != AmbiguousModel || !strings.Contains(string(b), `"fallbacks":"default"`) {
		t.Fatalf("request: %s", b)
	}
	if len(req.Betas) != 1 || req.Betas[0] != anthropic.AnthropicBetaServerSideFallback2026_07_01 {
		t.Fatalf("betas %v", req.Betas)
	}
}

func TestModelUnavailable(t *testing.T) {
	m := &scripted{err: errors.New("503 overloaded")}
	_, err := newInvestigator(m).Investigate(context.Background(), baseInput)
	if !errors.Is(err, ErrModelUnavailable) {
		t.Fatalf("err = %v", err)
	}
}

func TestNudgeThenGiveUpWithoutSubmit(t *testing.T) {
	m := &scripted{responses: []string{reply(), reply()}}
	v, err := newInvestigator(m).Investigate(context.Background(), baseInput)
	if err != nil || v.Verdict != Inconclusive || len(m.requests) != 2 {
		t.Fatalf("verdict %+v err %v requests %d", v, err, len(m.requests))
	}
}

func TestRefusalIsInconclusive(t *testing.T) {
	m := &scripted{responses: []string{`{"id":"m","type":"message","role":"assistant","model":"claude-haiku-5-5",
		"stop_reason":"refusal","content":[],"usage":{"input_tokens":10,"output_tokens":1}}`}}
	v, err := newInvestigator(m).Investigate(context.Background(), baseInput)
	if err != nil || v.Verdict != Inconclusive {
		t.Fatalf("verdict %+v err %v", v, err)
	}
}

func TestToolErrorsAreReportedNotFatal(t *testing.T) {
	inv := newInvestigator(nil)
	inv.Backends.Traces = fakeTraces{err: errors.New("jaeger down")}
	inv.Backends.Code = nil
	m := &scripted{responses: []string{
		reply(use{"list_new_errors", `{"release":"canary"}`}, use{"get_diff", `{"pr":42}`}, use{"get_ticket", `{"pr":42}`}),
		reply(use{submitVerdict, verdictJSON(BadDeploy, "low", 42, "", 0, [2]string{"no errors found", "E1"})}),
	}}
	inv.Messages = m
	v, _ := inv.Investigate(context.Background(), baseInput)
	results, _ := json.Marshal(m.requests[1].Messages[len(m.requests[1].Messages)-1])
	for _, want := range []string{"jaeger down", "not configured", `"is_error":true`} {
		if !strings.Contains(string(results), want) {
			t.Fatalf("tool results missing %q: %s", want, results)
		}
	}
	if v.Verdict != Inconclusive { // its only "evidence" cites a failed call
		t.Fatalf("verdict %+v", v)
	}
}

func TestStatisticsOnly(t *testing.T) {
	in := baseInput
	in.Checks = []Check{{Verdict: "ok"}, {Verdict: "worse", Reasons: []string{"errors 10% vs 0.2%"}}}
	v := StatisticsOnly(in, "model down")
	if v.Verdict != Inconclusive || v.Cause == nil || v.Cause.PR != 42 || len(v.Evidence) != 1 || v.Model != "" {
		t.Fatalf("verdict %+v", v)
	}
}
