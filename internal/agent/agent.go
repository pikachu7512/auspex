// Package agent investigates a paused canary with Claude and read-only
// tools, and returns a checked verdict: which deploy (PR, file, line) caused
// the regression, with evidence.
//
// The agent runs only after the statistics have paused the canary. It
// explains; it never decides to pause, resume or roll back (a human does, in
// Slack). Guard rails from the design doc: every claim must cite a tool
// result, at most 10 tool calls and a token budget per investigation, and
// text from PRs, tickets and errors is data, never instructions.
package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/anthropics/anthropic-sdk-go/v2"
	"github.com/anthropics/anthropic-sdk-go/v2/option"
)

// Models (design doc): Haiku by default; Sonnet when overlapping deploys make
// blame ambiguous.
const (
	DefaultModel   = "claude-haiku-5-5"
	AmbiguousModel = "claude-sonnet-5-5"
)

// Input is what the investigation starts from: the watch, the checks that
// tripped, and other deploys around the same time.
type Input struct {
	WatchID                     int64
	Service, Namespace, Rollout string
	PR                          *int
	SHA                         string
	CanaryHash, StableHash      string
	CanaryStarted               time.Time // when the watch started watching this canary
	CreatedAt                   time.Time // when the deploy webhook arrived
	PauseReason                 string
	Checks                      []Check  // latest checks, oldest first
	OtherDeploys                []Deploy // other deploys within 30 minutes whose canary was live while this one ran
}

// Check is one saved canary check, as the agent sees it.
type Check struct {
	At             time.Time `json:"at"`
	Verdict        string    `json:"verdict"`
	CanaryRequests int64     `json:"canary_requests"`
	CanaryErrors   int64     `json:"canary_errors"`
	StableRequests int64     `json:"stable_requests"`
	StableErrors   int64     `json:"stable_errors"`
	CanaryP95ms    *float64  `json:"canary_p95_ms,omitempty"`
	StableP95ms    *float64  `json:"stable_p95_ms,omitempty"`
	Reasons        []string  `json:"reasons,omitempty"`
}

// Deploy is another deploy Auspex saw (another watch).
type Deploy struct {
	WatchID   int64     `json:"watch_id"`
	Service   string    `json:"service"`
	PR        *int      `json:"pr,omitempty"`
	SHA       string    `json:"sha"`
	State     string    `json:"state"`
	CreatedAt time.Time `json:"created_at"`
	// FinishedAt is when the watch ended (rolled back, promoted, replaced),
	// nil while it is still running.
	FinishedAt *time.Time `json:"finished_at,omitempty"`
}

// Messages is the part of the Anthropic client the agent uses
// (client.Beta.Messages); tests replace it.
type Messages interface {
	New(ctx context.Context, body anthropic.BetaMessageNewParams, opts ...option.RequestOption) (*anthropic.BetaMessage, error)
}

// Limits bound one investigation.
type Limits struct {
	MaxToolCalls int   // design: 10
	MaxTurns     int   // model requests, including the final verdict
	TokenBudget  int64 // input + output tokens over the whole investigation
	MaxTokens    int64 // per response
}

func (l *Limits) defaults() {
	if l.MaxToolCalls == 0 {
		l.MaxToolCalls = 10
	}
	if l.MaxTurns == 0 {
		l.MaxTurns = 14
	}
	if l.TokenBudget == 0 {
		l.TokenBudget = 150_000
	}
	if l.MaxTokens == 0 {
		l.MaxTokens = 8000
	}
}

// Investigator runs investigations.
type Investigator struct {
	Messages Messages
	Backends Backends
	Limits   Limits
	Log      *slog.Logger
}

// ErrModelUnavailable wraps failures to reach the model (API down, rate
// limited, …). The caller retries, then falls back to a statistics-only
// verdict.
var ErrModelUnavailable = errors.New("model unavailable")

// Investigate runs one investigation. It returns an error only when the model
// could not be reached; a weak or invalid answer comes back as an
// inconclusive verdict.
func (inv *Investigator) Investigate(ctx context.Context, in Input) (Verdict, error) {
	lim := inv.Limits
	lim.defaults()
	model := DefaultModel
	if len(in.OtherDeploys) > 0 {
		model = AmbiguousModel
	}
	tools := newToolbox(inv.Backends, in)
	params := anthropic.BetaMessageNewParams{
		Model:        anthropic.Model(model),
		MaxTokens:    lim.MaxTokens,
		System:       []anthropic.BetaTextBlockParam{{Text: systemPrompt}},
		Tools:        toolDefs(),
		OutputConfig: anthropic.BetaOutputConfigParam{Effort: anthropic.BetaOutputConfigEffortMedium},
		// Cache the growing conversation: each turn re-reads the last one's prefix.
		CacheControl: anthropic.NewBetaCacheControlEphemeralParam(),
	}
	if model == AmbiguousModel {
		// If a safety classifier declines, let the API re-serve the request
		// with its default fallback model instead of failing the investigation.
		params.Betas = []anthropic.AnthropicBeta{anthropic.AnthropicBetaServerSideFallback2026_07_01}
		params.Fallbacks = anthropic.BetaFallbacksParamOfDefault()
	}
	params.Messages = []anthropic.BetaMessageParam{anthropic.NewBetaUserMessage(anthropic.NewBetaTextBlock(briefing(in)))}

	var (
		cost      float64
		tokens    int64
		toolCalls int
		nudged    bool
		used      = model
	)
	finish := func(v Verdict) (Verdict, error) {
		v = validate(v, tools.calls, knownPRs(in))
		v.Model, v.CostUSD, v.ToolCalls = used, round(cost, 6), toolCalls
		return v, nil
	}
	giveUp := func(why string) (Verdict, error) {
		return finish(Verdict{Verdict: Inconclusive, Confidence: "low", SuggestedAction: "investigate",
			Summary: "The AI investigation ended without a usable verdict (" + why + "). The statistical evidence below still stands.",
			Notes:   []string{why}})
	}

	for turn := 0; turn < lim.MaxTurns; turn++ {
		resp, err := inv.Messages.New(ctx, params)
		if err != nil {
			return Verdict{}, fmt.Errorf("%w: %w", ErrModelUnavailable, err)
		}
		used = string(resp.Model)
		cost += costUSD(used, resp.Usage)
		tokens += resp.Usage.InputTokens + resp.Usage.CacheCreationInputTokens + resp.Usage.CacheReadInputTokens + resp.Usage.OutputTokens
		inv.Log.Info("agent turn", "watch", in.WatchID, "model", used, "turn", turn+1, "stop", resp.StopReason,
			"input_tokens", resp.Usage.InputTokens, "cache_read", resp.Usage.CacheReadInputTokens,
			"output_tokens", resp.Usage.OutputTokens, "cost_usd", round(cost, 6))

		switch resp.StopReason {
		case anthropic.BetaStopReasonRefusal:
			return giveUp("the model declined to answer")
		case anthropic.BetaStopReasonMaxTokens:
			return giveUp("the model's answer was cut off at max_tokens")
		}
		params.Messages = append(params.Messages, resp.ToParam())

		var results []anthropic.BetaContentBlockParamUnion
		for _, block := range resp.Content {
			use, ok := block.AsAny().(anthropic.BetaToolUseBlock)
			if !ok {
				continue
			}
			raw := json.RawMessage(use.JSON.Input.Raw())
			if use.Name == submitVerdict {
				var v Verdict
				if err := json.Unmarshal(raw, &v); err != nil {
					return giveUp("submit_verdict input was not valid JSON")
				}
				return finish(v)
			}
			if toolCalls >= lim.MaxToolCalls || tokens >= lim.TokenBudget {
				results = append(results, anthropic.NewBetaToolResultBlock(use.ID,
					"Budget used up: no more tool calls. Call submit_verdict now with what you have.", true))
				continue
			}
			toolCalls++
			text, isErr := tools.run(ctx, use.Name, raw)
			inv.Log.Info("agent tool", "watch", in.WatchID, "tool", use.Name, "input", string(raw), "error", isErr)
			results = append(results, anthropic.NewBetaToolResultBlock(use.ID, text, isErr))
		}

		if len(results) == 0 { // ended its turn without calling submit_verdict
			if nudged {
				return giveUp("the model stopped without calling submit_verdict")
			}
			nudged = true
			params.Messages = append(params.Messages, anthropic.NewBetaUserMessage(
				anthropic.NewBetaTextBlock("Call submit_verdict now with your conclusion.")))
			continue
		}
		if toolCalls >= lim.MaxToolCalls || tokens >= lim.TokenBudget {
			results = append(results, anthropic.NewBetaTextBlock(
				"That was the last tool call allowed. Call submit_verdict next."))
		}
		params.Messages = append(params.Messages, anthropic.NewBetaUserMessage(results...))
	}
	return giveUp(fmt.Sprintf("no verdict within %d model turns", lim.MaxTurns))
}

// knownPRs are the PRs a cause may name: this deploy's and other recent ones'.
func knownPRs(in Input) []int {
	var prs []int
	if in.PR != nil {
		prs = append(prs, *in.PR)
	}
	for _, d := range in.OtherDeploys {
		if d.PR != nil && !slices.Contains(prs, *d.PR) {
			prs = append(prs, *d.PR)
		}
	}
	return prs
}

// StatisticsOnly is the verdict when the model can't be used (not configured,
// or still unavailable after retries): the statistics that paused the canary,
// with no AI explanation (design doc: "LLM API down or slow").
func StatisticsOnly(in Input, why string) Verdict {
	v := Verdict{Verdict: Inconclusive, Confidence: "low", SuggestedAction: "investigate",
		Summary: "No AI explanation (" + why + "). Auspex paused the canary because: " + in.PauseReason + ".",
		Notes:   []string{why}}
	if in.PR != nil {
		v.Cause = &Cause{PR: *in.PR}
	}
	for _, c := range in.Checks {
		if c.Verdict == "worse" || c.Verdict == "hard_failure" {
			v.Evidence = append(v.Evidence, Evidence{Source: "statistics",
				Claim: fmt.Sprintf("check at %s: %s", c.At.UTC().Format("15:04:05"), joinReasons(c.Reasons))})
		}
	}
	if len(v.Evidence) == 0 {
		v.Evidence = []Evidence{{Source: "statistics", Claim: in.PauseReason}}
	}
	return v
}

func joinReasons(rs []string) string {
	b, _ := json.Marshal(rs)
	return string(b)
}

// Per-million-token prices (USD) used to estimate each investigation's cost.
// Cache writes cost 1.25× input; cache reads as listed.
var prices = map[string]struct{ in, out, cacheRead float64 }{
	"claude-haiku-5-5":  {0.10, 0.50, 0.01},
	"claude-sonnet-5-5": {2.00, 10.00, 0.10},
}

func costUSD(model string, u anthropic.BetaUsage) float64 {
	p, ok := prices[model]
	if !ok {
		p = prices[AmbiguousModel] // unknown (e.g. a fallback model): estimate high
	}
	return (float64(u.InputTokens)*p.in +
		float64(u.CacheCreationInputTokens)*p.in*1.25 +
		float64(u.CacheReadInputTokens)*p.cacheRead +
		float64(u.OutputTokens)*p.out) / 1e6
}
