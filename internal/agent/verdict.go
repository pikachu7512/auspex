package agent

import (
	"fmt"
	"slices"
	"strings"
)

// Verdict values.
const (
	BadDeploy     = "bad_deploy"      // this deploy caused the regression
	NotThisDeploy = "not_this_deploy" // something else did (another deploy, a dependency)
	Inconclusive  = "inconclusive"    // evidence too weak to say
)

// Verdict is the investigation's result: the agent's explanation, checked
// by Auspex. It explains a pause the statistics already made; it never
// decides anything by itself (a human approves any action in Slack).
type Verdict struct {
	Verdict         string     `json:"verdict"`
	Summary         string     `json:"summary"`
	Cause           *Cause     `json:"cause,omitempty"`
	Confidence      string     `json:"confidence"` // high, medium, low
	Evidence        []Evidence `json:"evidence"`
	SuggestedAction string     `json:"suggested_action"` // rollback, turn_off_flag, resume, investigate

	// Filled in by Auspex.
	Model     string   `json:"model"` // "" when no model was used (statistics only)
	CostUSD   float64  `json:"cost_usd"`
	ToolCalls int      `json:"tool_calls"`
	Notes     []string `json:"notes,omitempty"` // what validation changed, and why
}

// Cause is where the regression comes from.
type Cause struct {
	PR   int    `json:"pr"`
	File string `json:"file,omitempty"`
	Line int    `json:"line,omitempty"`
}

// Evidence is one claim and the tool result it rests on ("E3"), or
// "statistics" for the checks that paused the canary.
type Evidence struct {
	Claim  string `json:"claim"`
	Source string `json:"source"`
}

var (
	verdicts   = []string{BadDeploy, NotThisDeploy, Inconclusive}
	confidence = []string{"high", "medium", "low"}
	actions    = []string{"rollback", "turn_off_flag", "resume", "investigate"}
)

// call is what the toolbox remembers about one tool call, to check citations.
type call struct {
	tool  string
	ok    bool
	pr    int      // get_diff: the PR read
	files []string // get_diff: files in that PR
}

// validate enforces the design doc's guard rails on the agent's raw answer:
//   - evidence must cite a tool call that succeeded; other claims are dropped;
//   - a cause needs evidence, or the verdict is downgraded to inconclusive;
//   - the cause's PR must be this deploy's or another recent deploy's;
//   - a cause file must be one the agent saw in that PR's diff;
//   - "high" confidence needs at least two independent pieces of evidence.
func validate(v Verdict, calls map[string]call, knownPRs []int) Verdict {
	note := func(format string, a ...any) { v.Notes = append(v.Notes, fmt.Sprintf(format, a...)) }

	if !slices.Contains(verdicts, v.Verdict) {
		note("unknown verdict %q", v.Verdict)
		v.Verdict = Inconclusive
	}
	if !slices.Contains(confidence, v.Confidence) {
		v.Confidence = "low"
	}
	if !slices.Contains(actions, v.SuggestedAction) {
		v.SuggestedAction = "investigate"
	}

	var kept []Evidence
	sources := map[string]bool{}
	for _, e := range v.Evidence {
		c, ok := calls[strings.TrimSpace(e.Source)]
		if !ok || !c.ok || strings.TrimSpace(e.Claim) == "" {
			note("dropped evidence without a successful tool result to cite: %q (source %q)", e.Claim, e.Source)
			continue
		}
		kept = append(kept, e)
		sources[e.Source] = true
	}
	v.Evidence = kept

	if v.Cause != nil && v.Cause.PR == 0 && v.Cause.File == "" {
		v.Cause = nil
	}
	if v.Cause != nil && v.Cause.PR != 0 && !slices.Contains(knownPRs, v.Cause.PR) {
		note("cause PR #%d is not this deploy's or a recent deploy's; removed", v.Cause.PR)
		v.Cause = nil
	}
	if v.Cause != nil && v.Cause.File != "" {
		seen := false
		for _, c := range calls {
			if c.tool == "get_diff" && c.ok && c.pr == v.Cause.PR && slices.Contains(c.files, v.Cause.File) {
				seen = true
			}
		}
		if !seen {
			note("cause file %q was not in a diff the agent read; file and line removed", v.Cause.File)
			v.Cause.File, v.Cause.Line = "", 0
		}
	}

	if v.Verdict != Inconclusive && len(v.Evidence) == 0 {
		note("%s without cited evidence; downgraded to inconclusive", v.Verdict)
		v.Verdict, v.Confidence, v.Cause = Inconclusive, "low", nil
	}
	if v.Confidence == "high" && len(sources) < 2 {
		note("high confidence needs two independent tool results; lowered to medium")
		v.Confidence = "medium"
	}
	if v.Verdict == Inconclusive && v.SuggestedAction == "rollback" {
		// A rollback suggestion still needs a human click, but an
		// inconclusive verdict shouldn't push towards one.
		v.SuggestedAction = "investigate"
	}
	return v
}
