package analyzer

import (
	"fmt"
	"math"
)

// Config holds every threshold. Defaults are the design doc's (page 7);
// the test scenarios will tune them.
type Config struct {
	Alpha             float64 // significance level; low because we test every minute
	MinCanaryRequests int64   // judge only after this many canary requests
	ErrorRatioMin     float64 // canary error rate must be ≥ this × stable's …
	ErrorDiffMin      float64 // … and this much higher (0.005 = 0.5 percentage points)
	LatencyRatioMin   float64 // canary p95 must be ≥ this × stable's …
	LatencyDiffMinMs  float64 // … and this many ms slower
	HardErrorRate     float64 // canary error rate above this is a hard failure
	HardMinRequests   int64   // … once the canary has served this many requests
}

// DefaultConfig returns the design doc's thresholds.
func DefaultConfig() Config {
	return Config{
		Alpha:             0.01,
		MinCanaryRequests: 200,
		ErrorRatioMin:     2,
		ErrorDiffMin:      0.005,
		LatencyRatioMin:   1.3,
		LatencyDiffMinMs:  25, // doc: 50; lowered 2026-12-12 (see decisions.md)
		HardErrorRate:     0.20,
		HardMinRequests:   20,
	}
}

// Sample is one version's traffic over the check window.
type Sample struct {
	Requests int64
	Errors   int64
	Latency  Histogram // milliseconds
}

// ErrorRate is Errors/Requests, 0 with no requests.
func (s Sample) ErrorRate() float64 {
	if s.Requests == 0 {
		return 0
	}
	return float64(s.Errors) / float64(s.Requests)
}

// Input is everything one check looks at.
type Input struct {
	Canary, Stable Sample
	CanaryRestarts int
}

// Verdict is the outcome of one check.
type Verdict string

const (
	Insufficient Verdict = "insufficient" // too little data to judge
	OK           Verdict = "ok"
	Worse        Verdict = "worse"        // counts towards the 3-in-a-row streak
	HardFailure  Verdict = "hard_failure" // pause now, no streak needed
)

// Result is a check's verdict and the numbers behind it.
type Result struct {
	Verdict       Verdict
	Reasons       []string
	ErrorP        float64 // one-sided p-value, canary error rate higher
	LatencyP      float64 // one-sided p-value, canary latencies higher overall (Mann–Whitney U)
	TailP         float64 // one-sided p-value, more canary requests beyond stable's p95
	CanaryErrRate float64
	StableErrRate float64
	CanaryP95     float64 // ms; NaN without data
	StableP95     float64
}

// Compare judges one check. Statistics alone decide; nothing here guesses.
func Compare(cfg Config, in Input) Result {
	c, s := in.Canary, in.Stable
	r := Result{
		ErrorP: 1, LatencyP: 1, TailP: 1,
		CanaryErrRate: c.ErrorRate(), StableErrRate: s.ErrorRate(),
		CanaryP95: c.Latency.Quantile(0.95), StableP95: s.Latency.Quantile(0.95),
	}

	// Hard failures skip the streak.
	if in.CanaryRestarts > 0 {
		r.Verdict = HardFailure
		r.Reasons = append(r.Reasons, fmt.Sprintf("canary pods restarted %d times", in.CanaryRestarts))
		return r
	}
	if c.Requests >= cfg.HardMinRequests && r.CanaryErrRate > cfg.HardErrorRate {
		r.Verdict = HardFailure
		r.Reasons = append(r.Reasons, fmt.Sprintf("canary error rate %.1f%% (over %.0f%%)",
			100*r.CanaryErrRate, 100*cfg.HardErrorRate))
		return r
	}

	if c.Requests < cfg.MinCanaryRequests || s.Requests == 0 {
		r.Verdict = Insufficient
		r.Reasons = append(r.Reasons, fmt.Sprintf("canary has %d requests, need %d", c.Requests, cfg.MinCanaryRequests))
		return r
	}

	r.ErrorP = ErrorRateP(c.Errors, c.Requests, s.Errors, s.Requests)
	if r.ErrorP < cfg.Alpha &&
		r.CanaryErrRate >= cfg.ErrorRatioMin*r.StableErrRate &&
		r.CanaryErrRate-r.StableErrRate >= cfg.ErrorDiffMin {
		r.Reasons = append(r.Reasons, fmt.Sprintf("error rate %.2f%% vs %.2f%% (p=%.2g)",
			100*r.CanaryErrRate, 100*r.StableErrRate, r.ErrorP))
	}

	r.LatencyP = MannWhitneyGreater(c.Latency, s.Latency)
	r.TailP, _ = TailGreater(c.Latency, s.Latency, 0.95)
	if !math.IsNaN(r.CanaryP95) && !math.IsNaN(r.StableP95) &&
		(r.LatencyP < cfg.Alpha || r.TailP < cfg.Alpha) &&
		r.CanaryP95 >= cfg.LatencyRatioMin*r.StableP95 &&
		r.CanaryP95-r.StableP95 >= cfg.LatencyDiffMinMs {
		r.Reasons = append(r.Reasons, fmt.Sprintf("p95 %.0fms vs %.0fms (p=%.2g)",
			r.CanaryP95, r.StableP95, math.Min(r.LatencyP, r.TailP)))
	}

	if len(r.Reasons) > 0 {
		r.Verdict = Worse
	} else {
		r.Verdict = OK
	}
	return r
}
