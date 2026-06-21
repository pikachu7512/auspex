// Package analyzer decides, with statistics, whether a canary is worse than
// the stable version. It is pure: callers fetch the numbers and pass them in.
package analyzer

import (
	"math"
)

// normalSF is the upper tail of the standard normal: P(Z > z).
func normalSF(z float64) float64 {
	return 0.5 * math.Erfc(z/math.Sqrt2)
}

// ErrorRateP is the one-sided p-value for "the canary's error rate is higher
// than stable's". It uses the two-proportion z-test, or Fisher's exact test
// when any expected cell count is below 5 (the z-test is unreliable there).
func ErrorRateP(canaryErrors, canaryN, stableErrors, stableN int64) float64 {
	if canaryN <= 0 || stableN <= 0 {
		return 1
	}
	n := float64(canaryN + stableN)
	errors := float64(canaryErrors + stableErrors)
	pooled := errors / n
	if pooled == 0 || pooled == 1 {
		return 1 // nothing to tell apart
	}
	minExpected := math.Min(
		math.Min(float64(canaryN)*pooled, float64(canaryN)*(1-pooled)),
		math.Min(float64(stableN)*pooled, float64(stableN)*(1-pooled)))
	if minExpected < 5 {
		return FisherGreater(canaryErrors, canaryN, stableErrors, stableN)
	}
	p1 := float64(canaryErrors) / float64(canaryN)
	p2 := float64(stableErrors) / float64(stableN)
	se := math.Sqrt(pooled * (1 - pooled) * (1/float64(canaryN) + 1/float64(stableN)))
	return normalSF((p1 - p2) / se)
}

// FisherGreater is Fisher's exact test, one-sided: the probability of the
// canary having at least canaryErrors errors if errors were spread over all
// requests at random (hypergeometric upper tail).
func FisherGreater(canaryErrors, canaryN, stableErrors, stableN int64) float64 {
	total := canaryN + stableN
	errors := canaryErrors + stableErrors
	hi := min(canaryN, errors)
	logDenom := logChoose(total, canaryN)
	p := 0.0
	for k := canaryErrors; k <= hi; k++ {
		p += math.Exp(logChoose(errors, k) + logChoose(total-errors, canaryN-k) - logDenom)
	}
	return math.Min(p, 1)
}

func logChoose(n, k int64) float64 {
	if k < 0 || k > n {
		return math.Inf(-1)
	}
	a, _ := math.Lgamma(float64(n + 1))
	b, _ := math.Lgamma(float64(k + 1))
	c, _ := math.Lgamma(float64(n - k + 1))
	return a - b - c
}

// Histogram is a latency histogram: Bounds are bucket upper bounds in
// ascending order (the last may be +Inf), Counts the observations in each
// bucket (not cumulative).
type Histogram struct {
	Bounds []float64
	Counts []float64
}

// Total is the number of observations.
func (h Histogram) Total() float64 {
	t := 0.0
	for _, c := range h.Counts {
		t += c
	}
	return t
}

// Quantile estimates the q-quantile (e.g. 0.95) the way Prometheus's
// histogram_quantile does: find the bucket holding rank q·total and
// interpolate linearly inside it. NaN when the histogram is empty.
func (h Histogram) Quantile(q float64) float64 {
	total := h.Total()
	if total == 0 || len(h.Bounds) == 0 {
		return math.NaN()
	}
	rank := q * total
	cum := 0.0
	for i, c := range h.Counts {
		if cum+c >= rank && c > 0 {
			upper := h.Bounds[i]
			lower := 0.0
			if i > 0 {
				lower = h.Bounds[i-1]
			}
			if math.IsInf(upper, 1) {
				return lower // can't interpolate into +Inf; Prometheus does the same
			}
			return lower + (upper-lower)*(rank-cum)/c
		}
		cum += c
	}
	return h.Bounds[len(h.Bounds)-1]
}

// TailGreater tests the slow tail directly: is a larger share of canary
// requests slower than stable's q-quantile (e.g. p95) than of stable's own?
// The threshold is the upper edge of the bucket holding stable's quantile,
// so the counts above it are exact. Returns the one-sided p-value
// (two-proportion / Fisher, as for errors) and the threshold used.
//
// Mann–Whitney alone misses tail regressions: a CPU-starved canary can answer
// most requests faster than stable and a minority far slower, so its overall
// rank shift is small while its p95 is many times worse.
func TailGreater(canary, stable Histogram, q float64) (p, threshold float64) {
	sTotal, cTotal := stable.Total(), canary.Total()
	if sTotal == 0 || cTotal == 0 || len(canary.Counts) != len(stable.Counts) {
		return 1, math.NaN()
	}
	rank := q * sTotal
	cum, cCum := 0.0, 0.0
	for i := range stable.Counts {
		cum += stable.Counts[i]
		cCum += canary.Counts[i]
		if cum >= rank {
			threshold = stable.Bounds[i]
			if math.IsInf(threshold, 1) {
				return 1, threshold
			}
			return ErrorRateP(int64(cTotal-cCum), int64(cTotal), int64(sTotal-cum), int64(sTotal)), threshold
		}
	}
	return 1, math.NaN()
}

// MannWhitneyGreater is the one-sided Mann–Whitney U test for "canary
// latencies tend to be larger than stable's", computed from two histograms
// with the same buckets. Observations in the same bucket count as ties. Uses
// the normal approximation with tie and continuity corrections, which is
// accurate at the sample sizes we judge (≥ 200 canary requests).
func MannWhitneyGreater(canary, stable Histogram) float64 {
	u, mean, variance := mannWhitneyU(canary, stable)
	if variance <= 0 {
		return 1
	}
	return normalSF((u - mean - 0.5) / math.Sqrt(variance))
}

// mannWhitneyU returns U for the canary (pairs where canary > stable, ties
// counting half), its mean under "no difference", and its tie-corrected variance.
func mannWhitneyU(canary, stable Histogram) (u, mean, variance float64) {
	n1, n2 := canary.Total(), stable.Total()
	if n1 == 0 || n2 == 0 || len(canary.Counts) != len(stable.Counts) {
		return 0, 0, 0
	}
	stableBelow, tieTerm := 0.0, 0.0
	for i := range canary.Counts {
		a, b := canary.Counts[i], stable.Counts[i]
		u += a * (stableBelow + 0.5*b)
		stableBelow += b
		t := a + b
		tieTerm += t*t*t - t
	}
	n := n1 + n2
	return u, n1 * n2 / 2, n1 * n2 / 12 * ((n + 1) - tieTerm/(n*(n-1)))
}
