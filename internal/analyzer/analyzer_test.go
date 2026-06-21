package analyzer

import (
	"math"
	"testing"
)

var bounds = []float64{2, 5, 10, 25, 50, 100, 250, 500, 1000, math.Inf(1)}

// fast: p95 a little under 10 ms.
func fast(n float64) Histogram {
	return Histogram{Bounds: bounds, Counts: scale(n, []float64{.30, .40, .25, .04, .01, 0, 0, 0, 0, 0})}
}

// slow: most requests 100–500 ms.
func slow(n float64) Histogram {
	return Histogram{Bounds: bounds, Counts: scale(n, []float64{.02, .03, .05, .05, .05, .10, .40, .30, 0, 0})}
}

func scale(n float64, frac []float64) []float64 {
	out := make([]float64, len(frac))
	for i, f := range frac {
		out[i] = math.Round(n * f)
	}
	return out
}

func sample(req, errs int64, lat Histogram) Sample {
	return Sample{Requests: req, Errors: errs, Latency: lat}
}

func TestCompare(t *testing.T) {
	cfg := DefaultConfig()
	cases := []struct {
		name string
		in   Input
		want Verdict
	}{
		{"too few canary requests",
			Input{Canary: sample(150, 0, fast(150)), Stable: sample(3000, 3, fast(3000))}, Insufficient},
		{"same as stable",
			Input{Canary: sample(400, 1, fast(400)), Stable: sample(8000, 16, fast(8000))}, OK},
		{"errors 0.2% -> 4%",
			Input{Canary: sample(400, 16, fast(400)), Stable: sample(8000, 16, fast(8000))}, Worse},
		{"errors significant but under 2x",
			Input{Canary: sample(20000, 300, fast(20000)), Stable: sample(200000, 2000, fast(200000))}, OK},
		{"errors 2x but under 0.5 points",
			Input{Canary: sample(20000, 40, fast(20000)), Stable: sample(200000, 200, fast(200000))}, OK},
		{"latency much slower",
			Input{Canary: sample(400, 0, slow(400)), Stable: sample(8000, 0, fast(8000))}, Worse},
		{"restart is a hard failure even with no traffic",
			Input{Canary: sample(0, 0, Histogram{}), Stable: sample(8000, 0, fast(8000)), CanaryRestarts: 2}, HardFailure},
		{"30% errors is a hard failure before 200 requests",
			Input{Canary: sample(50, 15, fast(50)), Stable: sample(1000, 1, fast(1000))}, HardFailure},
		{"2 of 5 errors is not enough requests for a hard failure",
			Input{Canary: sample(5, 2, fast(5)), Stable: sample(100, 0, fast(100))}, Insufficient},
	}
	for _, c := range cases {
		r := Compare(cfg, c.in)
		if r.Verdict != c.want {
			t.Errorf("%s: verdict %s, want %s (reasons %v, errP %.3g, latP %.3g, p95 %.0f vs %.0f)",
				c.name, r.Verdict, c.want, r.Reasons, r.ErrorP, r.LatencyP, r.CanaryP95, r.StableP95)
		}
	}
}

// Latency: significant and 30% slower, but under the 25 ms floor → not worse.
func TestLatencyNeedsAbsoluteDifference(t *testing.T) {
	b := []float64{1, 2, 3, 4, 5, 6, 8, 10, math.Inf(1)}
	stable := Histogram{Bounds: b, Counts: []float64{1000, 3000, 3000, 2000, 1000, 0, 0, 0, 0}}
	canary := Histogram{Bounds: b, Counts: []float64{0, 0, 50, 100, 100, 150, 100, 0, 0}}
	r := Compare(DefaultConfig(), Input{Canary: sample(500, 0, canary), Stable: sample(10000, 0, stable)})
	if r.LatencyP > 0.01 || r.CanaryP95 < 1.3*r.StableP95 {
		t.Fatalf("setup: latencyP=%g p95 %.1f vs %.1f", r.LatencyP, r.CanaryP95, r.StableP95)
	}
	if r.Verdict != OK {
		t.Fatalf("a few ms slower should be OK, got %s (%v)", r.Verdict, r.Reasons)
	}
}

// Real data from the 2026-12-12 live test: product-catalog canary with a
// 10m CPU limit vs stable, 10-minute window. Bucket bounds and per-bucket
// counts. Many canary requests are faster than stable's, a long tail is far
// slower: Mann–Whitney alone said "not slower".
func TestBimodalCanaryCaughtByTailTest(t *testing.T) {
	b := []float64{2, 4, 6, 8, 10, 50, 100, 200, 400, 800, 1000, 1400, 2000, 5000, 10000, 15000, math.Inf(1)}
	cum := func(c []float64) []float64 {
		out := make([]float64, len(c))
		prev := 0.0
		for i, v := range c {
			out[i] = v - prev
			prev = v
		}
		return out
	}
	stable := Histogram{Bounds: b, Counts: cum([]float64{234, 758, 1291, 1572, 1714, 1841, 1841, 1841, 1841, 1841, 1841, 1841, 1841, 1841, 1841, 1841, 1841})}
	// The first 273 canary requests (check 8), scaled from the 10-minute shape.
	full := cum([]float64{368, 585, 628, 640, 647, 700, 817, 965, 1166, 1334, 1377, 1440, 1496, 1556, 1562, 1562, 1562})
	canary := Histogram{Bounds: b, Counts: make([]float64, len(full))}
	for i, v := range full {
		canary.Counts[i] = math.Round(v * 273 / 1562)
	}

	p, threshold := TailGreater(canary, stable, 0.95)
	if threshold != 50 || p > 1e-6 {
		t.Fatalf("tail test: threshold %g p %g; want 50 ms and tiny p", threshold, p)
	}
	r := Compare(DefaultConfig(), Input{
		Canary: sample(int64(canary.Total()), 0, canary),
		Stable: sample(1841, 0, stable),
	})
	if r.Verdict != Worse {
		t.Fatalf("verdict %s (MW p=%.3g, tail p=%.3g, p95 %.0f vs %.0f)", r.Verdict, r.LatencyP, r.TailP, r.CanaryP95, r.StableP95)
	}
}

func TestTailTestQuietWhenSame(t *testing.T) {
	h := fast(5000)
	if p, _ := TailGreater(h, fast(50000), 0.95); p < 0.05 {
		t.Fatalf("identical shapes: tail p = %g", p)
	}
}
