package analyzer

import (
	"math"
	"math/big"
	"sort"
	"testing"
)

func near(t *testing.T, name string, got, want, tol float64) {
	t.Helper()
	if math.Abs(got-want) > tol {
		t.Errorf("%s = %.6g, want %.6g (±%g)", name, got, want, tol)
	}
}

// Fisher's "lady tasting tea": 3 of 4 right vs 1 of 4; one-sided p = 17/70.
func TestFisherTeaTasting(t *testing.T) {
	near(t, "p", FisherGreater(3, 4, 1, 4), 17.0/70, 1e-12)
}

// Fisher against exact big-integer counting.
func TestFisherMatchesExactCounting(t *testing.T) {
	cases := [][4]int64{{5, 40, 1, 900}, {2, 20, 3, 500}, {0, 50, 4, 950}, {7, 100, 7, 100}}
	for _, c := range cases {
		ce, cn, se, sn := c[0], c[1], c[2], c[3]
		total, errs := cn+sn, ce+se
		num := new(big.Int)
		for k := ce; k <= min(cn, errs); k++ {
			term := new(big.Int).Mul(new(big.Int).Binomial(errs, k), new(big.Int).Binomial(total-errs, cn-k))
			num.Add(num, term)
		}
		want, _ := new(big.Rat).SetFrac(num, new(big.Int).Binomial(total, cn)).Float64()
		near(t, "fisher", FisherGreater(ce, cn, se, sn), want, 1e-9)
	}
}

// 30/1000 vs 10/1000: pooled 0.02, z = 0.02 / sqrt(0.02·0.98·0.002) = 3.1944, p ≈ 7.00e-4.
func TestTwoProportionZ(t *testing.T) {
	near(t, "p", ErrorRateP(30, 1000, 10, 1000), 7.004e-4, 0.02e-4)
}

func TestErrorRatePEdgeCases(t *testing.T) {
	near(t, "no errors anywhere", ErrorRateP(0, 500, 0, 9000), 1, 0)
	near(t, "no canary traffic", ErrorRateP(0, 0, 5, 9000), 1, 0)
	if p := ErrorRateP(0, 500, 50, 9000); p < 0.5 {
		t.Errorf("canary better than stable gave p=%g", p)
	}
	// Small counts route to Fisher.
	near(t, "small counts", ErrorRateP(3, 4, 1, 4), 17.0/70, 1e-12)
}

func TestQuantileLikePrometheus(t *testing.T) {
	h := Histogram{Bounds: []float64{10, 20, math.Inf(1)}, Counts: []float64{50, 50, 0}}
	near(t, "p95", h.Quantile(0.95), 19, 1e-9) // rank 95 is 45/50 into (10, 20]
	near(t, "p50", h.Quantile(0.5), 10, 1e-9)
	inf := Histogram{Bounds: []float64{10, 20, math.Inf(1)}, Counts: []float64{0, 0, 10}}
	near(t, "+Inf bucket", inf.Quantile(0.95), 20, 0)
	if !math.IsNaN((Histogram{}).Quantile(0.95)) {
		t.Error("empty histogram should give NaN")
	}
}

// U from histograms must equal U from midranks of the expanded observations.
func TestMannWhitneyUMatchesRanks(t *testing.T) {
	canary := Histogram{Bounds: []float64{5, 10, 25, 50, math.Inf(1)}, Counts: []float64{1, 4, 6, 3, 1}}
	stable := Histogram{Bounds: canary.Bounds, Counts: []float64{6, 9, 4, 1, 0}}

	type obs struct {
		bucket int
		canary bool
	}
	var all []obs
	for i := range canary.Counts {
		for j := 0; j < int(canary.Counts[i]); j++ {
			all = append(all, obs{i, true})
		}
		for j := 0; j < int(stable.Counts[i]); j++ {
			all = append(all, obs{i, false})
		}
	}
	sort.Slice(all, func(a, b int) bool { return all[a].bucket < all[b].bucket })
	// Midranks for ties.
	rankSum := 0.0
	for i := 0; i < len(all); {
		j := i
		for j < len(all) && all[j].bucket == all[i].bucket {
			j++
		}
		mid := float64(i+1+j) / 2
		for k := i; k < j; k++ {
			if all[k].canary {
				rankSum += mid
			}
		}
		i = j
	}
	n1 := canary.Total()
	wantU := rankSum - n1*(n1+1)/2

	u, mean, variance := mannWhitneyU(canary, stable)
	near(t, "U", u, wantU, 1e-9)
	near(t, "mean", mean, n1*stable.Total()/2, 1e-9)
	if variance <= 0 || variance >= n1*stable.Total()*(n1+stable.Total()+1)/12 {
		t.Errorf("tie-corrected variance %g should be positive and below the no-ties variance", variance)
	}
}

func TestMannWhitneyDirections(t *testing.T) {
	b := []float64{5, 10, 25, 50, 100, math.Inf(1)}
	same := Histogram{Bounds: b, Counts: []float64{100, 300, 400, 150, 50, 0}}
	slower := Histogram{Bounds: b, Counts: []float64{10, 50, 150, 300, 400, 90}}
	if p := MannWhitneyGreater(same, same); p < 0.4 {
		t.Errorf("identical distributions: p=%g, want ≈0.5", p)
	}
	if p := MannWhitneyGreater(slower, same); p > 1e-6 {
		t.Errorf("slower canary: p=%g, want tiny", p)
	}
	if p := MannWhitneyGreater(same, slower); p < 0.99 {
		t.Errorf("faster canary: p=%g, want ≈1", p)
	}
}
