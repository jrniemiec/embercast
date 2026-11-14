package burst

import "math"

// Score measures how far the recent buckets are above the baseline.
type Score struct {
	Ratio float64 // the burst score: recent count over expected count, 0..∞, 1 is normal
	Z     float64 // standard deviations above expected: guards against small numbers looking big
}

// score compares sum, the count of the last cfg.Recent buckets, with what
// the baseline expects for that many buckets. The spread is Poisson (the
// expected count itself) plus the variance the baseline has seen, so a
// noisy key needs a bigger jump.
func score(sum int, b Baseline, cfg Config) Score {
	k := float64(cfg.Recent)
	want := k * max(b.Mean(), cfg.Floor)
	x := float64(sum)
	return Score{
		Ratio: x / want,
		Z:     (x - want) / math.Sqrt(want+k*b.Var()),
	}
}
