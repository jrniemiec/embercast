package burst

import (
	"math"
	"time"
)

// Baseline is a key's normal count per bucket and how much it varies: an
// exponentially weighted moving average and variance. A new key starts at
// zero; score lifts that to Config.Floor.
type Baseline struct {
	alpha float64 // weight of each new bucket
	mean  float64
	vari  float64
}

// NewBaseline returns a Baseline for buckets of width that moves half way
// to a new level in halfLife.
func NewBaseline(width, halfLife time.Duration) Baseline {
	return Baseline{alpha: 1 - math.Exp2(-float64(width)/float64(halfLife))}
}

// Update adds one closed bucket's count.
func (b *Baseline) Update(x float64) {
	d := x - b.mean
	b.mean += b.alpha * d
	b.vari = (1 - b.alpha) * (b.vari + b.alpha*d*d)
}

// Mean returns the normal count per bucket.
func (b Baseline) Mean() float64 { return b.mean }

// Var returns the variance of the count per bucket.
func (b Baseline) Var() float64 { return b.vari }
