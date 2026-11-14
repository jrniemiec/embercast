package burst

// Change is what one closed bucket did to a key's burst.
type Change int

const (
	Quiet    Change = iota // no burst
	Start                  // a burst began with this bucket
	Continue               // a burst is still on
	End                    // a burst ended with this bucket
)

func (c Change) String() string {
	switch c {
	case Start:
		return "start"
	case Continue:
		return "continue"
	case End:
		return "end"
	}
	return "quiet"
}

// Detector turns scores into burst start and end, with hysteresis: a burst
// starts high (StartRatio, StartZ, MinCount) and ends only after EndAfter
// buckets in a row below EndRatio, so it does not flicker at the edge.
type Detector struct {
	cfg Config
	on  bool
	low int // buckets in a row below EndRatio while on
}

// Step takes one closed bucket's score and the recent count.
func (d *Detector) Step(s Score, count int) Change {
	if !d.on {
		if s.Ratio >= d.cfg.StartRatio && s.Z >= d.cfg.StartZ && count >= d.cfg.MinCount {
			d.on, d.low = true, 0
			return Start
		}
		return Quiet
	}
	if s.Ratio >= d.cfg.EndRatio {
		d.low = 0
		return Continue
	}
	d.low++
	if d.low >= d.cfg.EndAfter {
		d.on = false
		return End
	}
	return Continue
}
