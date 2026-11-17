package event

import (
	"math"
	"time"
)

// rankHalfLife is how fast an event sinks on the Today page once quiet.
const rankHalfLife = 3 * time.Hour

// SetRank scores e for the Today page at now: confirmed above unconfirmed,
// more voices higher, more families higher, quiet events sinking with a 3 h
// half-life. Only the order means anything.
func (e *Event) SetRank(now time.Time) {
	state := map[string]float64{Confirmed: 3, Unconfirmed: 1, Fading: 0.5, Closed: 0}[e.State]
	voices := 0
	for _, s := range e.Sightings {
		voices += s.Voices
	}
	quiet := max(now.Sub(e.LastSeen()), 0)
	decay := math.Pow(0.5, quiet.Hours()/rankHalfLife.Hours())
	e.Rank = state * math.Log1p(float64(voices)) * float64(len(e.Families())) * decay
}
