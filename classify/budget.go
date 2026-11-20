package classify

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/jrniemiec/llm"

	"github.com/jrniemiec/embercast/internal/elog"
)

// Defaults for the classify config section. The cap is ~20 times the
// measured spend (~$0.05 a day for ~300 titles).
const (
	DefaultDailyUSD  = 1.0
	DefaultPerMinute = 30
)

// Price is what a model costs, in dollars per million tokens.
type Price struct {
	In  float64 `json:"in"`
	Out float64 `json:"out"`
}

// DefaultPrices are list prices as of 2026-11, keyed by the model name as
// the provider takes it. gpt-4o-mini's was checked; check the others on the
// provider's pricing page before relying on them.
func DefaultPrices() map[string]Price {
	return map[string]Price{
		"gpt-4o-mini":               {In: 0.15, Out: 0.60},
		"gpt-4.1-mini":              {In: 0.40, Out: 1.60},
		"claude-haiku-4-5-20251001": {In: 1.00, Out: 5.00},
	}
}

// ErrBudget is returned, and no call made, once the day's spend has reached
// the cap. The day is the UTC day; spend resets at midnight UTC.
var ErrBudget = errors.New("classify: daily budget reached")

// Budget caps what a Classifier spends per day and how fast it calls. Spend
// is kept in memory, so a restart starts the day at zero. It is safe for
// concurrent use.
type Budget struct {
	DailyUSD  float64 // 0: no cap
	PerMinute int     // calls per minute; 0: no limit. A call over it waits.
	PriceIn   float64 // dollars per million input tokens; 0: spend is not counted
	PriceOut  float64 // dollars per million output tokens

	mu     sync.Mutex
	day    string      // the UTC day spent is for
	spent  float64     // dollars, today
	warned bool        // "llm budget reached" logged today
	recent []time.Time // call times in the last minute

	now func() time.Time // time.Now; tests replace it
}

func (b *Budget) clock() time.Time {
	if b.now != nil {
		return b.now()
	}
	return time.Now()
}

// rollDay starts a new day's spend at midnight UTC. b.mu must be held.
func (b *Budget) rollDay(now time.Time) {
	if d := now.UTC().Format(time.DateOnly); d != b.day {
		b.day, b.spent, b.warned = d, 0, false
	}
}

// Exhausted reports whether today's cap is reached, so callers can skip
// asking until midnight UTC.
func (b *Budget) Exhausted() bool {
	if b == nil || b.DailyUSD <= 0 {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.rollDay(b.clock())
	reached := b.spent >= b.DailyUSD
	setBudgetReached(reached)
	return reached
}

// Spent returns today's spend in dollars.
func (b *Budget) Spent() float64 {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.rollDay(b.clock())
	return b.spent
}

// take returns ErrBudget if today's cap is reached, else waits until a call
// fits under PerMinute and counts it.
func (b *Budget) take(ctx context.Context) error {
	if b == nil {
		return nil
	}
	for {
		b.mu.Lock()
		now := b.clock()
		b.rollDay(now)
		reached := b.DailyUSD > 0 && b.spent >= b.DailyUSD
		setBudgetReached(reached)
		if reached {
			if !b.warned {
				b.warned = true
				elog.Warn(elog.MsgBudgetReached, "daily_usd", b.DailyUSD, "spent_usd", b.spent)
			}
			b.mu.Unlock()
			return ErrBudget
		}
		for len(b.recent) > 0 && now.Sub(b.recent[0]) >= time.Minute {
			b.recent = b.recent[1:]
		}
		if b.PerMinute <= 0 || len(b.recent) < b.PerMinute {
			b.recent = append(b.recent, now)
			b.mu.Unlock()
			return nil
		}
		wait := b.recent[0].Add(time.Minute).Sub(now)
		b.mu.Unlock()
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// spend adds a call's cost to today's and returns it.
func (b *Budget) spend(u llm.Usage) float64 {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.rollDay(b.clock())
	cost := (float64(u.InputTokens)*b.PriceIn + float64(u.OutputTokens)*b.PriceOut) / 1e6
	b.spent += cost
	return cost
}
