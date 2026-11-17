package classify

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jrniemiec/llm"
)

func TestBudgetCapAndMidnight(t *testing.T) {
	now := time.Date(2026, 11, 17, 23, 0, 0, 0, time.UTC)
	b := &Budget{DailyUSD: 0.001, PriceIn: 1, PriceOut: 1, now: func() time.Time { return now }}
	if err := b.take(context.Background()); err != nil {
		t.Fatal(err)
	}
	b.spend(llm.Usage{InputTokens: 800, OutputTokens: 300}) // $0.0011
	if !b.Exhausted() {
		t.Fatalf("spent %v of %v, not exhausted", b.Spent(), b.DailyUSD)
	}
	if err := b.take(context.Background()); !errors.Is(err, ErrBudget) {
		t.Fatalf("take over the cap = %v, want ErrBudget", err)
	}
	now = now.Add(time.Hour) // midnight UTC
	if b.Exhausted() || b.Spent() != 0 {
		t.Errorf("after midnight: exhausted %v, spent %v", b.Exhausted(), b.Spent())
	}
}

func TestBudgetPerMinuteWaits(t *testing.T) {
	b := &Budget{PerMinute: 2}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if b.take(ctx) != nil || b.take(ctx) != nil {
		t.Fatal("first two calls refused")
	}
	if err := b.take(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("third call in the minute = %v, want it to wait until ctx ends", err)
	}
}

func TestTitleRefusedOverBudget(t *testing.T) {
	f := &fakeLLM{replies: []string{good}}
	c := &Classifier{LLM: f, Timeout: time.Second, Tries: 2, Budget: &Budget{DailyUSD: 1, PriceIn: 1}}
	c.Budget.spend(llm.Usage{InputTokens: 2_000_000})
	_, calls, err := c.Title(context.Background(), TitleInput{Texts: []string{"x"}})
	if !errors.Is(err, ErrBudget) || len(calls) != 0 || len(f.inputs) != 0 {
		t.Errorf("err %v, %d calls, %d sent; want ErrBudget and nothing sent", err, len(calls), len(f.inputs))
	}
}
