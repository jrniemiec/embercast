package classify

import (
	"github.com/jrniemiec/embercast/metrics"
	"github.com/prometheus/client_golang/prometheus"
)

// LLM metrics, labelled by model ("openai:gpt-4o-mini") and llm_job
// ("title"): Prometheus keeps the label job for the scrape job.
var (
	llmCallsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "embercast_llm_calls_total",
		Help: "LLM calls by result: ok, failed (an error or a reply that failed validation), refused (budget reached, no call made).",
	}, []string{"model", "llm_job", "result"})
	llmTokensTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "embercast_llm_tokens_total",
		Help: "Tokens billed, by direction: in (prompt), out (reply).",
	}, []string{"model", "llm_job", "direction"})
	llmCostTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "embercast_llm_cost_usd_total",
		Help: "Dollars spent, at the configured prices.",
	}, []string{"model", "llm_job"})
	llmCallDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "embercast_llm_call_duration_seconds",
		Help:    "Time of one LLM call.",
		Buckets: prometheus.ExponentialBuckets(0.25, 2, 8), // 0.25 s to 32 s
	}, []string{"model", "llm_job"})
	// A vec with no labels, so only a process with a budget shows it: every
	// process runs the same binary, and with it this package's init.
	llmBudgetReached = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "embercast_llm_budget_reached",
		Help: "1 while today's spend is at the daily cap: calls are refused until midnight UTC.",
	}, nil)
)

func init() {
	metrics.Register(llmCallsTotal, llmTokensTotal, llmCostTotal, llmCallDuration, llmBudgetReached)
}

// countCall adds one call to the metrics; cost is in dollars.
func countCall(c Call, cost float64) {
	result := "ok"
	if c.Err != "" {
		result = "failed"
	}
	llmCallsTotal.WithLabelValues(c.Model, c.Job, result).Inc()
	llmTokensTotal.WithLabelValues(c.Model, c.Job, "in").Add(float64(c.Usage.InputTokens))
	llmTokensTotal.WithLabelValues(c.Model, c.Job, "out").Add(float64(c.Usage.OutputTokens))
	llmCostTotal.WithLabelValues(c.Model, c.Job).Add(cost)
	llmCallDuration.WithLabelValues(c.Model, c.Job).Observe(c.Took.Seconds())
}

func setBudgetReached(reached bool) {
	v := 0.0
	if reached {
		v = 1
	}
	llmBudgetReached.WithLabelValues().Set(v)
}
