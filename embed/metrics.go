package embed

import (
	"github.com/jrniemiec/embercast/metrics"
	"github.com/prometheus/client_golang/prometheus"
)

// Embed metrics, labelled by model. The counters mirror the stats line.
var (
	postsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "embercast_embed_posts_total",
		Help: "Posts given to Embed.",
	}, []string{"model"})
	shortTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "embercast_embed_short_total",
		Help: "Posts dropped: too little text left after preparing it.",
	}, []string{"model"})
	reusedTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "embercast_embed_reused_total",
		Help: "Posts whose text was embedded recently: no call needed.",
	}, []string{"model"})
	embeddedTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "embercast_embed_embedded_total",
		Help: "Texts sent to the model.",
	}, []string{"model"})
	apiCallsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "embercast_embed_api_calls_total",
		Help: "Batches the model embedded.",
	}, []string{"model"})
	tokensTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "embercast_embed_tokens_total",
		Help: "Tokens the model billed.",
	}, []string{"model"})
	costTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "embercast_embed_cost_usd_total",
		Help: "Dollars the model billed, at the configured price. Counted per call, so work match's page embeddings count too.",
	}, []string{"model"})
	budgetReached = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "embercast_embed_budget_reached",
		Help: "1 while today's embedding spend is at the daily cap: no embedding call until midnight UTC.",
	}, []string{"model"})
	apiErrorsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "embercast_embed_api_errors_total",
		Help: "Failed calls to the model, retried or not.",
	}, []string{"model"})
	batchDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "embercast_embed_batch_duration_seconds",
		Help:    "Time to embed one batch, retries included.",
		Buckets: prometheus.ExponentialBuckets(0.1, 2, 10), // 0.1 s to 51 s
	}, []string{"model"})
)

func init() {
	metrics.Register(postsTotal, shortTotal, reusedTotal, embeddedTotal, apiCallsTotal, tokensTotal, costTotal, budgetReached, apiErrorsTotal, batchDuration)
}

// count adds one Embed call's stats to the metrics.
func count(model string, st Stats) {
	postsTotal.WithLabelValues(model).Add(float64(st.Posts))
	shortTotal.WithLabelValues(model).Add(float64(st.Short))
	reusedTotal.WithLabelValues(model).Add(float64(st.Reused))
	embeddedTotal.WithLabelValues(model).Add(float64(st.Embedded))
	apiCallsTotal.WithLabelValues(model).Add(float64(st.Calls))
	tokensTotal.WithLabelValues(model).Add(float64(st.Tokens))
}
