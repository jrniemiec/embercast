package source

import (
	"github.com/jrniemiec/embercast/metrics"
	"github.com/prometheus/client_golang/prometheus"
)

// Reader metrics, labelled by source (bsky, wiki). The counters mirror the
// stats line: items read, kept, dropped by reason, clamped.
var (
	itemsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "embercast_reader_items_total",
		Help: "Events read from the stream, kept or dropped.",
	}, []string{"source"})
	keptTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "embercast_reader_kept_total",
		Help: "Events that passed the filter and were written.",
	}, []string{"source"})
	droppedTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "embercast_reader_dropped_total",
		Help: "Events the filter dropped, by reason.",
	}, []string{"source", "reason"})
	clampedTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "embercast_reader_clamped_total",
		Help: "Kept events whose created time was replaced by the stream time.",
	}, []string{"source"})
	connected = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "embercast_reader_connected",
		Help: "1 while a stream connection is open, 0 between connections.",
	}, []string{"source"})
	reconnectsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "embercast_reader_reconnects_total",
		Help: "Connections that ended and were retried.",
	}, []string{"source"})
	lastItemTime = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "embercast_reader_last_item_timestamp_seconds",
		Help: "Stream time of the newest event read, as a Unix time.",
	}, []string{"source"})
	lostSecondsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "embercast_reader_lost_seconds_total",
		Help: "Stream time skipped by resumes that lost more than the warn threshold.",
	}, []string{"source"})
)

func init() {
	metrics.Register(itemsTotal, keptTotal, droppedTotal, clampedTotal, connected, reconnectsTotal, lastItemTime, lostSecondsTotal)
}
