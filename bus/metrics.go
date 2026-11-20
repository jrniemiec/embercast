package bus

import (
	"github.com/jrniemiec/embercast/metrics"
	"github.com/prometheus/client_golang/prometheus"
)

// Every worker reads and writes through Consumer and Producer, so these
// cover them all.
var (
	consumedTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "embercast_bus_consumed_total",
		Help: "Records returned by Poll.",
	}, []string{"topic", "group"})
	consumerLag = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "embercast_bus_consumer_lag_messages",
		Help: "Records in the topic not yet polled, summed over this member's partitions; updated at each poll that returns records.",
	}, []string{"topic", "group"})
	pollErrorsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "embercast_bus_poll_errors_total",
		Help: "Fetch errors returned by Poll.",
	}, []string{"topic", "group"})
	producedTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "embercast_bus_produced_total",
		Help: "Records Kafka acknowledged.",
	}, []string{"topic"})
	produceErrorsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "embercast_bus_produce_errors_total",
		Help: "Records whose delivery failed, dropped bad records included.",
	}, []string{"topic"})
)

func init() {
	metrics.Register(consumedTotal, consumerLag, pollErrorsTotal, producedTotal, produceErrorsTotal)
}
