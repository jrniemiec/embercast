package web

import (
	"github.com/jrniemiec/embercast/metrics"
	"github.com/prometheus/client_golang/prometheus"
)

// Web metrics. route is the mux pattern that served the request ("GET
// /event/{id}"), or "none" when no pattern matched: never the URL itself.
var (
	requestsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "embercast_web_requests_total",
		Help: "Requests served, by route and HTTP status code.",
	}, []string{"route", "code"})
	requestDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "embercast_web_request_duration_seconds",
		Help:    "Time to serve a request; not kept for the SSE stream, which stays open.",
		Buckets: prometheus.ExponentialBuckets(0.001, 4, 7), // 1 ms to 4 s
	}, []string{"route"})
	pagesConnected = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "embercast_web_pages_connected",
		Help: "Open pages: SSE streams connected.",
	}, nil) // a vec, so only web shows it
)

func init() {
	metrics.Register(requestsTotal, requestDuration, pagesConnected)
}
