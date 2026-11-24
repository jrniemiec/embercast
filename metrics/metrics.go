// Package metrics makes every process report to Prometheus the same way: one
// registry, component and env labels on every series, and /metrics plus
// /debug/level on the process's port (SPEC section 9).
//
// Names are embercast_<component>_<what>_<unit>. Labels are small fixed sets
// only: never IDs, titles, URLs or user names, since every distinct value is
// a new series.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

var (
	reg     = prometheus.NewRegistry()
	pending []prometheus.Collector
	wrapped prometheus.Registerer // reg with the component and env labels; nil before Init

	buildInfo = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "embercast_build_info",
		Help: "Always 1; version is the build the process runs.",
	}, []string{"version"})
)

// Register adds collectors to the registry. Before Init, from a package's
// init, they wait for Init to add the labels; after it, from a
// command that alone has these metrics, they are registered at once.
func Register(cs ...prometheus.Collector) {
	if wrapped != nil {
		wrapped.MustRegister(cs...)
		return
	}
	pending = append(pending, cs...)
}

// Init registers the Go runtime and process collectors, the build info and
// everything passed to Register, all labelled with component, the process
// name as the log file is named ("work archive llm.calls"), and env, the
// process's -env (prod, shadow, fallback).
func Init(component, env, version string) {
	wrapped = prometheus.WrapRegistererWith(prometheus.Labels{"component": component, "env": env}, reg)
	wrapped.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}), buildInfo)
	wrapped.MustRegister(pending...)
	buildInfo.WithLabelValues(version).Set(1)
}
