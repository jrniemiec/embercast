// Package metrics makes every process report to Prometheus the same way: one
// registry, a component label on every series, and /metrics plus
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

	buildInfo = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "embercast_build_info",
		Help: "Always 1; version is the build the process runs.",
	}, []string{"version"})
)

// Register adds collectors to be registered at Init. Call it from a
// package's init, so its metrics exist before Init adds the component label.
func Register(cs ...prometheus.Collector) {
	pending = append(pending, cs...)
}

// Init registers the Go runtime and process collectors, the build info and
// everything passed to Register, all labelled with component: the process
// name, as the log file is named ("work archive llm.calls").
func Init(component, version string) {
	r := prometheus.WrapRegistererWith(prometheus.Labels{"component": component}, reg)
	r.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}), buildInfo)
	r.MustRegister(pending...)
	buildInfo.WithLabelValues(version).Set(1)
}
