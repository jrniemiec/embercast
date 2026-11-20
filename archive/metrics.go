package archive

import (
	"github.com/jrniemiec/embercast/metrics"
	"github.com/prometheus/client_golang/prometheus"
)

// Archive metrics, labelled by topic. The counters mirror the stats line.
var (
	recordsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "embercast_archive_records_total",
		Help: "Records given to the writer.",
	}, []string{"topic"})
	skippedTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "embercast_archive_skipped_total",
		Help: "Records skipped: they did not decode.",
	}, []string{"topic"})
	filesWrittenTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "embercast_archive_files_written_total",
		Help: "Parquet files finished, put in place and committed.",
	}, []string{"topic"})
	openFiles = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "embercast_archive_open_files",
		Help: "Files being written: one per partition with records not yet in a finished file.",
	}, []string{"topic"})
)

func init() {
	metrics.Register(recordsTotal, skippedTotal, filesWrittenTotal, openFiles)
}
