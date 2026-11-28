package main

import (
	"time"

	"github.com/jrniemiec/embercast/metrics"
	"github.com/prometheus/client_golang/prometheus"
)

// Metrics of the work commands whose counting lives here. Each command
// registers its own set when it starts, so a process shows only its own.
// The counters mirror the stats line; the gauges are set after each poll.

func counter(name, help string) prometheus.Counter {
	return prometheus.NewCounter(prometheus.CounterOpts{Name: name, Help: help})
}

func gauge(name, help string) prometheus.Gauge {
	return prometheus.NewGauge(prometheus.GaugeOpts{Name: name, Help: help})
}

// lagSeconds is how far clock, the newest post or edit time seen, is behind
// now; 0 before the first one.
func lagSeconds(clock time.Time) float64 {
	if clock.IsZero() {
		return 0
	}
	return time.Since(clock).Seconds()
}

var (
	clusterPosts     = counter("embercast_cluster_posts_total", "Posts added to a cluster.")
	clusterCreated   = counter("embercast_cluster_created_total", "Clusters started by a post that joined none.")
	clusterEvicted   = counter("embercast_cluster_evicted_total", "Clusters dropped after their posts aged out.")
	clusterPublished = counter("embercast_cluster_published_total", "Messages written to the clusters topic.")
	clusterBad       = counter("embercast_cluster_bad_total", "Vectors skipped: undecodable or of the wrong length.")
	clusterOffFocus  = counter("embercast_cluster_off_focus_total", "Posts a focus area's cluster skipped: no keyword or domain of the area.")
	clusterTitled    = counter("embercast_cluster_titled_total", "Clusters that got a title.")
	clusterClusters  = gauge("embercast_cluster_clusters", "Clusters held.")
	clusterRising    = gauge("embercast_cluster_rising", "Clusters rising.")
	clusterLag       = gauge("embercast_cluster_event_lag_seconds", "Now minus the newest post time seen.")
	clusterAdd       = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "embercast_cluster_add_duration_seconds",
		Help:    "Time to add one post to its cluster.",
		Buckets: prometheus.ExponentialBuckets(0.0001, 2, 12), // 0.1 ms to 205 ms
	})
)

func registerClusterMetrics() {
	metrics.Register(clusterPosts, clusterCreated, clusterEvicted, clusterPublished, clusterBad, clusterOffFocus, clusterTitled,
		clusterClusters, clusterRising, clusterLag, clusterAdd)
}

var (
	wikiEdits     = counter("embercast_wikiwatch_edits_total", "Edits read.")
	wikiKept      = counter("embercast_wikiwatch_kept_total", "Edits counted for their page.")
	wikiDropped   = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "embercast_wikiwatch_dropped_total", Help: "Edits not counted, by reason."}, []string{"reason"})
	wikiEvicted   = counter("embercast_wikiwatch_evicted_total", "Pages dropped after their edits aged out.")
	wikiPublished = counter("embercast_wikiwatch_published_total", "Messages written to the spikes topic.")
	wikiBad       = counter("embercast_wikiwatch_bad_total", "Undecodable edit messages.")
	wikiFetches   = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "embercast_wikiwatch_fetches_total", Help: "Page summary fetches, by result (ok, failed)."}, []string{"result"})
	wikiPages     = gauge("embercast_wikiwatch_pages", "Pages tracked.")
	wikiSpiking   = gauge("embercast_wikiwatch_spiking", "Pages spiking.")
	wikiLag       = gauge("embercast_wikiwatch_event_lag_seconds", "Now minus the newest edit time seen.")
)

func registerWikiwatchMetrics() {
	metrics.Register(wikiEdits, wikiKept, wikiDropped, wikiEvicted, wikiPublished, wikiBad, wikiFetches,
		wikiPages, wikiSpiking, wikiLag)
}

var (
	matchSightings = counter("embercast_match_sightings_total", "Clusters and spikes placed into events.")
	matchWaiting   = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "embercast_match_waiting_total", Help: "Messages skipped until their next version: untitled clusters, unsummarized spikes."}, []string{"reason"})
	matchOpened    = counter("embercast_match_opened_total", "Sightings that opened an event.")
	matchJoined    = counter("embercast_match_joined_total", "Sightings that joined an event.")
	matchHeld      = counter("embercast_match_held_total", "Sightings held back from opening an event.")
	matchMerged    = counter("embercast_match_merged_total", "Events merged into another.")
	matchPublished = counter("embercast_match_published_total", "Messages written to the events topic.")
	matchUnchanged = counter("embercast_match_unchanged_total", "Event updates not published: same as the last one.")
	matchBad       = counter("embercast_match_bad_total", "Undecodable messages.")
	matchEmbeds    = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "embercast_match_embed_calls_total", Help: "Page embedding calls, by result (ok, failed)."}, []string{"result"})
	matchEmbedTok  = counter("embercast_match_embed_tokens_total", "Tokens billed for page embeddings.")
	matchSummaries = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "embercast_match_summaries_total", Help: "Event summaries asked for, by result (ok, failed)."}, []string{"result"})
	matchEvents    = gauge("embercast_match_events", "Events in the window, open or not yet closed.")
	matchLag       = gauge("embercast_match_event_lag_seconds", "Now minus the newest cluster or spike time seen.")
)

func registerMatchMetrics() {
	metrics.Register(matchSightings, matchWaiting, matchOpened, matchJoined, matchHeld, matchMerged, matchPublished,
		matchUnchanged, matchBad, matchEmbeds, matchEmbedTok, matchSummaries, matchEvents, matchLag)
}

var watchAlerts = counter("embercast_watch_alerts_sent_total", "Alerts printed, and shown when notify is on.")

func registerWatchMetrics() { metrics.Register(watchAlerts) }
