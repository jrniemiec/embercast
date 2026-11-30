package bus

import (
	"strconv"
	"time"
)

// Topic names. One topic carries exactly one message type, so a consumer
// knows what to decode from what it subscribed to — there is no type tag on
// the wire. In code "topic" always means a Kafka topic (SPEC section 0).
const (
	TopicPosts    = "bsky.posts"    // Post, from read bsky
	TopicVectors  = "bsky.vectors"  // Vector, from work embed
	TopicEdits    = "wiki.edits"    // Edit, from read wiki
	TopicGdelt    = "gdelt.events"  // GdeltEvent, from read gdelt
	TopicClusters = "bsky.clusters" // Cluster, from work cluster
	TopicSpikes   = "wiki.spikes"   // Spike, from work wikiwatch
	TopicEvents   = "events"        // event.Event, from work match
	TopicLLMCalls = "llm.calls"     // LLMCall, from every process that calls an LLM
)

// The shadow chain for nomic-embed-text: work embed and work cluster run a
// second time with -in/-out (local/embercast-embed-switch.md).
const (
	TopicVectorsNomic  = "bsky.vectors.nomic"  // Vector, from work embed with nomic-embed-text
	TopicClustersNomic = "bsky.clusters.nomic" // Cluster, from work cluster on those vectors
)

// Spec describes how a topic is created. The starting values come from
// SPEC section 5 and are tuned once real volume is known: raise Partitions
// where a consumer cannot keep up, lower Retention where the disk fills.
//
// Partitions is also the ceiling on useful parallelism — a consumer group
// cannot spread one topic across more members than it has partitions.
type Spec struct {
	Name       string
	Partitions int32
	Replicas   int16 // 1: one broker. Must rise before this runs on a cluster.
	Retention  time.Duration
	Compact    bool   // keep the latest message per key instead of expiring
	Key        string // what the partition key is, for the reader of this file
	Producer   string // the subcommand that writes it
}

// Kafka topic configuration keys. Kafka carries topic configs as untyped
// string pairs, and no Go client defines constants for them, so they are
// named here once (Java's client has TopicConfig.* for the same strings).
const (
	cfgRetentionMs   = "retention.ms"
	cfgCleanupPolicy = "cleanup.policy"
)

// Specs lists every topic embercast uses, in pipeline order. topics.sh is
// generated from this, so the broker and the code cannot disagree.
//
// events is compacted: Kafka keeps the newest message per event ID, so web
// can rebuild its whole view by reading the topic from the beginning
// (SPEC section 5). With cleanup.policy=compact alone, Kafka ignores
// retention.ms: the newest message per event is kept forever (a deleted
// key's tombstone lasts delete.retention.ms, default 1 day). Compaction
// only rewrites closed segments, and a segment closes after 7 days or 1 GB
// by default, so until then every version of an event is still in the
// topic; readers keep the last message per ID.
var Specs = []Spec{
	{TopicPosts, 6, 1, 3 * 24 * time.Hour, false, "author DID", "read bsky"},
	// One day: vectors are recomputed from the archived text when needed,
	// and cluster only looks at a recent window.
	{TopicVectors, 6, 1, 24 * time.Hour, false, "author DID", "work embed"},
	{TopicEdits, 3, 1, 3 * 24 * time.Hour, false, "page title", "read wiki"},
	{TopicGdelt, 1, 1, 7 * 24 * time.Hour, false, "GDELT event ID", "read gdelt"},
	{TopicClusters, 1, 1, 7 * 24 * time.Hour, false, "cluster ID", "work cluster"},
	{TopicSpikes, 1, 1, 7 * 24 * time.Hour, false, "page title", "work wikiwatch"},
	// The nomic-embed-text shadow chain, kept as production's.
	{TopicVectorsNomic, 6, 1, 24 * time.Hour, false, "author DID", "work embed -out"},
	{TopicClustersNomic, 1, 1, 7 * 24 * time.Hour, false, "cluster ID", "work cluster -out"},
	{TopicEvents, 1, 1, 30 * 24 * time.Hour, true, "event ID", "work match"},
	// Kept a week: work archive copies it to llm_calls, which is kept forever.
	{TopicLLMCalls, 1, 1, 7 * 24 * time.Hour, false, "what the call was about (cluster ID)", "work cluster"},
}

// SpecFor returns the Spec for a topic name.
func SpecFor(name string) (Spec, bool) {
	for _, s := range Specs {
		if s.Name == name {
			return s, true
		}
	}
	return Spec{}, false
}

// Names returns every topic name, for topics.sh and for the archive, which
// consumes all of them.
func Names() []string {
	out := make([]string, len(Specs))
	for i, s := range Specs {
		out[i] = s.Name
	}
	return out
}

// RetentionMs renders Retention the way Kafka's retention.ms expects it.
func (s Spec) RetentionMs() int64 { return s.Retention.Milliseconds() }

// CleanupPolicy renders Kafka's cleanup.policy for this topic.
func (s Spec) CleanupPolicy() string {
	if s.Compact {
		return "compact"
	}
	return "delete"
}

// Configs renders the topic's Kafka configuration. Partitions and Replicas
// are not here: CreateTopics takes those as typed arguments, not as configs.
func (s Spec) Configs() map[string]string {
	return map[string]string{
		cfgRetentionMs:   strconv.FormatInt(s.RetentionMs(), 10),
		cfgCleanupPolicy: s.CleanupPolicy(),
	}
}

// Consumer groups. One group per job, named after the subcommand, so Kafka
// tracks each job's offsets separately and two jobs reading the same topic do
// not steal each other's messages. Cluster, wikiwatch, match and web join no
// group (NewReaderSince): their names only label the readers in the metrics.
const (
	GroupEmbed        = "embercast.embed"
	GroupCluster      = "embercast.cluster"
	GroupWikiwatch    = "embercast.wikiwatch"
	GroupMatch        = "embercast.match"
	GroupArchive      = "embercast.archive"       // bsky.posts
	GroupArchiveEdits = "embercast.archive.edits" // wiki.edits: its own group, so starting or stopping one archive never rebalances the other
	GroupArchiveCalls = "embercast.archive.calls" // llm.calls
	GroupWeb          = "embercast.web"
)

/*
┌───────────────┬─────────────┬─────────────────┐
│     Topic     │    Type     │   Defined in    │
├───────────────┼─────────────┼─────────────────┤
│ bsky.posts    │ Post        │ bus/messages.go │
├───────────────┼─────────────┼─────────────────┤
│ bsky.vectors  │ Vector      │ bus/messages.go │
├───────────────┼─────────────┼─────────────────┤
│ wiki.edits    │ Edit        │ bus/messages.go │
├───────────────┼─────────────┼─────────────────┤
│ gdelt.events  │ GdeltEvent  │ bus/messages.go │
├───────────────┼─────────────┼─────────────────┤
│ bsky.clusters │ Cluster     │ bus/messages.go │
├───────────────┼─────────────┼─────────────────┤
│ wiki.spikes   │ Spike       │ bus/messages.go │
├───────────────┼─────────────┼─────────────────┤
│ events        │ event.Event │ event/          │
└───────────────┴─────────────┴─────────────────┘
*/
