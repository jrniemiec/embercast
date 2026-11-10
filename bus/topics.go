package bus

import "time"

// Topic names. One topic carries exactly one message type, so a consumer
// knows what to decode from what it subscribed to — there is no type tag on
// the wire. In code "topic" always means a Kafka topic (SPEC section 0).
const (
	TopicPosts    = "bsky.posts"    // Post, from read bsky
	TopicEdits    = "wiki.edits"    // Edit, from read wiki
	TopicGdelt    = "gdelt.events"  // GdeltEvent, from read gdelt
	TopicClusters = "bsky.clusters" // Cluster, from work cluster
	TopicSpikes   = "wiki.spikes"   // Spike, from work wikiwatch
	TopicEvents   = "events"        // event.Event, from work match
)

// Spec describes how a topic is created. The starting values come from
// SPEC section 5 and are tuned once real volume is known: raise Partitions
// where a consumer cannot keep up, lower Retention where the disk fills.
//
// Partitions is also the ceiling on useful parallelism — a consumer group
// cannot spread one topic across more members than it has partitions.
type Spec struct {
	Name       string
	Partitions int
	Retention  time.Duration
	Compact    bool   // keep the latest message per key instead of expiring
	Key        string // what the partition key is, for the reader of this file
	Producer   string // the subcommand that writes it
}

// Specs lists every topic embercast uses, in pipeline order. topics.sh is
// generated from this, so the broker and the code cannot disagree.
//
// events is compacted: Kafka keeps the newest message per event ID, so web
// can rebuild its whole view by reading the topic from the beginning
// (SPEC section 5). Retention on a compacted topic bounds how long a deleted
// key's tombstone survives, not the events themselves.
var Specs = []Spec{
	{TopicPosts, 6, 3 * 24 * time.Hour, false, "author DID", "read bsky"},
	{TopicEdits, 3, 3 * 24 * time.Hour, false, "page title", "read wiki"},
	{TopicGdelt, 1, 7 * 24 * time.Hour, false, "GDELT event ID", "read gdelt"},
	{TopicClusters, 1, 7 * 24 * time.Hour, false, "cluster ID", "work cluster"},
	{TopicSpikes, 1, 7 * 24 * time.Hour, false, "page title", "work wikiwatch"},
	{TopicEvents, 1, 30 * 24 * time.Hour, true, "event ID", "work match"},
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

// Consumer groups. One group per job, named after the subcommand, so Kafka
// tracks each job's offsets separately and two jobs reading the same topic do
// not steal each other's messages.
const (
	GroupEmbed     = "embercast.embed"
	GroupCluster   = "embercast.cluster"
	GroupWikiwatch = "embercast.wikiwatch"
	GroupMatch     = "embercast.match"
	GroupArchive   = "embercast.archive"
	GroupWeb       = "embercast.web"
)

/* 
┌───────────────┬─────────────┬─────────────────┐
│     Topic     │    Type     │   Defined in    │
├───────────────┼─────────────┼─────────────────┤
│ bsky.posts    │ Post        │ bus/messages.go │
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
