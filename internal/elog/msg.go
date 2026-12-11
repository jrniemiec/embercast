package elog

// Fixed log messages. Every entry uses one of these, never a formatted
// string, so one grep finds every occurrence across every process:
//
//	jq 'select(.msg == "event confirmed")' ~/.embercast/logs/*.jsonl
//
// Keep them lower case, present tense where it reads naturally, and stable:
// a dashboard or alert may match on the text.
const (
	// Process lifecycle.
	MsgStarted      = "started"
	MsgStopping     = "stopping"
	MsgStopped      = "stopped"
	MsgConfigLoaded = "config loaded"
	MsgLockHeld     = "runlock held by another process"
	MsgLevelChanged = "log level changed"
	MsgStats        = "stats" // the 60-second line each worker writes

	// Metrics.
	MsgMetricsServing = "metrics serving" // carries addr
	MsgMetricsOff     = "metrics off"     // no port for this process; carries reason
	MsgMetricsFailed  = "metrics failed"  // the /metrics server stopped or could not listen

	// Sources. MsgResumed carries Gap: how much time the reader was away,
	// which is the number that decides whether data was lost (SPEC section 8).
	MsgConnected    = "source connected"
	MsgDisconnected = "source disconnected"
	MsgReconnecting = "source reconnecting"
	MsgFailover     = "source failover" // moving to the next host; carries url, to, failures
	MsgResumed      = "source resumed"
	MsgCursorLoaded = "cursor loaded"
	MsgCursorSaved  = "cursor saved"
	MsgItemRead     = "item read"
	MsgItemDropped  = "item dropped by filter"

	// Kafka.
	MsgPublished  = "message published"
	MsgConsumed   = "message consumed"
	MsgPublishErr = "publish failed"
	MsgConsumeErr = "consume failed"
	MsgLagHigh    = "consumer lag high"

	// Embedding and clustering.
	MsgEmbedded       = "batch embedded"
	MsgEmbedRetry     = "embedding call retrying" // rate limit, 5xx or network; carries retry_in
	MsgDuplicate      = "duplicate text skipped"
	MsgClusterCreated = "cluster created"
	MsgClusterRising  = "cluster rising"
	MsgClusterEnded   = "cluster ended"    // stopped rising; carries rose_for
	MsgReplayStarted  = "replay started"   // work cluster reading bsky.vectors again from since
	MsgCaughtUp       = "replay caught up" // replay reached the live edge; publishing starts
	MsgClusterMerged  = "clusters merged"
	MsgClusterEvicted = "cluster evicted"
	MsgClusterTitled  = "cluster titled"
	MsgTitleFailed    = "cluster title failed" // every try failed; carries calls, tries

	// Wikipedia.
	MsgSpikeDetected = "page spike detected"
	MsgSpikeEnded    = "page spike ended" // stopped spiking; carries spiked_for
	MsgPageFetched   = "page fetched"

	// Matching and events. "ember" is product vocabulary only (SPEC section 0),
	// so these say what the state machine says.
	MsgEventOpened     = "event opened" // unconfirmed: one family has seen it
	MsgEventConfirmed  = "event confirmed"
	MsgEventFading     = "event fading"
	MsgEventClosed     = "event closed"
	MsgEventExpired    = "event expired unconfirmed"
	MsgEventMerged     = "events merged"
	MsgStaleClosed     = "stale events closed"  // open on the events topic, not held after the replay
	MsgEventSummarized = "event summarized"     // the LLM wrote title and summary from all sightings
	MsgSummaryFailed   = "event summary failed" // every try failed; carries calls
	MsgMatched         = "sighting matched"
	MsgNearMiss        = "sighting below match threshold"
	MsgLateSighting    = "sighting too late to count"

	// LLM.
	MsgLLMCall       = "llm call"
	MsgLLMInvalid    = "llm reply failed validation"
	MsgLLMCached     = "llm reply served from cache"
	MsgBudgetReached = "llm budget reached"
	MsgEmbedBudget   = "embedding budget reached" // no embedding call until midnight UTC; carries daily_usd, spent_usd
	MsgAlertSent     = "alert sent"               // embercast watch: carries component_alerted and text

	// Web.
	MsgServing          = "web serving"       // carries addr
	MsgPageConnected    = "page connected"    // an SSE stream opened; carries pages, remote
	MsgPageDisconnected = "page disconnected" //
	MsgPageDropped      = "page dropped"      // its SSE queue was full; the browser reconnects
	MsgRenderFailed     = "render failed"     // carries template
	MsgRequestServed    = "request served"    // one per HTTP request; an SSE stream's when it closes

	// Archive and evals.
	MsgFileWritten   = "archive file written"
	MsgFileDiscarded = "archive file discarded" // its partition moved to another member
	MsgTempRemoved   = "archive temp files removed"
	MsgCompacted     = "archive compacted"
	MsgEvalDone      = "eval finished"
	MsgBenchModel    = "bench model scored"   // embercast bench embed: one model; carries model and its measures
	MsgBenchFailed   = "bench model failed"   // the model's server is down or a call failed; the run goes on
	MsgBenchCached   = "bench vectors reused" // vectors from an earlier run's file; carries path
)

// Attribute keys. Shared so that a field means the same thing in every
// process and a Grafana or jq query written once keeps working.
//
// These are log fields, not metric labels: IDs, titles and URLs belong here
// but never on a metric (SPEC section 9).
const (
	Component = "component" // "read bsky", "work cluster", "web"
	Env       = "env"       // the -env label: prod, shadow, fallback
	PID       = "pid"
	Version   = "version"
	LevelKey  = "level_set" // not "level": slog owns that key

	Source  = "source" // bsky | wiki | gdelt
	Topic   = "topic"  // a Kafka topic, always
	Group   = "group"  // consumer group
	Key     = "key"    // partition key
	Offset  = "offset"
	Lag     = "lag"
	Gap     = "gap"  // how long a reader was disconnected
	Lost    = "lost" // stream time skipped on resume; above seconds means data is gone
	Cursor  = "cursor"
	Count   = "count"
	Dropped = "dropped"
	Reason  = "reason"
	Err     = "err"
	Took    = "took" // a duration

	Cluster  = "cluster"  // cluster ID
	Page     = "page"     // Wikipedia page title
	Event    = "event"    // event ID
	Sighting = "sighting" // sighting ID
	State    = "state"    // unconfirmed | confirmed | fading | closed
	Family   = "family"   // social | encyclopedia | news | official
	Category = "category"
	Title    = "title"
	Burst    = "burst" // burst score
	Score    = "score" // match score; never bare elsewhere
	Rank     = "rank"
	Posts    = "posts"
	Authors  = "authors"
	Edits    = "edits"
	Editors  = "editors"

	Model   = "model"
	Prompt  = "prompt" // prompt version, e.g. "title-v1"
	Job     = "job"    // title | edit | summary
	Tokens  = "tokens"
	Cost    = "cost"
	Path    = "path" // a file the process wrote
	Records = "records"

	// Web requests.
	Method    = "method"
	URL       = "url"     // path and query, as requested
	Status    = "status"  // HTTP status code
	Bytes     = "bytes"   // response body size
	Remote    = "remote"  // client IP; on the public listener, the visitor's as the proxy forwards it
	Public    = "public"  // served by the public listener (Tailscale Funnel)
	User      = "user"    // the name a public visitor gave (&user=); anonymous without one
	Visitor   = "visitor" // a public visitor's random ID, from the cookie the notice sets; empty before
	UserAgent = "user_agent"
	Referer   = "referer"
)
