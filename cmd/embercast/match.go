package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"slices"
	"syscall"
	"time"

	"github.com/jrniemiec/embercast/bus"
	"github.com/jrniemiec/embercast/classify"
	"github.com/jrniemiec/embercast/embed"
	"github.com/jrniemiec/embercast/event"
	"github.com/jrniemiec/embercast/internal/config"
	"github.com/jrniemiec/embercast/internal/elog"
	"github.com/jrniemiec/embercast/match"
	"github.com/jrniemiec/embercast/source"
)

const matchUsage = `usage: embercast work match [flags]

Turns rising clusters (-in) and spiking pages (-spikes) into events, and
publishes every change to -out (-sink=kafka) or prints it (-sink=stdout),
until Ctrl-C or SIGTERM. -in, -spikes and -group are required, and -out
with -sink=kafka.

Each titled cluster or spiking page is a sighting; untitled clusters are
skipped, and so is a page's first message without its first lines (they
follow within seconds; a page whose fetch failed is placed at its next
message, by title). A cluster's vector is its centroid; a page's is the
embedding of its title and first lines (%s), made once.

A sighting of a cluster or page an open event already holds updates that
event. Otherwise it joins the most similar open event within %s
(event.open_window) that passes the rule and started at most that long
before it; else it opens a new event, so a long story becomes one event
per open_window. A
cluster joins an event at least %.2f similar (match.join_cosine), and only
when both are news, live_event, broadcast or discussion. A page joins an
event at least %.2f similar (match.page_join_cosine), or at least %.2f
(match.min_cosine) and sharing a word. A second source family confirms
an event. With -summarize (the default), the LLM (classify section) writes
the headline and summary of every event of at least %d sightings
(match.summary_min_sightings) from all of them: first once it has them,
again when it is confirmed or merged or has %d new sightings
(match.summary_after), at most once per %s (match.summary_every); not
during the replay, and once for each such event after it. Smaller events
keep their best sighting's title and description. Every minute of event time the events' timeouts are applied
(event.fade_after, event.close_after), then open events that are one story
merge: two events whose clusters are at least %.2f similar
(match.merge_cosine, both of a story kind), or with a page and another
sighting at least %.2f similar (match.page_merge_cosine). Each connected
group folds into its oldest event, whose ID survives and whose unconfirmed
expiry restarts at the youngest's start; the others are published closed,
with merged_into. The changes are published.

State is in memory only. Every start reads the last %s of both topics
again (-replay, match.replay: open_window plus close_after, so a replay
rebuilds every event still open), in event-time order, publishing nothing;
then it publishes every event the replay touched once, closed ones
included; reads the whole events topic and publishes closed every event
still open there that the replay did not rebuild (skipped with
-sink=stdout and no -out) (a restart can rebuild a
story under new IDs; logs "stale events closed"); logs "replay caught up",
and goes live. Offsets are never
committed. One copy runs at a time.

Logs "event opened" (with the reason no_candidate or too_weak and the best
candidates), "sighting matched" (a new cluster or page joining an event, with
reason and candidates), "event confirmed", "event fading", "event closed",
"event expired unconfirmed", "events merged" (the surviving event, the
merged ones and the pairs that linked them), "event summarized" (the LLM's
title and summary, with the title it replaced). The "stats" line every minute counts sightings,
decisions, open events and embedding calls. The API key comes from
OPENAI_API_KEY.

flags (defaults from the config):
`

const matchExamples = `
examples:
  embercast work match -env prod -config ~/.embercast/config/embercast-openai.jsonc -in bsky.clusters -spikes wiki.spikes -out events -calls llm.calls -group embercast.match
  embercast work match -env test -config ~/.embercast/config/embercast-openai.jsonc -in bsky.clusters -spikes wiki.spikes -group embercast.match.test -sink=stdout -replay 6h -run-dir /tmp/run | jq -c '{id, state, title, families: [.sightings[].family]}'
  make -s kafka-tail TOPIC=events | jq -c '{id, state, title, rank}'
  jq -c 'select(.msg == "sighting matched" or .msg == "event opened") | {msg, source, title, event, reason, candidates}' ~/.embercast/logs/work-match.jsonl
`

// candidatesLogged is how many candidates a decision's log line carries.
const candidatesLogged = 3

// workMatch runs work match.
func workMatch(args []string, cfg config.Config) error {
	mc := cfg.Match.Config(cfg.Event)
	fs := flag.NewFlagSet("work match", flag.ContinueOnError)
	sinkName := fs.String("sink", "kafka", "where events go: kafka (the -out topic) or stdout")
	group := fs.String("group", "", "reader name prefix, e.g. "+bus.GroupMatch+"; no consumer group is joined (nothing is committed), the name only labels the readers in the metrics (<prefix>.<topic>)")
	in := fs.String("in", "", "topic the clusters are read from, e.g. "+bus.TopicClusters)
	spikes := fs.String("spikes", "", "topic the spiking pages are read from, e.g. "+bus.TopicSpikes)
	out := fs.String("out", "", "topic the events go to (-sink=kafka), e.g. "+bus.TopicEvents+"; also read at start to close stale events")
	replay := fs.Duration("replay", cfg.Match.Replay.D(), "how much of both topics to read again at start (match.replay)")
	summarize := fs.Bool("summarize", true, "have the LLM write the headline and summary of events with several sightings (classify section)")
	callsTopic := fs.String("calls", "", "topic every LLM call goes to (-sink=kafka with -summarize), e.g. "+bus.TopicLLMCalls)
	fs.Usage = func() {
		fmt.Fprintf(os.Stderr, matchUsage, cfg.Embed.Model,
			mc.Event.OpenWindow, mc.JoinCosine, mc.PageJoinCosine, mc.MinCosine,
			cfg.Match.SummaryMinSightings, cfg.Match.SummaryAfter, cfg.Match.SummaryEvery.D(),
			mc.MergeCosine, mc.PageMergeCosine, cfg.Match.Replay.D())
		fs.PrintDefaults()
		fmt.Fprint(os.Stderr, matchExamples)
	}
	if err := fs.Parse(args); err != nil {
		return err
	}
	need := kafkaOut(*sinkName, "in", "spikes", "group")
	if *sinkName == "kafka" && *summarize {
		need = append(need, "calls")
	}
	if err := required("work match", fs, need...); err != nil {
		return err
	}
	if *in == *spikes {
		return fmt.Errorf("work match: -in and -spikes are both %s", *in)
	}
	if err := begin(); err != nil {
		return err
	}
	if *replay < 0 {
		return fmt.Errorf("work match: -replay %s is negative", *replay)
	}
	key := os.Getenv("OPENAI_API_KEY")
	if key == "" && cfg.Embed.NeedsKey() {
		return fmt.Errorf("work match: OPENAI_API_KEY is not set (spiking pages are embedded)")
	}

	var cl *classify.Classifier
	if *summarize {
		env := cfg.Classify.KeyEnv()
		ckey := os.Getenv(env)
		if env != "" && ckey == "" { // ollama needs no key
			return fmt.Errorf("work match: %s is not set (or run with -summarize=false)", env)
		}
		var err error
		if cl, err = cfg.Classify.Classifier(ckey); err != nil {
			return fmt.Errorf("work match: %w", err)
		}
	}

	var sink, calls source.Sink // calls: nil unless kafka and summarizing
	switch *sinkName {
	case "kafka":
		p, err := bus.NewProducer(cfg.Kafka.Brokers, *out, cfg.Kafka.FlushTimeout.D())
		if err != nil {
			return err
		}
		sink = p
		if cl != nil {
			cp, err := bus.NewProducer(cfg.Kafka.Brokers, *callsTopic, cfg.Kafka.FlushTimeout.D())
			if err != nil {
				p.Close()
				return err
			}
			calls = cp
			defer cp.Close()
		}
	case "stdout":
		sink = source.NewStdoutSink()
	default:
		return fmt.Errorf("work match: -sink %q: want kafka or stdout", *sinkName)
	}
	defer sink.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	start := time.Now()
	since := start.Add(-*replay)
	topics := []string{*in, *spikes}
	consumers := make(map[string]*bus.Consumer)
	for _, topic := range topics {
		c, err := bus.NewReaderSince(cfg.Kafka.Brokers, *group+"."+topic, topic, since, cfg.Kafka.FlushTimeout.D())
		if err != nil {
			return err
		}
		defer c.Close()
		consumers[topic] = c
	}

	log := elog.Default().With(elog.Group, *group)
	log.Info(elog.MsgReplayStarted, "since", since.UTC().Format(time.RFC3339), "replay", replay.String(),
		"min_cosine", cfg.Match.MinCosine, "join_cosine", cfg.Match.JoinCosine, "page_join_cosine", cfg.Match.PageJoinCosine,
		"merge_cosine", cfg.Match.MergeCosine, "page_merge_cosine", cfg.Match.PageMergeCosine)
	registerMatchMetrics()
	r := &matchRun{
		w: match.NewWindow(mc), sink: sink, log: log, emb: cfg.Embed.OpenAI(key), spikes: *spikes, events: *out,
		vectors: map[string][]float32{}, waited: map[string]bool{}, dirty: map[string]*event.Event{},
		sent: map[string]string{}, since: time.Now(), calls: calls, callsTopic: *callsTopic, sums: map[string]*summaryState{},
		sumMin: cfg.Match.SummaryMinSightings, sumAfter: cfg.Match.SummaryAfter, sumEvery: cfg.Match.SummaryEvery.D(),
	}
	var summaries chan summaryRes // nil without a summarizer: never ready
	if cl != nil {
		sctx, cancel := context.WithCancel(ctx)
		r.sum = startSummarizer(sctx, cl)
		summaries = r.sum.results
		defer func() { cancel(); r.sum.stop() }() // abort a call in flight, then wait for it
	}

	// Replay: both topics up to the live edge, merged in event time, so a
	// restart rebuilds the same events whatever order the topics arrive in.
	var items []matchItem
	if *replay > 0 {
		for _, topic := range topics {
			got, err := drain(ctx, consumers[topic], topic, start, r)
			if err != nil {
				return err
			}
			items = append(items, got...)
		}
	}
	slices.SortStableFunc(items, func(a, b matchItem) int { return a.at().Compare(b.at()) })
	for _, it := range items {
		if err := r.handle(ctx, it); err != nil {
			return err
		}
	}
	r.live = true
	if err := r.publishDirty(); err != nil {
		return err
	}
	if *out != "" {
		if err := r.closeStale(ctx, cfg.Kafka.Brokers, *group+"."+*out, cfg.Kafka.FlushTimeout.D()); err != nil {
			return err
		}
	}
	for _, e := range r.w.Events() {
		r.noteSummary(e, event.ChangeNone) // each event of several sightings gets its first summary
	}
	r.askSummaries()
	log.Info(elog.MsgCaughtUp, "sightings", len(items), "events", r.w.Len(), "published", r.st.published,
		elog.Took, time.Since(start).Round(time.Second).String())

	// Live: each topic on its own reader goroutine, decided here in arrival
	// order. The minute tick keeps timeouts running while both are quiet.
	feed := make(chan matchItem, 64)
	for _, topic := range topics {
		go readTopic(ctx, consumers[topic], topic, feed, r)
	}
	tick := time.NewTicker(time.Minute)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			r.logStats()
			return nil
		case it := <-feed:
			if err := r.handle(ctx, it); err != nil {
				return err
			}
		case <-tick.C:
			if err := r.advance(time.Now().Add(-caughtUp)); err != nil {
				return err
			}
			r.logStats()
		case res := <-summaries:
			if err := r.summarized(res); err != nil {
				return err
			}
		}
		r.askSummaries()
		if err := r.flush(); err != nil {
			return err
		}
		matchEvents.Set(float64(r.w.Len()))
		matchLag.Set(lagSeconds(r.clock))
	}
}

// matchItem is one decoded message from either topic.
type matchItem struct {
	cluster *bus.Cluster
	spike   *bus.Spike
}

func (it matchItem) at() time.Time {
	if it.cluster != nil {
		return it.cluster.At
	}
	return it.spike.At
}

// decode turns a record of topic into an item: a spike from the -spikes
// topic, a cluster from the other one (-in). Bad messages are logged and counted,
// among them a cluster whose centroid is not embed.dims long: it comes from
// another embedding model, and comparing it with this model's page vectors
// would be meaningless.
func decode(rec bus.Record, topic string, r *matchRun) (matchItem, bool) {
	var it matchItem
	var err error
	if topic == r.spikes {
		it.spike = &bus.Spike{}
		err = json.Unmarshal(rec.Value, it.spike)
	} else {
		it.cluster = &bus.Cluster{}
		err = json.Unmarshal(rec.Value, it.cluster)
		if n := len(it.cluster.Centroid); err == nil && n != r.emb.Dims {
			err = fmt.Errorf("centroid has %d numbers, embed.dims is %d (another embedding model?)", n, r.emb.Dims)
		}
	}
	if err != nil {
		r.st.bad++
		matchBad.Inc()
		r.log.Warn(elog.MsgConsumeErr, elog.Topic, topic, elog.Offset, rec.Offset, elog.Reason, "bad message", elog.Err, err)
		return matchItem{}, false
	}
	return it, true
}

// drain reads c until a poll comes back empty or reaches records published
// after start: the replay of one topic.
func drain(ctx context.Context, c *bus.Consumer, topic string, start time.Time, r *matchRun) ([]matchItem, error) {
	var out []matchItem
	for ctx.Err() == nil {
		recs, err := c.Poll(ctx, pollWait)
		c.Done()
		if err != nil && ctx.Err() == nil {
			r.log.Warn(elog.MsgConsumeErr, elog.Err, err.Error())
			continue
		}
		reached := len(recs) == 0
		for _, rec := range recs {
			if it, ok := decode(rec, topic, r); ok {
				out = append(out, it)
			}
			reached = reached || !rec.Time.Before(start)
		}
		if reached {
			return out, nil
		}
	}
	return out, ctx.Err()
}

// readTopic feeds c's messages to feed until ctx ends.
func readTopic(ctx context.Context, c *bus.Consumer, topic string, feed chan<- matchItem, r *matchRun) {
	for ctx.Err() == nil {
		recs, err := c.Poll(ctx, pollWait)
		c.Done()
		if err != nil && ctx.Err() == nil {
			r.log.Warn(elog.MsgConsumeErr, elog.Err, err.Error())
		}
		for _, rec := range recs {
			it, ok := decode(rec, topic, r)
			if !ok {
				continue
			}
			select {
			case feed <- it:
			case <-ctx.Done():
				return
			}
		}
	}
}

// matchRun is work match's state.
type matchRun struct {
	w    *match.Window
	sink source.Sink
	log  *elog.Logger
	emb  *embed.OpenAI

	spikes string // the -spikes topic; records of the other one are clusters
	events string // the -out topic, read by closeStale

	clock   time.Time               // newest event time seen
	next    time.Time               // when Advance runs next, a minute boundary
	live    bool                    // replay done: publish and log at Info
	vectors map[string][]float32    // SpikeText → its embedding
	waited  map[string]bool         // pages whose first message, without a summary, was skipped
	dirty   map[string]*event.Event // changed during the replay, published once it ends
	sent    map[string]string       // event ID → what was last published, without updated_at and rank
	pending bool                    // written since the last flush

	sum        *summarizer // nil: -summarize=false
	calls      source.Sink // the -calls topic; nil: not recorded
	callsTopic string
	sums       map[string]*summaryState // open event ID → its summaries
	sumMin     int                      // match.summary_min_sightings
	sumAfter   int                      // match.summary_after
	sumEvery   time.Duration            // match.summary_every

	st    matchStats
	since time.Time
}

type matchStats struct {
	sightings, untitled, unsummarized, opened, joined, held, merged, published, unchanged, bad int
	embedCalls, embedTokens, embedFailed                                                       int
	summarized, summaryFailed, tokensIn, tokensOut                                             int
}

// handle turns one message into a sighting and places it.
func (r *matchRun) handle(ctx context.Context, it matchItem) error {
	if err := r.advance(it.at()); err != nil {
		return err
	}
	var s event.Sighting
	switch {
	case it.cluster != nil && it.cluster.Title == "":
		r.st.untitled++ // its titled message follows
		matchWaiting.WithLabelValues("untitled").Inc()
		return nil
	case it.cluster != nil:
		s = match.FromCluster(*it.cluster)
	case it.spike.Summary == "" && !r.waited[it.spike.Title]:
		r.waited[it.spike.Title] = true // its summary follows within seconds
		r.st.unsummarized++
		matchWaiting.WithLabelValues("unsummarized").Inc()
		return nil
	default:
		s = match.FromSpike(*it.spike, r.pageVector(ctx, *it.spike))
	}
	r.st.sightings++
	matchSightings.Inc()
	e, ch, d, err := r.w.Place(s, r.clock)
	if err != nil {
		r.log.Warn(elog.MsgMatched, elog.Source, s.Source, "ref", s.Ref, elog.Err, err.Error())
		return nil
	}
	r.logDecision(s, e, ch, d)
	r.noteSummary(e, ch)
	return r.changed(e, ch)
}

// pageVector returns the embedding of the page's text, made once per text:
// once per page, twice if the summary came only after the title was used. A
// failed call is logged and retried on the page's next message; until then
// the page is matched by its words alone.
func (r *matchRun) pageVector(ctx context.Context, sp bus.Spike) []float32 {
	text := match.SpikeText(sp)
	if v, ok := r.vectors[text]; ok {
		return v
	}
	vecs, tokens, err := r.emb.Embed(ctx, []string{text})
	r.st.embedCalls++
	r.st.embedTokens += tokens
	matchEmbedTok.Add(float64(tokens))
	if err != nil || len(vecs) != 1 {
		r.st.embedFailed++
		matchEmbeds.WithLabelValues("failed").Inc()
		r.log.Warn(elog.MsgEmbedRetry, elog.Page, sp.Title, elog.Reason, "page not embedded; words only", elog.Err, fmt.Sprint(err))
		return nil
	}
	matchEmbeds.WithLabelValues("ok").Inc()
	r.vectors[text] = vecs[0]
	return vecs[0]
}

// advance moves the clock to t and, at every minute boundary it passes,
// applies the event timeouts and merges the events that are one story.
func (r *matchRun) advance(t time.Time) error {
	if !t.After(r.clock) {
		return nil
	}
	r.clock = t
	if r.next.IsZero() {
		r.next = t.Truncate(time.Minute).Add(time.Minute)
	}
	if r.clock.Before(r.next) {
		return nil
	}
	r.next = r.clock.Truncate(time.Minute).Add(time.Minute)
	for _, u := range r.w.Advance(r.clock) {
		r.logChange(u.Event, u.Change)
		if err := r.changed(u.Event, u.Change); err != nil {
			return err
		}
	}
	for _, m := range r.w.Merge(r.clock) {
		r.st.merged += len(m.From)
		matchMerged.Add(float64(len(m.From)))
		r.logMerge(m)
		r.noteSummary(m.Into, changeMerged)
		if err := r.changed(m.Into, m.Change); err != nil {
			return err
		}
		for _, o := range m.From {
			if err := r.changed(o, event.ChangeMerged); err != nil {
				return err
			}
		}
	}
	return nil
}

// changed publishes e once live, or remembers it for publishDirty.
func (r *matchRun) changed(e *event.Event, ch event.Change) error {
	if ch == event.ChangeNone {
		return nil
	}
	if !r.live {
		r.dirty[e.ID] = e
		return nil
	}
	return r.publish(e)
}

// publish writes e unless it is what was last published for its ID, apart
// from updated_at and rank: a cluster is published again every few minutes,
// often with nothing new to show.
func (r *matchRun) publish(e *event.Event) error {
	e.SetRank(r.clock)
	same := *e
	same.UpdatedAt, same.Rank = time.Time{}, 0
	b, err := json.Marshal(same)
	if err != nil {
		return err
	}
	if r.sent[e.ID] == string(b) {
		r.st.unchanged++
		matchUnchanged.Inc()
		return nil
	}
	if e.State == event.Closed {
		delete(r.sent, e.ID) // published for the last time
	} else {
		r.sent[e.ID] = string(b)
	}
	if err := r.sink.Write(e); err != nil {
		return err
	}
	r.st.published++
	matchPublished.Inc()
	r.pending = true
	return nil
}

// closeStale publishes closed every event the events topic still has open
// but the window does not hold. A restart rebuilds events from the replay,
// and a story whose events form differently (other rules, a merge) gets new
// IDs; without this the old IDs would stay open on the topic for good. It
// reads the whole topic (compacted: about one message per event), after
// publishDirty, so the last message of each ID is the newest.
func (r *matchRun) closeStale(ctx context.Context, brokers []string, group string, timeout time.Duration) error {
	c, err := bus.NewReaderSince(brokers, group, r.events, time.Unix(0, 0), timeout)
	if err != nil {
		return err
	}
	defer c.Close()
	last := make(map[string]*event.Event)
	for ctx.Err() == nil {
		recs, err := c.Poll(ctx, pollWait)
		c.Done()
		if err != nil && ctx.Err() == nil {
			r.log.Warn(elog.MsgConsumeErr, elog.Topic, r.events, elog.Err, err.Error())
			continue
		}
		if len(recs) == 0 {
			break // the end of the topic: only work match writes it, and it is here
		}
		for _, rec := range recs {
			e := &event.Event{}
			if err := json.Unmarshal(rec.Value, e); err != nil || e.ID == "" {
				r.st.bad++
				matchBad.Inc()
				continue
			}
			last[e.ID] = e
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var titles []string
	n := 0
	for _, e := range last {
		if e.State == event.Closed || r.w.Get(e.ID) != nil {
			continue
		}
		e.State, e.Stale, e.ClosedAt, e.UpdatedAt = event.Closed, true, r.clock, r.clock
		if err := r.publish(e); err != nil {
			return err
		}
		if n++; len(titles) < 5 {
			titles = append(titles, e.Title)
		}
	}
	r.log.Info(elog.MsgStaleClosed, "read", len(last), "closed", n, "titles", titles)
	return r.flush()
}

// publishDirty publishes once every event the replay changed, oldest first.
func (r *matchRun) publishDirty() error {
	es := make([]*event.Event, 0, len(r.dirty))
	for _, e := range r.dirty {
		es = append(es, e)
	}
	slices.SortFunc(es, func(a, b *event.Event) int { return a.FirstSeen.Compare(b.FirstSeen) })
	for _, e := range es {
		if err := r.publish(e); err != nil {
			return err
		}
	}
	r.dirty = nil
	return r.flush()
}

func (r *matchRun) flush() error {
	if !r.pending {
		return nil
	}
	r.pending = false
	return r.sink.Flush()
}

// logDecision logs where a sighting went: held ones at Debug (a cluster is
// published every few minutes), the rest at Info once live.
func (r *matchRun) logDecision(s event.Sighting, e *event.Event, ch event.Change, d match.Decision) {
	logf := r.log.Info
	if !r.live || d.Reason == match.ReasonHeld {
		logf = r.log.Debug
	}
	msg := elog.MsgMatched
	switch {
	case d.Reason == match.ReasonHeld:
		r.st.held++
		matchHeld.Inc()
	case d.Join == nil:
		r.st.opened++
		matchOpened.Inc()
		msg = elog.MsgEventOpened
	default:
		r.st.joined++
		matchJoined.Inc()
	}
	attrs := []any{elog.Source, s.Source, "ref", s.Ref, elog.Title, s.Title, elog.Event, e.ID, elog.State, e.State,
		"change", string(ch), elog.Reason, d.Reason, "candidates", logCandidates(d)}
	logf(msg, attrs...)
	if ch == event.ChangeConfirmed || ch == event.ChangeRefreshed {
		r.logChange(e, ch)
	}
}

// logCandidates returns the best few candidates, for the log.
func logCandidates(d match.Decision) []map[string]any {
	var out []map[string]any
	for i, c := range d.Candidates {
		if i == candidatesLogged {
			break
		}
		out = append(out, map[string]any{elog.Event: c.Event.ID, elog.Title: c.Event.Title,
			"cosine": round2(c.Cosine), "shared": c.Shared, "chosen": d.Chosen != nil && d.Chosen.Event == c.Event})
	}
	return out
}

// logChange logs an event's state change, at Info once live.
func (r *matchRun) logChange(e *event.Event, ch event.Change) {
	msg := map[event.Change]string{
		event.ChangeConfirmed: elog.MsgEventConfirmed, event.ChangeRefreshed: elog.MsgEventConfirmed,
		event.ChangeFaded: elog.MsgEventFading, event.ChangeClosed: elog.MsgEventClosed, event.ChangeExpired: elog.MsgEventExpired,
	}[ch]
	if msg == "" {
		return
	}
	logf := r.log.Info
	if !r.live {
		logf = r.log.Debug
	}
	logf(msg, elog.Event, e.ID, elog.Title, e.Title, elog.State, e.State,
		"change", string(ch), "families", e.Families(), "sightings", len(e.Sightings))
}

// logMerge logs one merged group, at Info once live.
func (r *matchRun) logMerge(m match.Merged) {
	logf := r.log.Info
	if !r.live {
		logf = r.log.Debug
	}
	var from []map[string]any
	for _, o := range m.From {
		from = append(from, map[string]any{elog.Event: o.ID, elog.Title: o.Title, elog.State: o.State})
	}
	var links []map[string]any
	for _, l := range m.Links {
		links = append(links, map[string]any{"a": l.A.ID, "b": l.B.ID, "a_ref": l.ARef, "b_ref": l.BRef,
			"cosine": round2(l.Cosine), elog.Reason: l.Reason})
	}
	logf(elog.MsgEventMerged, elog.Event, m.Into.ID, elog.Title, m.Into.Title, elog.State, m.Into.State,
		"change", string(m.Change), "families", m.Into.Families(), "sightings", len(m.Into.Sightings),
		"from", from, "links", links)
	if m.Change == event.ChangeConfirmed || m.Change == event.ChangeRefreshed {
		r.logChange(m.Into, m.Change)
	}
}

func (r *matchRun) logStats() {
	lag := ""
	if !r.clock.IsZero() {
		lag = time.Since(r.clock).Round(time.Second).String()
	}
	r.log.Info(elog.MsgStats, "sightings", r.st.sightings, "untitled", r.st.untitled, "unsummarized", r.st.unsummarized, "opened", r.st.opened,
		"joined", r.st.joined, "held", r.st.held, "merged", r.st.merged, "events", r.w.Len(), "published", r.st.published, "unchanged", r.st.unchanged,
		"embed_calls", r.st.embedCalls, elog.Tokens, r.st.embedTokens, "embed_failed", r.st.embedFailed,
		"summarized", r.st.summarized, "summary_failed", r.st.summaryFailed, "tokens_in", r.st.tokensIn, "tokens_out", r.st.tokensOut,
		"bad", r.st.bad, "lag", lag, "live", r.live, elog.Took, time.Since(r.since).Round(time.Second).String())
	r.st, r.since = matchStats{}, time.Now()
}
