package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/jrniemiec/embercast/bus"
	"github.com/jrniemiec/embercast/classify"
	"github.com/jrniemiec/embercast/cluster"
	"github.com/jrniemiec/embercast/internal/config"
	"github.com/jrniemiec/embercast/internal/elog"
	"github.com/jrniemiec/embercast/source"
)

// caughtUp is how close to the wall clock the replay must get before work
// cluster counts as live and starts publishing.
const caughtUp = time.Minute

// lateness is how long after a bucket's end work cluster waits before
// closing it, so posts arriving a little out of order across partitions
// still count for burst.
const lateness = 30 * time.Second

const clusterUsage = `usage: embercast work cluster [flags]

Groups Bluesky post vectors into clusters and publishes the rising ones,
until Ctrl-C or SIGTERM. Reads -in as consumer group -group and
publishes to -out (-sink=kafka) or prints (-sink=stdout). -in and -group are
required, and -out with -sink=kafka.

A post joins the cluster whose centroid is most similar, at cosine similarity
%.2f or above (cluster.threshold), or starts a new one. Every %s of post
time (burst.bucket) each cluster's posts are scored against its own
baseline; a cluster rises when burst says it is bursting and it has at least
%d distinct authors in the last %s (cluster.min_authors, cluster.window).
Each rising cluster is published at every bucket: on start, while it
continues, and once more with rising false when it ends.

State is in memory only. Every start reads the last %s of -in again
(-replay, cluster.replay), publishing nothing, to rebuild the clusters and
their baselines; it logs "replay caught up" when it reaches the live edge,
and publishing starts. Offsets are never committed. One copy runs at a time.

Each message carries up to %d example posts (cluster.samples): URIs in
samples, their text in texts, their link cards in cards; and in links the
3 link cards shared by the most distinct authors in the window (URL,
title, description, shares; one URL without its fragment and utm_ tags). Logs "cluster rising" with the same texts, and
"cluster ended"; the "stats" line every minute carries posts, live
clusters, rising clusters and the time to add a post.

Once live, each rising cluster is labelled by an LLM (-title, cluster.title;
the model is classify.provider and classify.model, the key comes from
OPENAI_API_KEY or ANTHROPIC_API_KEY): title, category, kind (news,
live_event, broadcast, discussion, meme, game, promo, spam, bot, other), keywords and
entities. The call runs beside clustering, so a cluster is first published
untitled; when its label arrives, its last message is published again with
the label, and "cluster titled" is logged with the reason for the kind.
With -sink=kafka every call, input and raw reply included, also goes to
-calls (e.g. %s), for work archive to keep (replays against other models).

-focus names a focus file (e.g. ~/.embercast/config/focus-tech.jsonc): one topic
area, clustered beside the general cluster. Only posts whose text has one of
its keywords, or whose links or link card point to one of its domains, are
clustered; its min_authors and window replace cluster.min_authors and
cluster.window, and its floor and min_count burst.floor and burst.min_count. Cluster IDs get the area's name in front (tech-c…), every
message carries it in focus, and the log, lock and metrics are named after
it (work-cluster-tech.jsonl; metrics.ports key "work cluster tech", or
-metrics-addr). Run it with its own -group, on the same -in and -out as the
general cluster.

flags (defaults from the config):
`

const clusterExamples = `
examples:
  embercast work cluster -env prod -config ~/.embercast/config/embercast-openai.jsonc -in bsky.vectors -out bsky.clusters -calls llm.calls -group embercast.cluster -replay 2h
  embercast work cluster -env test -config ~/.embercast/config/embercast-openai.jsonc -in bsky.vectors -group embercast.cluster.test -sink=stdout -replay 1h -run-dir /tmp/run | jq -c '{id, posts, authors, burst, rising}'
  embercast work cluster -env shadow -config ~/.embercast/config/embercast-nomic.jsonc -in bsky.vectors.nomic -out bsky.clusters.nomic -calls llm.calls -group embercast.cluster.nomic -replay 2h
  embercast work cluster -env prod -config ~/.embercast/config/embercast-nomic.jsonc -focus ~/.embercast/config/focus-tech.jsonc -in bsky.vectors.nomic -out bsky.clusters.nomic -calls llm.calls -group embercast.cluster.tech -replay 6h -metrics-addr :9113
  make -s kafka-tail TOPIC=bsky.clusters | jq '{at, id, posts, authors, burst, rising, texts}'
  make -s kafka-tail TOPIC=bsky.clusters | jq -c 'select(.rising) | {title, links: [.links[] | {shares, title}]}'
  jq 'select(.msg == "cluster rising") | {cluster, posts, authors, burst, texts}' ~/.embercast/logs/work-cluster.jsonl
  jq -c 'select(.msg == "cluster titled") | {cluster, kind, title, reason}' ~/.embercast/logs/work-cluster.jsonl
`

// workCluster runs work cluster.
func workCluster(args []string, cfg config.Config) error {
	cc, bc := cfg.Cluster.Config(), cfg.Burst.Config()
	fs := flag.NewFlagSet("work cluster", flag.ContinueOnError)
	sinkName := fs.String("sink", "kafka", "where rising clusters go: kafka (the -out topic) or stdout")
	in := fs.String("in", "", "topic the post vectors are read from, e.g. "+bus.TopicVectors)
	out := fs.String("out", "", "topic the clusters go to (-sink=kafka), e.g. "+bus.TopicClusters)
	group := fs.String("group", "", "reader name, e.g. "+bus.GroupCluster+"; no consumer group is joined (nothing is committed), the name only labels the reader in the metrics")
	replay := fs.Duration("replay", cfg.Cluster.Replay.D(), "how much of -in to read again at start (cluster.replay)")
	title := fs.Bool("title", cfg.Cluster.Title, "label rising clusters with an LLM (cluster.title)")
	callsTopic := fs.String("calls", "", "topic every LLM call goes to (-sink=kafka with -title), e.g. "+bus.TopicLLMCalls)
	focusPath := fs.String("focus", "", "focus file: cluster only one topic area, with its limits (e.g. ~/.embercast/config/focus-tech.jsonc)")
	fs.Usage = func() {
		fmt.Fprintf(os.Stderr, clusterUsage,
			cc.Threshold, bc.Bucket, cc.MinAuthors, cc.Window, cfg.Cluster.Replay.D(), cc.Samples,
			bus.TopicLLMCalls)
		fs.PrintDefaults()
		fmt.Fprint(os.Stderr, clusterExamples)
	}
	if err := fs.Parse(args); err != nil {
		return err
	}
	need := kafkaOut(*sinkName, "in", "group")
	if *sinkName == "kafka" && *title {
		need = append(need, "calls")
	}
	if err := required("work cluster", fs, need...); err != nil {
		return err
	}
	var filter *cluster.Filter // nil: the general cluster, every post
	focus := ""
	if *focusPath != "" {
		f, err := config.LoadFocus(*focusPath)
		if err != nil {
			return fmt.Errorf("work cluster: %w", err)
		}
		cc, bc = f.Apply(cc, bc)
		filter, focus = f.Filter(), f.Name
		if err := errors.Join(cc.Validate(), bc.Validate()); err != nil {
			return fmt.Errorf("work cluster: focus %s: %w", *focusPath, err)
		}
	}
	if err := begin(); err != nil {
		return err
	}
	if *replay < 0 {
		return fmt.Errorf("work cluster: -replay %s is negative", *replay)
	}

	var cl *classify.Classifier
	if *title {
		env := cfg.Classify.KeyEnv()
		key := os.Getenv(env)
		if env != "" && key == "" { // ollama needs no key
			return fmt.Errorf("work cluster: %s is not set (or run with -title=false)", env)
		}
		var err error
		if cl, err = cfg.Classify.Classifier(key); err != nil {
			return fmt.Errorf("work cluster: %w", err)
		}
	}

	var sink, calls source.Sink // calls: nil unless kafka and titling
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
		return fmt.Errorf("work cluster: -sink %q: want kafka or stdout", *sinkName)
	}
	defer sink.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	start := time.Now()
	since := start.Add(-*replay)
	c, err := bus.NewReaderSince(cfg.Kafka.Brokers, *group, *in, since, cfg.Kafka.FlushTimeout.D())
	if err != nil {
		return err
	}
	defer c.Close()

	log := elog.Default().With(elog.Topic, *in, elog.Group, *group)
	log.Info(elog.MsgReplayStarted, "since", since.UTC().Format(time.RFC3339), "replay", replay.String(),
		"threshold", cc.Threshold, "focus", focus, "min_authors", cc.MinAuthors, "window", cc.Window.String(),
		"floor", bc.Floor, "min_count", bc.MinCount)

	registerClusterMetrics()
	r := &clusterRun{
		tr: cluster.NewTracker(cc, bc), filter: filter, sink: sink, calls: calls, callsTopic: *callsTopic, log: log,
		bucket: bc.Bucket, rising: map[string]time.Time{},
		last: map[string]bus.Cluster{}, pending: map[string]bool{}, tries: map[string]int{},
	}
	if cl != nil {
		tctx, cancel := context.WithCancel(ctx)
		r.titler = startTitler(tctx, cl)
		defer func() { cancel(); r.titler.stop() }() // abort a call in flight, then wait for it
	}
	if *replay == 0 {
		r.live = true
	}
	posts := 0 // since start, for the caught-up line
	r.since = time.Now()
	for ctx.Err() == nil {
		recs, perr := c.Poll(ctx, pollWait)
		if perr != nil && ctx.Err() == nil {
			log.Warn(elog.MsgConsumeErr, elog.Err, perr.Error())
		}
		err := func() error {
			defer c.Done()
			for _, rec := range recs {
				var v bus.Vector
				if err := json.Unmarshal(rec.Value, &v); err != nil {
					r.st.bad++
					clusterBad.Inc()
					log.Warn(elog.MsgConsumeErr, "partition", rec.Partition, elog.Offset, rec.Offset,
						elog.Reason, "bad message", elog.Err, err)
					continue
				}
				if err := r.add(v, rec.Time); err != nil {
					return err
				}
				posts++
			}
			if len(recs) == 0 && r.live {
				// Nothing arriving (a reader outage): keep closing buckets
				// by the wall clock, so rising clusters still end.
				return r.advance(time.Now().Add(-caughtUp))
			}
			return nil
		}()
		if err != nil {
			return err
		}
		if err := r.collect(); err != nil {
			return err
		}
		clusterClusters.Set(float64(r.tr.Set().Len()))
		clusterRising.Set(float64(len(r.rising)))
		clusterLag.Set(lagSeconds(r.clock))
		if !r.live && !r.clock.IsZero() && time.Since(r.clock) < caughtUp {
			r.live = true
			log.Info(elog.MsgCaughtUp, elog.Posts, posts, "clusters", r.tr.Set().Len(), "rising", len(r.rising),
				elog.Took, time.Since(start).Round(time.Second).String())
			// Clusters that started rising during the replay are published
			// from the next bucket on; log them now, as their start was not.
			for id := range r.rising {
				if c := r.tr.Set().Get(id); c != nil {
					r.logRising(c)
				}
			}
		}
		if time.Since(r.since) >= statsEvery {
			r.logStats()
		}
	}
	r.logStats()
	return nil
}

// clusterRun is work cluster's state between polls.
type clusterRun struct {
	tr         *cluster.Tracker
	filter     *cluster.Filter // nil: every post; else only the focus area's
	sink       source.Sink
	calls      source.Sink // the -calls topic; nil: not recorded
	callsTopic string
	log        *elog.Logger
	bucket     time.Duration

	clock  time.Time              // newest post time seen, capped at its Kafka record time
	next   time.Time              // end of the next bucket to close
	live   bool                   // caught up: publish and log rising clusters
	rising map[string]time.Time   // rising cluster ID -> when it started rising
	last   map[string]bus.Cluster // rising cluster ID -> its last message, published again with its label

	titler  *titler         // nil: -title=false
	pending map[string]bool // title asked for, reply not in yet
	tries   map[string]int  // title requests made per cluster

	st    clusterStats
	since time.Time // start of the stats period
}

type clusterStats struct {
	posts, created, evicted, published, bad int
	offFocus                                int // skipped by the focus filter
	titled, titleFailed, titleRefused       int
	tokensIn, tokensOut                     int
	add                                     time.Duration
}

// add puts v into its cluster. at is its Kafka record time: a post dated
// after it counts as posted then, and the clock never runs ahead of it.
func (r *clusterRun) add(v bus.Vector, at time.Time) error {
	t := min(v.At.UnixNano(), at.UnixNano())
	if err := r.advance(time.Unix(0, t)); err != nil {
		return err
	}
	if r.filter != nil && !r.filter.Keeps(v) {
		r.st.offFocus++ // still moves the clock above, so buckets close on time
		clusterOffFocus.Inc()
		return nil
	}
	began := time.Now()
	_, isNew, err := r.tr.Add(v, at)
	took := time.Since(began)
	r.st.add += took
	if err != nil {
		// A vector of another length: embed.dims changed under us.
		r.st.bad++
		clusterBad.Inc()
		r.log.Warn(elog.MsgConsumeErr, elog.Reason, "vector length", elog.Err, err.Error())
		return nil
	}
	r.st.posts++
	clusterPosts.Inc()
	clusterAdd.Observe(took.Seconds())
	if isNew {
		r.st.created++
		clusterCreated.Inc()
	}
	return nil
}

// advance moves the clock to t and closes every bucket that ended at least
// lateness before it.
func (r *clusterRun) advance(t time.Time) error {
	if t.After(r.clock) {
		r.clock = t
	}
	if r.next.IsZero() {
		r.next = r.clock.Truncate(r.bucket).Add(r.bucket)
	}
	for !r.clock.Before(r.next.Add(lateness)) {
		if err := r.tick(r.next); err != nil {
			return err
		}
		r.next = r.next.Add(r.bucket)
	}
	return nil
}

// tick closes the buckets ending at or before end; once live it logs and
// publishes the rising clusters.
func (r *clusterRun) tick(end time.Time) error {
	ups, evicted := r.tr.Tick(end)
	r.st.evicted += len(evicted)
	clusterEvicted.Add(float64(len(evicted)))
	for _, c := range evicted {
		delete(r.rising, c.ID)
		delete(r.last, c.ID)
		delete(r.pending, c.ID)
		delete(r.tries, c.ID)
	}
	for _, u := range ups {
		c := u.Cluster
		switch {
		case c.Rising && r.rising[c.ID].IsZero():
			r.rising[c.ID] = end
			delete(r.tries, c.ID) // a feed's cluster lost its title at the start: try again
			if r.live {
				r.logRising(c)
			}
		case !c.Rising:
			if r.live {
				r.log.Info(elog.MsgClusterEnded, elog.Cluster, c.ID, elog.Posts, c.Posts(),
					elog.Authors, c.Authors(), "rose_for", end.Sub(r.rising[c.ID]).String())
			}
			delete(r.rising, c.ID)
		}
	}
	if !r.live || len(ups) == 0 {
		return nil
	}
	for _, u := range ups {
		m := cluster.Snapshot(u)
		if err := r.sink.Write(m); err != nil {
			return err
		}
		r.st.published++
		clusterPublished.Inc()
		if m.Rising {
			r.last[m.ID] = m
		} else {
			delete(r.last, m.ID)
		}
	}
	if err := r.sink.Flush(); err != nil {
		return err
	}
	for _, u := range ups {
		if u.Cluster.Rising {
			r.askTitle(u.Cluster)
		}
	}
	return nil
}

// askTitle queues a title request for c unless it has a label, one is in
// flight, or it has used its tries. A full queue is retried at the next
// bucket.
func (r *clusterRun) askTitle(c *cluster.Cluster) {
	if r.titler == nil || c.Label.Title != "" || r.pending[c.ID] || r.tries[c.ID] >= maxTitleTries {
		return
	}
	if r.titler.cl.Budget.Exhausted() {
		return // asked again at a bucket after midnight UTC, while it still rises
	}
	texts := make([]string, len(c.Samples))
	links := make([]string, len(c.Samples))
	for i, s := range c.Samples {
		texts[i] = s.Text
		if s.Card != nil {
			links[i] = s.Card.Title
		}
	}
	in := classify.TitleInput{Posts: c.Posts(), Authors: c.Authors(), Texts: texts, Links: links}
	if r.titler.ask(titleReq{id: c.ID, in: in}) {
		r.pending[c.ID] = true
		r.tries[c.ID]++
	}
}

// collect takes the titles that have arrived, without waiting.
func (r *clusterRun) collect() error {
	if r.titler == nil {
		return nil
	}
	for {
		select {
		case res := <-r.titler.results:
			if err := r.titled(res); err != nil {
				return err
			}
		default:
			return nil
		}
	}
}

// titled stores a label on its cluster and publishes the cluster's last
// message again with it. A cluster evicted meanwhile is skipped; one that
// stopped rising keeps the label for its next rise.
func (r *clusterRun) titled(res titleRes) error {
	delete(r.pending, res.id)
	r.record(res)
	var took time.Duration
	in, out := 0, 0
	for _, c := range res.calls {
		took += c.Took
		in += c.Usage.InputTokens
		out += c.Usage.OutputTokens
	}
	r.st.tokensIn += in
	r.st.tokensOut += out
	if errors.Is(res.err, classify.ErrBudget) {
		r.tries[res.id]-- // refused, not tried: it is asked again once the budget resets
		r.st.titleRefused++
		return nil
	}
	if res.err != nil {
		r.st.titleFailed++
		r.log.Warn(elog.MsgTitleFailed, elog.Cluster, res.id, "calls", len(res.calls), "tries", r.tries[res.id], elog.Err, res.err.Error())
		return nil
	}
	c := r.tr.Set().Get(res.id)
	if c == nil {
		return nil
	}
	l := res.reply
	model := ""
	if len(res.calls) > 0 {
		model = res.calls[len(res.calls)-1].Model // the call whose reply was accepted
	}
	c.Label = cluster.Label{Title: l.Title, Description: l.Description, Category: l.Category, Kind: l.Kind,
		Keywords: l.Keywords, Entities: l.Entities, Model: model, Sexual: l.Sexual}
	r.st.titled++
	clusterTitled.Inc()
	r.log.Info(elog.MsgClusterTitled, elog.Cluster, c.ID, "kind", l.Kind, elog.Title, l.Title, "description", l.Description,
		elog.Category, l.Category,
		"keywords", l.Keywords, "entities", l.Entities, elog.Reason, l.Reason, "sexual", l.Sexual, elog.Posts, c.Posts(),
		elog.Model, model, "prompt", classify.TitlePrompt, "calls", len(res.calls), "tokens_in", in, "tokens_out", out,
		elog.Took, took.Round(time.Millisecond).String())
	m, ok := r.last[c.ID]
	if !ok {
		return nil
	}
	m.Title, m.Description, m.Category, m.Kind, m.TitleModel = l.Title, l.Description, l.Category, l.Kind, model
	m.Keywords, m.Entities = slices.Clone(l.Keywords), slices.Clone(l.Entities)
	m.Adult, m.AdultBy = c.Adult()
	r.last[c.ID] = m
	if err := r.sink.Write(m); err != nil {
		return err
	}
	r.st.published++
	clusterPublished.Inc()
	return r.sink.Flush()
}

func (r *clusterRun) logRising(c *cluster.Cluster) {
	texts := make([]string, len(c.Samples))
	for i, s := range c.Samples {
		texts[i] = oneLine(s.Text)
	}
	r.log.Info(elog.MsgClusterRising, elog.Cluster, c.ID, elog.Posts, c.Posts(), elog.Authors, c.Authors(),
		elog.Burst, round2(c.Score.Ratio), "z", round2(c.Score.Z), "texts", texts)
}

// record publishes res's calls to the -calls topic. A failure is logged, not
// returned: losing a record must not stop clustering.
func (r *clusterRun) record(res titleRes) {
	if r.calls == nil || len(res.calls) == 0 {
		return
	}
	for _, c := range res.calls {
		if err := r.calls.Write(c.Message(res.id, procEnv)); err != nil {
			r.log.Warn(elog.MsgPublishErr, elog.Topic, r.callsTopic, elog.Cluster, res.id, elog.Err, err.Error())
			return
		}
	}
	if err := r.calls.Flush(); err != nil {
		r.log.Warn(elog.MsgPublishErr, elog.Topic, r.callsTopic, elog.Cluster, res.id, elog.Err, err.Error())
	}
}

func (r *clusterRun) logStats() {
	avg := time.Duration(0)
	if r.st.posts > 0 {
		avg = r.st.add / time.Duration(r.st.posts)
	}
	lag := ""
	if !r.clock.IsZero() {
		lag = time.Since(r.clock).Round(time.Second).String()
	}
	r.log.Info(elog.MsgStats, elog.Posts, r.st.posts, "created", r.st.created, "evicted", r.st.evicted,
		"clusters", r.tr.Set().Len(), "rising", len(r.rising), "published", r.st.published,
		"bad", r.st.bad, "off_focus", r.st.offFocus, "titled", r.st.titled, "title_failed", r.st.titleFailed, "title_refused", r.st.titleRefused,
		"tokens_in", r.st.tokensIn, "tokens_out", r.st.tokensOut, "spent_usd", r.spent(), "add_ms", round2(float64(avg.Microseconds())/1000), "lag", lag, "live", r.live,
		elog.Took, time.Since(r.since).Round(time.Second).String())
	r.st, r.since = clusterStats{}, time.Now()
}

// spent returns today's LLM spend, rounded to a hundredth of a cent.
func (r *clusterRun) spent() float64 {
	if r.titler == nil {
		return 0
	}
	return float64(int64(r.titler.cl.Budget.Spent()*1e4+0.5)) / 1e4
}

func oneLine(s string) string {
	s = strings.Join(strings.Fields(s), " ")
	if r := []rune(s); len(r) > 200 {
		s = string(r[:200])
	}
	return s
}

func round2(x float64) float64 { return float64(int64(x*100+0.5)) / 100 }
