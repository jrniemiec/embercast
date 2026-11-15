package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jrniemiec/embercast/bus"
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
until Ctrl-C or SIGTERM. Reads %s as consumer group -group and
publishes to %s (-sink=kafka) or prints (-sink=stdout).

A post joins the cluster whose centroid is most similar, at cosine similarity
%.2f or above (cluster.threshold), or starts a new one. Every %s of post
time (burst.bucket) each cluster's posts are scored against its own
baseline; a cluster rises when burst says it is bursting and it has at least
%d distinct authors in the last %s (cluster.min_authors, cluster.window).
Each rising cluster is published at every bucket: on start, while it
continues, and once more with rising false when it ends.

State is in memory only. Every start reads the last %s of %s again
(-replay, cluster.replay), publishing nothing, to rebuild the clusters and
their baselines; it logs "replay caught up" when it reaches the live edge,
and publishing starts. Offsets are never committed. One copy runs at a time.

Each message carries up to %d example posts (cluster.samples): URIs in
samples, their text in texts. Logs "cluster rising" with the same texts, and
"cluster ended"; the "stats" line every minute carries posts, live
clusters, rising clusters and the time to add a post.

flags (defaults from the config):
`

const clusterExamples = `
examples:
  embercast work cluster
  embercast work cluster -sink=stdout -replay 1h | jq -c '{id, posts, authors, burst, rising}'
  make -s kafka-tail TOPIC=bsky.clusters | jq '{at, id, posts, authors, burst, rising, texts}'
  jq 'select(.msg == "cluster rising") | {cluster, posts, authors, burst, texts}' local/logs/work-cluster.jsonl
`

// workCluster runs work cluster.
func workCluster(args []string, cfg config.Config) error {
	cc, bc := cfg.Cluster.Config(), cfg.Burst.Config()
	fs := flag.NewFlagSet("work cluster", flag.ContinueOnError)
	sinkName := fs.String("sink", "kafka", "where rising clusters go: kafka (the "+bus.TopicClusters+" topic) or stdout")
	group := fs.String("group", bus.GroupCluster, "consumer group; it never commits, so the name only labels the reader")
	replay := fs.Duration("replay", cfg.Cluster.Replay.D(), "how much of "+bus.TopicVectors+" to read again at start (cluster.replay)")
	fs.Usage = func() {
		fmt.Fprintf(os.Stderr, clusterUsage, bus.TopicVectors, bus.TopicClusters,
			cc.Threshold, bc.Bucket, cc.MinAuthors, cc.Window, cfg.Cluster.Replay.D(), bus.TopicVectors, cc.Samples)
		fs.PrintDefaults()
		fmt.Fprint(os.Stderr, clusterExamples)
	}
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *replay < 0 {
		return fmt.Errorf("work cluster: -replay %s is negative", *replay)
	}

	var sink source.Sink
	switch *sinkName {
	case "kafka":
		p, err := bus.NewProducer(cfg.Kafka.Brokers, bus.TopicClusters, cfg.Kafka.FlushTimeout.D())
		if err != nil {
			return err
		}
		sink = p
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
	c, err := bus.NewConsumerSince(cfg.Kafka.Brokers, *group, bus.TopicVectors, since, cfg.Kafka.FlushTimeout.D())
	if err != nil {
		return err
	}
	defer c.Close()

	log := elog.Default().With(elog.Topic, bus.TopicVectors, elog.Group, *group)
	log.Info(elog.MsgReplayStarted, "since", since.UTC().Format(time.RFC3339), "replay", replay.String())

	r := &clusterRun{
		tr: cluster.NewTracker(cc, bc), sink: sink, log: log,
		bucket: bc.Bucket, rising: map[string]time.Time{},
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
	tr     *cluster.Tracker
	sink   source.Sink
	log    *elog.Logger
	bucket time.Duration

	clock  time.Time            // newest post time seen, capped at its Kafka record time
	next   time.Time            // end of the next bucket to close
	live   bool                 // caught up: publish and log rising clusters
	rising map[string]time.Time // rising cluster ID -> when it started rising

	st    clusterStats
	since time.Time // start of the stats period
}

type clusterStats struct {
	posts, created, evicted, published, bad int
	add                                     time.Duration
}

// add puts v into its cluster. at is its Kafka record time: a post dated
// after it counts as posted then, and the clock never runs ahead of it.
func (r *clusterRun) add(v bus.Vector, at time.Time) error {
	t := min(v.At.UnixNano(), at.UnixNano())
	if err := r.advance(time.Unix(0, t)); err != nil {
		return err
	}
	began := time.Now()
	_, isNew, err := r.tr.Add(v, at)
	r.st.add += time.Since(began)
	if err != nil {
		// A vector of another length: embed.dims changed under us.
		r.st.bad++
		r.log.Warn(elog.MsgConsumeErr, elog.Reason, "vector length", elog.Err, err.Error())
		return nil
	}
	r.st.posts++
	if isNew {
		r.st.created++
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
	for _, c := range evicted {
		delete(r.rising, c.ID)
	}
	for _, u := range ups {
		c := u.Cluster
		switch {
		case c.Rising && r.rising[c.ID].IsZero():
			r.rising[c.ID] = end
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
	if err := cluster.Publish(r.sink, ups); err != nil {
		return err
	}
	r.st.published += len(ups)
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
		"bad", r.st.bad, "add_ms", round2(float64(avg.Microseconds())/1000), "lag", lag, "live", r.live,
		elog.Took, time.Since(r.since).Round(time.Second).String())
	r.st, r.since = clusterStats{}, time.Now()
}

func oneLine(s string) string {
	s = strings.Join(strings.Fields(s), " ")
	if r := []rune(s); len(r) > 200 {
		s = string(r[:200])
	}
	return s
}

func round2(x float64) float64 { return float64(int64(x*100+0.5)) / 100 }
