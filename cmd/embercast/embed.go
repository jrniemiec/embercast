package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jrniemiec/embercast/bus"
	"github.com/jrniemiec/embercast/embed"
	"github.com/jrniemiec/embercast/internal/config"
	"github.com/jrniemiec/embercast/internal/elog"
	"github.com/jrniemiec/embercast/source"
)

// embedUsage is filled in with the config in effect.
const embedUsage = `usage: embercast work embed [flags]

Embeds Bluesky posts until Ctrl-C or SIGTERM: reads -in as consumer
group -group, and publishes one message per post to -out (-sink=kafka)
or prints it (-sink=stdout). -in and -group are required, and -out with
-sink=kafka. The message carries the post's text, author and
a base64-encoded %d-number vector from %s
(embed.model, embed.dims).

Each post's text is prepared first: URLs and mentions removed, hashtags kept
as words. A post with less than %d characters left (embed.min_runes) is
dropped. A text seen among the last %d (embed.seen) reuses its vector
instead of calling the model again.

Each poll's posts are embedded in batches of %d (embed.batch), %d calls at a
time (embed.concurrency). Only once every vector of a poll is acknowledged
by Kafka are the poll's offsets committed: a crash re-embeds the poll, and
the duplicates are removed downstream by URI. A rate limit, 5xx or network
error is retried until it clears; a bad key or request stops work embed.

The API key comes from the OPENAI_API_KEY environment variable; a local
OpenAI-compatible server (embed.url not OpenAI's) needs none. Cost is
about $0.02 per million tokens; a post is about 35 tokens. The "stats" line
every minute carries posts, tokens and calls.

Several copies may run: the group divides the partitions between them.

flags (defaults from the config):
`

const embedExamples = `
examples:
  embercast work embed -env prod -config ~/.embercast/config/embercast-openai.jsonc -in bsky.posts -out bsky.vectors -group embercast.embed
  embercast work embed -env test -config ~/.embercast/config/embercast-openai.jsonc -in bsky.posts -group embercast.embed.test -sink=stdout | jq -c '{uri, text}'
  embercast work embed -env shadow -config ~/.embercast/config/embercast-nomic.jsonc -in bsky.posts -out bsky.vectors.nomic -group embercast.embed.nomic -since 2h
  jq -c 'select(.msg == "stats")' ~/.embercast/logs/work-embed.jsonl
`

// workEmbed runs work embed.
func workEmbed(args []string, cfg config.Config) error {
	e := cfg.Embed
	fs := flag.NewFlagSet("work embed", flag.ContinueOnError)
	sinkName := fs.String("sink", "kafka", "where vectors go: kafka (the -out topic) or stdout")
	in := fs.String("in", "", "topic the posts are read from, e.g. "+bus.TopicPosts)
	out := fs.String("out", "", "topic the vectors go to (-sink=kafka), e.g. "+bus.TopicVectors)
	group := fs.String("group", "", "consumer group, e.g. "+bus.GroupEmbed+"; another name embeds the topic again without moving that group's offsets")
	from := fs.String("from", "latest", "where a group with no commits starts: latest (new posts only) or oldest (everything still in -in)")
	back := fs.Duration("since", 0, "where a group with no commits starts: this long back, by record time; overrides -from")
	fs.Usage = func() {
		fmt.Fprintf(os.Stderr, embedUsage, e.Dims, e.Model,
			e.MinRunes, e.Seen, e.Batch, e.Concurrency)
		fs.PrintDefaults()
		fmt.Fprint(os.Stderr, embedExamples)
	}
	if err := fs.Parse(args); err != nil {
		return err
	}
	if err := required("work embed", fs, kafkaOut(*sinkName, "in", "group")...); err != nil {
		return err
	}
	if err := begin(); err != nil {
		return err
	}
	if *from != "latest" && *from != "oldest" {
		return fmt.Errorf("work embed: -from %q: want latest or oldest", *from)
	}
	if *back < 0 {
		return fmt.Errorf("work embed: -since %s is negative", *back)
	}
	key := os.Getenv("OPENAI_API_KEY")
	if key == "" && e.NeedsKey() {
		return fmt.Errorf("work embed: OPENAI_API_KEY is not set")
	}

	var sink source.Sink
	switch *sinkName {
	case "kafka":
		p, err := bus.NewProducer(cfg.Kafka.Brokers, *out, cfg.Kafka.FlushTimeout.D())
		if err != nil {
			return err
		}
		sink = p
	case "stdout":
		sink = source.NewStdoutSink()
	default:
		return fmt.Errorf("work embed: -sink %q: want kafka or stdout", *sinkName)
	}
	defer sink.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	timeout := cfg.Kafka.FlushTimeout.D()
	// Every poll is finished and committed before the next, so a revoked
	// partition has nothing pending to drop.
	var c *bus.Consumer
	var err error
	if *back > 0 {
		c, err = bus.NewConsumerSince(cfg.Kafka.Brokers, *group, *in, time.Now().Add(-*back), timeout)
	} else {
		c, err = bus.NewConsumer(cfg.Kafka.Brokers, *group, *in, *from == "latest", timeout, func([]int32) {})
	}
	if err != nil {
		return err
	}
	defer c.Close()

	em := embed.NewEmbedder(e.OpenAI(key), e.Batch, e.Concurrency, e.Seen, e.MinRunes, e.MaxRunes)
	log := elog.Default().With(elog.Topic, *in, elog.Group, *group, elog.Model, e.Model)

	var st embed.Stats
	bad, since := 0, time.Now()
	logStats := func() {
		log.Info(elog.MsgStats, elog.Posts, st.Posts, "vectors", st.Posts-st.Short,
			"short", st.Short, "reused", st.Reused, "embedded", st.Embedded,
			"calls", st.Calls, elog.Tokens, st.Tokens, "bad", bad,
			elog.Took, time.Since(since).Round(time.Second).String())
		st, bad, since = embed.Stats{}, 0, time.Now()
	}

	for ctx.Err() == nil {
		recs, perr := c.Poll(ctx, pollWait)
		if perr != nil && ctx.Err() == nil {
			log.Warn(elog.MsgConsumeErr, elog.Err, perr.Error())
		}
		err := func() error {
			defer c.Done()
			if len(recs) == 0 {
				return nil
			}
			posts := make([]bus.Post, 0, len(recs))
			for _, r := range recs {
				var p bus.Post
				if err := json.Unmarshal(r.Value, &p); err != nil {
					bad++
					log.Warn(elog.MsgConsumeErr, "partition", r.Partition, elog.Offset, r.Offset,
						elog.Reason, "bad message", elog.Err, err)
					continue
				}
				posts = append(posts, p)
			}
			vecs, pst, err := em.Embed(ctx, posts)
			for errors.Is(err, embed.ErrBudget) {
				// Hold the poll uncommitted until midnight UTC: the posts are
				// embedded then, and the backlog behind them caught up.
				if err := sleepUntilNextUTCDay(ctx); err != nil {
					return err
				}
				vecs, pst, err = em.Embed(ctx, posts)
			}
			if err != nil {
				return err
			}
			st.Add(pst)
			for _, v := range vecs {
				if err := sink.Write(v); err != nil {
					return err
				}
			}
			if err := sink.Flush(); err != nil {
				return err
			}
			return commitLast(c, recs, timeout)
		}()
		if err != nil {
			if ctx.Err() != nil {
				break // Ctrl-C mid-poll: nothing of it is committed, so a restart redoes it
			}
			return err
		}
		if time.Since(since) >= statsEvery {
			logStats()
		}
	}
	logStats()
	return nil
}

// commitLast commits the last record of each partition in recs.
func commitLast(c *bus.Consumer, recs []bus.Record, timeout time.Duration) error {
	last := map[int32]bus.Record{}
	for _, r := range recs {
		if r.Offset >= last[r.Partition].Offset {
			last[r.Partition] = r
		}
	}
	// Its own deadline, not ctx: after Ctrl-C the poll in hand still commits.
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	for _, r := range last {
		if err := c.Commit(ctx, r); err != nil {
			return err
		}
	}
	return nil
}

// sleepUntilNextUTCDay waits until just after midnight UTC, or until ctx ends.
func sleepUntilNextUTCDay(ctx context.Context) error {
	next := time.Now().UTC().Truncate(24 * time.Hour).Add(24*time.Hour + time.Second)
	select {
	case <-time.After(time.Until(next)):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
