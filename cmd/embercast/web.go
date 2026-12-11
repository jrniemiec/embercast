package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/jrniemiec/embercast/bus"
	"github.com/jrniemiec/embercast/event"
	"github.com/jrniemiec/embercast/internal/config"
	"github.com/jrniemiec/embercast/internal/elog"
	"github.com/jrniemiec/embercast/web"
)

const webUsage = `usage: embercast web [flags]

Serves the Today page at %s until Ctrl-C: every open event as a table row,
newest first, with live updates over server-sent events. Clicking a row
shows its summary, posts, shared links and Wikipedia edits. "closed today"
lists the confirmed events that closed today. /front shows the same open
events as a newspaper, with a page per story.

With web.public_addr set, the same pages are also served there for the
internet (Tailscale Funnel), behind web.public_token: a link with
?key=<token> sets a cookie and redirects without the key; anything else
gets a 404. The public listener has no /metrics and no Grafana link.

At start it reads the whole -events topic (compacted), the last %s of -in
(clusters) and -edits (the sparklines, web.series_window) and today's -calls
(LLM cost), then follows them and -posts (rates, lag). All five topics are
required. The page is served once the replay is done. Offsets are never
committed. One copy runs at a time.

flags (defaults from the config):
`

const webExamples = `
examples:
  embercast web -env prod -config ~/.embercast/config/embercast-openai.jsonc -in bsky.clusters -events events -edits wiki.edits -calls llm.calls -posts bsky.posts
`

// webTopic is one topic web follows.
type webTopic struct {
	topic string
	since time.Time // where to start; zero: at the newest message
	gate  bool      // the page waits for this topic's replay
	apply func(b []byte) error
}

// runWeb runs embercast web.
func runWeb(args []string, cfg config.Config) error {
	wc := cfg.Web.Config()
	fs := flag.NewFlagSet("web", flag.ContinueOnError)
	addr := fs.String("addr", wc.Addr, "where the page is served (web.addr)")
	in := fs.String("in", "", "topic the clusters are read from, e.g. "+bus.TopicClusters)
	events := fs.String("events", "", "topic the events are read from, e.g. "+bus.TopicEvents)
	edits := fs.String("edits", "", "topic the Wikipedia edits are read from, e.g. "+bus.TopicEdits)
	calls := fs.String("calls", "", "topic the LLM calls are read from, e.g. "+bus.TopicLLMCalls)
	posts := fs.String("posts", "", "topic the posts are read from (rates, lag), e.g. "+bus.TopicPosts)
	grafana := fs.String("grafana", web.DefaultGrafana, "Grafana dashboard the table page links to; empty for no link")
	fs.Usage = func() {
		fmt.Fprintf(os.Stderr, webUsage, wc.Addr, wc.SeriesWindow)
		fs.PrintDefaults()
		fmt.Fprint(os.Stderr, webExamples)
	}
	if err := fs.Parse(args); err != nil {
		return err
	}
	if err := required("web", fs, "in", "events", "edits", "calls", "posts"); err != nil {
		return err
	}
	if err := begin(); err != nil {
		return err
	}
	wc.Addr, wc.Grafana = *addr, *grafana
	if err := wc.Validate(); err != nil {
		return fmt.Errorf("web: %w", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	start := time.Now()
	log := elog.Default().With(elog.Group, bus.GroupWeb)
	live := web.NewLive(wc.SeriesWindow, cfg.Classify.Prices, start)
	srv, err := web.NewServer(wc, live, log)
	if err != nil {
		return err
	}
	y, m, d := start.Date()
	topics := []webTopic{
		{*events, time.Unix(0, 0), true, func(b []byte) error {
			e := &event.Event{}
			if err := json.Unmarshal(b, e); err != nil || e.ID == "" {
				return fmt.Errorf("bad event: %v", err)
			}
			srv.ApplyEvent(e)
			return nil
		}},
		{*in, start.Add(-wc.SeriesWindow), true, func(b []byte) error {
			var c bus.Cluster
			if err := json.Unmarshal(b, &c); err != nil {
				return err
			}
			live.ApplyCluster(c)
			return nil
		}},
		{*edits, start.Add(-wc.SeriesWindow), true, func(b []byte) error {
			var e bus.Edit
			if err := json.Unmarshal(b, &e); err != nil {
				return err
			}
			live.ApplyEdit(e.Title, e.At)
			return nil
		}},
		{*calls, time.Date(y, m, d, 0, 0, 0, 0, start.Location()), true, func(b []byte) error {
			var c bus.LLMCall
			if err := json.Unmarshal(b, &c); err != nil {
				return err
			}
			live.ApplyLLMCall(c)
			return nil
		}},
		{*posts, time.Time{}, false, func(b []byte) error {
			var p struct { // only the time: a post's text is not needed
				At time.Time `json:"at"`
			}
			if err := json.Unmarshal(b, &p); err != nil {
				return err
			}
			live.ApplyPost(p.At)
			return nil
		}},
	}

	log.Info(elog.MsgReplayStarted, "series_window", wc.SeriesWindow.String())
	var replay, done sync.WaitGroup
	errc := make(chan error, len(topics))
	for _, t := range topics {
		group := bus.GroupWeb + "." + t.topic
		var c *bus.Consumer
		var err error
		if t.since.IsZero() {
			c, err = bus.NewReaderLatest(cfg.Kafka.Brokers, group, t.topic, cfg.Kafka.FlushTimeout.D())
		} else {
			c, err = bus.NewReaderSince(cfg.Kafka.Brokers, group, t.topic, t.since, cfg.Kafka.FlushTimeout.D())
		}
		if err != nil {
			stop()
			done.Wait()
			return err
		}
		if t.gate {
			replay.Add(1)
		}
		done.Add(1)
		go func() {
			defer done.Done()
			defer c.Close()
			caughtUp := !t.gate
			follow(ctx, c, t, start, log, func() {
				if !caughtUp {
					caughtUp = true
					replay.Done()
				}
			})
			if !caughtUp {
				replay.Done() // stopped before the end of the replay
			}
		}()
	}
	replay.Wait()
	if ctx.Err() != nil {
		done.Wait()
		return nil
	}
	log.Info(elog.MsgCaughtUp, "took", time.Since(start).Round(time.Millisecond).String())

	go func() { errc <- srv.Run(ctx) }()
	select {
	case err = <-errc:
		stop()
	case <-ctx.Done():
		err = <-errc
	}
	done.Wait()
	return err
}

// follow polls t until ctx is done, applying each message. caughtUp is
// called once the replay reaches the live edge: a poll comes back empty, or
// brings a message published after start.
func follow(ctx context.Context, c *bus.Consumer, t webTopic, start time.Time, log *elog.Logger, caughtUp func()) {
	log = log.With(elog.Topic, t.topic)
	bad := 0
	for ctx.Err() == nil {
		recs, err := c.Poll(ctx, pollWait)
		c.Done()
		if err != nil && ctx.Err() == nil {
			log.Warn(elog.MsgConsumeErr, elog.Err, err.Error())
			continue
		}
		live := len(recs) == 0
		for _, r := range recs {
			if err := t.apply(r.Value); err != nil {
				if bad++; bad <= 3 { // a few, not one per message of a broken producer
					log.Warn(elog.MsgConsumeErr, elog.Offset, r.Offset, elog.Err, err.Error())
				}
			}
			live = live || r.Time.After(start)
		}
		if live {
			caughtUp()
		}
	}
}
