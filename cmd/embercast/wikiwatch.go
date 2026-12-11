package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jrniemiec/embercast/burst"
	"github.com/jrniemiec/embercast/bus"
	"github.com/jrniemiec/embercast/internal/config"
	"github.com/jrniemiec/embercast/internal/elog"
	"github.com/jrniemiec/embercast/source"
	"github.com/jrniemiec/embercast/wikiwatch"
)

const wikiwatchUsage = `usage: embercast work wikiwatch [flags]

Watches English Wikipedia edits for pages that suddenly draw many editors,
and publishes them, until Ctrl-C or SIGTERM. Reads -in as consumer group
-group and publishes to -out (-sink=kafka) or prints (-sink=stdout). -in and
-group are required, and -out with -sink=kafka.

Only article edits by people count: bots, talk and user pages, templates
and Portal: pages (the eval's answer key) are left out. Every %s of edit
time (wikiwatch.burst.bucket) each page's edits are scored against its own
baseline; a page spikes when burst says it is bursting and it has at least
%d distinct editors in the last %s (wikiwatch.min_editors,
wikiwatch.window). Each spiking page is published at every bucket: on start,
while it continues, and once more with spiking false when it ends. Each
message carries the page's newest %d edits (wikiwatch.samples).

When a page starts spiking, its first lines are fetched from Wikipedia
(-summary, wikiwatch.summary) beside the main loop; the page's last message
is then published again with the summary.

State is in memory only. Every start reads the last %s of -in again
(-replay, wikiwatch.replay), publishing nothing; it logs "replay caught up"
at the live edge, and publishing starts. Offsets are never committed. One
copy runs at a time. Logs "page spike detected", "page spike ended" and
"page fetched"; the "stats" line every minute counts edits kept and
dropped, pages tracked and spiking.

flags (defaults from the config):
`

const wikiwatchExamples = `
examples:
  embercast work wikiwatch -env prod -config ~/.embercast/config/embercast-openai.jsonc -in wiki.edits -out wiki.spikes -group embercast.wikiwatch
  embercast work wikiwatch -env test -config ~/.embercast/config/embercast-openai.jsonc -in wiki.edits -group embercast.wikiwatch.test -sink=stdout -replay 1h -run-dir /tmp/run | jq -c '{title, edits, editors, burst, spiking}'
  make -s kafka-tail TOPIC=wiki.spikes | jq -c '{at, title, edits, editors, burst, spiking, summary}'
  jq -c 'select(.msg == "page spike detected") | {page, edits, editors, burst}' ~/.embercast/logs/work-wikiwatch.jsonl
`

// workWikiwatch runs work wikiwatch.
func workWikiwatch(args []string, cfg config.Config) error {
	wc, bc := cfg.Wikiwatch.Config(), cfg.Wikiwatch.Burst.Config()
	fs := flag.NewFlagSet("work wikiwatch", flag.ContinueOnError)
	sinkName := fs.String("sink", "kafka", "where spikes go: kafka (the -out topic) or stdout")
	in := fs.String("in", "", "topic the edits are read from, e.g. "+bus.TopicEdits)
	out := fs.String("out", "", "topic the spikes go to (-sink=kafka), e.g. "+bus.TopicSpikes)
	group := fs.String("group", "", "reader name, e.g. "+bus.GroupWikiwatch+"; no consumer group is joined (nothing is committed), the name only labels the reader in the metrics")
	replay := fs.Duration("replay", cfg.Wikiwatch.Replay.D(), "how much of -in to read again at start (wikiwatch.replay)")
	summary := fs.Bool("summary", cfg.Wikiwatch.Summary, "fetch spiking pages' first lines from Wikipedia (wikiwatch.summary)")
	fs.Usage = func() {
		fmt.Fprintf(os.Stderr, wikiwatchUsage, bc.Bucket, wc.MinEditors, wc.Window,
			wc.Samples, cfg.Wikiwatch.Replay.D())
		fs.PrintDefaults()
		fmt.Fprint(os.Stderr, wikiwatchExamples)
	}
	if err := fs.Parse(args); err != nil {
		return err
	}
	if err := required("work wikiwatch", fs, kafkaOut(*sinkName, "in", "group")...); err != nil {
		return err
	}
	if err := begin(); err != nil {
		return err
	}
	if *replay < 0 {
		return fmt.Errorf("work wikiwatch: -replay %s is negative", *replay)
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
		return fmt.Errorf("work wikiwatch: -sink %q: want kafka or stdout", *sinkName)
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
	log.Info(elog.MsgReplayStarted, "since", since.UTC().Format(time.RFC3339), "replay", replay.String())

	registerWikiwatchMetrics()
	r := &wikiRun{
		tr: wikiwatch.NewTracker(wc, bc), sink: sink, log: log, bucket: bc.Bucket,
		spiking: map[string]time.Time{}, last: map[string]bus.Spike{}, pending: map[string]bool{},
		st: wikiStats{dropped: map[string]int{}},
	}
	if *summary {
		f := &wikiwatch.Fetcher{URL: cfg.Wikiwatch.SummaryURL, UserAgent: cfg.Wiki.UserAgent, Timeout: cfg.Wikiwatch.FetchTimeout.D()}
		fctx, cancel := context.WithCancel(ctx)
		r.fetcher = startFetcher(fctx, f)
		defer func() { cancel(); r.fetcher.stop() }() // abort a fetch in flight, then wait for it
	}
	if *replay == 0 {
		r.live = true
	}
	edits := 0 // since start, for the caught-up line
	r.since = time.Now()
	for ctx.Err() == nil {
		recs, perr := c.Poll(ctx, pollWait)
		if perr != nil && ctx.Err() == nil {
			log.Warn(elog.MsgConsumeErr, elog.Err, perr.Error())
		}
		err := func() error {
			defer c.Done()
			for _, rec := range recs {
				var e bus.Edit
				if err := json.Unmarshal(rec.Value, &e); err != nil {
					r.st.bad++
					wikiBad.Inc()
					log.Warn(elog.MsgConsumeErr, "partition", rec.Partition, elog.Offset, rec.Offset,
						elog.Reason, "bad message", elog.Err, err)
					continue
				}
				if err := r.add(e, rec.Time); err != nil {
					return err
				}
				edits++
			}
			if len(recs) == 0 && r.live {
				// Nothing arriving (a reader outage): keep closing buckets
				// by the wall clock, so spikes still end.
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
		wikiPages.Set(float64(r.tr.Len()))
		wikiSpiking.Set(float64(len(r.spiking)))
		wikiLag.Set(lagSeconds(r.clock))
		if !r.live && !r.clock.IsZero() && time.Since(r.clock) < caughtUp {
			r.live = true
			log.Info(elog.MsgCaughtUp, elog.Edits, edits, "pages", r.tr.Len(), "spiking", len(r.spiking),
				elog.Took, time.Since(start).Round(time.Second).String())
		}
		if time.Since(r.since) >= statsEvery {
			r.logStats()
		}
	}
	r.logStats()
	return nil
}

// wikiRun is work wikiwatch's state between polls.
type wikiRun struct {
	tr     *wikiwatch.Tracker
	sink   source.Sink
	log    *elog.Logger
	bucket time.Duration

	clock   time.Time            // newest edit time seen, capped at its Kafka record time
	next    time.Time            // end of the next bucket to close
	live    bool                 // caught up: publish and log spikes
	spiking map[string]time.Time // spiking page -> when it started
	last    map[string]bus.Spike // spiking page -> its last message, published again with its summary

	fetcher *fetcher        // nil: -summary=false
	pending map[string]bool // summary asked for, reply not in yet

	st    wikiStats
	since time.Time
}

type wikiStats struct {
	edits, kept, evicted, published, bad, fetched, fetchFailed int
	dropped                                                    map[string]int
}

// add counts e for its page if it is an article edit by a person.
func (r *wikiRun) add(e bus.Edit, at time.Time) error {
	t := min(e.At.UnixNano(), at.UnixNano())
	if err := r.advance(time.Unix(0, t)); err != nil {
		return err
	}
	r.st.edits++
	wikiEdits.Inc()
	if ok, drop := wikiwatch.Keep(e); !ok {
		r.st.dropped[drop]++
		wikiDropped.WithLabelValues(drop).Inc()
		return nil
	}
	r.st.kept++
	wikiKept.Inc()
	r.tr.Add(e, at)
	return nil
}

// advance moves the clock to t and closes every bucket that ended at least
// lateness before it.
func (r *wikiRun) advance(t time.Time) error {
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
// publishes the spiking pages, and asks for the summaries of new ones.
func (r *wikiRun) tick(end time.Time) error {
	ups, evicted := r.tr.Tick(end)
	r.st.evicted += len(evicted)
	wikiEvicted.Add(float64(len(evicted)))
	for _, p := range evicted {
		delete(r.spiking, p.Title)
		delete(r.last, p.Title)
		delete(r.pending, p.Title)
	}
	for _, u := range ups {
		p := u.Page
		switch u.Change {
		case burst.Start:
			r.spiking[p.Title] = end
			if r.live {
				r.log.Info(elog.MsgSpikeDetected, elog.Page, p.Title, elog.Edits, p.Edits(), elog.Editors, p.Editors(),
					elog.Burst, round2(p.Score.Ratio), "z", round2(p.Score.Z), "new_page", !p.Created.IsZero())
			}
		case burst.End:
			if r.live {
				r.log.Info(elog.MsgSpikeEnded, elog.Page, p.Title, elog.Edits, p.Edits(), elog.Editors, p.Editors(),
					"spiked_for", end.Sub(r.spiking[p.Title]).String())
			}
			delete(r.spiking, p.Title)
		}
	}
	if !r.live || len(ups) == 0 {
		return nil
	}
	for _, u := range ups {
		m := wikiwatch.Snapshot(u)
		if err := r.sink.Write(m); err != nil {
			return err
		}
		r.st.published++
		wikiPublished.Inc()
		if u.Spiking {
			r.last[m.Title] = m
		} else {
			delete(r.last, m.Title)
		}
	}
	if err := r.sink.Flush(); err != nil {
		return err
	}
	for _, u := range ups {
		if p := u.Page; u.Spiking && p.Summary == "" && r.fetcher != nil && !r.pending[p.Title] && r.fetcher.ask(p.Title) {
			r.pending[p.Title] = true
		}
	}
	return nil
}

// collect takes the summaries that have arrived, without waiting.
func (r *wikiRun) collect() error {
	if r.fetcher == nil {
		return nil
	}
	for {
		select {
		case res := <-r.fetcher.results:
			if err := r.fetched(res); err != nil {
				return err
			}
		default:
			return nil
		}
	}
}

// fetched stores a summary on its page and publishes the page's last
// message again with it. A failed fetch is not retried: the spike goes out
// with the title alone.
func (r *wikiRun) fetched(res fetchRes) error {
	delete(r.pending, res.title)
	if res.err != nil {
		r.st.fetchFailed++
		wikiFetches.WithLabelValues("failed").Inc()
		r.log.Warn(elog.MsgPageFetched, elog.Page, res.title, elog.Took, res.took.Round(time.Millisecond).String(), elog.Err, res.err.Error())
		return nil
	}
	p := r.tr.Get(res.title)
	if p == nil {
		return nil
	}
	p.Summary = res.summary
	r.st.fetched++
	wikiFetches.WithLabelValues("ok").Inc()
	r.log.Info(elog.MsgPageFetched, elog.Page, p.Title, "summary", oneLine(res.summary), elog.Took, res.took.Round(time.Millisecond).String())
	m, ok := r.last[p.Title]
	if !ok {
		return nil
	}
	m.Summary = p.Summary
	r.last[p.Title] = m
	if err := r.sink.Write(m); err != nil {
		return err
	}
	r.st.published++
	wikiPublished.Inc()
	return r.sink.Flush()
}

func (r *wikiRun) logStats() {
	lag := ""
	if !r.clock.IsZero() {
		lag = time.Since(r.clock).Round(time.Second).String()
	}
	r.log.Info(elog.MsgStats, elog.Edits, r.st.edits, "kept", r.st.kept, elog.Dropped, r.st.dropped,
		"pages", r.tr.Len(), "spiking", len(r.spiking), "evicted", r.st.evicted, "published", r.st.published,
		"fetched", r.st.fetched, "fetch_failed", r.st.fetchFailed, "bad", r.st.bad, "lag", lag, "live", r.live,
		elog.Took, time.Since(r.since).Round(time.Second).String())
	r.st, r.since = wikiStats{dropped: map[string]int{}}, time.Now()
}

// fetcher gets page summaries on a goroutine of its own, like titler.
type fetcher struct {
	f       *wikiwatch.Fetcher
	reqs    chan string
	results chan fetchRes
	done    chan struct{}
}

type fetchRes struct {
	title, summary string
	took           time.Duration
	err            error
}

func startFetcher(ctx context.Context, f *wikiwatch.Fetcher) *fetcher {
	t := &fetcher{f: f, reqs: make(chan string, 16), results: make(chan fetchRes, 16), done: make(chan struct{})}
	go t.run(ctx)
	return t
}

func (t *fetcher) run(ctx context.Context) {
	defer close(t.done)
	for title := range t.reqs {
		began := time.Now()
		s, err := t.f.Summary(ctx, title)
		select {
		case t.results <- fetchRes{title: title, summary: s, took: time.Since(began), err: err}:
		case <-ctx.Done():
			return
		}
	}
}

// ask queues title, or reports false when the queue is full.
func (t *fetcher) ask(title string) bool {
	select {
	case t.reqs <- title:
		return true
	default:
		return false
	}
}

func (t *fetcher) stop() {
	close(t.reqs)
	<-t.done
}
