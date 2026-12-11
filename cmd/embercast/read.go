package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/jrniemiec/embercast/bus"
	"github.com/jrniemiec/embercast/internal/config"
	"github.com/jrniemiec/embercast/internal/elog"
	"github.com/jrniemiec/embercast/source"
)

// readUsage is filled in with the config in effect, so the help shows the
// values this run would use: lang, min_runes, min_latin, the topic, checkpoint_every,
// the cursor path, lost_warn, flush_timeout.
const readUsage = `usage: embercast read bsky [flags]

Reads Bluesky posts from Jetstream until Ctrl-C or SIGTERM, keeping posts
declared as %q (-lang) of at least %d characters (bsky.min_runes), counting
a link card's title, and with at least %g of their letters Latin
(bsky.min_latin): the declared language is the app's setting, and many
posts declared English are written in Cyrillic, CJK, Arabic and others.
Posts created more than an hour before Jetstream saw them are dropped as
too old. A post keeps its link card (url, title, description; GIF-picker
cards ignored) and the full URLs it links to.

With -sink=kafka (the default), posts are published to the -out topic,
keyed by author DID. With -sink=file, they are appended to one JSONL file per
UTC day under -dir. Every %s (bsky.checkpoint_every), and on Ctrl-C, the
sink is flushed (Kafka has acknowledged every post, or the file is fsynced),
then the cursor is saved to %s (-run-dir). A restart resumes from it:
  cursor loaded    at startup: the cursor and its age, or cursor=none
  source resumed   on the first event: gap (how far behind live) and lost
                   (stream skipped); lost above %s (bsky.lost_warn) is a
                   WARN, data is gone
Within Jetstream's ~38 h replay window nothing is lost. Posts written after
the last save are written again on restart; duplicates are removed
downstream by URI.

Jetstream has several public hosts (bsky.urls), and read starts on the
first, %s.
After %d connections in a row fail — refused, silent, or stalled within
bsky.healthy_after (bsky.failover_after) — it moves to the next host and
logs "source failover". A host serving only posts over an hour old (200
in a row: it has fallen behind) is left at once.
A cursor only applies on the host that gave it, so on another host, or
after a restart whose cursor came from another host, read resumes by time,
10 s early: those posts are written again.

If Kafka does not answer at startup, or does not acknowledge within %s
(kafka.flush_timeout), read exits with an error and without saving the
cursor; restart it once Kafka is back.

With -sink=stdout, posts are printed as JSON lines as they arrive. It
starts at the live edge and never reads or writes the cursor, so watching
the stream cannot move the archive's position.

Nothing per post is logged below -log-level trace; at trace every post is
logged as "item read" or "item dropped by filter" with the reason, until
log.trace_auto_off (%s) drops the level back to info.

The other bsky.* settings (timeouts, retries) are in the config file;
embercast config | jq .bsky shows them.

flags (defaults from the config):
`

const readExamples = `
examples:
  embercast read bsky -env prod -config ~/.embercast/config/embercast-openai.jsonc -out bsky.posts
  embercast read bsky -env test -config ~/.embercast/config/embercast-openai.jsonc -sink=stdout -run-dir /tmp/run | jq -r .text
  embercast read bsky -env test -config ~/.embercast/config/embercast-openai.jsonc -sink=stdout -lang pl -run-dir /tmp/run
`

const readSourcesUsage = `usage: embercast read <source> [flags]

Runs one source reader until Ctrl-C or SIGTERM:
  bsky   Bluesky posts from Jetstream, into bsky.posts
  wiki   English Wikipedia edits from Wikimedia EventStreams, into wiki.edits

embercast help read bsky, embercast help read wiki for each one's flags.
`

// read runs the named source reader until Ctrl-C or SIGTERM. The source
// comes before the flags, so it is taken off the front.
func read(args []string, cfg config.Config) error {
	src := ""
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		src, args = args[0], args[1:]
	}
	switch src {
	case "bsky":
		return readBsky(args, cfg)
	case "wiki":
		return readWiki(args, cfg)
	case "":
		if wantsHelp(args) {
			fmt.Fprint(os.Stderr, readSourcesUsage)
			return flag.ErrHelp
		}
		return fmt.Errorf("read: name a source: bsky|wiki")
	default:
		return fmt.Errorf("read %s: not implemented yet", src)
	}
}

// openSink opens the durable sink -sink names: the Kafka topic, or JSONL
// files under dir. stdout is handled by each reader, since it never touches
// the cursor.
func openSink(name, topic, dir string, cfg config.Config) (source.Sink, error) {
	if name == "kafka" {
		return bus.NewProducer(cfg.Kafka.Brokers, topic, cfg.Kafka.FlushTimeout.D())
	}
	return source.NewFileSink(dir)
}

// readBsky runs read bsky.
//
// By default posts go to the bsky.posts topic (-sink=file writes one JSONL
// file per UTC day under -dir instead), and the reader resumes from the
// cursor saved in runDir, so a restart within Jetstream's replay window
// loses nothing. -sink=stdout is for watching: it starts at the live edge
// and never touches the saved cursor, since stdout is not durable. Logs go
// to ~/.embercast/logs/read-bsky.jsonl (and to stderr with -v), so stdout stays
// clean for piping:
//
//	embercast read bsky -env prod -config ~/.embercast/config/embercast-openai.jsonc -out bsky.posts
func readBsky(args []string, cfg config.Config) error {
	fs := flag.NewFlagSet("read bsky", flag.ContinueOnError)
	lang := fs.String("lang", cfg.Bsky.Lang, "declared post language to keep (BCP 47, e.g. en, pl); regions match too (bsky.lang)")
	sinkName := fs.String("sink", "kafka", "where posts go: kafka|file|stdout")
	out := fs.String("out", "", "topic the posts go to (-sink=kafka), e.g. "+bus.TopicPosts)
	dir := fs.String("dir", cfg.Bsky.Dir, "directory for -sink=file (bsky.dir)")
	path := filepath.Join(cfg.Paths.RunDir, "bsky.cursor")
	fs.Usage = func() {
		fmt.Fprintf(os.Stderr, readUsage, cfg.Bsky.Lang, cfg.Bsky.MinRunes, cfg.Bsky.MinLatin,
			cfg.Bsky.CheckpointEvery, path, cfg.Bsky.LostWarn,
			cfg.Bsky.URLs[0], cfg.Bsky.FailoverAfter,
			cfg.Kafka.FlushTimeout, cfg.Log.TraceAutoOff)
		fs.PrintDefaults()
		fmt.Fprint(os.Stderr, readExamples)
	}
	if err := fs.Parse(args); err != nil {
		return err
	}
	if err := required("read bsky", fs, kafkaOut(*sinkName)...); err != nil {
		return err
	}
	if err := begin(); err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if *lang == "" {
		return fmt.Errorf("read bsky: -lang is empty")
	}
	b := cfg.Bsky.Source()
	b.Lang = *lang
	switch *sinkName {
	case "stdout":
		sink := source.NewStdoutSink()
		defer sink.Close()
		return b.Run(ctx, source.BskyCursor{}, func(p bus.Post, _ source.BskyCursor) error {
			return sink.Write(p)
		})
	case "kafka", "file":
	default:
		return fmt.Errorf("read bsky: unknown sink %q (kafka|file|stdout)", *sinkName)
	}

	sink, err := openSink(*sinkName, *out, *dir, cfg)
	if err != nil {
		return err
	}
	defer sink.Close()

	cur, err := source.LoadBskyCursor(path)
	if err != nil {
		return err
	}
	// Says at startup whether this run resumes, before any connection is
	// tried; "none" means no saved cursor, so the run starts at the live edge.
	if cur.Cursor == 0 {
		elog.Info(elog.MsgCursorLoaded, elog.Cursor, "none", elog.Path, path)
	} else {
		elog.Info(elog.MsgCursorLoaded, elog.Cursor, cur.Cursor, "url", cur.URL, elog.Path, path,
			"age", time.Since(time.UnixMicro(cur.TimeUS)).Round(time.Second).String())
	}
	cp := &source.Checkpointer{
		Sink:  sink,
		Save:  func() error { return cur.Save(path) },
		Every: cfg.Bsky.CheckpointEvery.D(),
	}

	err = b.Run(ctx, cur, func(p bus.Post, at source.BskyCursor) error {
		if err := sink.Write(p); err != nil {
			return err
		}
		cur = at
		return cp.Maybe()
	})
	if err != nil {
		return err
	}
	if err := cp.Now(); err != nil {
		return err
	}
	elog.Info(elog.MsgCursorSaved, elog.Cursor, cur.Cursor, elog.Path, path)
	return nil
}

const readWikiUsage = `usage: embercast read wiki [flags]

Reads Wikimedia's EventStreams feed of every change on every wiki until
Ctrl-C or SIGTERM, keeping edits and page creations on %s (wiki.wiki). Other
projects, category changes and admin log entries are dropped and counted in
the stats line; bots and non-article pages are kept, since that filter is
wikiwatch's.

With -sink=kafka (the default), edits are published to the -out topic,
keyed by page title. With -sink=file, they are appended to one JSONL file
per UTC day under -dir. Every %s (wiki.checkpoint_every), and on Ctrl-C, the
sink is flushed, then the last edit's SSE id is saved to %s (-run-dir).
A restart sends it back as Last-Event-ID, and the stream resumes after it:
  cursor loaded    at startup: the id's age, or cursor=none
  source resumed   on the first event: gap (how far behind live) and lost
                   (stream skipped); lost above %s (wiki.lost_warn) is a
                   WARN, data is gone
Within the ~7-day replay window nothing is lost. On a first start, with no
cursor saved, -since replays from a past time inside that window instead of
starting at the live edge. Ids are millisecond
timestamps, so an edit sharing its millisecond with the last one saved can
be skipped on resume: rare, and accepted. Edits written after the last save
are written again; duplicates are removed downstream by recentchanges id.

If Kafka does not answer at startup, or does not acknowledge within %s
(kafka.flush_timeout), read exits with an error and without saving the
cursor; restart it once Kafka is back.

With -sink=stdout, edits are printed as JSON lines as they arrive. It starts
at the live edge and never reads or writes the cursor.

At -log-level trace every change is logged as "item read" or "item dropped
by filter" with the reason, until log.trace_auto_off (%s).

The other wiki.* settings (url, user_agent, timeouts, retries) are in the
config file; embercast config | jq .wiki shows them.

flags (defaults from the config):
`

const readWikiExamples = `
examples:
  embercast read wiki -env prod -config ~/.embercast/config/embercast-openai.jsonc -out wiki.edits
  embercast read wiki -env prod -config ~/.embercast/config/embercast-openai.jsonc -out wiki.edits -since 2026-11-10T22:00:00Z
                                                     first start: backfill, then live
  embercast read wiki -env test -config ~/.embercast/config/embercast-openai.jsonc -sink=stdout -run-dir /tmp/run | jq -r 'select(.namespace == 0 and .bot == false) | .title'
`

// readWiki runs read wiki, the same way readBsky runs read bsky: Kafka by
// default, resuming from the cursor in runDir; -sink=stdout to watch.
func readWiki(args []string, cfg config.Config) error {
	fs := flag.NewFlagSet("read wiki", flag.ContinueOnError)
	sinkName := fs.String("sink", "kafka", "where edits go: kafka|file|stdout")
	out := fs.String("out", "", "topic the edits go to (-sink=kafka), e.g. "+bus.TopicEdits)
	dir := fs.String("dir", cfg.Wiki.Dir, "directory for -sink=file (wiki.dir)")
	sinceArg := fs.String("since", "", "first start only: replay from this time (RFC 3339, e.g. 2026-11-10T22:00:00Z, or a date), within the ~7-day window; refused once a cursor is saved")
	path := filepath.Join(cfg.Paths.RunDir, "wiki.cursor")
	fs.Usage = func() {
		fmt.Fprintf(os.Stderr, readWikiUsage, cfg.Wiki.Wiki, cfg.Wiki.CheckpointEvery,
			path, cfg.Wiki.LostWarn, cfg.Kafka.FlushTimeout, cfg.Log.TraceAutoOff)
		fs.PrintDefaults()
		fmt.Fprint(os.Stderr, readWikiExamples)
	}
	if err := fs.Parse(args); err != nil {
		return err
	}
	if err := required("read wiki", fs, kafkaOut(*sinkName)...); err != nil {
		return err
	}
	if err := begin(); err != nil {
		return err
	}

	var since time.Time
	if *sinceArg != "" {
		var err error
		if since, err = parseSince(*sinceArg); err != nil {
			return fmt.Errorf("read wiki: -since: %w", err)
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	w := cfg.Wiki.Source()
	switch *sinkName {
	case "stdout":
		sink := source.NewStdoutSink()
		defer sink.Close()
		return w.Run(ctx, "", since, func(e bus.Edit, _ string, _ time.Time) error {
			return sink.Write(e)
		})
	case "kafka", "file":
	default:
		return fmt.Errorf("read wiki: unknown sink %q (kafka|file|stdout)", *sinkName)
	}

	sink, err := openSink(*sinkName, *out, *dir, cfg)
	if err != nil {
		return err
	}
	defer sink.Close()

	cur, err := source.LoadWikiCursor(path)
	if err != nil {
		return err
	}
	// A saved cursor always wins: -since replaying over it would write
	// everything since then a second time.
	if !since.IsZero() {
		if cur.LastEventID != "" {
			return fmt.Errorf("read wiki: -since: a cursor is saved in %s; it applies to a first start only (remove the file to start over)", path)
		}
		cur.At = since
	}
	// The id itself is a long JSON array; its age says more at a glance.
	if cur.LastEventID == "" {
		// With -since, cur.At is the start time and Run logs it.
		elog.Info(elog.MsgCursorLoaded, elog.Cursor, "none", elog.Path, path)
	} else {
		elog.Info(elog.MsgCursorLoaded, elog.Cursor, cur.LastEventID, elog.Path, path,
			"age", time.Since(cur.At).Round(time.Second).String())
	}
	cp := &source.Checkpointer{
		Sink:  sink,
		Save:  func() error { return cur.Save(path) },
		Every: cfg.Wiki.CheckpointEvery.D(),
	}

	err = w.Run(ctx, cur.LastEventID, cur.At, func(e bus.Edit, lastID string, at time.Time) error {
		if err := sink.Write(e); err != nil {
			return err
		}
		cur = source.WikiCursor{LastEventID: lastID, At: at}
		return cp.Maybe()
	})
	if err != nil {
		return err
	}
	if err := cp.Now(); err != nil {
		return err
	}
	elog.Info(elog.MsgCursorSaved, elog.Cursor, cur.LastEventID, elog.Path, path)
	return nil
}

// parseSince reads -since: an RFC 3339 time, or a date meaning its start in
// UTC.
func parseSince(s string) (time.Time, error) {
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t, nil
	}
	return time.Parse(time.DateOnly, s)
}
