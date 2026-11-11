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
// values this run would use: lang, min_runes, the topic, checkpoint_every,
// the cursor path, lost_warn, flush_timeout.
const readUsage = `usage: embercast read bsky [flags]

Reads Bluesky posts from Jetstream until Ctrl-C or SIGTERM, keeping posts
declared as %q (-lang) of at least %d characters (bsky.min_runes).

With -sink=kafka (the default), posts are published to the %s topic,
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

If Kafka does not answer at startup, or does not acknowledge within %s
(kafka.flush_timeout), read exits with an error and without saving the
cursor; restart it once Kafka is back.

With -sink=stdout, posts are printed as JSON lines as they arrive. It
starts at the live edge and never reads or writes the cursor, so watching
the stream cannot move the archive's position.

Nothing per post is logged below -log-level trace; at trace every post is
logged as "item read" or "item dropped by filter" with the reason, until
log.trace_auto_off (%s) drops the level back to info.

The other bsky.* settings (url, timeouts, retries) are in the config file;
embercast config | jq .bsky shows them.

flags (defaults from the config):
`

const readExamples = `
examples:
  embercast read bsky
  embercast read bsky -sink=file
  embercast read bsky -sink=stdout | jq -r .text
  embercast read bsky -sink=stdout -lang pl
  embercast read bsky -v -log-level trace 2>&1 >/dev/null | jq .
`

// read runs a source reader until Ctrl-C or SIGTERM.
//
// Bluesky only for now. By default posts go to the bsky.posts topic
// (-sink=file writes one JSONL file per UTC day under -dir instead), and the
// reader resumes from the cursor saved in runDir, so a restart within
// Jetstream's replay window loses nothing. -sink=stdout is for
// watching: it starts at the live edge and never touches the saved cursor,
// since stdout is not durable. Logs go to local/logs/read-bsky.jsonl (and to
// stderr with -v), so stdout stays clean for piping:
//
//	embercast read bsky
//	embercast read bsky -sink=stdout | jq -r .text
//	embercast read bsky -sink=stdout -lang pl
func read(args []string, cfg config.Config) error {
	// The source comes before the flags, so it is taken off the front.
	src := ""
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		src, args = args[0], args[1:]
	}

	fs := flag.NewFlagSet("read bsky", flag.ContinueOnError)
	lang := fs.String("lang", cfg.Bsky.Lang, "declared post language to keep (BCP 47, e.g. en, pl); regions match too (bsky.lang)")
	sinkName := fs.String("sink", "kafka", "where posts go: kafka|file|stdout")
	dir := fs.String("dir", cfg.Bsky.Dir, "directory for -sink=file (bsky.dir)")
	path := filepath.Join(cfg.Paths.RunDir, "bsky.cursor")
	fs.Usage = func() {
		fmt.Fprintf(os.Stderr, readUsage, cfg.Bsky.Lang, cfg.Bsky.MinRunes, bus.TopicPosts,
			cfg.Bsky.CheckpointEvery, path, cfg.Bsky.LostWarn, cfg.Kafka.FlushTimeout, cfg.Log.TraceAutoOff)
		fs.PrintDefaults()
		fmt.Fprint(os.Stderr, readExamples)
	}
	if err := fs.Parse(args); err != nil {
		return err
	}
	switch src {
	case "bsky":
	case "":
		return fmt.Errorf("read: name a source: bsky")
	default:
		return fmt.Errorf("read %s: not implemented yet", src)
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
		return b.Run(ctx, 0, 0, func(p bus.Post, _, _ int64) error {
			return sink.Write(p)
		})
	case "kafka", "file":
	default:
		return fmt.Errorf("read bsky: unknown sink %q (kafka|file|stdout)", *sinkName)
	}

	var sink source.Sink
	var err error
	if *sinkName == "kafka" {
		sink, err = bus.NewProducer(cfg.Kafka.Brokers, bus.TopicPosts, cfg.Kafka.FlushTimeout.D())
	} else {
		sink, err = source.NewFileSink(*dir)
	}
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
		elog.Info(elog.MsgCursorLoaded, elog.Cursor, cur.Cursor, elog.Path, path,
			"age", time.Since(time.UnixMicro(cur.TimeUS)).Round(time.Second).String())
	}
	cp := &source.Checkpointer{
		Sink:  sink,
		Save:  func() error { return cur.Save(path) },
		Every: cfg.Bsky.CheckpointEvery.D(),
	}

	err = b.Run(ctx, cur.Cursor, cur.TimeUS, func(p bus.Post, cursor, timeUS int64) error {
		if err := sink.Write(p); err != nil {
			return err
		}
		cur = source.BskyCursor{Cursor: cursor, TimeUS: timeUS}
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
