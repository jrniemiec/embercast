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
	"github.com/jrniemiec/embercast/internal/elog"
	"github.com/jrniemiec/embercast/source"
)

const readUsage = `usage: embercast read bsky [flags]

Reads Bluesky posts from Jetstream until Ctrl-C or SIGTERM, keeping
English posts by default (-lang) of at least 32 characters.

With -sink=file (the default), posts are appended to one JSONL file per UTC
day under -dir. Every 5 s, and on Ctrl-C, the file is flushed and fsynced,
then the cursor is saved to local/run/bsky.cursor (-run-dir). A restart
resumes from it:
  cursor loaded    at startup: the cursor and its age, or cursor=none
  source resumed   on the first event: gap (how far behind live) and lost
                   (stream skipped); lost above 10 s is a WARN, data is gone
Within Jetstream's ~38 h replay window nothing is lost. Posts written after
the last save are written again on restart; duplicates are removed
downstream by URI.

With -sink=stdout, posts are printed as JSON lines as they arrive. It
starts at the live edge and never reads or writes the cursor, so watching
the stream cannot move the archive's position.

Nothing per post is logged below -log-level trace; at trace every post is
logged as "item read" or "item dropped by filter" with the reason.

flags:
`

const readExamples = `
examples:
  embercast read bsky
  embercast read bsky -sink=stdout | jq -r .text
  embercast read bsky -sink=stdout -lang pl
  embercast read bsky -v -log-level trace 2>&1 >/dev/null | jq .
`

// read runs a source reader until Ctrl-C or SIGTERM.
//
// Bluesky only for now. By default posts go to one JSONL file per UTC day
// under -dir, and the reader resumes from the cursor saved in runDir, so a
// restart within Jetstream's replay window loses nothing. -sink=stdout is for
// watching: it starts at the live edge and never touches the saved cursor,
// since stdout is not durable. Logs go to local/logs/read-bsky.jsonl (and to
// stderr with -v), so stdout stays clean for piping:
//
//	embercast read bsky
//	embercast read bsky -sink=stdout | jq -r .text
//	embercast read bsky -sink=stdout -lang pl
func read(args []string, runDir string) error {
	// The source comes before the flags, so it is taken off the front.
	src := ""
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		src, args = args[0], args[1:]
	}

	fs := flag.NewFlagSet("read bsky", flag.ContinueOnError)
	lang := fs.String("lang", "en", "declared post language to keep (BCP 47, e.g. en, pl); regions match too")
	sinkName := fs.String("sink", "file", "where posts go: file|stdout")
	dir := fs.String("dir", filepath.Join("local", "data", "raw", "bsky"), "directory for the file sink")
	fs.Usage = func() {
		fmt.Fprint(os.Stderr, readUsage)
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

	b := &source.Bsky{Lang: *lang}
	switch *sinkName {
	case "stdout":
		sink := source.NewStdoutSink()
		defer sink.Close()
		return b.Run(ctx, 0, 0, func(p bus.Post, _, _ int64) error {
			return sink.Write(p)
		})
	case "file":
	default:
		return fmt.Errorf("read bsky: unknown sink %q (file|stdout)", *sinkName)
	}

	sink, err := source.NewFileSink(*dir)
	if err != nil {
		return err
	}
	defer sink.Close()

	path := filepath.Join(runDir, "bsky.cursor")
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
	cp := &source.Checkpointer{Sink: sink, Save: func() error { return cur.Save(path) }}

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
