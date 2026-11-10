package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/jrniemiec/embercast/bus"
	"github.com/jrniemiec/embercast/internal/elog"
	"github.com/jrniemiec/embercast/source"
)

const readUsage = `usage: embercast read bsky [flags]

flags:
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
	if len(args) == 0 {
		return fmt.Errorf("read: name a source: bsky")
	}
	if args[0] != "bsky" {
		return fmt.Errorf("read %s: not implemented yet", args[0])
	}

	fs := flag.NewFlagSet("read bsky", flag.ContinueOnError)
	lang := fs.String("lang", "en", "declared post language to keep (BCP 47, e.g. en, pl); regions match too")
	sinkName := fs.String("sink", "file", "where posts go: file|stdout")
	dir := fs.String("dir", filepath.Join("local", "data", "raw", "bsky"), "directory for the file sink")
	fs.Usage = func() {
		fmt.Fprint(os.Stderr, readUsage)
		fs.PrintDefaults()
	}
	if err := fs.Parse(args[1:]); err != nil {
		return err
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
