package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/jrniemiec/embercast/bus"
	"github.com/jrniemiec/embercast/source"
)

const readUsage = `usage: embercast read bsky [flags]

flags:
`

// read runs a source reader until Ctrl-C or SIGTERM.
//
// First version: Bluesky only, posts printed to stdout as JSON lines, and
// always starting at the live edge — the cursor is not saved yet, so a
// restart does not resume. Logs go to local/logs/read-bsky.jsonl (and to
// stderr with -v), so stdout stays clean for piping:
//
//	embercast read bsky | jq -r .text
//	embercast read bsky -lang pl
func read(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("read: name a source: bsky")
	}
	if args[0] != "bsky" {
		return fmt.Errorf("read %s: not implemented yet", args[0])
	}

	fs := flag.NewFlagSet("read bsky", flag.ContinueOnError)
	lang := fs.String("lang", "en", "declared post language to keep (BCP 47, e.g. en, pl); regions match too")
	fs.Usage = func() {
		fmt.Fprint(os.Stderr, readUsage)
		fs.PrintDefaults()
	}
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	sink := source.NewStdoutSink()
	defer sink.Close()

	emit := func(p bus.Post, cursor int64) error {
		return sink.Write(p)
	}
	return (&source.Bsky{Lang: *lang}).Run(ctx, 0, emit)
}
