package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jrniemiec/embercast/archive"
	"github.com/jrniemiec/embercast/bus"
	"github.com/jrniemiec/embercast/internal/config"
	"github.com/jrniemiec/embercast/internal/elog"
)

// pollWait is how long one poll waits for records, which bounds how late a
// quiet partition's file is finished and how slowly Ctrl-C is noticed.
const pollWait = 5 * time.Second

// statsEvery is how often work archive writes its stats line.
const statsEvery = time.Minute

const archiveUsage = `usage: embercast work archive [flags]

Archives the %s topic as Parquet until Ctrl-C or SIGTERM, as consumer
group %s (-group):
  <-dir>/%s/dt=YYYY-MM-DD/p<partition>-o<first offset>.parquet
dt is the UTC day the posts were published to Kafka; query by created_at.
A new group starts at the oldest post still in the topic.

Each Kafka partition has one open file, finished when it holds -roll of the
stream, when the publish day changes, or after -roll on a quiet partition.
Finishing writes the file under a hidden temp name, fsyncs, renames it into
place, then commits the partition's offset, and logs "archive file written".
A crash before the commit redoes the file under the same name, so it leaves
no duplicate files. Ctrl-C finishes and commits every open file.

Several copies may run: the group divides the partitions between them.

flags (defaults from the config):
`

const archiveExamples = `
examples:
  embercast work archive
  embercast work archive -dir /tmp/arch -group embercast.archive.test
  duckdb -c "SELECT count(*) FROM 'local/data/archive/bsky_posts/*/*.parquet'"
  jq -c 'select(.msg == "archive file written")' local/logs/work-archive.jsonl
`

const workUsage = `usage: embercast work <worker> [flags]

workers:
  archive   bsky.posts to Parquet files for DuckDB

embercast work <worker> -h for a worker's flags.
`

// work runs a worker: archive only for now.
func work(args []string, cfg config.Config) error {
	name := ""
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		name, args = args[0], args[1:]
	}
	switch name {
	case "archive":
		return workArchive(args, cfg)
	case "":
		if wantsHelp(args) {
			fmt.Fprint(os.Stderr, workUsage)
			return flag.ErrHelp
		}
		return fmt.Errorf("work: name a worker: archive")
	default:
		return fmt.Errorf("work %s: not implemented yet", name)
	}
}

func workArchive(args []string, cfg config.Config) error {
	fs := flag.NewFlagSet("work archive", flag.ContinueOnError)
	dir := fs.String("dir", cfg.Paths.ArchiveDir, "archive root (paths.archive_dir)")
	roll := fs.Duration("roll", cfg.Archive.RollEvery.D(), "stream time per file, and the longest a file stays open (archive.roll_every)")
	group := fs.String("group", bus.GroupArchive, "consumer group; another name archives the topic again, e.g. into a test -dir, without moving the real group's offsets")
	fs.Usage = func() {
		fmt.Fprintf(os.Stderr, archiveUsage, bus.TopicPosts, bus.GroupArchive, archive.TablePosts)
		fs.PrintDefaults()
		fmt.Fprint(os.Stderr, archiveExamples)
	}
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *roll <= 0 {
		return fmt.Errorf("work archive: -roll %s is not positive", *roll)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Commits get their own deadline, not ctx: the last ones happen after
	// Ctrl-C has cancelled it.
	timeout := cfg.Kafka.FlushTimeout.D()
	var c *bus.Consumer
	w, err := archive.NewWriter(*dir, *roll, func(r bus.Record) error {
		cctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		return c.Commit(cctx, r)
	})
	if err != nil {
		return err
	}
	c, err = bus.NewConsumer(cfg.Kafka.Brokers, *group, bus.TopicPosts, timeout, w.Discard)
	if err != nil {
		return err
	}
	defer c.Close()

	lastStats := time.Now()
	for ctx.Err() == nil {
		recs, perr := c.Poll(ctx, pollWait)
		if perr != nil && ctx.Err() == nil {
			elog.Warn(elog.MsgConsumeErr, elog.Topic, bus.TopicPosts, elog.Err, perr.Error())
		}
		err := func() error {
			defer c.Done()
			for _, r := range recs {
				if err := w.Add(r); err != nil {
					return err
				}
			}
			return w.RollDue()
		}()
		if err != nil {
			return err
		}
		if time.Since(lastStats) >= statsEvery {
			w.LogStats()
			lastStats = time.Now()
		}
	}
	w.LogStats()
	return w.Close()
}
