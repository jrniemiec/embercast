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

const archiveUsage = `usage: embercast work archive <topic> -group <group> [flags]

Archives one Kafka topic as Parquet until Ctrl-C or SIGTERM. The topic and
-group are required:
  topic              table        consumer group (-group)
  %-18s %-12s %s
  %-18s %-12s %s
  %-18s %-12s %s
Files go to <-dir>/<table>/dt=YYYY-MM-DD/p<partition>-o<first offset>.parquet.
dt is the UTC day the messages were published to Kafka; query by event time
(created_at for posts, edited_at for edits). A new group starts at the
oldest message still in the topic. Each topic is its own process, with its
own log: ~/.embercast/logs/work-archive-bsky.posts.jsonl for posts,
work-archive-wiki.edits.jsonl for edits, work-archive-llm.calls.jsonl for
LLM calls.

Each Kafka partition has one open file, finished when it holds -roll of the
stream, when the publish day changes, or after -roll on a quiet partition.
Finishing writes the file under a hidden temp name, fsyncs, renames it into
place, then commits the partition's offset, and logs "archive file written".
A crash before the commit redoes the file under the same name, so it leaves
no duplicate files. Ctrl-C finishes and commits every open file.

Several copies per topic may run: the group divides the partitions between
them.

flags (defaults from the config):
`

const archiveExamples = `
examples:
  embercast work archive bsky.posts -env prod -config ~/.embercast/config/embercast-openai.jsonc -group embercast.archive
  embercast work archive wiki.edits -env prod -config ~/.embercast/config/embercast-openai.jsonc -group embercast.archive.edits
  embercast work archive llm.calls -env prod -config ~/.embercast/config/embercast-openai.jsonc -group embercast.archive.calls
  embercast work archive bsky.posts -env test -config ~/.embercast/config/embercast-openai.jsonc -group embercast.archive.test -dir /tmp/arch
  duckdb -c "SELECT count(*) FROM '$HOME/.embercast/data/archive/bsky_posts/*/*.parquet'"
  jq -c 'select(.msg == "archive file written")' ~/.embercast/logs/work-archive-bsky.posts.jsonl
`

const workUsage = `usage: embercast work <worker> [flags]

workers:
  archive   a topic (bsky.posts, wiki.edits) to Parquet files for DuckDB
  embed     bsky.posts to vectors on bsky.vectors, via OpenAI
  cluster   bsky.vectors to rising clusters on bsky.clusters
  wikiwatch wiki.edits to spiking pages on wiki.spikes
  match     bsky.clusters and wiki.spikes to events on events

embercast work <worker> -h for a worker's flags.
`

// work runs a worker: archive, embed, cluster, wikiwatch or match.
func work(args []string, cfg config.Config) error {
	name := ""
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		name, args = args[0], args[1:]
	}
	switch name {
	case "archive":
		return workArchive(args, cfg)
	case "embed":
		return workEmbed(args, cfg)
	case "cluster":
		return workCluster(args, cfg)
	case "wikiwatch":
		return workWikiwatch(args, cfg)
	case "match":
		return workMatch(args, cfg)
	case "":
		if wantsHelp(args) {
			fmt.Fprint(os.Stderr, workUsage)
			return flag.ErrHelp
		}
		return fmt.Errorf("work: name a worker: archive|embed|cluster|wikiwatch|match")
	default:
		return fmt.Errorf("work %s: not implemented yet", name)
	}
}

// workArchive runs work archive <topic>. The topic is a word, not a flag,
// so it is part of the component name: each topic's archive gets its own
// log file.
func workArchive(args []string, cfg config.Config) error {
	topic := ""
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		topic, args = args[0], args[1:]
	}

	fs := flag.NewFlagSet("work archive", flag.ContinueOnError)
	dir := fs.String("dir", cfg.Paths.ArchiveDir, "archive root (paths.archive_dir)")
	roll := fs.Duration("roll", cfg.Archive.RollEvery.D(), "stream time per file, and the longest a file stays open (archive.roll_every)")
	group := fs.String("group", "", "consumer group, e.g. "+bus.GroupArchive+"; another name archives the topic again, e.g. into a test -dir, without moving that group's offsets")
	fs.Usage = func() {
		fmt.Fprintf(os.Stderr, archiveUsage,
			bus.TopicPosts, archive.TablePosts, bus.GroupArchive,
			bus.TopicEdits, archive.TableEdits, bus.GroupArchiveEdits,
			bus.TopicLLMCalls, archive.TableCalls, bus.GroupArchiveCalls)
		fs.PrintDefaults()
		fmt.Fprint(os.Stderr, archiveExamples)
	}
	if err := fs.Parse(args); err != nil {
		return err
	}
	if topic == "" {
		return fmt.Errorf("work archive: name the topic: %s|%s|%s", bus.TopicPosts, bus.TopicEdits, bus.TopicLLMCalls)
	}
	if err := required("work archive "+topic, fs, "group"); err != nil {
		return err
	}
	if err := begin(); err != nil {
		return err
	}
	if *roll <= 0 {
		return fmt.Errorf("work archive: -roll %s is not positive", *roll)
	}

	switch topic {
	case bus.TopicPosts:
		return runArchive(cfg, topic, *group, func(commit func(bus.Record) error) (*archive.Writer[archive.Post], error) {
			return archive.NewPostWriter(*dir, *roll, commit)
		})
	case bus.TopicEdits:
		return runArchive(cfg, topic, *group, func(commit func(bus.Record) error) (*archive.Writer[archive.Edit], error) {
			return archive.NewEditWriter(*dir, *roll, commit)
		})
	case bus.TopicLLMCalls:
		return runArchive(cfg, topic, *group, func(commit func(bus.Record) error) (*archive.Writer[archive.Call], error) {
			return archive.NewCallWriter(*dir, *roll, commit)
		})
	default:
		return fmt.Errorf("work archive: no table for topic %q (%s|%s|%s)", topic, bus.TopicPosts, bus.TopicEdits, bus.TopicLLMCalls)
	}
}

// runArchive consumes topic as group into the writer newWriter makes, until
// Ctrl-C or SIGTERM.
func runArchive[R any](cfg config.Config, topic, group string, newWriter func(commit func(bus.Record) error) (*archive.Writer[R], error)) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Commits get their own deadline, not ctx: the last ones happen after
	// Ctrl-C has cancelled it.
	timeout := cfg.Kafka.FlushTimeout.D()
	var c *bus.Consumer
	w, err := newWriter(func(r bus.Record) error {
		cctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		return c.Commit(cctx, r)
	})
	if err != nil {
		return err
	}
	c, err = bus.NewConsumer(cfg.Kafka.Brokers, group, topic, false, timeout, w.Discard)
	if err != nil {
		return err
	}
	defer c.Close()

	lastStats := time.Now()
	for ctx.Err() == nil {
		recs, perr := c.Poll(ctx, pollWait)
		if perr != nil && ctx.Err() == nil {
			elog.Warn(elog.MsgConsumeErr, elog.Topic, topic, elog.Err, perr.Error())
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
