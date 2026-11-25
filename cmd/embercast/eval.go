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
	"text/tabwriter"
	"time"

	"github.com/jrniemiec/embercast/bus"
	"github.com/jrniemiec/embercast/eval"
	"github.com/jrniemiec/embercast/internal/config"
)

const evalUsage = `usage: embercast eval -a <topic> -b <topic> [flags]

Compares the rising clusters of two clusters topics (-a, -b) over the last
-since (local/embercast-embed-switch.md, Evaluation). Reads Kafka by time,
joins no group, changes nothing. Per topic:
  rising     clusters first marked rising in the window
  hits       of those, the ones that reached -hit distinct authors
  hit rate   hits / rising
  big        hits already at -hit authors when first marked rising
  lead       median minutes from first rising to reaching -hit authors,
             over the other hits: how early the warning came
Then the rising clusters of a and b that share a sample post or a shared
link are paired: "b rises later" is the median of b's first rising minus
a's. The unpaired ones are listed, most authors first: only in a (b missed
them) and only in b (new catches, or noise).

Reading starts -lookback before the window, so a cluster that rose before
it is not counted as new. A cluster process republishes its rising
clusters at every restart; keep the window after the last restart of
either cluster process, or its first minutes count late rises. A cluster
that rose near the end of the window has had little time to grow.

flags:
`

const evalExamples = `
examples:
  embercast eval -a bsky.clusters -b bsky.clusters.nomic -since 6h
  embercast eval -a bsky.clusters -b bsky.clusters.nomic -since 12h -hit 100 -top 20
`

func runEval(args []string, cfg config.Config) error {
	fs := flag.NewFlagSet("eval", flag.ContinueOnError)
	a := fs.String("a", "", "clusters topic of the chain in use, e.g. "+bus.TopicClusters)
	b := fs.String("b", "", "clusters topic of the chain compared with it, e.g. "+bus.TopicClusters+".nomic")
	since := fs.Duration("since", 6*time.Hour, "the window: clusters first rising this long ago or later")
	lookback := fs.Duration("lookback", cfg.Cluster.Window.D(), "read this much before the window (cluster.window)")
	hit := fs.Int("hit", 50, "distinct authors in the cluster window that make a rising cluster a hit")
	top := fs.Int("top", 10, "unpaired clusters to list per side")
	fs.Usage = func() {
		fmt.Fprint(os.Stderr, evalUsage)
		fs.PrintDefaults()
		fmt.Fprint(os.Stderr, evalExamples)
	}
	if err := fs.Parse(args); err != nil {
		return err
	}
	if err := required("eval", fs, "a", "b"); err != nil {
		return err
	}
	if *since <= 0 || *hit <= 0 {
		return errors.New("eval: -since and -hit must be positive")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	from := time.Now().Add(-*since)
	chains := map[string]*eval.Chain{}
	for _, topic := range []string{*a, *b} {
		ch := eval.NewChain(*hit)
		bad := 0
		err := bus.ReadSince(ctx, cfg.Kafka.Brokers, topic, from.Add(-*lookback), cfg.Kafka.FlushTimeout.D(), func(r bus.Record) error {
			var m bus.Cluster
			if err := json.Unmarshal(r.Value, &m); err != nil {
				bad++
				return nil
			}
			ch.Add(m)
			return nil
		})
		if err != nil {
			return fmt.Errorf("eval: %w", err)
		}
		if bad > 0 {
			fmt.Fprintf(os.Stderr, "%s: %d messages not decoded\n", topic, bad)
		}
		chains[topic] = ch
	}

	ra, rb := chains[*a].Rising(from), chains[*b].Rising(from)
	sa, sb := eval.Measure(ra), eval.Measure(rb)
	fmt.Printf("window %s to now (%s), hit = %d authors\n\n", from.Local().Format("Mon 15:04"), *since, *hit)
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', tabwriter.AlignRight)
	fmt.Fprintln(w, "topic\trising\thits\thit rate\tbig\tlead\t")
	for _, r := range []struct {
		t string
		s eval.Stats
	}{{*a, sa}, {*b, sb}} {
		fmt.Fprintf(w, "%s\t%d\t%d\t%.0f%%\t%d\t%s\t\n", r.t, r.s.Rising, r.s.Hits, 100*r.s.HitRate(), r.s.BigAtRise, mins(r.s.Lead))
	}
	w.Flush()

	pairs, onlyA, onlyB := eval.Match(ra, rb)
	fmt.Printf("\npaired %d; only in %s %d; only in %s %d; b rises later by %s (median over pairs)\n",
		len(pairs), *a, len(onlyA), *b, len(onlyB), mins(eval.RiseGap(pairs)))
	list("only in "+*a, onlyA, *top)
	list("only in "+*b, onlyB, *top)
	return nil
}

func list(head string, cs []*eval.Cluster, top int) {
	fmt.Printf("\n%s (most authors first):\n", head)
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	for _, c := range cs[:min(top, len(cs))] {
		title := c.Title
		if title == "" {
			title = "(untitled)"
		}
		fmt.Fprintf(w, "  %d\t%s\t%s\t%s\t\n", c.MaxAuthors, c.Rose.Local().Format("15:04"), c.Kind, title)
	}
	w.Flush()
}

// mins prints d in whole minutes, signed.
func mins(d time.Duration) string { return fmt.Sprintf("%+.0f min", d.Minutes()) }
