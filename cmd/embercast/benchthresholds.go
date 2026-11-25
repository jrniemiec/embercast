package main

import (
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"text/tabwriter"

	"github.com/jrniemiec/embercast/bench"
	"github.com/jrniemiec/embercast/internal/config"
)

const thresholdsUsage = `usage: embercast bench thresholds [flags]

Maps cosine cutoffs from one embedding model to another: for each cutoff of
-from (-at), the -to cutoff that lets the same share of different-story
pairs through (wrong joins), and the share of same-story pairs each keeps.
Pairs come from the golden set (-set), with the vectors bench embed saved in
-out; nothing is embedded. Bot stories (weather, earthquake alerts) are left
out unless -bots.

flags:
`

const thresholdsExamples = `
examples:
  embercast bench thresholds
  embercast bench thresholds -at 0.70 -to ollama-qwen3-embedding-0.6b
`

func benchThresholds(args []string, cfg config.Config) error {
	fs := flag.NewFlagSet("bench thresholds", flag.ContinueOnError)
	set := fs.String("set", "local/bench/golden_set_embed.parquet", "the golden set")
	out := fs.String("out", "local/bench", "directory with bench embed's vectors")
	from := fs.String("from", "openai-3-small-512", "model whose cutoffs are known")
	to := fs.String("to", "ollama-nomic-embed-text", "model to find cutoffs for")
	at := fs.String("at", "0.50,0.60,0.65,0.70,0.75", "comma-separated cutoffs of -from")
	bots := fs.Bool("bots", false, "keep the bot stories")
	fs.Usage = func() {
		fmt.Fprint(os.Stderr, thresholdsUsage)
		fs.PrintDefaults()
		fmt.Fprint(os.Stderr, thresholdsExamples)
	}
	if err := fs.Parse(args); err != nil {
		return err
	}
	var cuts []float64
	for _, s := range strings.Split(*at, ",") {
		v, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
		if err != nil {
			return fmt.Errorf("bench thresholds: -at %q: %w", s, err)
		}
		cuts = append(cuts, v)
	}

	posts, _, _, err := bench.LoadSet(*set, cfg.Embed.MinRunes, cfg.Embed.MaxRunes)
	if err != nil {
		return fmt.Errorf("bench thresholds: %w", err)
	}
	a, err := bench.LoadVectors(*out, *from, posts)
	if err != nil {
		return fmt.Errorf("bench thresholds: %s: %w (run bench embed -models %s)", *from, err, *from)
	}
	b, err := bench.LoadVectors(*out, *to, posts)
	if err != nil {
		return fmt.Errorf("bench thresholds: %s: %w (run bench embed -models %s)", *to, err, *to)
	}
	sameA, diffA := bench.Pairs(posts, a, !*bots)
	sameB, diffB := bench.Pairs(posts, b, !*bots)
	fmt.Printf("%d same-story pairs, %d different-story pairs\n", len(sameA), len(diffA))

	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', tabwriter.AlignRight)
	fmt.Fprintf(w, "%s\twrong joins\tsame kept\t%s\tsame kept\t\n", *from, *to)
	for _, t := range cuts {
		rate := bench.Above(diffA, t)
		tb := bench.AtRate(diffB, rate)
		fmt.Fprintf(w, "%.3f\t%.3f%%\t%.1f%%\t%.3f\t%.1f%%\t\n",
			t, 100*rate, 100*bench.Above(sameA, t), tb, 100*bench.Above(sameB, tb))
	}
	return w.Flush()
}
