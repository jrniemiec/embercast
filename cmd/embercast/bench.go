package main

import (
	"context"
	"encoding/csv"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/jrniemiec/embercast/bench"
	"github.com/jrniemiec/embercast/embed"
	"github.com/jrniemiec/embercast/internal/config"
	"github.com/jrniemiec/embercast/internal/elog"
)

const benchUsage = `usage: embercast bench embed [flags]

Scores embedding models against the golden set (-set): how well each keeps
posts of one story together and apart from other stories and from unrelated
posts, and how fast it embeds. See local/embercast-benchmark-local-llms.md.

Each text is prepared as work embed does (embed.Prepare, embed.min_runes,
embed.max_runes), with the model's clustering prefix in front. Models run
one batch at a time; the first batch is a warm-up and not timed. Vectors are
saved as <out>/vectors_<model>.parquet (speed in vectors_<model>.json) and
reused by the next run unless -force. Results go to stdout and to
<out>/results_embed.csv.

Measures, over all stories and again without the bot stories (weather and
earthquake alerts):
  auc         chance a random same-story pair scores above a random
              different-story pair (story–story across stories, and
              story–unrelated); 1 is perfect, 0.5 is chance
  neighbours  mean share of a story post's k nearest posts from its own
              story, k = min(10, story size - 1)
  same, other, unrel
              median cosine of same-story, other-story and story–unrelated
              pairs (5th and 95th percentiles in the CSV)

OpenAI models need OPENAI_API_KEY; Ollama models a running Ollama (make
up-ollama); MLX models deploy/mlx/server.py (make up-mlx). A model whose
server is down is reported as failed and the run goes on.

flags:
`

const benchExamples = `
examples:
  embercast bench embed
  embercast bench embed -models ollama-bge-m3,mlx-bge-m3-fp16 -force
  embercast bench embed -list
`

// benchCmd runs bench <embed|llm>.
func benchCmd(args []string, cfg config.Config) error {
	if len(args) > 0 {
		switch args[0] {
		case "embed":
			return benchEmbed(args[1:], cfg)
		case "llm":
			return benchLLM(args[1:], cfg)
		case "thresholds":
			return benchThresholds(args[1:], cfg)
		}
	}
	fmt.Fprint(os.Stderr, "usage: embercast bench <embed|llm|thresholds> [flags]\n")
	return errors.New("bench: want embed, llm or thresholds")
}

func benchEmbed(args []string, cfg config.Config) error {
	fs := flag.NewFlagSet("bench embed", flag.ContinueOnError)
	set := fs.String("set", "local/bench/golden_set_embed.parquet", "the golden set")
	out := fs.String("out", "local/bench", "directory for vectors and results_embed.csv")
	names := fs.String("models", "", "comma-separated model names (default: every model in the run; -list shows them)")
	force := fs.Bool("force", false, "embed again even if vectors are saved")
	batch := fs.Int("batch", cfg.Embed.Batch, "texts per call (embed.batch)")
	ollamaURL := fs.String("ollama-url", bench.OllamaURL, "Ollama's OpenAI-compatible embeddings endpoint")
	mlxURL := fs.String("mlx-url", bench.MLXURL, "the MLX server's embeddings endpoint")
	list := fs.Bool("list", false, "list the models and exit")
	fs.Usage = func() {
		fmt.Fprint(os.Stderr, benchUsage)
		fs.PrintDefaults()
		fmt.Fprint(os.Stderr, benchExamples)
	}
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *list {
		for _, m := range bench.Models {
			fmt.Printf("%-34s %-7s %s\n", m.Name, m.Runtime, m.Model)
		}
		for _, m := range bench.Optional {
			fmt.Printf("%-34s %-7s %s (only with -models)\n", m.Name, m.Runtime, m.Model)
		}
		return nil
	}
	models, err := pickModels(*names)
	if err != nil {
		return err
	}

	posts, texts, dropped, err := bench.LoadSet(*set, cfg.Embed.MinRunes, cfg.Embed.MaxRunes)
	if err != nil {
		return fmt.Errorf("bench embed: %w", err)
	}
	fmt.Fprintf(os.Stderr, "%s: %d posts (%d dropped as shorter than %d characters)\n", *set, len(posts), dropped, cfg.Embed.MinRunes)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var rows []benchRow
	for _, m := range models {
		c := &embed.OpenAI{Model: m.Model, Dims: m.Dims, Timeout: 10 * time.Minute, // a local model's first call loads it, MLX's downloads it
			FirstRetry: time.Second, MaxRetry: 30 * time.Second}
		switch m.Runtime {
		case bench.OpenAI:
			c.URL, c.Key = cfg.Embed.URL, os.Getenv("OPENAI_API_KEY")
			c.Timeout = cfg.Embed.Timeout.D()
		case bench.Ollama:
			c.URL = *ollamaURL
		case bench.MLX:
			c.URL = *mlxURL
		}
		fmt.Fprintf(os.Stderr, "%s ...\n", m.Name)
		if m.Runtime == bench.OpenAI && c.Key == "" {
			rows = append(rows, failed(m, errors.New("OPENAI_API_KEY is not set")))
			continue
		}
		mctx, cancel := context.WithTimeout(ctx, 30*time.Minute)
		vecs, sp, cached, err := bench.Embed(mctx, c, m, posts, texts, *batch, *out, *force)
		cancel()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			rows = append(rows, failed(m, err))
			continue
		}
		if cached {
			elog.Info(elog.MsgBenchCached, elog.Model, m.Name, elog.Path, filepath.Join(*out, "vectors_"+m.Name+".parquet"))
		}
		r := benchRow{m: m, dims: len(vecs[0]), speed: sp,
			all: bench.Score(posts, vecs, false), noBot: bench.Score(posts, vecs, true)}
		elog.Info(elog.MsgBenchModel, elog.Model, m.Name, "posts_per_sec", sp.PostsPerSec,
			"auc", r.all.AUC, "neighbours", r.all.Neighbours, "auc_no_bot", r.noBot.AUC, "neighbours_no_bot", r.noBot.Neighbours)
		rows = append(rows, r)
	}

	printBench(rows)
	path := filepath.Join(*out, "results_embed.csv")
	if err := writeBench(path, rows); err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "results: %s\n", path)
	return nil
}

// pickModels returns the named models, or every model in the run.
func pickModels(names string) ([]bench.Model, error) {
	if names == "" {
		return bench.Models, nil
	}
	byName := map[string]bench.Model{}
	for _, m := range append(bench.Models, bench.Optional...) {
		byName[m.Name] = m
	}
	var ms []bench.Model
	for _, n := range strings.Split(names, ",") {
		m, ok := byName[strings.TrimSpace(n)]
		if !ok {
			return nil, fmt.Errorf("bench embed: unknown model %q (-list shows them)", n)
		}
		ms = append(ms, m)
	}
	return ms, nil
}

type benchRow struct {
	m          bench.Model
	err        error
	dims       int
	speed      bench.Speed
	all, noBot bench.Scores
}

func failed(m bench.Model, err error) benchRow {
	elog.Warn(elog.MsgBenchFailed, elog.Model, m.Name, elog.Err, err.Error())
	return benchRow{m: m, err: err}
}

func printBench(rows []benchRow) {
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', tabwriter.AlignRight)
	fmt.Fprintln(w, "model\truntime\tdims\tposts/s\tauc\tneighbours\tauc no bot\tneighb. no bot\tsame\tother\tunrel\t")
	for _, r := range rows {
		if r.err != nil {
			fmt.Fprintf(w, "%s\t%s\tfailed: %v\t\n", r.m.Name, r.m.Runtime, r.err)
			continue
		}
		fmt.Fprintf(w, "%s\t%s\t%d\t%.0f\t%.3f\t%.3f\t%.3f\t%.3f\t%.2f\t%.2f\t%.2f\t\n",
			r.m.Name, r.m.Runtime, r.dims, r.speed.PostsPerSec,
			r.all.AUC, r.all.Neighbours, r.noBot.AUC, r.noBot.Neighbours,
			r.all.Same.P50, r.all.Other.P50, r.all.Unrelated.P50)
	}
	w.Flush()
}

func writeBench(path string, rows []benchRow) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	w := csv.NewWriter(f)
	w.Write([]string{"model", "runtime", "endpoint_model", "prefix", "dims", "error",
		"posts_per_sec", "warmup_sec", "tokens", "batch",
		"story_posts", "stories", "auc", "neighbours",
		"same_p5", "same_p50", "same_p95", "other_p5", "other_p50", "other_p95",
		"unrel_p5", "unrel_p50", "unrel_p95",
		"story_posts_no_bot", "stories_no_bot", "auc_no_bot", "neighbours_no_bot"})
	f4 := func(v float64) string { return strconv.FormatFloat(v, 'f', 4, 64) }
	for _, r := range rows {
		rec := []string{r.m.Name, r.m.Runtime, r.m.Model, r.m.Prefix, strconv.Itoa(r.dims), ""}
		if r.err != nil {
			rec[5] = r.err.Error()
			w.Write(rec)
			continue
		}
		a, n, s := r.all, r.noBot, r.speed
		rec = append(rec, f4(s.PostsPerSec), f4(s.WarmupSec), strconv.Itoa(s.Tokens), strconv.Itoa(s.Batch),
			strconv.Itoa(a.Posts), strconv.Itoa(a.Stories), f4(a.AUC), f4(a.Neighbours),
			f4(a.Same.P5), f4(a.Same.P50), f4(a.Same.P95), f4(a.Other.P5), f4(a.Other.P50), f4(a.Other.P95),
			f4(a.Unrelated.P5), f4(a.Unrelated.P50), f4(a.Unrelated.P95),
			strconv.Itoa(n.Posts), strconv.Itoa(n.Stories), f4(n.AUC), f4(n.Neighbours))
		w.Write(rec)
	}
	w.Flush()
	if err := w.Error(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}
