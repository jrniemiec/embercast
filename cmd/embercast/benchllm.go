package main

import (
	"context"
	"encoding/csv"
	"encoding/json"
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

	"github.com/jrniemiec/llm"

	"github.com/jrniemiec/embercast/bench"
	"github.com/jrniemiec/embercast/classify"
	"github.com/jrniemiec/embercast/internal/config"
	"github.com/jrniemiec/embercast/internal/elog"
)

const benchLLMUsage = `usage: embercast bench llm [flags]

Replays the recorded gpt-4o-mini calls in the golden set (titles and event
summaries) against local LLMs served by Ollama, under classify's current
prompts and validation; gpt-4o-mini is not called again. Each model runs
alone: every loaded Ollama model is unloaded first, so its memory can be
measured. One warm-up call (model loading) is not counted.

Writes to -out:
  replies_llm_<model>.jsonl    every reply; reused unless -force
  replies_llm_<model>.json     the model's memory and warm-up time
  results_llm.csv              valid replies, retries, latency, tokens/s, memory
  side_by_side_llm.md          each case's input with every model's answer next
                               to gpt-4o-mini's, to judge quality by eye

flags:
`

const benchLLMExamples = `
examples:
  embercast bench llm
  embercast bench llm -models qwen3:8b -force
`

// llmRun is one model's replies and measures.
type llmRun struct {
	name    string
	err     error
	replies []bench.Reply
	meta    llmMeta
}

// llmMeta is saved next to a model's replies.
type llmMeta struct {
	OllamaBytes int64   `json:"ollama_bytes"` // /api/ps size
	RSSBytes    int64   `json:"rss_bytes"`    // llama-server resident memory
	WarmupSec   float64 `json:"warmup_sec"`
	NumCtx      int     `json:"num_ctx"`
}

func benchLLM(args []string, cfg config.Config) error {
	fs := flag.NewFlagSet("bench llm", flag.ContinueOnError)
	set := fs.String("set", "local/bench/golden_set_llm.parquet", "the golden set")
	out := fs.String("out", "local/bench", "directory for replies and results")
	names := fs.String("models", "", "comma-separated Ollama models (default: "+llmNames(bench.LLMModels)+")")
	force := fs.Bool("force", false, "ask again even if replies are saved")
	host := fs.String("ollama", bench.OllamaHost, "Ollama's API")
	numCtx := fs.Int("num-ctx", 4096, "context window in tokens; the longest input is ~1,500 with the prompt")
	tries := fs.Int("tries", classify.DefaultTries, "calls per case: an error or invalid reply is asked again (classify.tries)")
	timeout := fs.Duration("timeout", 5*time.Minute, "one call")
	fs.Usage = func() {
		fmt.Fprint(os.Stderr, benchLLMUsage)
		fs.PrintDefaults()
		fmt.Fprint(os.Stderr, benchLLMExamples)
	}
	if err := fs.Parse(args); err != nil {
		return err
	}
	models := bench.LLMModels
	if *names != "" {
		models = nil
		for _, n := range strings.Split(*names, ",") {
			models = append(models, bench.LLMModel{Name: strings.TrimSpace(n)})
		}
	}
	cases, err := bench.LoadCases(*set)
	if err != nil {
		return fmt.Errorf("bench llm: %w", err)
	}
	fmt.Fprintf(os.Stderr, "%s: %d cases\n", *set, len(cases))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var runs []llmRun
	for _, m := range models {
		fmt.Fprintf(os.Stderr, "%s ...\n", m.Name)
		run := runLLM(ctx, m, cases, *out, *host, *numCtx, *tries, *timeout, *force)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if run.err != nil {
			elog.Warn(elog.MsgBenchFailed, elog.Model, m.Name, elog.Err, run.err.Error())
		} else {
			t, e := bench.Stats(run.replies, "title"), bench.Stats(run.replies, "event")
			elog.Info(elog.MsgBenchModel, elog.Model, m.Name,
				"title_valid", t.FirstTry+t.Retried, "event_valid", e.FirstTry+e.Retried,
				"title_p50_ms", t.P50.Milliseconds(), "event_p50_ms", e.P50.Milliseconds(),
				"rss_bytes", run.meta.RSSBytes)
		}
		runs = append(runs, run)
	}

	printLLM(cases, runs)
	path := filepath.Join(*out, "results_llm.csv")
	if err := writeLLM(path, cases, runs); err != nil {
		return err
	}
	sbs := filepath.Join(*out, "side_by_side_llm.md")
	if err := writeSideBySide(sbs, cases, runs); err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "results: %s\nside by side: %s\n", path, sbs)
	return nil
}

func llmNames(ms []bench.LLMModel) string {
	var ns []string
	for _, m := range ms {
		ns = append(ns, m.Name)
	}
	return strings.Join(ns, ",")
}

func fileName(model string) string { return strings.NewReplacer(":", "-", "/", "-").Replace(model) }

// runLLM replays every case against m, or loads its saved replies.
func runLLM(ctx context.Context, m bench.LLMModel, cases []bench.Case, out, host string, numCtx, tries int, timeout time.Duration, force bool) llmRun {
	run := llmRun{name: m.Name}
	rpath := filepath.Join(out, "replies_llm_"+fileName(m.Name)+".jsonl")
	mpath := filepath.Join(out, "replies_llm_"+fileName(m.Name)+".json")
	if !force {
		if rs, err := bench.LoadReplies(rpath, cases); err == nil {
			if b, err := os.ReadFile(mpath); err == nil && json.Unmarshal(b, &run.meta) == nil {
				run.replies = rs
				elog.Info(elog.MsgBenchCached, elog.Model, m.Name, elog.Path, rpath)
				return run
			}
		}
	}
	p, err := llm.New(llm.ProviderConfig{Provider: "ollama", Model: m.Name, Host: host,
		Think: m.Think, NumCtx: numCtx, NoTruncate: true, Timeout: timeout})
	if err != nil {
		run.err = err
		return run
	}
	c := &classify.Classifier{LLM: p, Timeout: timeout, Tries: tries} // no budget: local calls cost nothing
	if err := bench.UnloadAll(ctx, host); err != nil {
		run.err = err
		return run
	}
	began := time.Now()
	if _, err := c.Replay(ctx, cases[0].Job, cases[0].Input); err != nil && ctx.Err() == nil {
		// a warm-up that fails validation is fine; one that cannot call is not
		if _, _, cerr := p.Chat(ctx, "", []llm.Message{{Role: llm.RoleUser, Content: "ok"}}); cerr != nil {
			run.err = fmt.Errorf("warm-up: %w", cerr)
			return run
		}
	}
	run.meta = llmMeta{WarmupSec: time.Since(began).Seconds(), NumCtx: numCtx}
	for i, cs := range cases {
		calls, err := c.Replay(ctx, cs.Job, cs.Input)
		if ctx.Err() != nil {
			run.err = ctx.Err()
			return run
		}
		r := bench.NewReply(cs, calls, err)
		run.replies = append(run.replies, r)
		fmt.Fprintf(os.Stderr, "  %2d/%d %s %s: %d call(s), %v%s\n", i+1, len(cases), cs.Job, cs.Stratum,
			r.Calls, time.Duration(sum(r.Took))*time.Millisecond, errSuffix(r.Err))
	}
	mem, err := bench.MeasureMemory(ctx, host, m.Name)
	if err != nil {
		elog.Warn(elog.MsgBenchFailed, elog.Model, m.Name, elog.Err, "memory: "+err.Error())
	}
	run.meta.OllamaBytes, run.meta.RSSBytes = mem.Ollama, mem.RSS
	if err := bench.SaveReplies(rpath, run.replies); err != nil {
		run.err = err
		return run
	}
	b, _ := json.MarshalIndent(run.meta, "", "  ")
	if err := os.WriteFile(mpath, b, 0o644); err != nil {
		run.err = err
	}
	return run
}

func sum(xs []int64) int64 {
	var s int64
	for _, x := range xs {
		s += x
	}
	return s
}

func errSuffix(e string) string {
	if e == "" {
		return ""
	}
	return " FAILED: " + clip(e, 120)
}

func clip(s string, n int) string {
	s = strings.Join(strings.Fields(s), " ")
	if r := []rune(s); len(r) > n {
		return string(r[:n]) + "…"
	}
	return s
}

func gb(b int64) string {
	if b == 0 {
		return "—"
	}
	return fmt.Sprintf("%.2f GB", float64(b)/(1<<30))
}

func printLLM(cases []bench.Case, runs []llmRun) {
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', tabwriter.AlignRight)
	fmt.Fprintln(w, "model\tjob\tcases\tvalid 1st\tretried\tfailed\tp50\tp95\tout tok/s\ttok out\tmemory (ollama)\tmemory (rss)\t")
	row := func(name, job string, s bench.LLMStats, meta llmMeta) {
		fmt.Fprintf(w, "%s\t%s\t%d\t%d\t%d\t%d\t%.1fs\t%.1fs\t%.0f\t%.0f\t%s\t%s\t\n", name, job, s.Cases,
			s.FirstTry, s.Retried, s.Failed, s.P50.Seconds(), s.P95.Seconds(), s.OutPerSec, s.TokensOut,
			gb(meta.OllamaBytes), gb(meta.RSSBytes))
	}
	for _, job := range []string{"title", "event"} {
		row("gpt-4o-mini (recorded)", job, bench.RecordedStats(cases, job), llmMeta{})
		for _, r := range runs {
			if r.err != nil {
				fmt.Fprintf(w, "%s\t%s\tfailed: %v\t\n", r.name, job, r.err)
				continue
			}
			row(r.name, job, bench.Stats(r.replies, job), r.meta)
		}
	}
	w.Flush()
}

func writeLLM(path string, cases []bench.Case, runs []llmRun) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	w := csv.NewWriter(f)
	w.Write([]string{"model", "job", "error", "cases", "valid_first_try", "retried", "failed",
		"p50_ms", "p95_ms", "out_tokens_per_sec", "tokens_out_per_call",
		"ollama_bytes", "rss_bytes", "warmup_sec", "num_ctx"})
	rec := func(name, job, e string, s bench.LLMStats, m llmMeta) {
		f2 := func(v float64) string { return strconv.FormatFloat(v, 'f', 2, 64) }
		w.Write([]string{name, job, e, strconv.Itoa(s.Cases), strconv.Itoa(s.FirstTry), strconv.Itoa(s.Retried),
			strconv.Itoa(s.Failed), strconv.FormatInt(s.P50.Milliseconds(), 10), strconv.FormatInt(s.P95.Milliseconds(), 10),
			f2(s.OutPerSec), f2(s.TokensOut), strconv.FormatInt(m.OllamaBytes, 10), strconv.FormatInt(m.RSSBytes, 10),
			f2(m.WarmupSec), strconv.Itoa(m.NumCtx)})
	}
	for _, job := range []string{"title", "event"} {
		rec("openai:gpt-4o-mini (recorded)", job, "", bench.RecordedStats(cases, job), llmMeta{})
		for _, r := range runs {
			if r.err != nil {
				rec(r.name, job, r.err.Error(), bench.LLMStats{}, llmMeta{})
				continue
			}
			rec(r.name, job, "", bench.Stats(r.replies, job), r.meta)
		}
	}
	w.Flush()
	if err := w.Error(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

// answer is the fields of a title or event reply shown side by side.
type answer struct {
	Title       string `json:"title"`
	Description string `json:"description"`
	Summary     string `json:"summary"`
	Category    string `json:"category"`
	Kind        string `json:"kind"`
	Mixed       *bool  `json:"mixed"`
}

func parseAnswer(s string) (answer, error) {
	var a answer
	i, j := strings.Index(s, "{"), strings.LastIndex(s, "}")
	if i < 0 || j < i {
		return a, errors.New("no JSON object")
	}
	err := json.Unmarshal([]byte(s[i:j+1]), &a)
	return a, err
}

func cell(s string) string { return strings.ReplaceAll(clip(s, 400), "|", "\\|") }

// writeSideBySide writes each case's input and every model's answer, for
// Janusz to judge.
func writeSideBySide(path string, cases []bench.Case, runs []llmRun) error {
	var b strings.Builder
	fmt.Fprintf(&b, "# LLM benchmark: answers side by side\n\nWritten by `embercast bench llm` at %s. "+
		"gpt-4o-mini's answers are the ones recorded in production. Prompts: %s, %s.\n",
		time.Now().Format("2006-01-02 15:04"), classify.TitlePrompt, classify.EventPrompt)
	n := map[string]int{}
	for i, c := range cases {
		n[c.Job]++
		label := "T"
		if c.Job == "event" {
			label = "E"
		}
		fmt.Fprintf(&b, "\n## %s%02d · %s · %s\n\n", label, n[c.Job], c.Job, c.Stratum)
		fmt.Fprintf(&b, "<details><summary>input (%s)</summary>\n\n```\n%s\n```\n</details>\n\n", c.Subject, strings.TrimSpace(c.Input))
		if c.Job == "title" {
			b.WriteString("| model | title | description | category | kind | calls | time |\n|---|---|---|---|---|---|---|\n")
		} else {
			b.WriteString("| model | title | summary | mixed | calls | time |\n|---|---|---|---|---|---|\n")
		}
		line := func(name, output, e string, calls int, ms int64) {
			a, perr := parseAnswer(output)
			if perr != nil {
				a.Title = "(no JSON) " + output
			}
			t := fmt.Sprintf("%.1fs", float64(ms)/1000)
			mark := ""
			if e != "" {
				mark = " ⚠ " + cell(e)
			}
			if c.Job == "title" {
				fmt.Fprintf(&b, "| %s | %s%s | %s | %s | %s | %d | %s |\n", name, cell(a.Title), mark,
					cell(a.Description), a.Category, a.Kind, calls, t)
				return
			}
			mixed := ""
			if a.Mixed != nil {
				mixed = strconv.FormatBool(*a.Mixed)
			}
			fmt.Fprintf(&b, "| %s | %s%s | %s | %s | %d | %s |\n", name, cell(a.Title), mark, cell(a.Summary), mixed, calls, t)
		}
		line("gpt-4o-mini", c.Output, "", 1, c.TookMs)
		for _, r := range runs {
			if r.err != nil {
				continue
			}
			rp := r.replies[i]
			line(r.name, rp.Output, rp.Err, rp.Calls, sum(rp.Took))
		}
	}
	return os.WriteFile(path, []byte(b.String()), 0o644)
}
