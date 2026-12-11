// Command embercast is the single binary behind every embercast process. It
// takes a subcommand naming the one job this process runs, so each job has
// its own log file and /metrics port and fails independently.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/jrniemiec/embercast/internal/config"
	"github.com/jrniemiec/embercast/internal/elog"
	"github.com/jrniemiec/embercast/internal/runlock"
	"github.com/jrniemiec/embercast/internal/version"
	"github.com/jrniemiec/embercast/metrics"
)

// buildVersion is set with -X at build time; see the Makefile.
var buildVersion = "dev"

const usage = `embercast — what's happening today

usage: embercast <command> [arguments] [flags]

commands:
  read bsky     Read Bluesky posts from Jetstream into the bsky.posts topic
                (-sink=file: one JSONL file per UTC day), until Ctrl-C. A
                restart resumes from the saved cursor, so nothing is lost
                within Jetstream's ~38 h replay window; the resume is logged
                as "source resumed" with gap and lost. -sink=stdout prints
                the posts instead, starting live and leaving the cursor
                alone. One reader runs at a time.
                embercast help read bsky for its flags.
  read wiki     Read English Wikipedia edits from Wikimedia EventStreams into
                the wiki.edits topic, the same way: -sink=file|stdout, a
                saved cursor (the SSE id, sent back as Last-Event-ID), ~7
                days of replay. embercast help read wiki for its flags.
  work archive <topic>
                Archive a topic as Parquet files, one per Kafka partition
                and hour, for DuckDB: bsky.posts under
                ~/.embercast/data/archive/bsky_posts/dt=…/, wiki.edits under
                wiki_edits/. Offsets are committed only after a file is in
                place. embercast work archive -h for its flags.
  work embed    Embed bsky.posts with OpenAI (OPENAI_API_KEY) into
                bsky.vectors: each post's text, author and a 512-number
                vector. A new group starts at the newest post (-from).
                embercast work embed -h for its flags.
  work cluster  Group bsky.vectors into clusters and publish the rising ones
                to bsky.clusters. State is in memory; every start replays
                the last 6 h of vectors first, publishing nothing until it
                logs "replay caught up". One copy runs at a time.
                embercast work cluster -h for its flags.
  work wikiwatch
                Find English Wikipedia articles that suddenly draw many
                editors (wiki.edits) and publish them to wiki.spikes. State
                is in memory; every start replays the last 6 h of edits.
                One copy runs at a time.
                embercast work wikiwatch -h for its flags.
  work match    Turn rising clusters and spiking pages into events on the
                events topic: a sighting joins the most similar open event
                or opens one; a second source family confirms it. State is
                in memory; every start replays the last 18 h of both topics.
                One copy runs at a time.
                embercast work match -h for its flags.
  web           Serve the Today page (web.addr, default :8080): every open
                event as a table row, newest first, updated live over
                server-sent events; click a row for its posts, links and
                Wikipedia edits. Reads the events, clusters, edits, LLM
                calls and posts topics. One copy runs at a time.
                embercast web -h for its flags.
  watch         Follow every log in -logs and show a macOS notification on
                errors, lost stream data, the LLM budget, reconnect storms
                and workers gone silent. embercast watch -h for its flags.
  bench embed   Score embedding models (OpenAI, Ollama, MLX) against the
                golden set local/bench/golden_set_embed.parquet: story
                separation (AUC), nearest neighbours and speed. Reads files
                only. embercast bench embed -h for its flags.
  bench llm     Replay the recorded gpt-4o-mini calls in
                local/bench/golden_set_llm.parquet against local LLMs
                (Ollama): valid replies, latency, memory, and the answers
                side by side. embercast bench llm -h for its flags.
  bench thresholds
                Map cosine cutoffs from one embedding model to another at
                the same wrong-join rate on the golden set, from bench
                embed's saved vectors. embercast bench thresholds -h.
  eval          Compare two clusters topics (bsky.clusters and
                bsky.clusters.nomic): hit rate and lead time of rising
                clusters, and the ones only one chain found. Reads Kafka by
                time, no group. embercast eval -h for its flags.
  topics <create|delete|list|specs>
                Manage the Kafka topics from bus.Specs, so partitions,
                retention and compaction are defined in one place.
                embercast help topics for its verbs and flags.
  config        Print the configuration a run would use, as JSON: the
                defaults, the config file over them, and the global flags
                over both. Command flags (-lang, -brokers) are not included.
  version       Print the version.
  help [<command>]
                Show this help, or a command's.

Planned, not implemented yet: read gdelt, eval, digest.

Output: data goes to stdout or to files; the log goes to the log file only,
and also to stderr with -v. So "| jq" sees posts (with -sink=stdout), and
"2>&1 >/dev/null | jq" sees the log.

Configuration: built-in defaults, then the config file (-config), then flags.
A key missing from the file keeps its default; an unknown key is an error.
No file at the default path means defaults; a missing -config file is an
error. examples/config/embercast.jsonc lists every key with its default.

Pipeline processes (read, work, watch, web) need -env and -config, and their
topics and consumer groups as flags: none has a default, so nothing about a
process is assumed. Tools run by hand (topics, config, bench) keep defaults.

Global flags, before or after the command (defaults shown are built-in; the
config file changes them):
`

const usageTail = `
Files (under the prod home, ~/.embercast or $EMBERCAST_HOME, at their
default paths):
  config/embercast.jsonc                the config file; optional
  logs/<command>.jsonl                  the log, one per command: read-bsky.jsonl
  run/<command>.lock                    held while a reader runs; needs a local disk
  run/bsky.cursor                       where read bsky resumes: cursor and time_us
  data/raw/bsky/YYYY-MM-DD.jsonl        posts from read bsky -sink=file, one file per UTC day
  run/wiki.cursor                       where read wiki resumes: SSE id and its time
  data/raw/wiki/YYYY-MM-DD.jsonl        edits from read wiki -sink=file
  data/archive/bsky_posts/dt=YYYY-MM-DD/
                                        the archive's posts, as Parquet
  data/archive/wiki_edits/dt=YYYY-MM-DD/
                                        the archive's edits

Examples (deploy/procs.sh has the full command of every pipeline process):
  embercast read bsky -env prod -config ~/.embercast/config/embercast-openai.jsonc -out bsky.posts
                                                     collect, resuming from the cursor
  embercast work embed -env prod -config ~/.embercast/config/embercast-openai.jsonc -in bsky.posts -out bsky.vectors -group embercast.embed
                                                     embed new posts into bsky.vectors
  embercast work archive wiki.edits -env prod -config ~/.embercast/config/embercast-openai.jsonc -group embercast.archive.edits
                                                     archive wiki.edits as Parquet
  tail -f ~/.embercast/logs/read-bsky.jsonl | jq -c .       follow a running reader
  jq 'select(.msg == "source resumed")' ~/.embercast/logs/read-bsky.jsonl
                                                     every resume, with gap and lost
  embercast topics list                              the broker's topics against bus.Specs
  embercast config | jq .bsky                        the read bsky settings in effect
  embercast -config /tmp/test.jsonc config           the settings of another config file
`

func main() {
	def := config.Default()
	var (
		cfgPath  = flag.String("config", config.DefaultPath, "config file; required for read, work, watch and web")
		env      = flag.String("env", "", "the process's label: prod, shadow, fallback; on every log line, metric and LLM call record, nothing else; required for read, work, watch and web")
		logDir   = flag.String("log-dir", def.Paths.LogDir, "directory for this process's log file (paths.log_dir)")
		runDir   = flag.String("run-dir", def.Paths.RunDir, "directory for lock, cursor and state files (paths.run_dir)")
		logLevel = flag.String("log-level", def.Log.Level, "trace|debug|info|warn|error (log.level)")
		verbose  = flag.Bool("v", false, "also write every level to stderr")
		metAddr  = flag.String("metrics-addr", "", "where /metrics is served, e.g. :9199 (default: metrics.ports for this process)")
	)
	flag.Usage = func() {
		fmt.Fprint(os.Stderr, usage)
		flag.PrintDefaults()
		fmt.Fprint(os.Stderr, usageTail)
	}
	global, args := globalArgs(flag.CommandLine, os.Args[1:])
	flag.CommandLine.Parse(global) // exits on a bad flag, and 0 on -h

	if len(args) == 0 {
		flag.Usage()
		os.Exit(2)
	}
	if args[0] == "help" || isHelpFlag(args[0]) {
		if len(args) < 2 || isHelpFlag(args[0]) {
			flag.Usage()
			return
		}
		args = append(args[1:], "-h") // help read wiki is read wiki -h
	}

	// version is a one-shot print: no log file, no metrics port.
	if args[0] == "version" {
		fmt.Println(version.String(buildVersion))
		return
	}

	// Config comes after the top-level help and version, so both work with a
	// broken config file, and before a command's help, whose flag defaults
	// come from it.
	set := map[string]bool{}
	flag.Visit(func(f *flag.Flag) { set[f.Name] = true })
	cfg, cfgFrom, err := loadConfig(*cfgPath, set["config"])
	if err != nil {
		fmt.Fprintf(os.Stderr, "embercast: %v\n", err)
		os.Exit(1)
	}
	// Only flags given on the command line override the file; a flag's own
	// default is the built-in one, and must not undo the file's value.
	if set["log-dir"] {
		cfg.Paths.LogDir = *logDir
	}
	if set["run-dir"] {
		cfg.Paths.RunDir = *runDir
	}
	if set["log-level"] {
		cfg.Log.Level = *logLevel
	}
	if err := cfg.Validate(); err != nil {
		fmt.Fprintf(os.Stderr, "embercast: config %s:\n%v\n", sourceName(cfgFrom), err)
		os.Exit(1)
	}

	// config is a one-shot print too. The JSON goes to stdout for jq; where
	// it came from goes to stderr.
	if args[0] == "config" {
		fmt.Fprintf(os.Stderr, "config: %s\n", sourceName(cfgFrom))
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(cfg); err != nil {
			fmt.Fprintf(os.Stderr, "embercast: %v\n", err)
			os.Exit(1)
		}
		return
	}

	// A command's help takes no lock and writes no log, so it works while
	// the command itself is running.
	if wantsHelp(args) {
		if err := run(args[0], args[1:], cfg); err != nil && !errors.Is(err, flag.ErrHelp) {
			fmt.Fprintf(os.Stderr, "embercast: %v\n", err)
			os.Exit(2)
		}
		return
	}

	// A pipeline process says what it is and which config it runs on: no
	// default config and no default label, so neither ever stands for
	// production by being left out.
	if err := pipelineFlags(args, *env, set["config"]); err != nil {
		fmt.Fprintf(os.Stderr, "embercast: %v\n", err)
		os.Exit(2)
	}
	procEnv = *env

	lvl, _ := elog.ParseLevel(cfg.Log.Level) // Validate checked it

	// One log file per process, named after the job it runs, so two processes
	// never share one: "read bsky" -> ~/.embercast/logs/read-bsky.jsonl.
	component := componentName(args)
	path := filepath.Join(cfg.Paths.LogDir, strings.ReplaceAll(component, " ", "-")+".jsonl")

	// The log, the lock and /metrics start in begin. A pipeline command
	// calls it once its flags are checked, so a bad command line goes to
	// stderr only: it never reaches the process's log file (which watch
	// follows), takes no lock and binds no port. Other commands start
	// before they run.
	var unlock, stopTrace func()
	begun := false
	begin = func() error {
		if begun {
			return nil
		}
		begun = true
		if err := os.MkdirAll(cfg.Paths.LogDir, 0o755); err != nil {
			return err
		}
		elog.Init(path, component, *env, version.String(buildVersion), lvl, *verbose,
			cfg.Log.MaxMB, cfg.Log.Backups, cfg.Log.MaxDays)
		elog.TraceEvery(cfg.Log.TraceEvery)

		// Singletons refuse to start twice: two readers would publish every
		// item twice, and two stateful workers would each hold half the state.
		if singleton(args) {
			u, err := runlock.Lock(cfg.Paths.RunDir, component)
			if err != nil {
				elog.Error(elog.MsgLockHeld, elog.Err, err.Error())
				return err
			}
			unlock = u
		}

		elog.Info(elog.MsgStarted, elog.Path, path, elog.LevelKey, elog.LevelName(lvl))
		startMetrics(args, component, *env, cfg.Metrics.Ports, *metAddr)
		if cfgFrom == "" {
			elog.Info(elog.MsgConfigLoaded, elog.Path, "none")
		} else {
			elog.Info(elog.MsgConfigLoaded, elog.Path, cfgFrom)
		}
		if lvl == elog.LevelTrace && cfg.Log.TraceAutoOff > 0 {
			stopTrace = elog.AutoOff(cfg.Log.TraceAutoOff.D(), elog.LevelInfo)
		}
		return nil
	}
	defer func() {
		if stopTrace != nil {
			stopTrace()
		}
		if unlock != nil {
			unlock()
		}
	}()

	if !pipeline(args) {
		if err := begin(); err != nil {
			fmt.Fprintf(os.Stderr, "embercast: %v\n", err)
			os.Exit(1)
		}
	}
	err = run(args[0], args[1:], cfg)
	switch {
	case err != nil && !begun: // the command line, before anything started
		fmt.Fprintf(os.Stderr, "embercast: %v\n", err)
		os.Exit(2)
	case err != nil:
		elog.Error(elog.MsgStopped, elog.Err, err.Error())
		fmt.Fprintf(os.Stderr, "embercast: %v\n", err)
		os.Exit(1)
	}
	elog.Info(elog.MsgStopped)
}

// loadConfig reads the config file at path. A missing file at the default
// path means the built-in defaults, so a fresh checkout runs; a missing file
// named with -config is an error, so a typo in the path cannot fall back to
// defaults unnoticed. from is the file read, "" when none was.
func loadConfig(path string, named bool) (cfg config.Config, from string, err error) {
	cfg, err = config.Load(path)
	if errors.Is(err, fs.ErrNotExist) && !named {
		return config.Default(), "", nil
	}
	if err != nil {
		return cfg, "", err
	}
	return cfg, path, nil
}

// sourceName names where the config came from, for messages.
func sourceName(from string) string {
	if from == "" {
		return "built-in defaults (no config file)"
	}
	return from
}

// globalArgs pulls the global flags out of args wherever they appear, so
// "embercast read bsky -v" works as well as "embercast -v read bsky". The
// rest keeps its order for the command's own flag set. No command flag may
// share a name with a global one.
func globalArgs(fs *flag.FlagSet, args []string) (global, rest []string) {
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			return global, append(rest, args[i:]...)
		}
		name, hasValue := flagName(a)
		f := fs.Lookup(name)
		if f == nil {
			rest = append(rest, a)
			continue
		}
		global = append(global, a)
		if !hasValue && !isBoolFlag(f) && i+1 < len(args) {
			i++
			global = append(global, args[i])
		}
	}
	return global, rest
}

// flagName is the name in "-name", "--name" or "-name=value", or "" when a
// is not a flag.
func flagName(a string) (name string, hasValue bool) {
	if len(a) < 2 || a[0] != '-' {
		return "", false
	}
	name, _, hasValue = strings.Cut(strings.TrimPrefix(a[1:], "-"), "=")
	return name, hasValue
}

func isBoolFlag(f *flag.Flag) bool {
	b, ok := f.Value.(interface{ IsBoolFlag() bool })
	return ok && b.IsBoolFlag()
}

func isHelpFlag(a string) bool {
	name, _ := flagName(a)
	return name == "h" || name == "help"
}

// wantsHelp reports whether args ask for help before any "--".
func wantsHelp(args []string) bool {
	for _, a := range args {
		if a == "--" {
			return false
		}
		if isHelpFlag(a) {
			return true
		}
	}
	return false
}

// startMetrics serves /metrics for a long-running process: on -metrics-addr
// if given, else on its metrics.ports entry. web mounts the handlers on its
// own server. A process without a port, or whose port is taken, runs on
// without metrics: a missing dashboard line is better than a stopped worker.
func startMetrics(args []string, component, env string, ports map[string]int, addr string) {
	if !pipeline(args) {
		return // one-shot commands: topics, eval, ...
	}
	metrics.Init(component, env, version.String(buildVersion))
	if args[0] == "web" {
		return
	}
	if addr == "" {
		p, ok := ports[component]
		if !ok {
			elog.Warn(elog.MsgMetricsOff, elog.Reason, "no metrics.ports entry for "+component)
			return
		}
		addr = fmt.Sprintf(":%d", p)
	}
	if err := metrics.Serve(context.Background(), addr); err != nil {
		elog.Error(elog.MsgMetricsFailed, elog.Err, err.Error())
	}
}

// begin starts the process's log, lock and /metrics; main sets it. Each
// pipeline command calls it once its flags are checked. It is a no-op in
// tests and for a second call.
var begin = func() error { return nil }

// procEnv is the process's -env, for the records that carry it (LLM calls).
// Stored only: no code branches on it.
var procEnv string

// pipeline reports whether args run a long-running pipeline process, as
// opposed to a tool run by hand (topics, config, bench).
func pipeline(args []string) bool {
	switch args[0] {
	case "read", "work", "watch", "web":
		return true
	}
	return false
}

// pipelineFlags checks that a pipeline process got -env and -config.
func pipelineFlags(args []string, env string, configSet bool) error {
	if !pipeline(args) {
		return nil
	}
	var missing []string
	if env == "" {
		missing = append(missing, "-env")
	}
	if !configSet {
		missing = append(missing, "-config")
	}
	if len(missing) > 0 {
		return fmt.Errorf("%s: %s required", componentName(args), strings.Join(missing, " and "))
	}
	return nil
}

// required is an error naming the flags of fs left empty, nil when all are
// given. Topics and groups of pipeline processes have no defaults.
func required(cmd string, fs *flag.FlagSet, names ...string) error {
	var missing []string
	for _, n := range names {
		if fs.Lookup(n).Value.String() == "" {
			missing = append(missing, "-"+n)
		}
	}
	if len(missing) == 0 {
		return nil
	}
	return fmt.Errorf("%s: %s required", cmd, strings.Join(missing, ", "))
}

// kafkaOut is the flags a command with -sink needs: -out only when it
// writes to Kafka.
func kafkaOut(sink string, names ...string) []string {
	if sink == "kafka" {
		return append(names, "out")
	}
	return names
}

// componentName is the process's name: the command words before the first
// flag, so "read bsky -lang pl" is still "read bsky". Flags must not change
// it — the name picks the log file and the runlock, and a second reader with
// a different flag would otherwise get a lock of its own and run alongside
// the first.
func componentName(args []string) string {
	var words []string
	for _, a := range args {
		if strings.HasPrefix(a, "-") {
			break
		}
		words = append(words, a)
	}
	// A focus area's cluster runs beside the general one: its own log, lock
	// and metrics, "work cluster tech". A bad file is reported by work
	// cluster itself, before begin.
	if len(words) == 2 && words[0] == "work" && words[1] == "cluster" {
		if path := flagValue(args[2:], "focus"); path != "" {
			if f, err := config.LoadFocus(path); err == nil {
				words = append(words, f.Name)
			}
		}
	}
	return strings.Join(words, " ")
}

// flagValue returns the value of -name (or --name) in args, given as
// "-name v" or "-name=v"; "" if absent.
func flagValue(args []string, name string) string {
	for i, a := range args {
		if !strings.HasPrefix(a, "-") {
			continue
		}
		a = strings.TrimPrefix(strings.TrimPrefix(a, "-"), "-")
		if a == name && i+1 < len(args) {
			return args[i+1]
		}
		if v, ok := strings.CutPrefix(a, name+"="); ok {
			return v
		}
	}
	return ""
}

// singleton reports whether only one copy of this process may run, per SPEC
// section 8. The scalable workers are left out on purpose: Kafka consumer
// groups divide the partitions between copies of "work embed" and
// "work archive", so locking them would stop them scaling.
func singleton(args []string) bool {
	switch args[0] {
	case "read", "web", "watch":
		return true
	case "work":
		if len(args) < 2 {
			return false
		}
		switch args[1] {
		case "cluster", "wikiwatch", "match":
			return true
		}
	}
	return false
}

// run dispatches to the named command. Each case will grow into starting
// /metrics.
func run(cmd string, args []string, cfg config.Config) error {
	switch cmd {
	case "topics":
		return topics(args, cfg)
	case "read":
		return read(args, cfg)
	case "work":
		return work(args, cfg)
	case "watch":
		return runWatch(args, cfg)
	case "web":
		return runWeb(args, cfg)
	case "bench":
		return benchCmd(args, cfg)
	case "eval":
		return runEval(args, cfg)
	case "digest":
		return fmt.Errorf("%s: not implemented yet", cmd)
	default:
		flag.Usage()
		return fmt.Errorf("unknown command %q", cmd)
	}
}
