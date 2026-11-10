// Command embercast is the single binary behind every embercast process. It
// takes a subcommand naming the one job this process runs, so each job has
// its own log file and /metrics port and fails independently.
package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/jrniemiec/embercast/internal/elog"
	"github.com/jrniemiec/embercast/internal/runlock"
	"github.com/jrniemiec/embercast/internal/version"
)

// buildVersion is set with -X at build time; see the Makefile.
var buildVersion = "dev"

// Log rotation, until the config file exists: megabytes per file, old files
// kept, days before deletion.
const (
	logMaxMB   = 50
	logBackups = 5
	logMaxDays = 30
)

const usage = `embercast — what's happening today

usage: embercast <command> [arguments] [flags]

commands:
  read bsky     Read Bluesky posts from Jetstream into one JSONL file per UTC
                day, until Ctrl-C. A restart resumes from the saved cursor, so
                nothing is lost within Jetstream's ~38 h replay window; the
                resume is logged as "source resumed" with gap and lost.
                -sink=stdout prints the posts instead, starting live and
                leaving the cursor alone. One reader runs at a time.
                embercast help read for its flags.
  topics <create|delete|list|specs>
                Manage the Kafka topics from bus.Specs, so partitions,
                retention and compaction are defined in one place.
                embercast help topics for its verbs and flags.
  version       Print the version.
  help [<command>]
                Show this help, or a command's.

Planned, not implemented yet: read wiki, read gdelt, work, web, eval, digest.

Output: data goes to stdout or to files; the log goes to the log file only,
and also to stderr with -v. So "| jq" sees posts (with -sink=stdout), and
"2>&1 >/dev/null | jq" sees the log.

Global flags, before or after the command:
`

const usageTail = `
Files (under the working directory):
  local/logs/<command>.jsonl            the log, one per command: read-bsky.jsonl
  local/run/<command>.lock              held while a reader runs; needs a local disk
  local/run/bsky.cursor                 where read bsky resumes: cursor and time_us
  local/data/raw/bsky/YYYY-MM-DD.jsonl  posts, one file per UTC day

Examples:
  embercast read bsky                                collect, resuming from the cursor
  embercast read bsky -sink=stdout | jq -r .text     watch posts; the cursor is untouched
  embercast read bsky -v -log-level trace 2>&1 >/dev/null | jq .
                                                     watch every post read or dropped
  tail -f local/logs/read-bsky.jsonl | jq -c .       follow a running reader
  jq 'select(.msg == "source resumed")' local/logs/read-bsky.jsonl
                                                     every resume, with gap and lost
  embercast topics list                              the broker's topics against bus.Specs
`

func main() {
	var (
		logDir   = flag.String("log-dir", filepath.Join("local", "logs"), "directory for this process's log file")
		runDir   = flag.String("run-dir", filepath.Join("local", "run"), "directory for lock, cursor and state files")
		logLevel = flag.String("log-level", "info", "trace|debug|info|warn|error")
		verbose  = flag.Bool("v", false, "also write every level to stderr")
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
		args = []string{args[1], "-h"}
	}

	// version is a one-shot print: no log file, no metrics port.
	if args[0] == "version" {
		fmt.Println(version.String(buildVersion))
		return
	}

	// A command's help takes no lock and writes no log, so it works while
	// the command itself is running.
	if wantsHelp(args) {
		if err := run(args[0], args[1:], *runDir); err != nil && !errors.Is(err, flag.ErrHelp) {
			fmt.Fprintf(os.Stderr, "embercast: %v\n", err)
			os.Exit(2)
		}
		return
	}

	lvl, ok := elog.ParseLevel(*logLevel)
	if !ok {
		fmt.Fprintf(os.Stderr, "embercast: unknown log level %q\n", *logLevel)
		os.Exit(2)
	}

	// One log file per process, named after the job it runs, so two processes
	// never share one: "read bsky" -> local/logs/read-bsky.jsonl.
	component := componentName(args)
	path := filepath.Join(*logDir, strings.ReplaceAll(component, " ", "-")+".jsonl")
	if err := os.MkdirAll(*logDir, 0o755); err != nil {
		fmt.Fprintf(os.Stderr, "embercast: %v\n", err)
		os.Exit(1)
	}
	elog.Init(path, component, version.String(buildVersion), lvl, *verbose, logMaxMB, logBackups, logMaxDays)

	// Singletons refuse to start twice: two readers would publish every item
	// twice, and two stateful workers would each hold half the state.
	if singleton(args) {
		unlock, err := runlock.Lock(*runDir, component)
		if err != nil {
			elog.Error(elog.MsgLockHeld, elog.Err, err.Error())
			fmt.Fprintf(os.Stderr, "embercast: %v\n", err)
			os.Exit(1)
		}
		defer unlock()
	}

	elog.Info(elog.MsgStarted, elog.Path, path, elog.LevelKey, elog.LevelName(lvl))
	err := run(args[0], args[1:], *runDir)
	if err != nil {
		elog.Error(elog.MsgStopped, elog.Err, err.Error())
		fmt.Fprintf(os.Stderr, "embercast: %v\n", err)
		os.Exit(1)
	}
	elog.Info(elog.MsgStopped)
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
	return strings.Join(words, " ")
}

// singleton reports whether only one copy of this process may run, per SPEC
// section 8. The scalable workers are left out on purpose: Kafka consumer
// groups divide the partitions between copies of "work embed" and
// "work archive", so locking them would stop them scaling.
func singleton(args []string) bool {
	switch args[0] {
	case "read", "web":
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

// run dispatches to the named command. Each case will grow into loading
// config, starting /metrics and taking the runlock.
func run(cmd string, args []string, runDir string) error {
	switch cmd {
	case "topics":
		return topics(args)
	case "read":
		return read(args, runDir)
	case "work", "web", "eval", "digest":
		return fmt.Errorf("%s: not implemented yet", cmd)
	default:
		flag.Usage()
		return fmt.Errorf("unknown command %q", cmd)
	}
}
