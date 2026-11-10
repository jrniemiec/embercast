// Command embercast is the single binary behind every embercast process. It
// takes a subcommand naming the one job this process runs, so each job has
// its own log file and /metrics port and fails independently.
package main

import (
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

usage: embercast [flags] <command> [arguments]

commands:
  read <bsky|wiki|gdelt>   read a source and publish to Kafka
  work <embed|cluster|wikiwatch|match|archive>
                           run a pipeline worker
  web                      serve the Today page
  eval <...>               run an eval and write its report
  digest                   write the morning digest
  topics <create|delete|list>
                           manage the Kafka topics from bus.Specs
  version                  print the version and exit

flags:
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
	}
	flag.Parse()

	args := flag.Args()
	if len(args) == 0 {
		flag.Usage()
		os.Exit(2)
	}

	// version is a one-shot print: no log file, no metrics port.
	if args[0] == "version" {
		fmt.Println(version.String(buildVersion))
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
