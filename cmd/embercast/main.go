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
  version                  print the version and exit

flags:
`

func main() {
	var (
		logDir   = flag.String("log-dir", filepath.Join("local", "logs"), "directory for this process's log file")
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
	component := strings.Join(args, " ")
	path := filepath.Join(*logDir, strings.ReplaceAll(component, " ", "-")+".jsonl")
	if err := os.MkdirAll(*logDir, 0o755); err != nil {
		fmt.Fprintf(os.Stderr, "embercast: %v\n", err)
		os.Exit(1)
	}
	elog.Init(path, component, version.String(buildVersion), lvl, *verbose, logMaxMB, logBackups, logMaxDays)

	elog.Info(elog.MsgStarted, elog.Path, path, elog.LevelKey, elog.LevelName(lvl))
	err := run(args[0], args[1:])
	if err != nil {
		elog.Error(elog.MsgStopped, elog.Err, err.Error())
		fmt.Fprintf(os.Stderr, "embercast: %v\n", err)
		os.Exit(1)
	}
	elog.Info(elog.MsgStopped)
}

// run dispatches to the named command. Each case will grow into loading
// config, starting /metrics and taking the runlock.
func run(cmd string, args []string) error {
	switch cmd {
	case "read", "work", "web", "eval", "digest":
		return fmt.Errorf("%s: not implemented yet", cmd)
	default:
		flag.Usage()
		return fmt.Errorf("unknown command %q", cmd)
	}
}
