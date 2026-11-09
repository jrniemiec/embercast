// Command embercast is the single binary behind every embercast process. It
// takes a subcommand naming the one job this process runs, so each job has
// its own log file and /metrics port and fails independently.
package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/jrniemiec/embercast/internal/version"
)

// buildVersion is set with -X at build time; see the Makefile.
var buildVersion = "dev"

const usage = `embercast — what's happening today

usage: embercast <command> [arguments]

commands:
  read <bsky|wiki|gdelt>   read a source and publish to Kafka
  work <embed|cluster|wikiwatch|match|archive>
                           run a pipeline worker
  web                      serve the Today page
  eval <...>               run an eval and write its report
  digest                   write the morning digest
  version                  print the version and exit
`

func main() {
	flag.Usage = func() { fmt.Fprint(os.Stderr, usage) }
	flag.Parse()

	args := flag.Args()
	if len(args) == 0 {
		flag.Usage()
		os.Exit(2)
	}

	if err := run(args[0], args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "embercast: %v\n", err)
		os.Exit(1)
	}
}

// run dispatches to the named command. Each case will grow into loading
// config, opening the log file, starting /metrics and taking the runlock.
func run(cmd string, args []string) error {
	switch cmd {
	case "version":
		fmt.Println(version.String(buildVersion))
		return nil
	case "read", "work", "web", "eval", "digest":
		return fmt.Errorf("%s: not implemented yet", cmd)
	default:
		flag.Usage()
		return fmt.Errorf("unknown command %q", cmd)
	}
}
