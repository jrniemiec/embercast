package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/jrniemiec/embercast/bus"
	"github.com/jrniemiec/embercast/internal/config"
	"github.com/twmb/franz-go/pkg/kadm"
)

// kadmClient is the admin client bus.NewAdmin returns; aliased so this file
// reads without repeating the import path.
type kadmClient = kadm.Client

const topicsUsage = `usage: embercast topics <create|delete|list|specs> [flags]

verbs:
  create   create any topic from bus.Specs that does not exist yet (the
           default), leaving existing ones untouched. Safe to repeat. Reports
           any existing topic that does not match its Spec.
  delete   delete every topic and all its messages. This is how a topic's
           partition count or key is changed: Kafka cannot shrink one in place.
  list     show the broker's topics against the Specs, flagging drift.
  specs    print the Specs without contacting Kafka.

flags:
`

// topics manages the Kafka topics from bus.Specs, so the broker and the code
// cannot disagree about partitions, retention or compaction.
func topics(args []string, cfg config.Config) error {
	fs := flag.NewFlagSet("topics", flag.ContinueOnError)
	var (
		brokers = fs.String("brokers", strings.Join(cfg.Kafka.Brokers, ","), "comma-separated Kafka brokers (kafka.brokers)")
		dryRun  = fs.Bool("dry-run", false, "create: ask the broker to validate without creating anything")
	)
	fs.Usage = func() {
		fmt.Fprint(os.Stderr, topicsUsage)
		fs.PrintDefaults()
	}

	// The verb comes before the flags, so it is taken off the front.
	verb := "create"
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		verb, args = args[0], args[1:]
	}
	if err := fs.Parse(args); err != nil {
		return err
	}

	if verb == "specs" {
		printSpecs()
		return nil
	}
	switch verb {
	case "create", "delete", "list":
	default:
		fs.Usage()
		return fmt.Errorf("topics: unknown verb %q", verb)
	}
	if *dryRun && verb == "delete" {
		return fmt.Errorf("topics delete: --dry-run applies to create only")
	}

	cl, err := bus.NewAdmin(strings.Split(*brokers, ","))
	if err != nil {
		return err
	}
	defer cl.Close()

	ctx := context.Background()
	if verb == "list" {
		return listTopics(ctx, cl)
	}

	var results []bus.Result
	if verb == "delete" {
		results = bus.Delete(ctx, cl, bus.Names())
	} else {
		results = bus.Ensure(ctx, cl, bus.Specs, *dryRun)
	}
	for _, r := range results {
		fmt.Println(r)
	}
	return bus.FirstErr(results)
}

// listTopics prints the broker's topics beside the Specs, so drift is visible
// at a glance: "6/6" is spec/actual agreeing, "6/3" is not.
func listTopics(ctx context.Context, cl *kadmClient) error {
	statuses, err := bus.Inspect(ctx, cl, bus.Specs)
	if err != nil {
		return err
	}
	w := nameWidth()
	fmt.Printf("%-*s %9s %7s %13s %-9s %s\n", w,
		"TOPIC", "PARTS", "REPL", "RETENTION", "POLICY", "STATE")
	drifted, missing := 0, 0
	for _, st := range statuses {
		s, a := st.Spec, st.Actual
		if !a.Exists {
			missing++
			fmt.Printf("%-*s %9s %7s %13s %-9s %s\n", w, s.Name, "-", "-", "-", "-", st.State())
			continue
		}
		if len(st.Drift) > 0 {
			drifted++
		}
		fmt.Printf("%-*s %9s %7s %13s %-9s %s\n", w,
			s.Name,
			fmt.Sprintf("%d/%d", s.Partitions, a.Partitions),
			fmt.Sprintf("%d/%d", s.Replicas, a.Replicas),
			fmt.Sprintf("%dh/%s", int(s.Retention.Hours()), actualRetention(a)),
			a.Configs["cleanup.policy"],
			st.State())
		for _, d := range st.Drift {
			fmt.Printf("%-*s   %s\n", w, "", d)
		}
	}
	if missing > 0 {
		fmt.Printf("\n%d topic(s) missing: run `embercast topics create`\n", missing)
	}
	if drifted > 0 {
		fmt.Printf("\n%d topic(s) do not match the Specs. Kafka cannot shrink a topic in place,\n"+
			"so fixing partitions means `embercast topics delete` and losing their messages.\n", drifted)
	}
	return nil
}

// actualRetention renders the broker's retention.ms in hours, or "?" when the
// broker did not report it.
func actualRetention(a bus.Actual) string {
	v, ok := a.Configs["retention.ms"]
	if !ok {
		return "?"
	}
	ms, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return v
	}
	return fmt.Sprintf("%dh", ms/3_600_000)
}

// nameWidth is the width of the TOPIC column: the longest name in Specs.
func nameWidth() int {
	w := len("TOPIC")
	for _, s := range bus.Specs {
		w = max(w, len(s.Name))
	}
	return w
}

// printSpecs shows what would be created, for checking the plan without a
// running broker.
func printSpecs() {
	w := nameWidth()
	fmt.Printf("%-*s %5s %5s %10s %-8s %-16s %s\n", w,
		"TOPIC", "PARTS", "REPL", "RETENTION", "POLICY", "KEY", "PRODUCER")
	for _, s := range bus.Specs {
		fmt.Printf("%-*s %5d %5d %10s %-8s %-16s %s\n", w,
			s.Name, s.Partitions, s.Replicas, s.Retention, s.CleanupPolicy(), s.Key, s.Producer)
	}
}
