package bus

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
)

// Actual is a topic as the broker actually has it, which is not necessarily
// what Specs says it should be.
type Actual struct {
	Exists     bool
	Partitions int32
	Replicas   int16
	Configs    map[string]string
}

// Status pairs what a topic should be with what it is. Drift lists the
// differences in words, so the command can print them without re-deriving
// them.
type Status struct {
	Spec   Spec
	Actual Actual
	Drift  []string
	Err    error
}

// OK reports whether the topic exists and matches its Spec.
func (s Status) OK() bool { return s.Err == nil && s.Actual.Exists && len(s.Drift) == 0 }

// State renders the one-word verdict for the list output.
func (s Status) State() string {
	switch {
	case s.Err != nil:
		return "error"
	case !s.Actual.Exists:
		return "MISSING"
	case len(s.Drift) > 0:
		return "DRIFT"
	default:
		return "ok"
	}
}

// Inspect reads the broker's view of every topic in specs and compares it
// with the Spec. It changes nothing.
//
// Drift matters because Ensure cannot fix it: Kafka cannot shrink a topic's
// partition count, so a topic created with the wrong number can only be
// deleted and rebuilt, losing its messages. Detecting it is the tool's job;
// deciding what to do about it is not.
func Inspect(ctx context.Context, cl *kadm.Client, specs []Spec) ([]Status, error) {
	names := make([]string, len(specs))
	for i, s := range specs {
		names[i] = s.Name
	}

	details, err := cl.ListTopics(ctx, names...)
	if err != nil {
		return nil, fmt.Errorf("list topics: %w", err)
	}

	// Configs are a separate request, and it fails for topics that do not
	// exist, so only existing ones are asked about.
	present := make([]string, 0, len(names))
	for _, n := range names {
		if d, ok := details[n]; ok && d.Err == nil && len(d.Partitions) > 0 {
			present = append(present, n)
		}
	}
	configs := map[string]map[string]string{}
	if len(present) > 0 {
		rcs, err := cl.DescribeTopicConfigs(ctx, present...)
		if err != nil {
			return nil, fmt.Errorf("describe topic configs: %w", err)
		}
		for _, rc := range rcs {
			if rc.Err != nil {
				continue
			}
			m := make(map[string]string, len(rc.Configs))
			for _, c := range rc.Configs {
				if c.Value != nil {
					m[c.Key] = *c.Value
				}
			}
			configs[rc.Name] = m
		}
	}

	out := make([]Status, 0, len(specs))
	for _, s := range specs {
		st := Status{Spec: s}
		d, ok := details[s.Name]
		switch {
		case !ok || len(d.Partitions) == 0:
			// Absent, or present but unloadable: either way there is nothing
			// to compare, so it counts as missing and Ensure will create it.
			if ok {
				st.Err = loadErr(d.Err)
			}
		default:
			st.Actual = Actual{
				Exists:     true,
				Partitions: int32(len(d.Partitions)),
				Replicas:   int16(len(d.Partitions[0].Replicas)),
				Configs:    configs[s.Name],
			}
			st.Drift = drift(s, st.Actual)
		}
		out = append(out, st)
	}
	return out, nil
}

// drift lists how actual differs from spec, in the order a reader cares
// about: partitions first, because that one cannot be repaired in place.
// loadErr is the error of a topic Inspect found no partitions for, or nil
// when the broker only says the topic does not exist: that is MISSING, not
// an error.
func loadErr(err error) error {
	if errors.Is(err, kerr.UnknownTopicOrPartition) {
		return nil
	}
	return err
}

func drift(s Spec, a Actual) []string {
	var out []string
	if a.Partitions != s.Partitions {
		out = append(out, fmt.Sprintf("partitions %d, want %d (needs delete and rebuild)", a.Partitions, s.Partitions))
	}
	if a.Replicas != s.Replicas {
		out = append(out, fmt.Sprintf("replicas %d, want %d", a.Replicas, s.Replicas))
	}
	for k, want := range s.Configs() {
		got, ok := a.Configs[k]
		if !ok {
			out = append(out, fmt.Sprintf("%s unset, want %s", k, want))
			continue
		}
		if got != want {
			out = append(out, fmt.Sprintf("%s %s, want %s", k, humanConfig(k, got), humanConfig(k, want)))
		}
	}
	return out
}

// humanConfig prints a config value the way a person reads it: retention in
// hours rather than milliseconds.
func humanConfig(key, value string) string {
	if key != cfgRetentionMs {
		return value
	}
	ms, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return value
	}
	return fmt.Sprintf("%dh", ms/3_600_000)
}
