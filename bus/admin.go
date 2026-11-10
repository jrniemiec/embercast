package bus

import (
	"context"
	"errors"
	"fmt"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// NewAdmin opens an admin client against brokers. The caller closes it.
func NewAdmin(brokers []string) (*kadm.Client, error) {
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return nil, fmt.Errorf("kafka admin: %w", err)
	}
	return kadm.NewClient(cl), nil
}

// Result is what Ensure did about one topic.
type Result struct {
	Topic   string
	Existed bool     // already there; left untouched
	Created bool     //
	Drift   []string // differences from the Spec, if it already existed
	Err     error
}

// String renders a Result as one line for the command's output, with any
// drift on following lines so it cannot be missed.
func (r Result) String() string {
	var head string
	switch {
	case r.Err != nil:
		head = fmt.Sprintf("%-14s error: %v", r.Topic, r.Err)
	case r.Created:
		head = fmt.Sprintf("%-14s created", r.Topic)
	case r.Existed && len(r.Drift) > 0:
		head = fmt.Sprintf("%-14s exists, DOES NOT MATCH THE SPEC", r.Topic)
	case r.Existed:
		head = fmt.Sprintf("%-14s exists", r.Topic)
	default:
		head = fmt.Sprintf("%-14s ok", r.Topic)
	}
	for _, d := range r.Drift {
		head += "\n                 " + d
	}
	return head
}

// Ensure creates every topic in specs that does not exist yet, and leaves
// existing ones alone — so it is safe to run on every `make up`. It does not
// change the configuration of a topic that already exists: Kafka cannot
// reduce a topic's partition count, so changing one means deleting it
// (`embercast topics --delete`) and losing its messages.
//
// With dryRun it asks Kafka to validate the request and create nothing, which
// catches a bad config key (kerr.InvalidConfig, error 40) without touching
// the broker.
//
// One call per topic, because CreateTopics applies the same partitions,
// replicas and configs to every topic named in a single call.
func Ensure(ctx context.Context, cl *kadm.Client, specs []Spec, dryRun bool) []Result {
	// Existing topics are reported with their drift rather than a bare
	// "exists", so a topic created by hand with the wrong partition count
	// cannot hide behind a successful-looking run.
	known := map[string][]string{}
	if statuses, err := Inspect(ctx, cl, specs); err == nil {
		for _, st := range statuses {
			if st.Actual.Exists {
				known[st.Spec.Name] = st.Drift
			}
		}
	}

	out := make([]Result, 0, len(specs))
	for _, s := range specs {
		cfgs := make(map[string]*string, len(s.Configs()))
		for k, v := range s.Configs() {
			cfgs[k] = kadm.StringPtr(v)
		}

		create := cl.CreateTopics
		if dryRun {
			create = cl.ValidateCreateTopics
		}

		r := Result{Topic: s.Name}
		// The returned error means the request could not be issued at all.
		// Kafka's own refusals arrive inside the responses, so both are
		// checked: a nil error with a failed response is the trap here.
		rs, err := create(ctx, s.Partitions, s.Replicas, cfgs, s.Name)
		switch {
		case err != nil:
			r.Err = err
		case errors.Is(rs.Error(), kerr.TopicAlreadyExists):
			r.Existed = true
			r.Drift = known[s.Name]
		case rs.Error() != nil:
			r.Err = rs.Error()
		default:
			r.Created = !dryRun
		}
		out = append(out, r)
	}
	return out
}

// Delete removes topics and everything in them. Used by `make reset`; it is
// how a topic's partition count or key is changed, since Kafka cannot shrink
// a topic in place.
func Delete(ctx context.Context, cl *kadm.Client, names []string) []Result {
	out := make([]Result, 0, len(names))
	for _, name := range names {
		r := Result{Topic: name}
		rs, err := cl.DeleteTopics(ctx, name)
		switch {
		case err != nil:
			r.Err = err
		case errors.Is(rs.Error(), kerr.UnknownTopicOrPartition):
			// Already gone: deleting is idempotent too.
		case rs.Error() != nil:
			r.Err = rs.Error()
		}
		out = append(out, r)
	}
	return out
}

// FirstErr returns the first error in results, or nil.
func FirstErr(results []Result) error {
	for _, r := range results {
		if r.Err != nil {
			return fmt.Errorf("%s: %w", r.Topic, r.Err)
		}
	}
	return nil
}
