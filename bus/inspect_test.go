package bus

import (
	"errors"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kerr"
)

// actualFor builds the Actual a correctly created topic would produce.
func actualFor(s Spec) Actual {
	return Actual{Exists: true, Partitions: s.Partitions, Replicas: s.Replicas, Configs: s.Configs()}
}

func TestNoDriftWhenActualMatchesSpec(t *testing.T) {
	for _, s := range Specs {
		if got := drift(s, actualFor(s)); len(got) != 0 {
			t.Errorf("%s: drift = %v, want none", s.Name, got)
		}
	}
}

func TestDriftDetectsEachDifference(t *testing.T) {
	spec, _ := SpecFor(TopicEdits) // 3 partitions, 1 replica, 72h, delete

	tests := []struct {
		name   string
		mutate func(*Actual)
		want   string
	}{
		{"fewer partitions", func(a *Actual) { a.Partitions = 1 }, "partitions 1, want 3"},
		{"more replicas", func(a *Actual) { a.Replicas = 3 }, "replicas 3, want 1"},
		{"short retention", func(a *Actual) { a.Configs[cfgRetentionMs] = "3600000" }, "retention.ms 1h, want 72h"},
		{"wrong policy", func(a *Actual) { a.Configs[cfgCleanupPolicy] = "compact" }, "cleanup.policy compact, want delete"},
		{"config missing", func(a *Actual) { delete(a.Configs, cfgRetentionMs) }, "retention.ms unset"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a := actualFor(spec)
			tt.mutate(&a)
			got := drift(spec, a)
			if len(got) == 0 {
				t.Fatalf("drift = none, want one mentioning %q", tt.want)
			}
			joined := strings.Join(got, "; ")
			if !strings.Contains(joined, tt.want) {
				t.Errorf("drift = %q, want it to mention %q", joined, tt.want)
			}
		})
	}
}

// A partition mismatch must say that it cannot be repaired in place, because
// that is the difference between "edit the config" and "lose the messages".
func TestPartitionDriftWarnsAboutRebuild(t *testing.T) {
	spec, _ := SpecFor(TopicPosts)
	a := actualFor(spec)
	a.Partitions = 2
	got := strings.Join(drift(spec, a), "; ")
	if !strings.Contains(got, "delete and rebuild") {
		t.Errorf("drift = %q, want it to mention delete and rebuild", got)
	}
}

func TestStatusState(t *testing.T) {
	spec, _ := SpecFor(TopicPosts)
	tests := []struct {
		name string
		st   Status
		want string
		ok   bool
	}{
		{"missing", Status{Spec: spec}, "MISSING", false},
		{"ok", Status{Spec: spec, Actual: actualFor(spec)}, "ok", true},
		{"drift", Status{Spec: spec, Actual: actualFor(spec), Drift: []string{"x"}}, "DRIFT", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.st.State(); got != tt.want {
				t.Errorf("State() = %q, want %q", got, tt.want)
			}
			if got := tt.st.OK(); got != tt.ok {
				t.Errorf("OK() = %v, want %v", got, tt.ok)
			}
		})
	}
}

// The broker reports a topic that does not exist as UNKNOWN_TOPIC_OR_PARTITION;
// that is MISSING, any other error stays an error.
func TestLoadErr(t *testing.T) {
	if err := loadErr(kerr.UnknownTopicOrPartition); err != nil {
		t.Errorf("unknown topic: err = %v, want nil", err)
	}
	other := errors.New("leader not available")
	if err := loadErr(other); err != other {
		t.Errorf("other error: err = %v, want %v", err, other)
	}
	if err := loadErr(nil); err != nil {
		t.Errorf("nil: err = %v, want nil", err)
	}
}

func TestHumanConfig(t *testing.T) {
	if got := humanConfig(cfgRetentionMs, "259200000"); got != "72h" {
		t.Errorf("got %q, want 72h", got)
	}
	// Anything else is passed through untouched.
	if got := humanConfig(cfgCleanupPolicy, "compact"); got != "compact" {
		t.Errorf("got %q, want compact", got)
	}
}
