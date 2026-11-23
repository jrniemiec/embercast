package bus

import (
	"testing"
	"time"
)

func TestSpecsCoverEveryTopic(t *testing.T) {
	want := []string{TopicPosts, TopicVectors, TopicEdits, TopicGdelt, TopicClusters, TopicSpikes, TopicEvents, TopicLLMCalls,
		TopicVectorsNomic, TopicClustersNomic}
	if len(Specs) != len(want) {
		t.Fatalf("Specs has %d entries, want %d", len(Specs), len(want))
	}
	for _, name := range want {
		if _, ok := SpecFor(name); !ok {
			t.Errorf("no Spec for %q", name)
		}
	}
}

func TestSpecsAreSane(t *testing.T) {
	seen := map[string]bool{}
	for _, s := range Specs {
		if seen[s.Name] {
			t.Errorf("duplicate topic %q", s.Name)
		}
		seen[s.Name] = true
		if s.Partitions < 1 {
			t.Errorf("%s: Partitions = %d, want at least 1", s.Name, s.Partitions)
		}
		if s.Retention <= 0 {
			t.Errorf("%s: Retention = %v, want positive", s.Name, s.Retention)
		}
		if s.Key == "" || s.Producer == "" {
			t.Errorf("%s: Key and Producer must be documented", s.Name)
		}
	}
}

// web rebuilds its whole view by replaying the events topic, which only works
// while that topic is compacted (SPEC section 5).
func TestOnlyEventsIsCompacted(t *testing.T) {
	for _, s := range Specs {
		wantCompact := s.Name == TopicEvents
		if s.Compact != wantCompact {
			t.Errorf("%s: Compact = %v, want %v", s.Name, s.Compact, wantCompact)
		}
	}
}

func TestCleanupPolicyAndRetentionMs(t *testing.T) {
	posts, _ := SpecFor(TopicPosts)
	if got := posts.CleanupPolicy(); got != "delete" {
		t.Errorf("%s policy = %q, want delete", posts.Name, got)
	}
	if got := posts.RetentionMs(); got != (72 * time.Hour).Milliseconds() {
		t.Errorf("%s retention = %d ms, want %d", posts.Name, got, (72 * time.Hour).Milliseconds())
	}
	events, _ := SpecFor(TopicEvents)
	if got := events.CleanupPolicy(); got != "compact" {
		t.Errorf("%s policy = %q, want compact", events.Name, got)
	}
}

func TestNames(t *testing.T) {
	got := Names()
	if len(got) != len(Specs) {
		t.Fatalf("Names() has %d entries, want %d", len(got), len(Specs))
	}
	// The pipeline, then llm.calls, which sits beside it.
	if got[0] != TopicPosts || got[len(got)-2] != TopicEvents || got[len(got)-1] != TopicLLMCalls {
		t.Errorf("Names() = %v, want pipeline order", got)
	}
}

// One broker means replication factor 1; anything higher fails outright.
func TestReplicasMatchTheBrokerCount(t *testing.T) {
	for _, s := range Specs {
		if s.Replicas != 1 {
			t.Errorf("%s: Replicas = %d, want 1 while there is one broker", s.Name, s.Replicas)
		}
	}
}

func TestConfigsAreKafkaKeys(t *testing.T) {
	events, _ := SpecFor(TopicEvents)
	got := events.Configs()
	if got[cfgCleanupPolicy] != "compact" {
		t.Errorf("%s = %q, want compact", cfgCleanupPolicy, got[cfgCleanupPolicy])
	}
	if got[cfgRetentionMs] != "2592000000" {
		t.Errorf("%s = %q, want 2592000000 (30 days)", cfgRetentionMs, got[cfgRetentionMs])
	}
	// Partitions and Replicas are CreateTopics arguments, not configs.
	for _, k := range []string{"partitions", "num.partitions", "replication.factor"} {
		if _, ok := got[k]; ok {
			t.Errorf("Configs() must not carry %q", k)
		}
	}
}
