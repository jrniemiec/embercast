package bus

import (
	"testing"
	"time"
)

func TestSpecsCoverEveryTopic(t *testing.T) {
	want := []string{TopicPosts, TopicEdits, TopicGdelt, TopicClusters, TopicSpikes, TopicEvents}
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
	if got[0] != TopicPosts || got[len(got)-1] != TopicEvents {
		t.Errorf("Names() = %v, want pipeline order", got)
	}
}
