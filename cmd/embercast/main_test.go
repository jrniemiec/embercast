package main

import "testing"

func TestSingleton(t *testing.T) {
	tests := []struct {
		args []string
		want bool
	}{
		{[]string{"read", "bsky"}, true},
		{[]string{"read", "wiki"}, true},
		{[]string{"read", "gdelt"}, true},
		{[]string{"web"}, true},
		{[]string{"work", "cluster"}, true},
		{[]string{"work", "wikiwatch"}, true},
		{[]string{"work", "match"}, true},
		// Scalable: a consumer group divides the partitions between copies.
		{[]string{"work", "embed"}, false},
		{[]string{"work", "archive"}, false},
		// One-shot commands hold nothing.
		{[]string{"eval", "sources"}, false},
		{[]string{"digest"}, false},
		// "work" with no worker named must not panic.
		{[]string{"work"}, false},
	}
	for _, tt := range tests {
		if got := singleton(tt.args); got != tt.want {
			t.Errorf("singleton(%q) = %v, want %v", tt.args, got, tt.want)
		}
	}
}

func TestComponentNameIgnoresFlags(t *testing.T) {
	tests := []struct {
		args []string
		want string
	}{
		{[]string{"read", "bsky"}, "read bsky"},
		{[]string{"read", "bsky", "-lang", "pl"}, "read bsky"},
		{[]string{"topics", "create", "--dry-run"}, "topics create"},
		{[]string{"topics", "--dry-run"}, "topics"},
		{[]string{"web"}, "web"},
	}
	for _, tt := range tests {
		if got := componentName(tt.args); got != tt.want {
			t.Errorf("componentName(%q) = %q, want %q", tt.args, got, tt.want)
		}
	}
}
