package main

import (
	"flag"
	"path/filepath"
	"reflect"
	"slices"
	"testing"

	"github.com/jrniemiec/embercast/internal/config"
)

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

func TestComponentNameFocus(t *testing.T) {
	ex := "../../examples/config/focus-tech.jsonc"
	for _, tt := range []struct {
		args []string
		want string
	}{
		{[]string{"work", "cluster", "-in", "x", "-focus", ex}, "work cluster tech"},
		{[]string{"work", "cluster", "--focus=" + ex}, "work cluster tech"},
		{[]string{"work", "cluster", "-in", "x"}, "work cluster"},
		{[]string{"work", "cluster", "-focus", "/no/such/file"}, "work cluster"}, // work cluster reports it
		{[]string{"work", "match", "-focus", ex}, "work match"},
	} {
		if got := componentName(tt.args); got != tt.want {
			t.Errorf("componentName(%q) = %q, want %q", tt.args, got, tt.want)
		}
	}
}

func TestFlagValue(t *testing.T) {
	args := []string{"-in", "focus", "-group=g", "--out", "o"}
	for name, want := range map[string]string{"in": "focus", "group": "g", "out": "o", "focus": "", "o": ""} {
		if got := flagValue(args, name); got != want {
			t.Errorf("flagValue(%q) = %q, want %q", name, got, want)
		}
	}
}

func TestGlobalArgsAnywhere(t *testing.T) {
	fs := flag.NewFlagSet("embercast", flag.ContinueOnError)
	fs.Bool("v", false, "")
	fs.String("log-level", "info", "")

	tests := []struct {
		args         []string
		global, rest []string
	}{
		{[]string{"-v", "read", "bsky"}, []string{"-v"}, []string{"read", "bsky"}},
		{[]string{"read", "bsky", "-v", "-lang", "pl"}, []string{"-v"}, []string{"read", "bsky", "-lang", "pl"}},
		{[]string{"read", "bsky", "--log-level", "trace", "-sink=stdout"}, []string{"--log-level", "trace"}, []string{"read", "bsky", "-sink=stdout"}},
		{[]string{"read", "bsky", "-log-level=TRACE"}, []string{"-log-level=TRACE"}, []string{"read", "bsky"}},
		// After "--" nothing is global.
		{[]string{"read", "--", "-v"}, nil, []string{"read", "--", "-v"}},
	}
	for _, tt := range tests {
		global, rest := globalArgs(fs, tt.args)
		if !slices.Equal(global, tt.global) || !slices.Equal(rest, tt.rest) {
			t.Errorf("globalArgs(%q) = %q, %q; want %q, %q", tt.args, global, rest, tt.global, tt.rest)
		}
	}
}

func TestLoadConfigMissingFile(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "embercast.jsonc")

	cfg, from, err := loadConfig(missing, false)
	if err != nil || from != "" || !reflect.DeepEqual(cfg, config.Default()) {
		t.Errorf("default path missing: got from=%q err=%v, want defaults and no error", from, err)
	}
	if _, _, err := loadConfig(missing, true); err == nil {
		t.Error("-config missing: got no error")
	}
}
