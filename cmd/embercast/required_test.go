package main

import (
	"strings"
	"testing"

	"github.com/jrniemiec/embercast/internal/config"
)

// A pipeline process needs -env and -config; a tool run by hand does not.
func TestPipelineFlags(t *testing.T) {
	tests := []struct {
		args      []string
		env       string
		configSet bool
		want      string // "" for no error, else a part of it
	}{
		{[]string{"work", "embed"}, "prod", true, ""},
		{[]string{"work", "embed"}, "", true, "work embed: -env required"},
		{[]string{"read", "bsky"}, "prod", false, "read bsky: -config required"},
		{[]string{"web"}, "", false, "web: -env and -config required"},
		{[]string{"watch"}, "shadow", true, ""},
		{[]string{"topics", "list"}, "", false, ""},
		{[]string{"bench", "embed"}, "", false, ""},
	}
	for _, tt := range tests {
		err := pipelineFlags(tt.args, tt.env, tt.configSet)
		switch {
		case tt.want == "" && err != nil:
			t.Errorf("%q: err = %v, want nil", tt.args, err)
		case tt.want != "" && (err == nil || !strings.Contains(err.Error(), tt.want)):
			t.Errorf("%q: err = %v, want %q", tt.args, err, tt.want)
		}
	}
}

// Topics and groups have no defaults: each command names what is missing
// before it touches Kafka or the network.
func TestCommandsRequireTopicsAndGroup(t *testing.T) {
	cfg := config.Default()
	tests := []struct {
		name string
		run  func([]string, config.Config) error
		args []string
		want string
	}{
		{"read bsky", readBsky, nil, "read bsky: -out required"},
		{"read wiki", readWiki, nil, "read wiki: -out required"},
		{"embed", workEmbed, nil, "work embed: -in, -group, -out required"},
		{"embed stdout", workEmbed, []string{"-sink=stdout", "-in", "bsky.posts"}, "work embed: -group required"},
		{"cluster", workCluster, []string{"-in", "bsky.vectors", "-group", "g"}, "work cluster: -out, -calls required"},
		{"wikiwatch", workWikiwatch, []string{"-out", "wiki.spikes"}, "work wikiwatch: -in, -group required"},
		{"match", workMatch, []string{"-in", "bsky.clusters", "-out", "events", "-group", "g"}, "work match: -spikes, -calls required"},
		{"match same topic", workMatch, []string{"-in", "t", "-spikes", "t", "-out", "events", "-calls", "llm.calls", "-group", "g"}, "-in and -spikes are both t"},
		{"archive no topic", workArchive, []string{"-group", "g"}, "work archive: name the topic"},
		{"archive no group", workArchive, []string{"wiki.edits"}, "work archive wiki.edits: -group required"},
		{"watch", runWatch, nil, "watch: -logs required"},
		{"web", runWeb, nil, "web: -in, -events, -edits, -calls, -posts required"},
		{"eval", runEval, nil, "eval: -a, -b required"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.run(tt.args, cfg)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("err = %v, want %q", err, tt.want)
			}
		})
	}
}
