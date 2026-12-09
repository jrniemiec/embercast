package classify

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jrniemiec/llm"
)

// fakeLLM replies with its replies in turn; an empty one is an error.
type fakeLLM struct {
	replies []string
	inputs  []string
}

func (f *fakeLLM) Name() string { return "fake:model" }

func (f *fakeLLM) Chat(_ context.Context, _ string, msgs []llm.Message) (string, llm.Usage, error) {
	f.inputs = append(f.inputs, msgs[0].Content)
	r := f.replies[0]
	f.replies = f.replies[1:]
	if r == "" {
		return "", llm.Usage{}, errors.New("boom")
	}
	return r, llm.Usage{InputTokens: 100, OutputTokens: 20}, nil
}

func (f *fakeLLM) ChatStream(context.Context, string, []llm.Message, func(string) error) (string, llm.Usage, error) {
	panic("not used")
}

const good = `{"title": "Rams vs. Cardinals: live NFL game", "description": " The Rams lead  the Cardinals 3-0. ",
	"category": "Sports",
	"keywords": ["Rams", " Cardinals ", "Rams", ""], "entities": ["Los Angeles Rams"],
	"kind": "live_event", "reason": "a game in progress"}`

func TestParseTitle(t *testing.T) {
	tests := []struct {
		name, reply, wantErr string
	}{
		{"plain", good, ""},
		{"fenced", "```json\n" + good + "\n```", ""},
		{"no json", "I can't help with that.", "no JSON object"},
		{"bad json", `{"title": }`, "invalid character"},
		{"empty title", `{"title": " ", "category": "sports", "kind": "news"}`, "title is empty"},
		{"long title", `{"title": "` + strings.Repeat("x", 101) + `", "category": "sports", "kind": "news"}`, "above 100"},
		{"bad kind", `{"title": "t", "category": "sports", "kind": "rumour"}`, `kind "rumour"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r, err := parseTitle(tt.reply)
			if tt.wantErr == "" {
				if err != nil {
					t.Fatal(err)
				}
				if r.Category != "sports" || r.Kind != "live_event" || r.Description != "The Rams lead the Cardinals 3-0." ||
					strings.Join(r.Keywords, "|") != "Rams|Cardinals" {
					t.Errorf("parseTitle = %+v", r)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("err = %v, want it to contain %q", err, tt.wantErr)
			}
		})
	}
}

func TestParseTitleUnknownCategory(t *testing.T) {
	r, err := parseTitle(`{"title": "t", "category": "Education", "kind": "discussion"}`)
	if err != nil || r.Category != "other" {
		t.Errorf("parseTitle = %+v, %v; want category other", r, err)
	}
}

func TestTitle(t *testing.T) {
	in := TitleInput{Posts: 12, Authors: 11, Texts: []string{"Cardinals 3,\n Rams 0", "Ryland FG"}}
	tests := []struct {
		name      string
		replies   []string
		tries     int
		wantCalls int
		wantErr   bool
	}{
		{"first reply good", []string{good}, 2, 1, false},
		{"invalid, then good", []string{`{"title": ""}`, good}, 2, 2, false},
		{"error, then good", []string{"", good}, 2, 2, false},
		{"invalid twice", []string{"no", "no"}, 2, 2, true},
		{"one try", []string{"no"}, 1, 1, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := &fakeLLM{replies: tt.replies}
			c := &Classifier{LLM: f, Timeout: time.Second, Tries: tt.tries}
			r, calls, err := c.Title(context.Background(), in)
			if (err != nil) != tt.wantErr || len(calls) != tt.wantCalls {
				t.Fatalf("Title: err %v, %d calls; want error %v, %d calls", err, len(calls), tt.wantErr, tt.wantCalls)
			}
			last := calls[len(calls)-1]
			if last.Job != "title" || last.Prompt != TitlePrompt || last.Model != "fake:model" || (last.Err != "") != tt.wantErr {
				t.Errorf("last call = %+v", last)
			}
			if !tt.wantErr && r.Title != "Rams vs. Cardinals: live NFL game" {
				t.Errorf("title = %q", r.Title)
			}
			want := "Cluster: 12 posts from 11 authors in the last hour.\nExample posts:\n1. Cardinals 3, Rams 0\n2. Ryland FG\n"
			if f.inputs[0] != want {
				t.Errorf("input =\n%s\nwant\n%s", f.inputs[0], want)
			}
		})
	}
}

func TestCallMessage(t *testing.T) {
	f := &fakeLLM{replies: []string{"no", good}}
	c := &Classifier{LLM: f, Timeout: time.Second, Tries: 2}
	_, calls, _ := c.Title(context.Background(), TitleInput{Posts: 1, Authors: 1, Texts: []string{"x"}})
	bad, ok := calls[0].Message("c1", "shadow"), calls[1].Message("c1", "shadow")
	if ok.Env != "shadow" || bad.Err == "" || bad.Output != "no" || ok.Err != "" || ok.Subject != "c1" || ok.Prompt != TitlePrompt ||
		ok.TokensIn != 100 || ok.TokensOut != 20 || ok.At.IsZero() || ok.Input != calls[1].Input {
		t.Errorf("messages = %+v, %+v", bad, ok)
	}
}

// A sample's link card title follows it, marked as the page's headline.
func TestTitleInputLinks(t *testing.T) {
	got := titleInput(TitleInput{Posts: 3, Authors: 2, Texts: []string{"wow", "same"},
		Links: []string{"Myanmar committed genocide, court rules", ""}})
	if !strings.Contains(got, "1. wow [link: Myanmar committed genocide, court rules]\n2. same\n") {
		t.Errorf("input:\n%s", got)
	}
}

// Keywords and entities above the limit are cut, not retried.
func TestParseTitleTooManyKeywords(t *testing.T) {
	r, err := parseTitle(`{"title": "t", "category": "sports", "kind": "news",
		"keywords": ["a","b","c","d","e","f","g"], "entities": ["1","2","3","4","5","6","7","8"]}`)
	if err != nil || strings.Join(r.Keywords, "") != "abcdef" || strings.Join(r.Entities, "") != "123456" {
		t.Errorf("parseTitle = %+v, %v", r, err)
	}
}

// A long description is cut, not retried.
func TestParseTitleLongDescription(t *testing.T) {
	r, err := parseTitle(`{"title": "t", "description": "` + strings.Repeat("x", 400) + `", "category": "sports", "kind": "news"}`)
	if err != nil || len([]rune(r.Description)) != MaxDescriptionRunes {
		t.Errorf("parseTitle: %v, %d runes", err, len([]rune(r.Description)))
	}
}

// Replay validates as the job does: a title reply without a kind is asked
// again; an unknown job makes no call.
func TestReplay(t *testing.T) {
	f := &fakeLLM{replies: []string{`{"title": "t", "category": "sports"}`, good}}
	c := &Classifier{LLM: f, Timeout: time.Second, Tries: 2}
	calls, err := c.Replay(context.Background(), "title", "recorded input")
	if err != nil || len(calls) != 2 || calls[0].Err == "" || calls[1].Prompt != TitlePrompt {
		t.Fatalf("calls = %+v, err = %v", calls, err)
	}
	if f.inputs[1] != "recorded input" {
		t.Errorf("input = %q", f.inputs[1])
	}
	if _, err := c.Replay(context.Background(), "label", "x"); err == nil || len(f.inputs) != 2 {
		t.Errorf("unknown job: err = %v, calls = %d", err, len(f.inputs))
	}
}

// sexual is read when present and false when a reply leaves it out.
func TestParseTitleSexual(t *testing.T) {
	r, err := parseTitle(`{"title": "t", "category": "other", "kind": "spam", "sexual": true}`)
	if err != nil || !r.Sexual {
		t.Errorf("parseTitle = %+v, %v; want sexual", r, err)
	}
	r, err = parseTitle(`{"title": "t", "category": "other", "kind": "news"}`)
	if err != nil || r.Sexual {
		t.Errorf("parseTitle = %+v, %v; want not sexual", r, err)
	}
}
