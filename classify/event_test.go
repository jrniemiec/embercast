package classify

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestParseEvent(t *testing.T) {
	r, err := parseEvent("```json\n" + `{"title": " Widespread outages hit US services ", "summary": "Microsoft,  FAA and\tbanks went down.",
	"mixed": true}` + "\n```")
	if err != nil || r.Title != "Widespread outages hit US services" || r.Summary != "Microsoft, FAA and banks went down." || !r.Mixed {
		t.Errorf("parseEvent = %+v, %v", r, err)
	}
	if _, err := parseEvent(`{"title": "t", "summary": ""}`); err == nil || !strings.Contains(err.Error(), "summary is empty") {
		t.Errorf("empty summary: %v", err)
	}
	if r, _ := parseEvent(`{"title": "t", "summary": "` + strings.Repeat("x", 600) + `"}`); len([]rune(r.Summary)) != MaxSummaryRunes {
		t.Errorf("long summary not cut: %d runes", len([]rune(r.Summary)))
	}
}

func TestEventInput(t *testing.T) {
	in := EventInput{Families: []string{"social", "encyclopedia"}, Sightings: []EventSighting{
		{Source: "bsky", Kind: "news", Voices: 83, Title: "NSA network outage", Description: "The NSA's network went down.",
			Links: []string{"NSA outage", "FAA outage", "Apple outage", "fourth"}},
		{Source: "wiki", Voices: 5, Title: "November 2026 technology outages", Description: "A series of outages."},
	}}
	got := eventInput(in)
	for _, want := range []string{
		"Event: 2 sightings, seen by social and encyclopedia.",
		"1. [Bluesky cluster, news, 83 authors] NSA network outage — The NSA's network went down.\n   linked: NSA outage | FAA outage | Apple outage\n",
		"2. [Wikipedia page, 5 editors] November 2026 technology outages — A series of outages.\n",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("input lacks %q:\n%s", want, got)
		}
	}
	many := EventInput{Sightings: make([]EventSighting, MaxEventSightings+2)}
	if got := eventInput(many); !strings.Contains(got, "(2 smaller sightings left out)") {
		t.Errorf("cap: %s", got)
	}
}

func TestSummarizeRetries(t *testing.T) {
	f := &fakeLLM{replies: []string{`{"title": ""}`, `{"title": "T", "summary": "S."}`}}
	c := &Classifier{LLM: f, Timeout: time.Second, Tries: 2}
	r, calls, err := c.Summarize(context.Background(), EventInput{})
	if err != nil || r.Title != "T" || len(calls) != 2 || calls[0].Job != "event" || calls[0].Prompt != EventPrompt {
		t.Errorf("Summarize = %+v, %d calls, %v", r, len(calls), err)
	}
}
