package embed

import (
	"context"
	"net/http"
	"testing"

	"github.com/jrniemiec/embercast/bus"
)

func TestEmbedDropsShortReusesRepeatsKeepsOrder(t *testing.T) {
	o, calls := fakeOpenAI(t, func(int) int { return 0 })
	e := NewEmbedder(o, 2, 2, 100, 5, 1000)
	posts := []bus.Post{
		{URI: "1", Author: "a", Text: "first long post"},
		{URI: "2", Author: "b", Text: "hi https://example.com/x"}, // "hi": too short
		{URI: "3", Author: "c", Text: "second post here"},
		{URI: "4", Author: "d", Text: "first long post"}, // repeat in the same poll
		{URI: "5", Author: "e", Text: "third post, longer"},
	}
	vs, st, err := e.Embed(context.Background(), posts)
	if err != nil {
		t.Fatal(err)
	}
	if want := (Stats{Posts: 5, Short: 1, Reused: 1, Embedded: 3, Calls: 2, Tokens: 14}); st != want {
		t.Errorf("stats = %+v, want %+v", st, want)
	}
	var uris string
	for _, v := range vs {
		uris += v.URI
		if v.Model != "m" || len(v.Vector) != 2 || !near(Dot(v.Vector, v.Vector), 1) {
			t.Errorf("%s: model %q, vector %v not unit length", v.URI, v.Model, v.Vector)
		}
	}
	if uris != "1345" {
		t.Errorf("URIs = %q, want 1345", uris)
	}
	if vs[0].Text != "first long post" || vs[0].Author != "a" {
		t.Errorf("first = %+v", vs[0])
	}

	// A later poll with a remembered text makes no call.
	before := calls.Load()
	_, st, err = e.Embed(context.Background(), posts[:1])
	if err != nil || st.Reused != 1 || calls.Load() != before {
		t.Errorf("remembered text: err %v, stats %+v, calls %d -> %d", err, st, before, calls.Load())
	}
}

func TestEmbedReturnsNothingOnError(t *testing.T) {
	o, _ := fakeOpenAI(t, func(int) int { return http.StatusBadRequest })
	e := NewEmbedder(o, 1, 2, 100, 1, 1000)
	vs, _, err := e.Embed(context.Background(), []bus.Post{{Text: "aaa"}, {Text: "bbb"}})
	if err == nil || vs != nil {
		t.Errorf("got %v, %v; want nil and an error", vs, err)
	}
}

// A bare link is embedded by its card's title, and the card travels on.
func TestEmbedBareLinkByCardTitle(t *testing.T) {
	o, _ := fakeOpenAI(t, func(int) int { return 0 })
	e := NewEmbedder(o, 2, 2, 100, 5, 1000)
	card := &bus.Card{URL: "https://example.com/x", Title: "Quake hits Valparaiso"}
	vs, st, err := e.Embed(context.Background(), []bus.Post{{URI: "1", Author: "a", Text: "example.com/x", Card: card,
		Links: []string{card.URL}, Labels: []string{"porn"}, Tags: []string{"nsfw"}}})
	if err != nil || st.Short != 0 || len(vs) != 1 {
		t.Fatalf("err %v, stats %+v, %d vectors", err, st, len(vs))
	}
	if vs[0].Text != "example.com/x" || vs[0].Card != card || len(vs[0].Links) != 1 ||
		len(vs[0].Labels) != 1 || len(vs[0].Tags) != 1 {
		t.Errorf("vector: %+v", vs[0])
	}
}
