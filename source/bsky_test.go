package source

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/jrniemiec/embercast/bus"
)

// Jetstream events are hand-written in the shape captured from the live stream on
// 2026-11-10, with made-up DIDs and text.
const (
	longText = "Breaking: the bridge over the river has closed after the storm"
	did      = "did:plc:testauthor"
)

func postEvent(cursor int64, langs []string, text string) string {
	rec := map[string]any{
		"$type":     "app.bsky.feed.post",
		"createdAt": "2026-11-10T17:58:22.408Z",
		"text":      text,
	}
	if langs != nil {
		rec["langs"] = langs
	}
	ev := map[string]any{
		"did":     did,
		"time_us": int64(1794333502662637),
		"cursor":  cursor,
		"kind":    "commit",
		"commit": map[string]any{
			"rev": "3mzxzdkhgvp2a", "operation": "create",
			"collection": "app.bsky.feed.post", "rkey": "3mzxzdke2es25",
			"record": rec, "cid": "bafyrei",
		},
	}
	b, _ := json.Marshal(ev)
	return string(b)
}

func decode(t *testing.T, s string) jetstreamEvent {
	t.Helper()
	var ev jetstreamEvent
	if err := json.Unmarshal([]byte(s), &ev); err != nil {
		t.Fatal(err)
	}
	return ev
}

func TestToPostFilter(t *testing.T) {
	en := []string{"en"}
	cases := []struct {
		name  string
		event string
		drop  string
	}{
		{"english post", postEvent(1, en, longText), ""},
		{"en-US counts as english", postEvent(1, []string{"en-US"}, longText), ""},
		{"any english among several", postEvent(1, []string{"de", "en"}, longText), ""},
		{"no langs", postEvent(1, nil, longText), dropNoLang},
		{"not english", postEvent(1, []string{"nl"}, longText), dropOtherLang},
		{"too short", postEvent(1, en, "Eens"), dropShort},
		{"short after trimming", postEvent(1, en, "   ok   "+strings.Repeat(" ", 40)), dropShort},
		{"delete", `{"did":"d","time_us":1,"cursor":1,"kind":"commit","commit":{"operation":"delete","collection":"app.bsky.feed.post","rkey":"r"}}`, dropNotCreate},
		{"identity event", `{"did":"d","time_us":1,"cursor":1,"kind":"identity","identity":{}}`, dropNotCreate},
		{"account event", `{"did":"d","time_us":1,"cursor":1,"kind":"account","account":{}}`, dropNotCreate},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, drop, _ := toPost(decode(t, tc.event), "en", DefaultMinRunes)
			if drop != tc.drop {
				t.Errorf("drop = %q, want %q", drop, tc.drop)
			}
		})
	}
}

func TestHasLang(t *testing.T) {
	cases := []struct {
		langs []string
		want  string
		ok    bool
	}{
		{[]string{"pl"}, "pl", true},
		{[]string{"pl-PL"}, "pl", true},
		{[]string{"PL"}, "pl", true},
		{[]string{"en", "pl"}, "pl", true},
		{[]string{"en"}, "pl", false},
		{[]string{"plx"}, "pl", false}, // a prefix of the tag, not the language
		{nil, "pl", false},
	}
	for _, tc := range cases {
		if got := hasLang(tc.langs, tc.want); got != tc.ok {
			t.Errorf("hasLang(%q, %q) = %v, want %v", tc.langs, tc.want, got, tc.ok)
		}
	}
}

func TestToPostFields(t *testing.T) {
	ev := decode(t, `{"did":"did:plc:a","time_us":1794333502662637,"cursor":7,"kind":"commit",
		"commit":{"operation":"create","collection":"app.bsky.feed.post","rkey":"3abc",
		"record":{"text":"  `+longText+`  ","createdAt":"2026-11-10T17:58:22.408Z","langs":["en"],
		"reply":{"parent":{"uri":"at://did:plc:b/app.bsky.feed.post/3xyz"},"root":{"uri":"at://did:plc:b/app.bsky.feed.post/3xyz"}}}}}`)
	p, drop, clamped := toPost(ev, "en", DefaultMinRunes)
	if drop != "" || clamped {
		t.Fatalf("drop = %q, clamped = %v", drop, clamped)
	}
	want := bus.Post{
		V:       bus.PostV,
		At:      time.Date(2026, 11, 10, 17, 58, 22, 408_000_000, time.UTC),
		URI:     "at://did:plc:a/app.bsky.feed.post/3abc",
		Author:  "did:plc:a",
		Text:    longText,
		Lang:    []string{"en"},
		ReplyTo: "at://did:plc:b/app.bsky.feed.post/3xyz",
	}
	if p.URI != want.URI || p.Author != want.Author || p.Text != want.Text ||
		p.ReplyTo != want.ReplyTo || !p.At.Equal(want.At) || p.V != want.V {
		t.Errorf("got  %+v\nwant %+v", p, want)
	}
}

func TestEventTime(t *testing.T) {
	const seenUS = 1794333502662637 // 2026-11-10T17:58:22.662637Z
	seen := time.UnixMicro(seenUS).UTC()
	cases := []struct {
		createdAt string
		clamped   bool
	}{
		// The five formats seen on the live stream.
		{"2026-11-10T17:58:22.408Z", false},
		{"2026-11-10T17:58:19Z", false},
		{"2026-11-10T17:58:19.87712345Z", false},
		{"2026-11-10T14:58:22-03:00", false},
		{"2026-11-10T18:58:19+01:00", false},
		// Untrustworthy.
		{"1970-01-01T00:00:00Z", true},
		{"2027-11-10T17:58:22Z", true},
		{"2026-11-10T19:00:00Z", true}, // just over an hour ahead
		{"yesterday", true},
		{"", true},
	}
	for _, tc := range cases {
		got, clamped := eventTime(tc.createdAt, seenUS)
		if clamped != tc.clamped {
			t.Errorf("%q: clamped = %v, want %v", tc.createdAt, clamped, tc.clamped)
		}
		if clamped && !got.Equal(seen) {
			t.Errorf("%q: clamped to %v, want arrival time %v", tc.createdAt, got, seen)
		}
		if got.Location() != time.UTC {
			t.Errorf("%q: location %v, want UTC", tc.createdAt, got.Location())
		}
	}
}

func TestEndpoint(t *testing.T) {
	b := &Bsky{}
	if got, want := b.endpoint(0), JetstreamURL+"?wantedCollections=app.bsky.feed.post"; got != want {
		t.Errorf("live: %s\nwant  %s", got, want)
	}
	if got := b.endpoint(27035969791); !strings.Contains(got, "cursor=27035969791") {
		t.Errorf("resume: %s has no cursor", got)
	}
}

// jetstream is a stand-in server. Each connection plays the next script and
// then hangs up, except the last, which stays open. Like the real service it
// replays inclusively: a script for a resumed connection starts with the
// event at the cursor.
type jetstream struct {
	mu      sync.Mutex
	scripts [][]string
	cursors []string // the cursor query parameter of each connection
}

func (j *jetstream) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	c, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer c.CloseNow()

	j.mu.Lock()
	j.cursors = append(j.cursors, r.URL.Query().Get("cursor"))
	var script []string
	last := len(j.scripts) <= 1
	if len(j.scripts) > 0 {
		script, j.scripts = j.scripts[0], j.scripts[1:]
	}
	j.mu.Unlock()

	ctx := r.Context()
	for _, ev := range script {
		if err := c.Write(ctx, websocket.MessageText, []byte(ev)); err != nil {
			return
		}
	}
	if last {
		_, _, _ = c.Read(ctx) // hold the connection until the client leaves
		return
	}
	c.Close(websocket.StatusGoingAway, "test hangs up")
}

func TestRunResumesWithoutDuplicates(t *testing.T) {
	en := []string{"en"}
	js := &jetstream{scripts: [][]string{
		{postEvent(10, en, longText), postEvent(11, []string{"de"}, longText), postEvent(12, en, longText)},
		{postEvent(12, en, longText), postEvent(13, en, longText)}, // inclusive replay of 12
	}}
	srv := httptest.NewServer(js)
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var got []int64
	b := &Bsky{URL: "ws" + strings.TrimPrefix(srv.URL, "http"), FirstRetry: time.Millisecond}
	err := b.Run(ctx, 0, 0, func(_ bus.Post, cursor, _ int64) error {
		got = append(got, cursor)
		if cursor == 13 {
			cancel()
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}

	if want := []int64{10, 12, 13}; !slices.Equal(got, want) {
		t.Errorf("emitted cursors %v, want %v (11 is German, 12 must not repeat)", got, want)
	}
	js.mu.Lock()
	defer js.mu.Unlock()
	if want := []string{"", "12"}; !slices.Equal(js.cursors, want) {
		t.Errorf("connections asked for cursors %q, want %q", js.cursors, want)
	}
}

func TestRunStopsWhenEmitFails(t *testing.T) {
	js := &jetstream{scripts: [][]string{{postEvent(10, []string{"en"}, longText)}}}
	srv := httptest.NewServer(js)
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	full := errors.New("disk full")
	b := &Bsky{URL: "ws" + strings.TrimPrefix(srv.URL, "http"), FirstRetry: time.Millisecond}
	err := b.Run(ctx, 0, 0, func(bus.Post, int64, int64) error { return full })
	if !errors.Is(err, full) {
		t.Fatalf("Run = %v, want the emit error", err)
	}
	if ctx.Err() != nil {
		t.Error("Run waited for the timeout instead of stopping")
	}
}
