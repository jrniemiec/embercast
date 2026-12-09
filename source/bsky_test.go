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
		{"declared english, written in russian", postEvent(1, en, "Запорожская область испытывает перебои с электроснабжением"), dropScript},
		{"declared english, written in japanese", postEvent(1, en, "転職サービスの比較とおすすめ情報、今すぐチェックしてください。よろしく！"), dropScript},
		{"english quoting some russian", postEvent(1, en, "Zelensky said the words слава Україні again at the summit today"), ""},
		{"accents are latin", postEvent(1, en, "Café owners in Zürich and Kraków say prices doubled since last year"), ""},
		{"created hours before arrival", oldEvent(1, en, longText), dropTooOld},
		{"short after trimming", postEvent(1, en, "   ok   "+strings.Repeat(" ", 40)), dropShort},
		{"delete", `{"did":"d","time_us":1,"cursor":1,"kind":"commit","commit":{"operation":"delete","collection":"app.bsky.feed.post","rkey":"r"}}`, dropNotCreate},
		{"identity event", `{"did":"d","time_us":1,"cursor":1,"kind":"identity","identity":{}}`, dropNotCreate},
		{"account event", `{"did":"d","time_us":1,"cursor":1,"kind":"account","account":{}}`, dropNotCreate},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, drop, _ := toPost(decode(t, tc.event), "en", DefaultMinRunes, DefaultMinLatin)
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
	p, drop, clamped := toPost(ev, "en", DefaultMinRunes, DefaultMinLatin)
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
	const west, east = "wss://west/subscribe", "wss://east/subscribe"
	b := &Bsky{}
	for _, c := range []struct {
		name      string
		at        BskyCursor
		wantQuery string
		wantExact bool
	}{
		{"live", BskyCursor{}, "wantedCollections=app.bsky.feed.post", false},
		{"same host: the cursor", BskyCursor{27035969791, 1794333502662637, west},
			"cursor=27035969791&wantedCollections=app.bsky.feed.post", true},
		{"other host: time_us less 10 s", BskyCursor{27035969791, 1794333502662637, east},
			"cursor=1794333492662637&wantedCollections=app.bsky.feed.post", false},
		{"saved before urls: time_us less 10 s", BskyCursor{27035969791, 1794333502662637, ""},
			"cursor=1794333492662637&wantedCollections=app.bsky.feed.post", false},
		{"no time: the cursor", BskyCursor{Cursor: 27035969791},
			"cursor=27035969791&wantedCollections=app.bsky.feed.post", true},
	} {
		got, exact := b.endpoint(west, c.at)
		if want := west + "?" + c.wantQuery; got != want || exact != c.wantExact {
			t.Errorf("%s: %s exact=%v\nwant %s exact=%v", c.name, got, exact, want, c.wantExact)
		}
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
	stall   bool     // every connection goes quiet after its script, instead of hanging up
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
	last := len(j.scripts) <= 1 || j.stall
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

func wsURL(srv *httptest.Server) string { return "ws" + strings.TrimPrefix(srv.URL, "http") }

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
	b := &Bsky{URLs: []string{wsURL(srv)}, FirstRetry: time.Millisecond}
	err := b.Run(ctx, BskyCursor{}, func(_ bus.Post, at BskyCursor) error {
		got = append(got, at.Cursor)
		if at.Cursor == 13 {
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
	b := &Bsky{URLs: []string{wsURL(srv)}, FirstRetry: time.Millisecond}
	err := b.Run(ctx, BskyCursor{}, func(bus.Post, BskyCursor) error { return full })
	if !errors.Is(err, full) {
		t.Fatalf("Run = %v, want the emit error", err)
	}
	if ctx.Err() != nil {
		t.Error("Run waited for the timeout instead of stopping")
	}
}

// A host that accepts connections and sends nothing, as jetstream1.us-east
// did on 2026-11-13, is left after FailoverAfter connections. The next host
// numbers its events differently, so the resume there goes by time, and its
// events are not skipped for having lower cursors; a reconnect to it then
// resumes exactly.
func TestRunFailsOverFromASilentHost(t *testing.T) {
	en := []string{"en"}
	silent := &jetstream{scripts: [][]string{{}}} // every connection: nothing, held open
	next := &jetstream{scripts: [][]string{
		{postEvent(3, en, longText), postEvent(4, en, longText)},
		{postEvent(4, en, longText), postEvent(6, en, longText)}, // inclusive replay of 4
	}}
	s1, s2 := httptest.NewServer(silent), httptest.NewServer(next)
	defer s1.Close()
	defer s2.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	const timeUS = 1794333502662637
	var got []BskyCursor
	b := &Bsky{URLs: []string{wsURL(s1), wsURL(s2)}, FailoverAfter: 2,
		ReadTimeout: 50 * time.Millisecond, FirstRetry: time.Millisecond}
	err := b.Run(ctx, BskyCursor{Cursor: 500, TimeUS: timeUS, URL: wsURL(s1)}, func(_ bus.Post, at BskyCursor) error {
		got = append(got, at)
		if at.Cursor == 6 {
			cancel()
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}

	var cursors []int64
	for _, at := range got {
		cursors = append(cursors, at.Cursor)
		if at.URL != wsURL(s2) {
			t.Errorf("cursor %d from %s, want the second host", at.Cursor, at.URL)
		}
	}
	if want := []int64{3, 4, 6}; !slices.Equal(cursors, want) {
		t.Errorf("emitted cursors %v, want %v", cursors, want)
	}
	silent.mu.Lock()
	if want := []string{"500", "500"}; !slices.Equal(silent.cursors, want) {
		t.Errorf("silent host asked for %q, want %q", silent.cursors, want)
	}
	silent.mu.Unlock()
	next.mu.Lock()
	defer next.mu.Unlock()
	if want := []string{"1794333492662637", "4"}; !slices.Equal(next.cursors, want) {
		t.Errorf("second host asked for %q, want %q (time less 10 s, then its own cursor)", next.cursors, want)
	}
}

// oldEvent is postEvent created ten hours before Jetstream saw it.
func oldEvent(cursor int64, langs []string, text string) string {
	return strings.Replace(postEvent(cursor, langs, text), "2026-11-10T17:58:22.408Z", "2026-11-10T07:58:22.408Z", 1)
}

// A host serving only old posts as new is left at once, without waiting for
// FailoverAfter failed connections.
func TestRunFailsOverFromAHostBehind(t *testing.T) {
	en := []string{"en"}
	var old []string
	for i := range behindAfter {
		old = append(old, oldEvent(int64(10+i), en, longText))
	}
	behind := &jetstream{scripts: [][]string{old}} // held open after the old posts
	next := &jetstream{scripts: [][]string{{postEvent(3, en, longText)}}}
	s1, s2 := httptest.NewServer(behind), httptest.NewServer(next)
	defer s1.Close()
	defer s2.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var got []BskyCursor
	b := &Bsky{URLs: []string{wsURL(s1), wsURL(s2)}, FailoverAfter: 5,
		ReadTimeout: time.Second, FirstRetry: time.Millisecond}
	err := b.Run(ctx, BskyCursor{}, func(_ bus.Post, at BskyCursor) error {
		got = append(got, at)
		cancel()
		return nil
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(got) != 1 || got[0].URL != wsURL(s2) || got[0].Cursor != 3 {
		t.Errorf("emitted %+v, want cursor 3 from the second host only", got)
	}
	behind.mu.Lock()
	defer behind.mu.Unlock()
	if len(behind.cursors) != 1 {
		t.Errorf("behind host connected %d times, want 1", len(behind.cursors))
	}
}

// A host that sends a little and then stalls, connection after connection,
// is left too: each connection delivers events, but times out before it is
// healthy.
func TestRunFailsOverFromAStallingHost(t *testing.T) {
	en := []string{"en"}
	stalling := &jetstream{stall: true, scripts: [][]string{
		{postEvent(501, en, longText)},
		{postEvent(502, en, longText)},
	}}
	next := &jetstream{scripts: [][]string{{postEvent(3, en, longText)}}}
	s1, s2 := httptest.NewServer(stalling), httptest.NewServer(next)
	defer s1.Close()
	defer s2.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var got []int64
	b := &Bsky{URLs: []string{wsURL(s1), wsURL(s2)}, FailoverAfter: 2,
		ReadTimeout: 50 * time.Millisecond, HealthyAfter: time.Second, FirstRetry: time.Millisecond}
	err := b.Run(ctx, BskyCursor{Cursor: 500, TimeUS: 1794333502662637, URL: wsURL(s1)}, func(_ bus.Post, at BskyCursor) error {
		got = append(got, at.Cursor)
		if at.URL == wsURL(s2) {
			cancel()
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if want := []int64{501, 502, 3}; !slices.Equal(got, want) {
		t.Errorf("emitted cursors %v, want %v", got, want)
	}
	stalling.mu.Lock()
	defer stalling.mu.Unlock()
	if want := []string{"500", "501"}; !slices.Equal(stalling.cursors, want) {
		t.Errorf("stalling host asked for %q, want %q", stalling.cursors, want)
	}
}

// Jetstream's routine hang-up, after a healthy connection, is not a failure.
func TestRunStaysAfterAHealthyHangUp(t *testing.T) {
	en := []string{"en"}
	first := &jetstream{scripts: [][]string{
		{postEvent(10, en, longText)},
		{postEvent(10, en, longText), postEvent(11, en, longText)},
		{postEvent(11, en, longText), postEvent(12, en, longText)},
	}}
	other := &jetstream{}
	s1, s2 := httptest.NewServer(first), httptest.NewServer(other)
	defer s1.Close()
	defer s2.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var got []int64
	b := &Bsky{URLs: []string{wsURL(s1), wsURL(s2)}, FailoverAfter: 1,
		ReadTimeout: time.Second, HealthyAfter: time.Minute, FirstRetry: time.Millisecond}
	err := b.Run(ctx, BskyCursor{}, func(_ bus.Post, at BskyCursor) error {
		got = append(got, at.Cursor)
		if at.Cursor == 12 {
			cancel()
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if want := []int64{10, 11, 12}; !slices.Equal(got, want) {
		t.Errorf("emitted cursors %v, want %v", got, want)
	}
	other.mu.Lock()
	defer other.mu.Unlock()
	if len(other.cursors) != 0 {
		t.Errorf("moved to the other host after hang-ups that delivered events")
	}
}

// A bare link to an article, 31 runes, is kept for its card's title, and
// carries the card and the full URL; a short post without a card is not.
func TestToPostLinkCard(t *testing.T) {
	ev := decode(t, `{"did":"did:plc:a","time_us":1795052389750608,"cursor":7,"kind":"commit",
		"commit":{"operation":"create","collection":"app.bsky.feed.post","rkey":"3n2m",
		"record":{"text":"newrepublic.com/post/218138/...","createdAt":"2026-11-19T01:39:46.183Z","langs":["en"],
		"facets":[{"index":{"byteStart":0,"byteEnd":31},"features":[{"$type":"app.bsky.richtext.facet#link",
			"uri":"https://newrepublic.com/post/218138/van-hollen-schumer-iran-israel"}]},
			{"index":{"byteStart":0,"byteEnd":1},"features":[{"$type":"app.bsky.richtext.facet#tag","tag":"x"}]}],
		"embed":{"$type":"app.bsky.embed.external","external":{
			"uri":"https://newrepublic.com/post/218138/van-hollen-schumer-iran-israel",
			"title":"What Would Democrats Look Like Under Van Hollen's Leadership?",
			"description":"He probably won't win.","thumb":{"$type":"blob"}}}}}}`)
	p, drop, _ := toPost(ev, "en", DefaultMinRunes, DefaultMinLatin)
	if drop != "" {
		t.Fatalf("dropped: %s", drop)
	}
	if p.Card == nil || p.Card.Title != "What Would Democrats Look Like Under Van Hollen's Leadership?" ||
		p.Card.Description != "He probably won't win." || !strings.HasPrefix(p.Card.URL, "https://newrepublic.com/") {
		t.Errorf("card: %+v", p.Card)
	}
	if len(p.Links) != 1 || p.Links[0] != p.Card.URL {
		t.Errorf("links: %v", p.Links)
	}
	if got := p.EmbedText(); got != p.Text+"\n"+p.Card.Title {
		t.Errorf("EmbedText: %q", got)
	}

	if _, drop, _ := toPost(decode(t, postEvent(1, []string{"en"}, "newrepublic.com/post/218138/...")), "en", DefaultMinRunes, DefaultMinLatin); drop != dropShort {
		t.Errorf("bare link without a card: drop %q", drop)
	}
}

// A quote post with media has its card under media.
func TestToPostCardInRecordWithMedia(t *testing.T) {
	ev := decode(t, `{"did":"did:plc:a","time_us":1795052389750608,"cursor":7,"kind":"commit",
		"commit":{"operation":"create","collection":"app.bsky.feed.post","rkey":"3n2n",
		"record":{"text":"`+longText+`","createdAt":"2026-11-19T01:39:46.183Z","langs":["en"],
		"embed":{"$type":"app.bsky.embed.recordWithMedia","record":{"record":{"uri":"at://x"}},
			"media":{"$type":"app.bsky.embed.external","external":{"uri":"https://example.com/a","title":"A","description":""}}}}}}`)
	p, _, _ := toPost(ev, "en", DefaultMinRunes, DefaultMinLatin)
	if p.Card == nil || p.Card.URL != "https://example.com/a" || len(p.Links) != 0 {
		t.Errorf("card %+v, links %v", p.Card, p.Links)
	}
}

// A GIF from the GIF picker is not a link card.
func TestToPostIgnoresGIFCard(t *testing.T) {
	ev := decode(t, `{"did":"did:plc:a","time_us":1795052389750608,"cursor":7,"kind":"commit",
		"commit":{"operation":"create","collection":"app.bsky.feed.post","rkey":"3n2o",
		"record":{"text":"","createdAt":"2026-11-19T01:39:46.183Z","langs":["en"],
		"embed":{"$type":"app.bsky.embed.external","external":{"uri":"https://static.klipy.com/ii/4e7b","title":"Scooby Doo's Fred Humping Air Vent","description":""}}}}}`)
	if _, drop, _ := toPost(ev, "en", DefaultMinRunes, DefaultMinLatin); drop != dropShort {
		t.Errorf("GIF-only post: drop %q", drop)
	}
	for _, u := range []string{"https://media.tenor.com/x.gif", "https://giphy.com/gifs/x", "https://static.klipy.com/ii/1"} {
		if !gifHost(u) {
			t.Errorf("%s not a GIF host", u)
		}
	}
	if gifHost("https://notklipy.com/x") || gifHost("https://www.youtube.com/watch?v=1") {
		t.Error("not a GIF host")
	}
}

func TestLatinShare(t *testing.T) {
	for _, c := range []struct {
		text, title string
		want        float64
	}{
		{"abc где", "", 0.5},
		{"🔥🔥 123 !!", "", 1},
		{"https://x.co", "", 1},
		{"", "Новости", 0},
		{"👀", "News today", 1},
		{"", "", 1},
	} {
		if got := latinShare(c.text, c.title); got != c.want {
			t.Errorf("latinShare(%q, %q) = %g, want %g", c.text, c.title, got, c.want)
		}
	}
}

// Self-labels come from the record's selfLabels, without empty values or
// repeats; a post without them has none.
func TestToPostLabels(t *testing.T) {
	ev := decode(t, `{"did":"did:plc:a","time_us":1794333502662637,"cursor":7,"kind":"commit",
		"commit":{"operation":"create","collection":"app.bsky.feed.post","rkey":"3abc",
		"record":{"text":"`+longText+`","createdAt":"2026-11-10T17:58:22.408Z","langs":["en"],
		"labels":{"$type":"com.atproto.label.defs#selfLabels",
			"values":[{"val":"porn"},{"val":""},{"val":"nudity"},{"val":"porn"}]}}}}`)
	p, drop, _ := toPost(ev, "en", DefaultMinRunes, DefaultMinLatin)
	if drop != "" {
		t.Fatalf("dropped: %s", drop)
	}
	if !slices.Equal(p.Labels, []string{"porn", "nudity"}) {
		t.Errorf("labels %v, want [porn nudity]", p.Labels)
	}

	p, _, _ = toPost(decode(t, postEvent(1, []string{"en"}, longText)), "en", DefaultMinRunes, DefaultMinLatin)
	if p.Labels != nil {
		t.Errorf("labels %v on a post without them", p.Labels)
	}
	b, _ := json.Marshal(p)
	if strings.Contains(string(b), "labels") {
		t.Errorf("empty labels are on the wire: %s", b)
	}
}

// Hashtags come from the text's tag facets, then the record's extra tags:
// lower-cased, without # or repeats; link facets are not tags.
func TestToPostTags(t *testing.T) {
	ev := decode(t, `{"did":"did:plc:a","time_us":1794333502662637,"cursor":7,"kind":"commit",
		"commit":{"operation":"create","collection":"app.bsky.feed.post","rkey":"3abc",
		"record":{"text":"`+longText+` #NSFW #porn","createdAt":"2026-11-10T17:58:22.408Z","langs":["en"],
		"facets":[
			{"index":{"byteStart":0,"byteEnd":5},"features":[{"$type":"app.bsky.richtext.facet#tag","tag":"NSFW"}]},
			{"index":{"byteStart":6,"byteEnd":11},"features":[{"$type":"app.bsky.richtext.facet#tag","tag":"porn"}]},
			{"index":{"byteStart":0,"byteEnd":1},"features":[{"$type":"app.bsky.richtext.facet#link","uri":"https://x.example"}]}],
		"tags":["#OnlyFans","nsfw",""]}}}`)
	p, drop, _ := toPost(ev, "en", DefaultMinRunes, DefaultMinLatin)
	if drop != "" {
		t.Fatalf("dropped: %s", drop)
	}
	if !slices.Equal(p.Tags, []string{"nsfw", "porn", "onlyfans"}) {
		t.Errorf("tags %v, want [nsfw porn onlyfans]", p.Tags)
	}

	p, _, _ = toPost(decode(t, postEvent(1, []string{"en"}, longText)), "en", DefaultMinRunes, DefaultMinLatin)
	if p.Tags != nil {
		t.Errorf("tags %v on a post without them", p.Tags)
	}
	b, _ := json.Marshal(p)
	if strings.Contains(string(b), "tags") {
		t.Errorf("empty tags are on the wire: %s", b)
	}
}
