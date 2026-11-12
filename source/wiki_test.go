package source

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jrniemiec/embercast/bus"
)

// readAll collects every event from an SSE stream, and the error that ended it.
func readAll(s string) ([]sseEvent, error) {
	r := newSSEReader(strings.NewReader(s))
	var evs []sseEvent
	for {
		ev, err := r.Next()
		if err != nil {
			return evs, err
		}
		evs = append(evs, ev)
	}
}

// recentchange.sse is the first 40 events of Wikimedia's recentchange stream,
// captured 2026-11-11, including the ":ok" comment the server sends first.
func TestSSEReaderCapture(t *testing.T) {
	data, err := os.ReadFile("testdata/recentchange.sse")
	if err != nil {
		t.Fatal(err)
	}
	evs, err := readAll(string(data))
	if !errors.Is(err, io.EOF) {
		t.Fatalf("err = %v, want io.EOF", err)
	}
	if len(evs) != 40 {
		t.Fatalf("got %d events, want 40", len(evs))
	}
	for i, ev := range evs {
		var pos []map[string]any
		if err := json.Unmarshal([]byte(ev.ID), &pos); err != nil || len(pos) == 0 {
			t.Errorf("event %d: id %q is not a JSON array of positions: %v", i, ev.ID, err)
		}
		var rc struct {
			Wiki string `json:"wiki"`
			Type string `json:"type"`
		}
		if err := json.Unmarshal([]byte(ev.Data), &rc); err != nil || rc.Wiki == "" || rc.Type == "" {
			t.Errorf("event %d: data is not a recentchange: %v", i, err)
		}
	}
}

func TestSSEReader(t *testing.T) {
	tests := []struct {
		name   string
		stream string
		want   []sseEvent
	}{
		{"one event", "id: 1\ndata: a\n\n", []sseEvent{{"1", "a"}}},
		{"crlf", "id: 1\r\ndata: a\r\n\r\n", []sseEvent{{"1", "a"}}},
		{"no space after colon", "id:1\ndata:a\n\n", []sseEvent{{"1", "a"}}},
		{"only the first space is removed", "data:  a\n\n", []sseEvent{{"", " a"}}},
		{"multi-line data", "data: a\ndata: b\n\n", []sseEvent{{"", "a\nb"}}},
		{"comments and other fields ignored", ":ok\n\nevent: message\n: ping\nretry: 5\nid: 1\nx: y\ndata: a\n\n", []sseEvent{{"1", "a"}}},
		{"id carries over", "id: 1\ndata: a\n\ndata: b\n\n", []sseEvent{{"1", "a"}, {"1", "b"}}},
		{"event without data skipped", "id: 1\n\ndata: a\n\n", []sseEvent{{"1", "a"}}},
		{"extra blank lines", "\n\ndata: a\n\n\n\ndata: b\n\n", []sseEvent{{"", "a"}, {"", "b"}}},
		{"data with a colon", "data: {\"a\":1}\n\n", []sseEvent{{"", `{"a":1}`}}},
		{"cut off mid-event", "data: a\n\nid: 2\ndata: b\n", []sseEvent{{"", "a"}}},
		{"empty stream", "", nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := readAll(tt.stream)
			if !errors.Is(err, io.EOF) {
				t.Fatalf("err = %v, want io.EOF", err)
			}
			if len(got) != len(tt.want) {
				t.Fatalf("got %q, want %q", got, tt.want)
			}
			for i := range got {
				if got[i] != tt.want[i] {
					t.Errorf("event %d = %q, want %q", i, got[i], tt.want[i])
				}
			}
		})
	}
}

func TestSSEReaderLineTooLong(t *testing.T) {
	_, err := readAll("data: " + strings.Repeat("x", maxSSELine) + "\n\n")
	if err == nil || errors.Is(err, io.EOF) {
		t.Fatalf("err = %v, want a too-long error", err)
	}
}

func decodeChange(t *testing.T, data string) recentChange {
	t.Helper()
	var rc recentChange
	if err := json.Unmarshal([]byte(data), &rc); err != nil {
		t.Fatal(err)
	}
	return rc
}

// Recent changes are hand-written in the shape captured from the live
// stream on 2026-11-11, with made-up titles and users.
func TestToEdit(t *testing.T) {
	const edit = `{"id":42,"type":"edit","wiki":"enwiki","namespace":0,"title":"Bridge collapse",
		"user":"Someone","bot":false,"comment":"update death toll","timestamp":1794458138,
		"length":{"old":5921,"new":6010},"revision":{"old":100,"new":101}}`
	got, drop := toEdit(decodeChange(t, edit), DefaultWiki)
	if drop != "" {
		t.Fatalf("dropped: %s", drop)
	}
	want := bus.Edit{
		V: bus.EditV, At: time.Date(2026, 11, 12, 4, 35, 38, 0, time.UTC),
		ID: 42, Wiki: "enwiki", Title: "Bridge collapse", Namespace: 0, New: false,
		User: "Someone", Bot: false, Comment: "update death toll",
		SizeOld: 5921, SizeNew: 6010, RevOld: 100, RevNew: 101,
	}
	if got != want {
		t.Errorf("got  %+v\nwant %+v", got, want)
	}
}

func TestToEditNewPage(t *testing.T) {
	const created = `{"id":43,"type":"new","wiki":"enwiki","namespace":0,"title":"2026 bridge collapse",
		"user":"Someone","bot":false,"timestamp":1794458138,"length":{"new":812},"revision":{"new":102}}`
	got, drop := toEdit(decodeChange(t, created), DefaultWiki)
	if drop != "" {
		t.Fatalf("dropped: %s", drop)
	}
	if !got.New || got.SizeOld != 0 || got.SizeNew != 812 || got.RevOld != 0 || got.RevNew != 102 {
		t.Errorf("got %+v, want New with old size and revision 0", got)
	}
	if got.Bytes() != 812 {
		t.Errorf("Bytes = %d, want 812", got.Bytes())
	}
}

func TestToEditDrops(t *testing.T) {
	tests := []struct {
		name, data, want string
	}{
		{"other wiki", `{"type":"edit","wiki":"commonswiki"}`, dropOtherWiki},
		{"categorize", `{"type":"categorize","wiki":"enwiki","namespace":14}`, dropNotEdit},
		{"log", `{"type":"log","wiki":"enwiki","namespace":2}`, dropNotEdit},
		{"other wiki wins over type", `{"type":"log","wiki":"dewiki"}`, dropOtherWiki},
		// Bots and non-articles pass: that filter is wikiwatch's.
		{"bot kept", `{"type":"edit","wiki":"enwiki","bot":true}`, ""},
		{"template kept", `{"type":"edit","wiki":"enwiki","namespace":10}`, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, drop := toEdit(decodeChange(t, tt.data), DefaultWiki); drop != tt.want {
				t.Errorf("drop = %q, want %q", drop, tt.want)
			}
		})
	}
}

// The capture holds 40 events from many projects: 7 are English
// Wikipedia's, 6 edits and one categorize. The first edit is a bot fixing an
// infobox.
func TestToEditCapture(t *testing.T) {
	data, err := os.ReadFile("testdata/recentchange.sse")
	if err != nil {
		t.Fatal(err)
	}
	evs, _ := readAll(string(data))
	var kept []bus.Edit
	drops := map[string]int{}
	for _, ev := range evs {
		e, drop := toEdit(decodeChange(t, ev.Data), DefaultWiki)
		if drop != "" {
			drops[drop]++
			continue
		}
		kept = append(kept, e)
	}
	if len(kept) != 6 || drops[dropOtherWiki] != 33 || drops[dropNotEdit] != 1 {
		t.Fatalf("kept %d, dropped %v; want 6 kept, 33 other wiki, 1 not an edit", len(kept), drops)
	}
	first := kept[0]
	if first.Title != "Harmanpreet Kaur" || first.ID != 2089272945 || !first.Bot || first.Namespace != 0 ||
		first.SizeOld != 70580 || first.SizeNew != 70643 || first.RevNew != 1385157776 ||
		!first.At.Equal(time.Unix(1794458138, 0)) {
		t.Errorf("first edit = %+v", first)
	}
}

// sseChange is one SSE event carrying a recent change, as the live stream
// sends it: an event: line, the id, the JSON on one data: line.
func sseChange(id, wiki, title string) string {
	data, _ := json.Marshal(map[string]any{
		"id": 1, "type": "edit", "wiki": wiki, "namespace": 0, "title": title,
		"user": "Someone", "timestamp": time.Now().Unix(),
		"meta": map[string]any{"dt": time.Now().UTC().Format(time.RFC3339Nano)},
	})
	return "event: message\nid: " + id + "\ndata: " + string(data) + "\n\n"
}

// wikiStream is a fake EventStreams server. Each connection gets the next
// handler; the last one is reused. It records the Last-Event-ID and
// User-Agent of every connection.
type wikiStream struct {
	mu       sync.Mutex
	handlers []func(w http.ResponseWriter, r *http.Request)
	lastIDs  []string
	agents   []string
}

func (s *wikiStream) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	n := len(s.lastIDs)
	s.lastIDs = append(s.lastIDs, r.Header.Get("Last-Event-ID"))
	s.agents = append(s.agents, r.Header.Get("User-Agent"))
	h := s.handlers[min(n, len(s.handlers)-1)]
	s.mu.Unlock()
	h(w, r)
}

// send writes the stream's headers and events, then returns, which closes
// the connection.
func send(events ...string) func(w http.ResponseWriter, r *http.Request) {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, ":ok\n\n")
		for _, ev := range events {
			io.WriteString(w, ev)
		}
		w.(http.Flusher).Flush()
	}
}

// sendAndHold is send, then keeps the connection open until the client goes.
func sendAndHold(events ...string) func(w http.ResponseWriter, r *http.Request) {
	return func(w http.ResponseWriter, r *http.Request) {
		send(events...)(w, r)
		<-r.Context().Done()
	}
}

func testWiki(url string) *Wiki {
	return &Wiki{URL: url, FirstRetry: time.Millisecond, MaxRetry: time.Millisecond}
}

// runWiki runs w from lastID until emit has received n edits, and returns
// their titles and ids.
func runWiki(t *testing.T, w *Wiki, lastID string, n int) (titles, ids []string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := w.Run(ctx, lastID, time.Time{}, func(e bus.Edit, id string, _ time.Time) error {
		titles = append(titles, e.Title)
		ids = append(ids, id)
		if len(titles) == n {
			cancel()
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(titles) != n {
		t.Fatalf("got %d edits before the deadline, want %d", len(titles), n)
	}
	return titles, ids
}

// A reconnect resumes from the last event read, even one the filter dropped,
// so dropped events are not read twice.
func TestWikiRunResumes(t *testing.T) {
	s := &wikiStream{handlers: []func(http.ResponseWriter, *http.Request){
		send(sseChange("a", "enwiki", "A"), sseChange("b", "commonswiki", "B")),
		sendAndHold(sseChange("c", "enwiki", "C")),
	}}
	srv := httptest.NewServer(s)
	defer srv.Close()

	titles, ids := runWiki(t, testWiki(srv.URL), "", 2)
	if !slices.Equal(titles, []string{"A", "C"}) || !slices.Equal(ids, []string{"a", "c"}) {
		t.Errorf("got titles %v ids %v, want [A C] [a c]", titles, ids)
	}
	if !slices.Equal(s.lastIDs, []string{"", "b"}) {
		t.Errorf("Last-Event-ID per connection = %q, want none, then b", s.lastIDs)
	}
	if s.agents[0] != DefaultUserAgent {
		t.Errorf("User-Agent = %q, want %q", s.agents[0], DefaultUserAgent)
	}
}

// A saved position is sent on the very first connection.
func TestWikiRunStartsFromLastID(t *testing.T) {
	s := &wikiStream{handlers: []func(http.ResponseWriter, *http.Request){
		sendAndHold(sseChange("b", "enwiki", "B")),
	}}
	srv := httptest.NewServer(s)
	defer srv.Close()

	runWiki(t, testWiki(srv.URL), "a", 1)
	if s.lastIDs[0] != "a" {
		t.Errorf("Last-Event-ID = %q, want a", s.lastIDs[0])
	}
}

// A connection that goes silent is dropped after ReadTimeout and reopened.
func TestWikiRunReadTimeout(t *testing.T) {
	s := &wikiStream{handlers: []func(http.ResponseWriter, *http.Request){
		sendAndHold(),
		sendAndHold(sseChange("a", "enwiki", "A")),
	}}
	srv := httptest.NewServer(s)
	defer srv.Close()

	w := testWiki(srv.URL)
	w.ReadTimeout = 50 * time.Millisecond
	runWiki(t, w, "", 1)
	if len(s.lastIDs) != 2 {
		t.Errorf("%d connections, want 2", len(s.lastIDs))
	}
}

// An error status, such as the 403 for a missing User-Agent, is retried.
func TestWikiRunRetriesBadStatus(t *testing.T) {
	s := &wikiStream{handlers: []func(http.ResponseWriter, *http.Request){
		func(w http.ResponseWriter, r *http.Request) { http.Error(w, "busy", http.StatusServiceUnavailable) },
		sendAndHold(sseChange("a", "enwiki", "A")),
	}}
	srv := httptest.NewServer(s)
	defer srv.Close()

	runWiki(t, testWiki(srv.URL), "", 1)
}

func TestWikiRunStopsWhenEmitFails(t *testing.T) {
	s := &wikiStream{handlers: []func(http.ResponseWriter, *http.Request){
		sendAndHold(sseChange("a", "enwiki", "A")),
	}}
	srv := httptest.NewServer(s)
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	full := errors.New("disk full")
	err := testWiki(srv.URL).Run(ctx, "", time.Time{}, func(bus.Edit, string, time.Time) error { return full })
	if !errors.Is(err, full) {
		t.Errorf("Run = %v, want %v", err, full)
	}
}

// With no lastID, a start time asks for a replay with ?since=, and once an
// event has been read, reconnects resume by its id instead.
func TestWikiRunSince(t *testing.T) {
	var mu sync.Mutex
	var queries []string
	s := &wikiStream{handlers: []func(http.ResponseWriter, *http.Request){
		send(sseChange("a", "enwiki", "A")),
		sendAndHold(sseChange("b", "enwiki", "B")),
	}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		queries = append(queries, r.URL.Query().Get("since"))
		mu.Unlock()
		s.ServeHTTP(w, r)
	}))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	since := time.Date(2026, 11, 10, 22, 0, 0, 0, time.UTC)
	n := 0
	err := testWiki(srv.URL).Run(ctx, "", since, func(bus.Edit, string, time.Time) error {
		if n++; n == 2 {
			cancel()
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(queries, []string{"2026-11-10T22:00:00.000Z", ""}) {
		t.Errorf("since per connection = %q, want the start time, then none", queries)
	}
	if !slices.Equal(s.lastIDs, []string{"", "a"}) {
		t.Errorf("Last-Event-ID per connection = %q, want none, then a", s.lastIDs)
	}
}
