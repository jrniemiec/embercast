package wikiwatch

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jrniemiec/embercast/burst"
	"github.com/jrniemiec/embercast/bus"
)

var t0 = time.Date(2026, 11, 16, 14, 0, 0, 0, time.UTC)

func edit(title, user string, at time.Time) bus.Edit {
	return bus.Edit{Title: title, User: user, At: at, Namespace: 0, RevNew: at.Unix(), SizeOld: 100, SizeNew: 120}
}

func TestKeep(t *testing.T) {
	tests := []struct {
		e    bus.Edit
		ok   bool
		drop string
	}{
		{bus.Edit{Namespace: 0}, true, ""},
		{bus.Edit{Namespace: 0, Bot: true}, false, DropBot},
		{bus.Edit{Namespace: 1}, false, DropNamespace},   // talk
		{bus.Edit{Namespace: 100}, false, DropNamespace}, // Portal:
	}
	for _, tt := range tests {
		if ok, drop := Keep(tt.e); ok != tt.ok || drop != tt.drop {
			t.Errorf("Keep(ns %d, bot %v) = %v, %q; want %v, %q", tt.e.Namespace, tt.e.Bot, ok, drop, tt.ok, tt.drop)
		}
	}
}

// quiet feeds one edit an hour to title for a day, to give it a baseline.
func quiet(tr *Tracker, title string, from time.Time) time.Time {
	at := from
	for i := 0; i < 24; i++ {
		tr.Add(edit(title, "regular", at), at)
		at = at.Add(time.Hour)
		tr.Tick(at)
	}
	return at
}

func TestSpikeNeedsEditors(t *testing.T) {
	for _, tt := range []struct {
		name    string
		editors int
		want    bool
	}{
		{"one editor saving often", 1, false},
		{"four editors", 4, false},
		{"six editors", 6, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tr := NewTracker(DefaultConfig(), DefaultBurst())
			at := quiet(tr, "James Blunt", t0)
			// 18 edits in 15 minutes from tt.editors people.
			for i := 0; i < 18; i++ {
				e := at.Add(time.Duration(i) * 50 * time.Second)
				tr.Add(edit("James Blunt", fmt.Sprintf("u%d", i%tt.editors), e), e)
			}
			var started bool
			for i := 1; i <= 4; i++ {
				ups, _ := tr.Tick(at.Add(time.Duration(i) * DefaultBucket))
				for _, u := range ups {
					if u.Change == burst.Start {
						started = true
					}
				}
			}
			if started != tt.want {
				t.Errorf("spike started = %v, want %v (editors %d)", started, tt.want, tr.Get("James Blunt").Editors())
			}
		})
	}
}

func TestSpikeEndsAndIdlePagesGo(t *testing.T) {
	tr := NewTracker(DefaultConfig(), DefaultBurst())
	at := quiet(tr, "Grass", t0)
	for i := 0; i < 12; i++ {
		e := at.Add(time.Duration(i) * time.Minute)
		tr.Add(edit("Grass", fmt.Sprintf("u%d", i%6), e), e)
	}
	tr.Add(bus.Edit{Title: "Other", User: "x", At: at, New: true}, at)
	var changes []burst.Change
	for i := 1; i <= 20; i++ {
		ups, _ := tr.Tick(at.Add(time.Duration(i) * DefaultBucket))
		for _, u := range ups {
			changes = append(changes, u.Change)
		}
	}
	if len(changes) < 2 || changes[0] != burst.Start || changes[len(changes)-1] != burst.End {
		t.Fatalf("changes = %v, want Start ... End", changes)
	}
	p := tr.Get("Grass")
	m := Snapshot(Update{Page: p})
	if m.Spiking || m.Title != "Grass" || len(m.Samples) != DefaultSamples || m.Samples[4].Bytes != 20 {
		t.Errorf("snapshot after end = %+v", m)
	}
	if o := tr.Get("Other"); o == nil || o.Created.IsZero() {
		t.Error("new page lost its creation time")
	}
	_, evicted := tr.Tick(at.Add(DefaultIdleTTL + time.Hour))
	if len(evicted) != 2 || tr.Len() != 0 {
		t.Errorf("evicted %d, %d left; want 2, 0", len(evicted), tr.Len())
	}
}

// When one Tick closes several buckets, each update carries the state after
// its own bucket, not the page's final state.
func TestUpdatesCarryTheirOwnState(t *testing.T) {
	tr := NewTracker(DefaultConfig(), DefaultBurst())
	at := quiet(tr, "SAFF Championship", t0)
	for i := 0; i < 15; i++ {
		e := at.Add(time.Duration(i) * 40 * time.Second)
		tr.Add(edit("SAFF Championship", fmt.Sprintf("u%d", i%6), e), e)
	}
	ups, _ := tr.Tick(at.Add(12 * DefaultBucket))
	var got []string
	for _, u := range ups {
		got = append(got, fmt.Sprintf("%v:%v", u.Change, u.Spiking))
	}
	if len(ups) < 3 || !ups[0].Spiking || ups[len(ups)-1].Spiking || ups[0].Change != burst.Start ||
		ups[len(ups)-1].Change != burst.End {
		t.Errorf("updates = %v, want start:true ... end:false", got)
	}
	if m := Snapshot(ups[0]); !m.Spiking {
		t.Error("snapshot of the start update says not spiking")
	}
}

func TestSummary(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("User-Agent") != "embercast-test" {
			http.Error(w, "no UA", http.StatusForbidden)
			return
		}
		if r.URL.EscapedPath() != "/James_Blunt%3F" && r.URL.Path != "/James_Blunt?" {
			http.NotFound(w, r)
			return
		}
		fmt.Fprint(w, `{"description": "English singer", "extract": "James Blunt is\n an English singer."}`)
	}))
	defer srv.Close()
	f := &Fetcher{URL: srv.URL + "/", UserAgent: "embercast-test", Timeout: time.Second}
	got, err := f.Summary(context.Background(), "James Blunt?")
	if err != nil || got != "English singer. James Blunt is an English singer." {
		t.Errorf("Summary = %q, %v", got, err)
	}
	if _, err := f.Summary(context.Background(), "Missing"); err == nil || !strings.Contains(err.Error(), "404") {
		t.Errorf("missing page: err = %v", err)
	}
}
