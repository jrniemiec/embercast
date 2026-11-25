package match

import (
	"fmt"
	"testing"
	"time"

	"github.com/jrniemiec/embercast/event"
)

var t0 = time.Date(2026, 11, 16, 15, 15, 0, 0, time.UTC)

func page(title string, at time.Time, active bool) event.Sighting {
	return event.Sighting{Source: event.SourceWiki, Ref: title, Title: title, FirstSeen: at,
		LastSeen: at.Add(15 * time.Minute), Size: 17, Voices: 6, Active: active}
}

func cluster(ref string, entities []string, at time.Time, active bool) event.Sighting {
	return event.Sighting{Source: event.SourceBsky, Ref: ref, Kind: "news", Title: ref, Entities: entities,
		FirstSeen: at, LastSeen: at.Add(10 * time.Minute), Size: 50, Voices: 50, Active: active}
}

func open(t *testing.T, w *Window, s event.Sighting, now time.Time) *event.Event {
	t.Helper()
	e, _, err := w.Open(s, now)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func TestWindowIndexes(t *testing.T) {
	w := NewWindow(DefaultConfig())
	bond := open(t, w, page("Robert Pattinson", t0, true), t0)
	c := cluster("cc2b5", []string{"Robert Pattinson", "James Bond"}, t0.Add(time.Hour), true)
	if got := w.Sharing("pattinson"); len(got) != 1 || got[0] != bond {
		t.Fatalf("Sharing a page title word: %v", got)
	}
	if w.Holding(c) != nil {
		t.Fatal("Holding before Add")
	}
	if ch, err := w.Add(bond, c, t0.Add(time.Hour)); err != nil || ch != event.ChangeConfirmed {
		t.Fatalf("Add: %v %v", ch, err)
	}
	if w.Holding(c) != bond || w.Holding(page("Robert Pattinson", t0, true)) != bond {
		t.Error("Holding after Add")
	}
	if got := w.Sharing("bond"); len(got) != 1 || got[0] != bond {
		t.Errorf("Sharing a cluster entity word: %v", got)
	}
	// The same sighting replayed lands in the same event.
	if e, ch, _ := w.Open(page("Robert Pattinson", t0, false), t0.Add(2*time.Hour)); e != bond || ch != event.ChangeUpdated || w.Len() != 1 {
		t.Errorf("replayed Open: %v %v, len %d", e.ID, ch, w.Len())
	}
}

func TestWindowAdvanceDropsClosed(t *testing.T) {
	w := NewWindow(DefaultConfig())
	lone := open(t, w, cluster("a", []string{"United Airlines"}, t0, false), t0)
	later := open(t, w, cluster("b", []string{"United Airlines"}, t0.Add(2*time.Hour), false), t0.Add(2*time.Hour))
	if got := w.Sharing("airlines"); len(got) != 2 || got[0] != lone || got[1] != later {
		t.Fatalf("Sharing oldest first: %v", got)
	}
	if ups := w.Advance(t0.Add(11 * time.Hour)); len(ups) != 0 {
		t.Fatalf("at 11 h: %v", ups)
	}
	ups := w.Advance(t0.Add(12 * time.Hour))
	if len(ups) != 1 || ups[0].Event != lone || ups[0].Change != event.ChangeExpired {
		t.Fatalf("at 12 h: %+v", ups)
	}
	if w.Len() != 1 || w.Get(lone.ID) != nil || w.Holding(cluster("a", nil, t0, false)) != nil {
		t.Error("expired event still in the window")
	}
	if got := w.Sharing("united"); len(got) != 1 || got[0] != later {
		t.Errorf("Sharing after drop: %v", got)
	}
	// The same cluster seen again opens a new event.
	again := cluster("a", []string{"United Airlines"}, t0.Add(13*time.Hour), true)
	if e, ch, _ := w.Open(again, t0.Add(13*time.Hour)); e == lone || ch != event.ChangeOpened {
		t.Errorf("reopen: %v", ch)
	}
}

func TestWords(t *testing.T) {
	for _, tc := range []struct {
		s    event.Sighting
		want string
	}{
		{cluster("a", []string{"Senator Chris Van Hollen's", "The Game Awards"}, t0, true), "[senator chris van hollen game awards]"},
		{cluster("a", []string{"Nvidia Corporation", "U.S.", "GTA 6"}, t0, true), "[nvidia gta]"},
		{page("Mercury (planet)", t0, true), "[mercury]"},
		{page("Tony Hawk's Pro Skater", t0, true), "[tony hawk pro skater]"},
		{cluster("a", nil, t0, true), "[]"},
	} {
		if got := fmt.Sprint(Words(tc.s)); got != tc.want {
			t.Errorf("%v: %s, want %s", tc.s.Entities, got, tc.want)
		}
	}
}

func TestConfigValidate(t *testing.T) {
	if err := DefaultConfig().Validate(); err != nil {
		t.Error(err)
	}
	c := DefaultConfig()
	c.MinCosine = 0
	if c.Validate() == nil {
		t.Error("min_cosine 0 accepted")
	}
}
