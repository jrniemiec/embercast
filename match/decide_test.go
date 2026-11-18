package match

import (
	"math"
	"testing"
	"time"

	"github.com/jrniemiec/embercast/event"
)

func TestDecide(t *testing.T) {
	w := NewWindow(DefaultConfig())
	at := t0.Add(time.Hour)
	outages := open(t, w, withVec(cluster("out", []string{"Microsoft", "FAA"}, t0, true), vec(0, 1)), t0)
	awards := open(t, w, withVec(cluster("ga", []string{"The Game Awards"}, t0, true), vec(2, 1)), t0)
	trump := open(t, w, withVec(cluster("tr", []string{"Donald Trump"}, t0, true), vec(4, 1)), t0)
	greet := withVec(cluster("gm", []string{"Bluesky"}, t0, true), vec(6, 1))
	greet.Kind = "meme"
	greetings := open(t, w, greet, t0)
	meme := withVec(cluster("gm2", nil, at, true), vec(6, 0.9))
	meme.Kind = "meme"

	for _, tc := range []struct {
		name   string
		s      event.Sighting
		join   *event.Event
		reason string
	}{
		{"cosine alone", withVec(page("November 2026 technology outages", at, true), vec(0, 0.68)), outages, ReasonCosine},
		{"cosine and a word", withVec(page("The Game Awards 2026", at, true), vec(2, 0.55)), awards, ReasonCosineWord},
		{"cosine too low without a word", withVec(page("Microsoft Outlook", at, true), vec(0, 0.45)), nil, ReasonTooWeak},
		{"a word, cosine too low", withVec(cluster("x", []string{"Donald Trump"}, at, true), vec(4, 0.3)), nil, ReasonTooWeak},
		{"a cluster: a word is not enough", withVec(cluster("x", []string{"Donald Trump"}, at, true), vec(4, 0.55)), nil, ReasonTooWeak},
		{"a cluster below join_cosine", withVec(cluster("x", nil, at, true), vec(4, 0.65)), nil, ReasonTooWeak},
		{"a cluster at join_cosine", withVec(cluster("x", nil, at, true), vec(4, 0.75)), trump, ReasonCosine},
		{"a meme cluster never joins", meme, nil, ReasonKind},
		{"a news cluster never joins a meme event", withVec(cluster("x", nil, at, true), vec(6, 0.9)), nil, ReasonTooWeak},
		{"a page joins a meme event", withVec(page("Good morning", at, true), vec(6, 0.7)), greetings, ReasonCosine},
		{"nothing near", withVec(page("Garbage", at, true), vec(0, 0)), nil, ReasonNoCand},
		{"held", withVec(cluster("tr", []string{"Donald Trump"}, at, false), vec(6, 1)), trump, ReasonHeld},
	} {
		d := w.Decide(tc.s)
		if d.Join != tc.join || d.Reason != tc.reason {
			t.Errorf("%s: join %v, reason %s; want %v, %s", tc.name, id(d.Join), d.Reason, id(tc.join), tc.reason)
		}
		if (d.Chosen != nil) != (tc.reason == ReasonCosine || tc.reason == ReasonCosineWord) {
			t.Errorf("%s: chosen %+v", tc.name, d.Chosen)
		}
	}
}

// A candidate further down the list can pass where the most similar fails:
// a page sharing a word with the second.
func TestDecideSkipsToPassingCandidate(t *testing.T) {
	w := NewWindow(DefaultConfig())
	open(t, w, withVec(cluster("a", []string{"Kemerovo"}, t0, true), vec(0, 1)), t0)
	bridge := open(t, w, withVec(cluster("b", []string{"Kerch Bridge"}, t0, true), vec(2, 1)), t0)
	// Cosine 0.58 with a (no shared word), 0.55 with b (shares "kerch").
	v := make([]float32, 8)
	v[0], v[2], v[6] = 0.58, 0.55, float32(math.Sqrt(1-0.58*0.58-0.55*0.55))
	s := withVec(page("Kerch Strait", t0, true), v)
	d := w.Decide(s)
	if d.Join != bridge || d.Reason != ReasonCosineWord || len(d.Candidates) != 2 {
		t.Errorf("join %v, reason %s, %d candidates", id(d.Join), d.Reason, len(d.Candidates))
	}
}

func TestPlace(t *testing.T) {
	w := NewWindow(DefaultConfig())
	first := withVec(page("Robert Pattinson", t0, true), vec(0, 1))
	e, ch, d, err := w.Place(first, t0)
	if err != nil || ch != event.ChangeOpened || d.Reason != ReasonNoCand {
		t.Fatalf("first: %v %v %v", ch, d.Reason, err)
	}
	bond := withVec(cluster("cc2b5", []string{"Robert Pattinson", "James Bond"}, t0.Add(4*time.Hour), true), vec(0, 0.75))
	e2, ch, d, err := w.Place(bond, t0.Add(4*time.Hour))
	if err != nil || e2 != e || ch != event.ChangeConfirmed || d.Reason != ReasonCosine {
		t.Fatalf("bond: %v %v %v", ch, d.Reason, err)
	}
	if _, ch, d, _ := w.Place(bond, t0.Add(5*time.Hour)); ch != event.ChangeUpdated || d.Reason != ReasonHeld || w.Len() != 1 {
		t.Errorf("again: %v %v, %d events", ch, d.Reason, w.Len())
	}
}

func id(e *event.Event) string {
	if e == nil {
		return "<new>"
	}
	return e.ID
}
