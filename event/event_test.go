package event

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

var t0 = time.Date(2026, 11, 16, 15, 15, 0, 0, time.UTC) // 07:15 PST

func wikiSpike(at time.Time, active bool) Sighting {
	return Sighting{Source: SourceWiki, Ref: "Robert Pattinson", Title: "Robert Pattinson", FirstSeen: at,
		LastSeen: at.Add(15 * time.Minute), Size: 17, Voices: 6, Burst: 30, Active: active}
}

func cluster(ref, kind, title string, voices int, at time.Time, active bool) Sighting {
	return Sighting{Source: SourceBsky, Ref: ref, Kind: kind, Title: title, Category: "entertainment",
		Entities: []string{"Robert Pattinson", "James Bond"}, FirstSeen: at, LastSeen: at.Add(10 * time.Minute),
		Voices: voices, Size: voices, Active: active}
}

// The Bond casting: Wikipedia first, Bluesky ~4 h later confirms it.
func TestBondConfirms(t *testing.T) {
	e := Open(wikiSpike(t0, true), t0)
	if e.State != Unconfirmed || e.Title != "Robert Pattinson" || e.FirstSource != SourceWiki {
		t.Fatalf("opened: %+v", e)
	}
	bsky := t0.Add(4 * time.Hour)
	ch, err := e.Add(cluster("cc2b5", "news", "Robert Pattinson Cast as Next James Bond", 104, bsky, true), bsky)
	if err != nil || ch != ChangeConfirmed || e.State != Confirmed || !e.ConfirmedAt.Equal(bsky) {
		t.Fatalf("after bsky: %v %v %+v", ch, err, e)
	}
	if e.Title != "Robert Pattinson Cast as Next James Bond" || e.Kind != "news" || !e.FirstSeen.Equal(t0) ||
		len(e.Entities) != 2 {
		t.Errorf("derived: title %q kind %q first %v entities %v", e.Title, e.Kind, e.FirstSeen, e.Entities)
	}
	// A bigger meme cluster does not take the title from the news one.
	e.Add(cluster("c3e7c", "meme", "Choose Your Next James Bond From Your Phone Photos", 151, bsky, true), bsky)
	if e.Title != "Robert Pattinson Cast as Next James Bond" || len(e.Sightings) != 3 {
		t.Errorf("after meme: title %q, %d sightings", e.Title, len(e.Sightings))
	}
}

func TestSameFamilyDoesNotConfirm(t *testing.T) {
	e := Open(cluster("a", "news", "United outage", 200, t0, true), t0)
	ch, _ := e.Add(cluster("b", "news", "United IT outage", 50, t0, true), t0)
	if ch != ChangeUpdated || e.State != Unconfirmed {
		t.Errorf("two social sightings: %v, state %s", ch, e.State)
	}
}

func TestSameSightingUpdatesInPlace(t *testing.T) {
	e := Open(cluster("a", "", "", 10, t0, true), t0)
	later := cluster("a", "news", "Titled now", 40, t0.Add(5*time.Minute), true)
	e.Add(later, t0.Add(5*time.Minute))
	if len(e.Sightings) != 1 || e.Sightings[0].Voices != 40 || !e.Sightings[0].FirstSeen.Equal(t0) || e.Title != "Titled now" {
		t.Errorf("sightings %+v, title %q", e.Sightings, e.Title)
	}
}

func TestExpiresUnconfirmed(t *testing.T) {
	cfg := DefaultConfig()
	e := Open(cluster("a", "news", "United outage", 200, t0, false), t0)
	if ch := e.Advance(t0.Add(11*time.Hour), cfg); ch != ChangeNone {
		t.Fatalf("at 11 h: %v", ch)
	}
	if ch := e.Advance(t0.Add(12*time.Hour), cfg); ch != ChangeExpired || e.State != Closed || !e.Expired {
		t.Fatalf("at 12 h: %v, %+v", ch, e)
	}
	if _, err := e.Add(wikiSpike(t0.Add(13*time.Hour), true), t0.Add(13*time.Hour)); !errors.Is(err, ErrClosed) {
		t.Errorf("Add to a closed event: %v, want ErrClosed", err)
	}
}

func TestFadesRefreshesCloses(t *testing.T) {
	cfg := DefaultConfig()
	e := Open(wikiSpike(t0, false), t0)
	e.Add(cluster("a", "news", "t", 50, t0, false), t0)
	end := e.LastSeen()
	if ch := e.Advance(end.Add(29*time.Minute), cfg); ch != ChangeNone {
		t.Fatalf("before fade_after: %v", ch)
	}
	if ch := e.Advance(end.Add(30*time.Minute), cfg); ch != ChangeFaded || e.State != Fading {
		t.Fatalf("fade: %v %s", ch, e.State)
	}
	back := end.Add(time.Hour)
	if ch, _ := e.Add(cluster("b", "news", "t2", 20, back, true), back); ch != ChangeRefreshed || e.State != Confirmed {
		t.Fatalf("refresh: %v %s", ch, e.State)
	}
	e.Add(cluster("b", "news", "t2", 20, back, false), back)
	e.Advance(back.Add(time.Hour), cfg)
	if ch := e.Advance(back.Add(7*time.Hour), cfg); ch != ChangeClosed || e.State != Closed || e.Expired {
		t.Errorf("close: %v %s expired %v", ch, e.State, e.Expired)
	}
}

// A sighting whose end message never came stops being active after
// FadeAfter, alone or with its event's fade.
func TestStaleSightingInactive(t *testing.T) {
	cfg := DefaultConfig()
	late := t0.Add(20 * time.Minute)
	e := Open(cluster("a", "news", "t", 50, t0, true), t0)
	e.Add(wikiSpike(late, true), late)
	if ch := e.Advance(e.Sightings[0].LastSeen.Add(29*time.Minute), cfg); ch != ChangeNone || !e.Sightings[0].Active {
		t.Fatalf("before fade_after: %v, active %v", ch, e.Sightings[0].Active)
	}
	if ch := e.Advance(e.Sightings[0].LastSeen.Add(30*time.Minute), cfg); ch != ChangeUpdated || e.Sightings[0].Active || !e.Sightings[1].Active || e.State != Confirmed {
		t.Fatalf("first stale: %v, sightings %v %v, %s", ch, e.Sightings[0].Active, e.Sightings[1].Active, e.State)
	}
	if ch := e.Advance(e.Sightings[0].LastSeen.Add(31*time.Minute), cfg); ch != ChangeNone {
		t.Fatalf("reported again: %v", ch)
	}
	if ch := e.Advance(e.LastSeen().Add(30*time.Minute), cfg); ch != ChangeFaded || e.Active() || e.State != Fading {
		t.Fatalf("both stale: %v, active %v, %s", ch, e.Active(), e.State)
	}
	back := late.Add(time.Hour)
	if ch, _ := e.Add(cluster("a", "news", "t", 50, back, true), back); ch != ChangeRefreshed || !e.Active() {
		t.Errorf("seen again: %v, active %v", ch, e.Active())
	}
}

func TestRankOrder(t *testing.T) {
	now := t0.Add(time.Hour)
	confirmed := Open(wikiSpike(t0, true), t0)
	confirmed.Add(cluster("a", "news", "t", 50, t0, true), t0)
	big := Open(cluster("b", "news", "big but alone", 500, t0, true), t0)
	old := Open(cluster("c", "news", "quiet for a day", 500, t0.Add(-24*time.Hour), false), t0)
	for _, e := range []*Event{confirmed, big, old} {
		e.SetRank(now)
	}
	if !(confirmed.Rank > big.Rank && big.Rank > old.Rank) {
		t.Errorf("ranks: confirmed %.2f, unconfirmed %.2f, old %.2f", confirmed.Rank, big.Rank, old.Rank)
	}
}

func TestIDStable(t *testing.T) {
	a, b := NewID(wikiSpike(t0, true)), NewID(wikiSpike(t0, false))
	c := NewID(wikiSpike(t0.Add(48*time.Hour), true))
	if a != b || a == c || len(a) != 13 {
		t.Errorf("ids %s %s %s", a, b, c)
	}
}

// SetSummary records the model; the field survives a JSON round trip, as the
// compacted events topic needs.
func TestSetSummaryModel(t *testing.T) {
	var e Event
	e.SetSummary("Headline", "What happened.", "ollama:qwen3:8b", true, t0)
	if e.SummaryModel != "ollama:qwen3:8b" || !e.SummarizedAt.Equal(t0) || !e.Mixed {
		t.Fatalf("event %+v", e)
	}
	b, err := json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	var back Event
	if err := json.Unmarshal(b, &back); err != nil || back.SummaryModel != e.SummaryModel {
		t.Fatalf("round trip: %q, %v", back.SummaryModel, err)
	}
}

// An event takes the focus of its earliest sighting that has one, so a
// story the tech cluster also found shows under the tech filter.
func TestFocusFromSightings(t *testing.T) {
	e := Open(cluster("c1", "news", "General", 10, t0, true), t0)
	if e.Focus != "" {
		t.Fatalf("general only: focus %q", e.Focus)
	}
	tech := cluster("tech-c2", "news", "Tech", 4, t0.Add(10*time.Minute), true)
	tech.Focus = "tech"
	e.Add(tech, t0.Add(10*time.Minute))
	if e.Focus != "tech" {
		t.Fatalf("with a tech sighting: focus %q", e.Focus)
	}
	b, _ := json.Marshal(Open(cluster("c3", "news", "x", 5, t0, true), t0))
	if strings.Contains(string(b), `"focus"`) {
		t.Fatalf("empty focus is published: %s", b)
	}
}

// Adult follows the best social sighting, as Kind: an adult cluster alone
// makes the event adult, one merged into a bigger story does not.
func TestAdultFromBestSocial(t *testing.T) {
	ad := cluster("ad", "meme", "NSFW content", 30, t0, true)
	ad.Adult = true
	e := Open(ad, t0)
	if !e.Adult {
		t.Error("an adult cluster's event is not adult")
	}
	if _, err := e.Add(cluster("news", "news", "Pattinson cast as Bond", 20, t0, true), t0); err != nil {
		t.Fatal(err)
	}
	if e.Adult || e.Kind != "news" {
		t.Errorf("with a news cluster: adult %v, kind %s; want false, news", e.Adult, e.Kind)
	}
}
