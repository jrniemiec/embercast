package event

import (
	"testing"
	"time"
)

// A Bluesky event and a Wikipedia event about the Bond casting, opened 4 h
// apart, merge into the older one, which is confirmed and lives 12 h from
// the younger one's start.
func TestMergeConfirmsAndRestartsWindow(t *testing.T) {
	old := Open(cluster("cc2b5", "news", "Robert Pattinson Cast as Next James Bond", 104, t0, false), t0)
	later := t0.Add(4 * time.Hour)
	young := Open(wikiSpike(later, true), later)

	ch := old.Merge(young, later)
	if ch != ChangeConfirmed || old.State != Confirmed || len(old.Sightings) != 2 || !old.ConfirmedAt.Equal(later) {
		t.Fatalf("merged: %v %+v", ch, old)
	}
	if young.State != Closed || young.MergedInto != old.ID || young.Expired {
		t.Errorf("absorbed: state %s into %q expired %v", young.State, young.MergedInto, young.Expired)
	}
	if !old.FirstSeen.Equal(t0) || !old.WindowFrom.Equal(later) {
		t.Errorf("first seen %v, window from %v", old.FirstSeen, old.WindowFrom)
	}
}

// Two unconfirmed events of one family stay unconfirmed, and the merged one
// expires OpenWindow after the younger start, not the older.
func TestMergeUnconfirmedExpiresFromYounger(t *testing.T) {
	cfg := DefaultConfig()
	old := Open(cluster("a", "news", "A", 50, t0, false), t0)
	later := t0.Add(6 * time.Hour)
	young := Open(cluster("b", "news", "B", 60, later, false), later)
	if ch := old.Merge(young, later); ch != ChangeUpdated || old.State != Unconfirmed {
		t.Fatalf("merged: %v %s", ch, old.State)
	}
	if ch := old.Advance(t0.Add(cfg.OpenWindow), cfg); ch != ChangeNone {
		t.Errorf("expired at the older start's window: %v", ch)
	}
	if ch := old.Advance(later.Add(cfg.OpenWindow), cfg); ch != ChangeExpired {
		t.Errorf("not expired at the younger start's window: %v", ch)
	}
}

// A fading event merged with an active one is confirmed again.
func TestMergeRefreshesFading(t *testing.T) {
	old := Open(wikiSpike(t0, false), t0)
	old.Add(cluster("a", "news", "A", 50, t0, false), t0)
	old.State = Fading
	young := Open(cluster("b", "news", "B", 60, t0.Add(time.Hour), true), t0.Add(time.Hour))
	if ch := old.Merge(young, t0.Add(time.Hour)); ch != ChangeRefreshed || old.State != Confirmed {
		t.Errorf("merged: %v %s", ch, old.State)
	}
}
