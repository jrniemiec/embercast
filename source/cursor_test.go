package source

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestBskyCursorRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "run", "bsky.cursor")
	want := BskyCursor{Cursor: 27035969791, TimeUS: 1794333502662637}
	if err := want.Save(path); err != nil {
		t.Fatal(err)
	}
	// A second save replaces the first.
	want.Cursor++
	if err := want.Save(path); err != nil {
		t.Fatal(err)
	}
	got, err := LoadBskyCursor(path)
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Errorf("loaded %+v, want %+v", got, want)
	}
	if _, err := os.Stat(path + ".tmp"); !os.IsNotExist(err) {
		t.Errorf("temp file left behind: %v", err)
	}
}

func TestLoadBskyCursorMissingIsLiveEdge(t *testing.T) {
	got, err := LoadBskyCursor(filepath.Join(t.TempDir(), "bsky.cursor"))
	if err != nil {
		t.Fatal(err)
	}
	if got != (BskyCursor{}) {
		t.Errorf("loaded %+v, want the zero cursor", got)
	}
}

func TestLoadBskyCursorDamagedIsError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bsky.cursor")
	if err := os.WriteFile(path, []byte(`{"cursor":270`), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadBskyCursor(path); err == nil {
		t.Error("a damaged cursor file loaded without an error")
	}
}

func TestWikiCursorRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "run", "wiki.cursor")
	want := WikiCursor{
		LastEventID: `[{"topic":"eqiad.mediawiki.recentchange","partition":0,"offset":-1},{"topic":"codfw.mediawiki.recentchange","partition":0,"timestamp":1794506350757}]`,
		At:          time.Date(2026, 11, 12, 17, 59, 10, 744_000_000, time.UTC),
	}
	if err := want.Save(path); err != nil {
		t.Fatal(err)
	}
	got, err := LoadWikiCursor(path)
	if err != nil {
		t.Fatal(err)
	}
	if got.LastEventID != want.LastEventID || !got.At.Equal(want.At) {
		t.Errorf("loaded %+v, want %+v", got, want)
	}
}

func TestLoadWikiCursorMissingIsLiveEdge(t *testing.T) {
	got, err := LoadWikiCursor(filepath.Join(t.TempDir(), "wiki.cursor"))
	if err != nil {
		t.Fatal(err)
	}
	if got.LastEventID != "" || !got.At.IsZero() {
		t.Errorf("loaded %+v, want the zero cursor", got)
	}
}
