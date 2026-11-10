package source

import (
	"os"
	"path/filepath"
	"testing"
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
