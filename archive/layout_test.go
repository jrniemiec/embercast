package archive

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func TestPath(t *testing.T) {
	// 23:30 in Los Angeles is the next day in UTC: the day is always UTC.
	la, _ := time.LoadLocation("America/Los_Angeles")
	day := time.Date(2026, 11, 11, 23, 30, 0, 0, la)
	got := Path("local/data", TablePosts, day, 3, 184522)
	want := filepath.Join("local/data", "bsky_posts", "dt=2026-11-12", "p3-o000000184522.parquet")
	if got != want {
		t.Errorf("Path = %s, want %s", got, want)
	}
	if tmp := TempPath(got); tmp != filepath.Join(filepath.Dir(want), ".p3-o000000184522.parquet.tmp") {
		t.Errorf("TempPath = %s", tmp)
	}
}

// Names must sort in offset order within a partition, or listing a day
// would not show the stream in order.
func TestPathSortsByOffset(t *testing.T) {
	day := time.Date(2026, 11, 11, 0, 0, 0, 0, time.UTC)
	offsets := []int64{0, 9, 10, 15873, 100000, 999999999999}
	var names []string
	for _, o := range offsets {
		names = append(names, filepath.Base(Path("r", TablePosts, day, 0, o)))
	}
	if !slices.IsSorted(names) {
		t.Errorf("names do not sort by offset: %v", names)
	}
}

func TestRemoveTemp(t *testing.T) {
	root := t.TempDir()
	if n, err := RemoveTemp(root, TablePosts); n != 0 || err != nil {
		t.Fatalf("missing table: n=%d err=%v, want 0, nil", n, err)
	}

	day := time.Date(2026, 11, 11, 0, 0, 0, 0, time.UTC)
	done := Path(root, TablePosts, day, 0, 0)
	left := TempPath(Path(root, TablePosts, day, 0, 15873))
	older := TempPath(Path(root, TablePosts, day.AddDate(0, 0, -1), 5, 7))
	for _, p := range []string{done, left, older} {
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	n, err := RemoveTemp(root, TablePosts)
	if err != nil || n != 2 {
		t.Fatalf("RemoveTemp: n=%d err=%v, want 2, nil", n, err)
	}
	if _, err := os.Stat(done); err != nil {
		t.Errorf("finished file removed: %v", err)
	}
	for _, p := range []string{left, older} {
		if _, err := os.Stat(p); !os.IsNotExist(err) {
			t.Errorf("%s still there", p)
		}
	}
}
