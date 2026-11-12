package archive

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jrniemiec/embercast/bus"
	"github.com/parquet-go/parquet-go"
)

var t0 = time.Date(2026, 11, 11, 10, 0, 0, 0, time.UTC)

// rec makes the record at offset on partition, published at.
func rec(t *testing.T, partition int32, offset int64, at time.Time) bus.Record {
	t.Helper()
	v, err := json.Marshal(bus.Post{
		V: bus.PostV, At: at.Add(-time.Second), URI: "at://u/" + time.Duration(offset).String(),
		Author: "did:plc:a", Text: "text", Lang: []string{"en"},
	})
	if err != nil {
		t.Fatal(err)
	}
	return bus.Record{Partition: partition, Offset: offset, Time: at, Value: v}
}

// testWriter returns a writer under a temp root whose commits are recorded.
func testWriter(t *testing.T) (*Writer[Post], string, *[]bus.Record) {
	t.Helper()
	root := t.TempDir()
	var commits []bus.Record
	w, err := NewPostWriter(root, time.Hour, func(r bus.Record) error {
		commits = append(commits, r)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return w, root, &commits
}

func add(t *testing.T, w *Writer[Post], rs ...bus.Record) {
	t.Helper()
	for _, r := range rs {
		if err := w.Add(r); err != nil {
			t.Fatal(err)
		}
	}
}

func rows(t *testing.T, path string) []Post {
	t.Helper()
	got, err := parquet.ReadFile[Post](path)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// committed lists the committed offsets, in order.
func committed(cs []bus.Record) []int64 {
	var out []int64
	for _, c := range cs {
		out = append(out, c.Offset)
	}
	return out
}

func TestWriterFileAndCommit(t *testing.T) {
	w, root, commits := testWriter(t)
	add(t, w, rec(t, 0, 10, t0), rec(t, 0, 11, t0.Add(time.Minute)), rec(t, 0, 12, t0.Add(2*time.Minute)))
	if len(*commits) != 0 {
		t.Fatalf("committed before the file was finished: %v", committed(*commits))
	}
	path := Path(root, TablePosts, t0, 0, 10)
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("%s visible before it was finished", path)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	got := rows(t, path)
	if len(got) != 3 || !got[0].PublishedAt.Equal(t0) {
		t.Fatalf("file has %d rows, first published %v", len(got), got[0].PublishedAt)
	}
	if c := committed(*commits); len(c) != 1 || c[0] != 12 {
		t.Errorf("commits %v, want [12]: the file's last record", c)
	}
	if _, err := os.Stat(TempPath(path)); !os.IsNotExist(err) {
		t.Errorf("temp file left behind")
	}
}

// A file holds one roll interval of the stream, by publish time, so a
// catch-up through hours of backlog still writes hourly files.
func TestWriterRollsByStreamTime(t *testing.T) {
	w, root, commits := testWriter(t)
	add(t, w,
		rec(t, 2, 0, t0),
		rec(t, 2, 1, t0.Add(59*time.Minute)),
		rec(t, 2, 2, t0.Add(time.Hour)), // a full hour after the first: next file
		rec(t, 2, 3, t0.Add(90*time.Minute)),
	)
	if c := committed(*commits); len(c) != 1 || c[0] != 1 {
		t.Fatalf("commits %v, want [1] once the first file is full", c)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if n := len(rows(t, Path(root, TablePosts, t0, 2, 0))); n != 2 {
		t.Errorf("first file has %d rows, want 2", n)
	}
	if n := len(rows(t, Path(root, TablePosts, t0, 2, 2))); n != 2 {
		t.Errorf("second file has %d rows, want 2", n)
	}
	if c := committed(*commits); len(c) != 2 || c[1] != 3 {
		t.Errorf("commits %v, want [1 3]", c)
	}
}

func TestWriterRollsAtMidnight(t *testing.T) {
	w, root, _ := testWriter(t)
	late := time.Date(2026, 11, 11, 23, 59, 59, 0, time.UTC)
	add(t, w, rec(t, 0, 5, late), rec(t, 0, 6, late.Add(2*time.Second)), rec(t, 0, 7, late))
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if n := len(rows(t, Path(root, TablePosts, late, 0, 5))); n != 1 {
		t.Errorf("11 Nov file has %d rows, want 1", n)
	}
	// Offset 7 is stamped back on the 11th, but stays in the 12th's file:
	// only a later day rolls.
	if n := len(rows(t, Path(root, TablePosts, late.Add(2*time.Second), 0, 6))); n != 2 {
		t.Errorf("12 Nov file has %d rows, want 2", n)
	}
}

// A quiet partition's file is finished on the wall clock, without waiting
// for the next message.
func TestWriterRollDue(t *testing.T) {
	w, root, commits := testWriter(t)
	clock := t0
	w.now = func() time.Time { return clock }
	add(t, w, rec(t, 1, 0, t0))
	clock = t0.Add(59 * time.Minute)
	if err := w.RollDue(); err != nil || len(*commits) != 0 {
		t.Fatalf("rolled early: err=%v commits=%v", err, committed(*commits))
	}
	clock = t0.Add(time.Hour)
	if err := w.RollDue(); err != nil {
		t.Fatal(err)
	}
	if len(*commits) != 1 {
		t.Fatalf("not rolled after an hour")
	}
	if _, err := os.Stat(Path(root, TablePosts, t0, 1, 0)); err != nil {
		t.Error(err)
	}
}

// After a crash between the rename and the commit, the restart reads from
// the file's first offset again and replaces the file under the same name.
func TestWriterRedoReplacesFile(t *testing.T) {
	root := t.TempDir()
	first, err := NewPostWriter(root, time.Hour, func(bus.Record) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	add(t, first, rec(t, 0, 100, t0), rec(t, 0, 101, t0))
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	again, err := NewPostWriter(root, time.Hour, func(bus.Record) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	add(t, again, rec(t, 0, 100, t0), rec(t, 0, 101, t0), rec(t, 0, 102, t0))
	if err := again.Close(); err != nil {
		t.Fatal(err)
	}
	files, _ := filepath.Glob(filepath.Join(root, TablePosts, "*", "*.parquet"))
	if len(files) != 1 {
		t.Fatalf("files %v, want one", files)
	}
	if n := len(rows(t, files[0])); n != 3 {
		t.Errorf("file has %d rows, want 3", n)
	}
}

func TestWriterDiscard(t *testing.T) {
	w, root, commits := testWriter(t)
	add(t, w, rec(t, 0, 0, t0), rec(t, 3, 0, t0))
	w.Discard([]int32{3})
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if c := committed(*commits); len(c) != 1 || (*commits)[0].Partition != 0 {
		t.Errorf("commits %v, want only partition 0", *commits)
	}
	files, _ := filepath.Glob(filepath.Join(root, TablePosts, "*", "*"))
	tmps, _ := filepath.Glob(filepath.Join(root, TablePosts, "*", ".*"))
	if len(files) != 1 || len(tmps) != 0 {
		t.Errorf("files %v, temp files %v; want one file, no temp", files, tmps)
	}
}

func TestWriterSkipsBadMessage(t *testing.T) {
	w, root, _ := testWriter(t)
	bad := bus.Record{Partition: 0, Offset: 1, Time: t0, Value: []byte("{not json")}
	add(t, w, rec(t, 0, 0, t0), bad, rec(t, 0, 2, t0))
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if n := len(rows(t, Path(root, TablePosts, t0, 0, 0))); n != 2 || w.st.skipped != 1 {
		t.Errorf("rows %d skipped %d, want 2 and 1", n, w.st.skipped)
	}
}

// An edit writer writes wiki_edits with the edit's fields, the same way.
func TestEditWriter(t *testing.T) {
	root := t.TempDir()
	var commits []bus.Record
	w, err := NewEditWriter(root, time.Hour, func(r bus.Record) error {
		commits = append(commits, r)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	v, err := json.Marshal(bus.Edit{
		V: bus.EditV, At: t0.Add(-time.Second), ID: 42, Wiki: "enwiki", Title: "Bridge collapse",
		New: true, User: "Someone", SizeNew: 812, RevNew: 102,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Add(bus.Record{Partition: 1, Offset: 7, Time: t0, Value: v}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	got, err := parquet.ReadFile[Edit](Path(root, TableEdits, t0, 1, 7))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Title != "Bridge collapse" || got[0].ID != 42 || !got[0].New ||
		got[0].SizeNew != 812 || !got[0].EditedAt.Equal(t0.Add(-time.Second)) || !got[0].PublishedAt.Equal(t0) {
		t.Errorf("rows = %+v", got)
	}
	if len(commits) != 1 || commits[0].Offset != 7 {
		t.Errorf("commits = %v, want offset 7", committed(commits))
	}
}
