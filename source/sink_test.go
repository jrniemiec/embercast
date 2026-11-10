package source

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/jrniemiec/embercast/bus"
)

func post(uri string) bus.Post {
	return bus.Post{V: bus.PostV, URI: uri, Author: "did:plc:a", Text: longText, Lang: []string{"en"}}
}

// lines reads a JSONL file back into posts.
func lines(t *testing.T, path string) []bus.Post {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var out []bus.Post
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		var p bus.Post
		if err := json.Unmarshal(sc.Bytes(), &p); err != nil {
			continue // a damaged line, counted by the caller if it cares
		}
		out = append(out, p)
	}
	return out
}

func uris(ps []bus.Post) []string {
	var out []string
	for _, p := range ps {
		out = append(out, p.URI)
	}
	return out
}

func TestFileSinkWritesJSONLines(t *testing.T) {
	dir := t.TempDir()
	s, err := NewFileSink(dir)
	if err != nil {
		t.Fatal(err)
	}
	s.now = func() time.Time { return time.Date(2026, 11, 10, 23, 0, 0, 0, time.UTC) }

	for _, u := range []string{"at://a", "at://b"} {
		if err := s.Write(post(u)); err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(dir, "2026-11-10.jsonl")
	if s.Path() != path {
		t.Errorf("Path() = %q, want %q", s.Path(), path)
	}
	// Buffered until Flush.
	if got := lines(t, path); len(got) != 0 {
		t.Errorf("before Flush: %d lines on disk, want 0", len(got))
	}
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}
	if got := uris(lines(t, path)); !slices.Equal(got, []string{"at://a", "at://b"}) {
		t.Errorf("after Flush: %v", got)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestFileSinkRotatesAtUTCMidnight(t *testing.T) {
	dir := t.TempDir()
	s, _ := NewFileSink(dir)
	clock := time.Date(2026, 11, 10, 23, 59, 59, 0, time.UTC)
	s.now = func() time.Time { return clock }

	_ = s.Write(post("at://before"))
	clock = clock.Add(2 * time.Second)
	_ = s.Write(post("at://after"))
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	if got := uris(lines(t, filepath.Join(dir, "2026-11-10.jsonl"))); !slices.Equal(got, []string{"at://before"}) {
		t.Errorf("day 1: %v", got)
	}
	if got := uris(lines(t, filepath.Join(dir, "2026-11-11.jsonl"))); !slices.Equal(got, []string{"at://after"}) {
		t.Errorf("day 2: %v", got)
	}
}

// A crash mid-write leaves a half line; the next run must not glue its first
// line onto it.
func TestFileSinkRepairsPartialLastLine(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "2026-11-10.jsonl")
	good, _ := json.Marshal(post("at://old"))
	if err := os.WriteFile(path, append(append(good, '\n'), []byte(`{"v":1,"uri":"at://half`)...), 0o644); err != nil {
		t.Fatal(err)
	}

	s, _ := NewFileSink(dir)
	s.now = func() time.Time { return time.Date(2026, 11, 10, 12, 0, 0, 0, time.UTC) }
	_ = s.Write(post("at://new"))
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	if got := uris(lines(t, path)); !slices.Equal(got, []string{"at://old", "at://new"}) {
		t.Errorf("got %v, want the old and new posts with only the half line lost", got)
	}
}

func TestStdoutSinkWritesOneLinePerMessage(t *testing.T) {
	var buf bytes.Buffer
	s := &StdoutSink{w: &buf}
	for _, u := range []string{"at://a", "at://b"} {
		if err := s.Write(post(u)); err != nil {
			t.Fatal(err)
		}
	}
	got := bytes.Split(bytes.TrimSuffix(buf.Bytes(), []byte("\n")), []byte("\n"))
	if len(got) != 2 {
		t.Fatalf("%d lines, want 2:\n%s", len(got), buf.Bytes())
	}
	var p bus.Post
	if err := json.Unmarshal(got[1], &p); err != nil || p.URI != "at://b" {
		t.Errorf("second line = %s (err %v)", got[1], err)
	}
}

// recordingSink logs the order of calls and can fail Flush.
type recordingSink struct {
	ops      *[]string
	flushErr error
}

func (r recordingSink) Write(bus.Message) error { *r.ops = append(*r.ops, "write"); return nil }
func (r recordingSink) Flush() error {
	*r.ops = append(*r.ops, "flush")
	return r.flushErr
}
func (r recordingSink) Close() error { return nil }

func TestCheckpointerFlushesBeforeSaving(t *testing.T) {
	var ops []string
	c := &Checkpointer{
		Sink: recordingSink{ops: &ops},
		Save: func() error { ops = append(ops, "save"); return nil },
	}
	if err := c.Now(); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(ops, []string{"flush", "save"}) {
		t.Errorf("ops = %v, want flush then save", ops)
	}
}

func TestCheckpointerDoesNotSaveAfterFailedFlush(t *testing.T) {
	var ops []string
	disk := errors.New("disk full")
	c := &Checkpointer{
		Sink: recordingSink{ops: &ops, flushErr: disk},
		Save: func() error { ops = append(ops, "save"); return nil },
	}
	if err := c.Now(); !errors.Is(err, disk) {
		t.Fatalf("err = %v, want the flush error", err)
	}
	if slices.Contains(ops, "save") {
		t.Error("cursor saved although the data was not durable")
	}
}

func TestCheckpointerMaybeRespectsInterval(t *testing.T) {
	var ops []string
	c := &Checkpointer{
		Sink:  recordingSink{ops: &ops},
		Save:  func() error { return nil },
		Every: time.Hour,
	}
	for range 3 {
		if err := c.Maybe(); err != nil {
			t.Fatal(err)
		}
	}
	if n := len(slices.DeleteFunc(slices.Clone(ops), func(s string) bool { return s != "flush" })); n != 1 {
		t.Errorf("%d flushes in three calls within the interval, want 1", n)
	}
}
