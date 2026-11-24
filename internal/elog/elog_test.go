package elog

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// decode returns the JSON objects in buf, one per line.
func decode(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if line == "" {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("line is not JSON: %q: %v", line, err)
		}
		out = append(out, m)
	}
	return out
}

func TestNewWritesJSONLines(t *testing.T) {
	var buf bytes.Buffer
	g := New(&buf, LevelInfo)
	g.Info(MsgEventConfirmed, Event, "e1", Family, "encyclopedia")

	got := decode(t, &buf)
	if len(got) != 1 {
		t.Fatalf("got %d lines, want 1", len(got))
	}
	if got[0]["msg"] != MsgEventConfirmed || got[0][Event] != "e1" {
		t.Errorf("got %v", got[0])
	}
}

func TestLevelFiltering(t *testing.T) {
	var buf bytes.Buffer
	g := New(&buf, LevelInfo)
	g.Trace("t")
	g.Debug("d")
	g.Info("i")
	if got := decode(t, &buf); len(got) != 1 || got[0]["msg"] != "i" {
		t.Errorf("got %v, want only the Info line", got)
	}
}

// Trace must render as "TRACE", not slog's "DEBUG-4".
func TestTraceLevelName(t *testing.T) {
	var buf bytes.Buffer
	New(&buf, LevelTrace).Trace("t")
	if got := decode(t, &buf); got[0]["level"] != "TRACE" {
		t.Errorf("level = %v, want TRACE", got[0]["level"])
	}
}

func TestParseLevelRoundTrip(t *testing.T) {
	for _, name := range []string{"trace", "debug", "info", "warn", "error"} {
		lvl, ok := ParseLevel(strings.ToUpper(name))
		if !ok {
			t.Fatalf("ParseLevel(%q) not recognised", name)
		}
		if got := LevelName(lvl); got != name {
			t.Errorf("LevelName(ParseLevel(%q)) = %q", name, got)
		}
	}
	if _, ok := ParseLevel("loud"); ok {
		t.Error(`ParseLevel("loud") = ok, want not ok`)
	}
}

// Init adds component, pid and version to every entry, and SetLevel changes
// what reaches the file while running.
func TestInitAndSetLevel(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.jsonl")
	Init(path, "work cluster", "test", "v0.1.0", LevelInfo, false, 1, 1, 1)
	defer func() { _ = writer.Close() }()

	Debug("not written")
	Info(MsgStarted)
	if !IsDebug() {
		SetLevel(LevelDebug)
	}
	Debug(MsgStats, Count, 3)

	var buf bytes.Buffer
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	buf.Write(b)

	got := decode(t, &buf)
	if len(got) != 2 {
		t.Fatalf("got %d lines, want 2 (the first Debug must be filtered)", len(got))
	}
	for _, m := range got {
		if m[Component] != "work cluster" || m[Version] != "v0.1.0" || m[PID] == nil {
			t.Errorf("missing process fields: %v", m)
		}
	}
	if got[1]["msg"] != MsgStats || got[1][Count] != float64(3) {
		t.Errorf("got %v", got[1])
	}
}

func TestTraceSampling(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sample.jsonl")
	Init(path, "work embed", "test", "dev", LevelTrace, false, 1, 1, 1)
	defer func() { _ = writer.Close() }()

	traceSeen.Store(0)
	TraceEvery(4)
	defer TraceEvery(0)
	for range 8 {
		TraceSample("item")
	}

	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	buf.Write(b)
	if got := decode(t, &buf); len(got) != 2 {
		t.Errorf("got %d lines, want 2 (1 in 4 of 8)", len(got))
	}
}

func TestAutoOff(t *testing.T) {
	path := filepath.Join(t.TempDir(), "auto.jsonl")
	Init(path, "web", "test", "dev", LevelTrace, false, 1, 1, 1)
	defer func() { _ = writer.Close() }()

	stop := AutoOff(10*time.Millisecond, LevelInfo)
	defer stop()
	time.Sleep(60 * time.Millisecond)
	if CurrentLevel() != LevelInfo {
		t.Errorf("level = %v, want Info after auto-off", CurrentLevel())
	}
}
