package source

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/jrniemiec/embercast/bus"
)

// Sink is where a reader's messages go: a JSONL file today, Kafka from
// day 3, stdout or a counter while experimenting. Methods are called from
// one goroutine.
type Sink interface {
	// Write takes one message. It may only buffer it.
	Write(m bus.Message) error

	// Flush returns once everything written so far is durable. The cursor
	// is saved only after a successful Flush; see Checkpointer.
	Flush() error

	// Close flushes and releases the sink.
	Close() error
}

// FileSink appends messages as JSON lines to one file per UTC day,
// dir/2026-11-10.jsonl, so a day of history is one file to replay or delete.
//
// Delivery is at-least-once: after a crash the reader resumes from the last
// saved cursor, and whatever was written after it is written again.
// Duplicates are removed downstream by URI.
type FileSink struct {
	dir string
	now func() time.Time // the clock that picks the file; tests replace it

	day string // the open file's date
	f   *os.File
	w   *bufio.Writer
}

// NewFileSink creates dir if needed. The first file opens on the first Write.
func NewFileSink(dir string) (*FileSink, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("file sink: %w", err)
	}
	return &FileSink{dir: dir, now: time.Now}, nil
}

func (s *FileSink) Write(m bus.Message) error {
	if day := s.now().UTC().Format("2006-01-02"); day != s.day {
		if err := s.open(day); err != nil {
			return err
		}
	}
	line, err := json.Marshal(m)
	if err != nil {
		return fmt.Errorf("file sink: encode: %w", err)
	}
	line = append(line, '\n')
	if _, err := s.w.Write(line); err != nil {
		return fmt.Errorf("file sink: %w", err)
	}
	return nil
}

// Flush writes the buffer out and fsyncs, so the data survives a crash or a
// power cut, not just a process exit.
func (s *FileSink) Flush() error {
	if s.f == nil {
		return nil
	}
	if err := s.w.Flush(); err != nil {
		return fmt.Errorf("file sink: %w", err)
	}
	if err := s.f.Sync(); err != nil {
		return fmt.Errorf("file sink: %w", err)
	}
	return nil
}

func (s *FileSink) Close() error {
	if s.f == nil {
		return nil
	}
	err := s.Flush()
	if cerr := s.f.Close(); err == nil && cerr != nil {
		err = fmt.Errorf("file sink: %w", cerr)
	}
	s.f, s.w, s.day = nil, nil, ""
	return err
}

// Path is the file currently being written, or "" before the first Write.
func (s *FileSink) Path() string {
	if s.f == nil {
		return ""
	}
	return s.f.Name()
}

// open closes the current file, if any, and opens the one for day.
func (s *FileSink) open(day string) error {
	if err := s.Close(); err != nil {
		return err
	}
	path := filepath.Join(s.dir, day+".jsonl")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return fmt.Errorf("file sink: %w", err)
	}
	// A crash mid-write can leave a half line at the end. Start on a fresh
	// line, so the damage stays one unreadable line instead of also
	// corrupting the first new one.
	if partial, err := endsMidLine(path); err != nil {
		f.Close()
		return fmt.Errorf("file sink: %w", err)
	} else if partial {
		if _, err := f.WriteString("\n"); err != nil {
			f.Close()
			return fmt.Errorf("file sink: %w", err)
		}
	}
	s.f, s.w, s.day = f, bufio.NewWriterSize(f, 64<<10), day
	return nil
}

// endsMidLine reports whether a non-empty file lacks a final newline.
func endsMidLine(path string) (bool, error) {
	f, err := os.Open(path)
	if err != nil {
		return false, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || info.Size() == 0 {
		return false, err
	}
	last := make([]byte, 1)
	if _, err := f.ReadAt(last, info.Size()-1); err != nil {
		return false, err
	}
	return last[0] != '\n', nil
}

// StdoutSink prints each message as one JSON line on stdout, as it arrives,
// for watching the stream or piping it: `embercast read bsky | jq .text`.
// Logs go to the log file and stderr, so stdout carries only messages.
type StdoutSink struct {
	w io.Writer
}

// NewStdoutSink returns a sink writing to os.Stdout.
func NewStdoutSink() *StdoutSink { return &StdoutSink{w: os.Stdout} }

func (s *StdoutSink) Write(m bus.Message) error {
	line, err := json.Marshal(m)
	if err != nil {
		return fmt.Errorf("stdout sink: encode: %w", err)
	}
	if _, err := s.w.Write(append(line, '\n')); err != nil {
		return fmt.Errorf("stdout sink: %w", err)
	}
	return nil
}

// Flush does nothing: every Write goes straight out. stdout is not durable
// storage, so a cursor saved after it promises nothing.
func (s *StdoutSink) Flush() error { return nil }

func (s *StdoutSink) Close() error { return nil }

// DefaultCheckpointEvery is how often a Checkpointer flushes and saves: the
// most a crash can make a restart write again.
const DefaultCheckpointEvery = 5 * time.Second

// Checkpointer enforces the one ordering rule between a sink and a cursor:
// the cursor is saved only after Flush has made everything before it
// durable. Saving first would let a crash leave the cursor ahead of the
// data, and the restart would skip the difference without a trace.
//
// Save persists whatever cursor the caller last recorded; Checkpointer does
// not know the cursor's type, so Bluesky's int64 and Wikipedia's string
// event ID both fit.
type Checkpointer struct {
	Sink  Sink
	Save  func() error
	Every time.Duration // how often Maybe checkpoints; DefaultCheckpointEvery when zero

	last time.Time
}

// Maybe checkpoints if Every has passed since the last one. Call it after
// each write.
func (c *Checkpointer) Maybe() error {
	every := c.Every
	if every == 0 {
		every = DefaultCheckpointEvery
	}
	if time.Since(c.last) < every {
		return nil
	}
	return c.Now()
}

// Now flushes the sink, then saves the cursor. Call it on shutdown.
func (c *Checkpointer) Now() error {
	c.last = time.Now()
	if err := c.Sink.Flush(); err != nil {
		return fmt.Errorf("checkpoint: %w", err)
	}
	if err := c.Save(); err != nil {
		return fmt.Errorf("checkpoint: save cursor: %w", err)
	}
	return nil
}
