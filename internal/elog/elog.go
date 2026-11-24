// Package elog is embercast's logger: slog with a JSON handler, writing one
// file per process with lumberjack rotation. It wraps slog, so the rest of
// embercast imports only elog. Trimmed from keel's klog (same lineage as
// arc's clog), with three changes embercast needs: JSON lines instead of
// text, a Trace level below Debug, and component/pid/version on every line.
//
// Call Init once from main, after the config is loaded. Then log with the
// package-level Info etc., or with a Logger from Default().With(…) — one per
// cluster, event or source.
//
// Levels, from SPEC section 9:
//
//	Error, Warn, Info (default)  lifecycle and state changes
//	Debug                        decisions: match scores, near-misses, merges
//	Trace                        every item: post, edit, assignment
//
// Trace is far too loud to leave on. Guard it with IsTrace, raise the level
// at runtime through PUT /debug/level on the metrics port, and sample with
// TraceEvery when even one process's Trace output is too much.
package elog

import (
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"gopkg.in/natefinch/lumberjack.v2"
)

// Level is a log level.
type Level = slog.Level

const (
	// LevelTrace is below Debug: one line per item flowing through a worker.
	// slog has no Trace, so it is Debug-4; nameLevel renders it "TRACE".
	LevelTrace = slog.Level(-8)
	LevelDebug = slog.LevelDebug
	LevelInfo  = slog.LevelInfo
	LevelWarn  = slog.LevelWarn
	LevelError = slog.LevelError
)

// Logger writes log entries. Each entry is a fixed message (one of the Msg
// constants in msg.go) and key-value pairs: Info(MsgEventConfirmed, Event, id).
type Logger struct{ l *slog.Logger }

func (g *Logger) Trace(msg string, args ...any) { g.l.Log(nil, LevelTrace, msg, args...) }
func (g *Logger) Debug(msg string, args ...any) { g.l.Debug(msg, args...) }
func (g *Logger) Info(msg string, args ...any)  { g.l.Info(msg, args...) }
func (g *Logger) Warn(msg string, args ...any)  { g.l.Warn(msg, args...) }
func (g *Logger) Error(msg string, args ...any) { g.l.Error(msg, args...) }

// With returns a logger that adds args to every entry, e.g. With(Cluster, id).
func (g *Logger) With(args ...any) *Logger { return &Logger{g.l.With(args...)} }

// Default returns the logger Init set up (stderr before Init).
func Default() *Logger { return &Logger{slog.Default()} }

// New returns a logger writing JSON to w at level, independent of Init; for
// tests. Its level is fixed, so SetLevel does not affect it.
func New(w io.Writer, level Level) *Logger {
	return &Logger{slog.New(slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level:       level,
		ReplaceAttr: nameLevel,
	}))}
}

// Log with the default logger.
func Trace(msg string, args ...any) { slog.Log(nil, LevelTrace, msg, args...) }
func Debug(msg string, args ...any) { slog.Debug(msg, args...) }
func Info(msg string, args ...any)  { slog.Info(msg, args...) }
func Warn(msg string, args ...any)  { slog.Warn(msg, args...) }
func Error(msg string, args ...any) { slog.Error(msg, args...) }

var (
	writer  *lumberjack.Logger
	level   slog.LevelVar // the file's level; SetLevel changes it while running
	verbose bool          // also write to stderr, at trace level

	// traceEvery is the sampling rate: keep 1 in N Trace lines. 0 and 1 both
	// mean keep all. traceSeen counts calls to TraceSample.
	traceEvery atomic.Int64
	traceSeen  atomic.Int64
)

// nameLevel renders LevelTrace as "TRACE"; slog would write "DEBUG-4".
func nameLevel(_ []string, a slog.Attr) slog.Attr {
	if a.Key == slog.LevelKey {
		if lvl, ok := a.Value.Any().(slog.Level); ok && lvl == LevelTrace {
			a.Value = slog.StringValue("TRACE")
		}
	}
	return a
}

// ParseLevel converts a string (trace|debug|info|warn|error) to a Level.
// Returns LevelInfo and false if the string is unrecognised.
func ParseLevel(s string) (Level, bool) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "trace":
		return LevelTrace, true
	case "debug":
		return LevelDebug, true
	case "info":
		return LevelInfo, true
	case "warn", "warning":
		return LevelWarn, true
	case "error":
		return LevelError, true
	default:
		return LevelInfo, false
	}
}

// LevelName is the inverse of ParseLevel, for /debug/level replies.
func LevelName(l Level) string {
	switch l {
	case LevelTrace:
		return "trace"
	default:
		return strings.ToLower(l.String())
	}
}

// Init opens path for append as JSON lines, rotated at maxMB megabytes with
// backups old files kept (compressed, deleted after maxDays), and sets it as
// the slog default handler at lvl. Every entry carries component, env, pid
// and version, so one Grafana query can select a single process.
//
// When verb is true a second handler also writes everything, Trace included,
// to stderr; the file keeps lvl. Each embercast process calls this once with
// its own path, so two processes never share a log file.
func Init(path, component, env, version string, lvl Level, verb bool, maxMB, backups, maxDays int) {
	if writer != nil {
		_ = writer.Close()
	}
	writer = &lumberjack.Logger{
		Filename:   path,
		MaxSize:    maxMB,
		MaxBackups: backups,
		MaxAge:     maxDays,
		Compress:   true,
	}
	level.Set(lvl)
	verbose = verb

	opts := &slog.HandlerOptions{Level: &level, ReplaceAttr: nameLevel}
	var h slog.Handler = slog.NewJSONHandler(writer, opts)
	if verbose {
		stderr := slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{
			Level:       LevelTrace,
			ReplaceAttr: nameLevel,
		})
		h = slog.NewMultiHandler(h, stderr)
	}
	slog.SetDefault(slog.New(h).With(
		Component, component,
		Env, env,
		PID, os.Getpid(),
		Version, version,
	))
}

// SetLevel changes the file's level while running, e.g. to debug when a match
// looks wrong. All loggers from Default follow it.
func SetLevel(lvl Level) { level.Set(lvl) }

// CurrentLevel reports the file's level, for /debug/level replies.
func CurrentLevel() Level { return level.Level() }

// IsDebug reports whether the file gets Debug entries; check it before
// building an expensive payload.
func IsDebug() bool { return level.Level() <= LevelDebug }

// IsTrace reports whether the file gets Trace entries. Always check it before
// a Trace call in a per-item path: at Bluesky volume the argument list itself
// costs more than the call.
func IsTrace() bool { return level.Level() <= LevelTrace }

// TraceEvery keeps 1 in n Trace lines written through TraceSample. n <= 1
// keeps all of them. Set from config or /debug/level; SPEC section 9 calls
// this a trace guard.
func TraceEvery(n int) { traceEvery.Store(int64(n)) }

// TraceSample logs at Trace, but only every nth call (see TraceEvery). Use it
// in the hottest paths — one line per post, per edit, per assignment — where
// even Trace has to be thinned. Counting is global, not per message.
func TraceSample(msg string, args ...any) {
	if !IsTrace() {
		return
	}
	if n := traceEvery.Load(); n > 1 && traceSeen.Add(1)%n != 0 {
		return
	}
	slog.Log(nil, LevelTrace, msg, args...)
}

// AutoOff lowers the level back to back after d, so Trace left on by hand
// cannot fill the disk overnight. It returns a stop function, and logs the
// change at Info either way. SPEC section 9: auto-off after 15 minutes.
func AutoOff(d time.Duration, back Level) (stop func()) {
	t := time.AfterFunc(d, func() {
		SetLevel(back)
		Info(MsgLevelChanged, LevelKey, LevelName(back), "reason", "auto-off")
	})
	return func() { t.Stop() }
}

// Raw writes a multi-line block (a prompt, an LLM reply, a page extract)
// without JSON escaping, so it stays readable. label is its header. Written
// only at Debug or below; also to stderr when verbose.
//
// It bypasses slog, so the file is JSON lines plus these blocks — jq will
// choke on them. That is the trade: an escaped prompt is unreadable.
func Raw(label, text string) {
	if writer == nil || (!IsDebug() && !verbose) {
		return
	}
	ts := time.Now().Format("2006-01-02T15:04:05.000Z07:00")
	block := fmt.Sprintf("\n%s [RAW] %s\n%s\n", ts, label, text)
	if IsDebug() {
		_, _ = io.WriteString(writer, block)
	}
	if verbose {
		fmt.Fprint(os.Stderr, block)
	}
}
