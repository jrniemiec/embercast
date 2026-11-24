// Package watch decides when embercast's logs deserve a notification: an
// error, a lost stretch of a stream, the LLM budget, a reader that keeps
// reconnecting, or a process that has gone silent. It reads log lines and
// returns alerts; tailing the files and showing the alerts is the caller's.
package watch

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/jrniemiec/embercast/internal/elog"
)

// Defaults for the watch config section.
const (
	DefaultPoll           = 2 * time.Second
	DefaultSilentAfter    = 3 * time.Minute // every worker writes a stats line each minute
	DefaultRepeatAfter    = 15 * time.Minute
	DefaultReconnectBurst = 10 // reconnects within RepeatAfter: the 2026-11-13 stall made 230 in 5 h
)

// Config sets when an alert fires and how often it may repeat.
type Config struct {
	SilentAfter    time.Duration // a process that wrote stats lines and then nothing for this long
	RepeatAfter    time.Duration // the same alert is not repeated sooner than this
	ReconnectBurst int           // this many "source reconnecting" lines within RepeatAfter
}

// DefaultConfig returns the defaults above.
func DefaultConfig() Config {
	return Config{SilentAfter: DefaultSilentAfter, RepeatAfter: DefaultRepeatAfter, ReconnectBurst: DefaultReconnectBurst}
}

// Alert is one notification. Key identifies it for repeat suppression.
type Alert struct {
	Key   string
	Title string // the component and its env: "read bsky (prod)"
	Text  string
	Sound bool // errors and data loss; the rest are quiet
}

type entry struct {
	Level     string  `json:"level"`
	Msg       string  `json:"msg"`
	Component string  `json:"component"`
	Env       string  `json:"env"`
	Err       string  `json:"err"`
	Lost      string  `json:"lost"`
	Gap       string  `json:"gap"`
	Cluster   string  `json:"cluster"`
	SpentUSD  float64 `json:"spent_usd"`
}

// Watcher holds what it has seen of each log file. It is not safe for
// concurrent use.
type Watcher struct {
	cfg        Config
	last       map[string]time.Time // file -> when its newest line was read
	component  map[string]string    // file -> component name
	live       map[string]bool      // file has written a stats line: a running worker
	silent     map[string]bool      // a silence alert is out for file
	sent       map[string]time.Time // alert key -> when last sent
	reconnects map[string][]time.Time
}

// New returns a Watcher with nothing seen.
func New(cfg Config) *Watcher {
	return &Watcher{cfg: cfg, last: map[string]time.Time{}, component: map[string]string{}, live: map[string]bool{},
		silent: map[string]bool{}, sent: map[string]time.Time{}, reconnects: map[string][]time.Time{}}
}

// Line reads one log line from file, read at now, and returns the alerts it
// raises. A line that is not a log entry is ignored.
func (w *Watcher) Line(file string, line []byte, now time.Time) []Alert {
	var e entry
	if json.Unmarshal(line, &e) != nil || e.Msg == "" {
		return nil
	}
	if e.Component == "" {
		e.Component = file
	}
	if e.Env != "" { // two chains run the same commands: "work cluster (shadow)"
		e.Component += " (" + e.Env + ")"
	}
	w.last[file], w.component[file] = now, e.Component
	var out []Alert
	if w.silent[file] {
		delete(w.silent, file)
		out = append(out, Alert{Key: "silent " + file, Title: e.Component, Text: "writing again"})
	}
	if e.Msg == elog.MsgStats {
		w.live[file] = true
	}
	if e.Msg == elog.MsgStopped {
		delete(w.live, file) // a clean stop is not silence
	}

	var a *Alert
	switch {
	case e.Level == "ERROR":
		a = &Alert{Key: "error " + e.Component + " " + e.Msg, Text: fmt.Sprintf("error: %s %s", e.Msg, e.Err), Sound: true}
	case e.Msg == elog.MsgBudgetReached:
		a = &Alert{Key: "budget " + e.Component, Text: "LLM budget reached: no titles until midnight UTC", Sound: true}
	case e.Msg == elog.MsgEmbedBudget:
		a = &Alert{Key: "embed budget " + e.Component, Text: "Embedding budget reached: no embeddings until midnight UTC", Sound: true}
	case e.Msg == elog.MsgResumed && e.Level == "WARN":
		a = &Alert{Key: "lost " + e.Component, Text: fmt.Sprintf("resumed after %s, lost %s of the stream", e.Gap, e.Lost), Sound: true}
	case e.Msg == elog.MsgTitleFailed:
		a = &Alert{Key: "title " + e.Component, Text: "cluster titles failing: " + e.Err}
	case e.Msg == elog.MsgReconnecting:
		ts := append(w.reconnects[e.Component], now)
		for len(ts) > 0 && now.Sub(ts[0]) > w.cfg.RepeatAfter {
			ts = ts[1:]
		}
		w.reconnects[e.Component] = ts
		if len(ts) >= w.cfg.ReconnectBurst {
			a = &Alert{Key: "reconnects " + e.Component,
				Text: fmt.Sprintf("%d reconnects in %s: the source may be stalled", len(ts), w.cfg.RepeatAfter), Sound: true}
		}
	}
	if a != nil && w.due(a.Key, now) {
		a.Title = e.Component
		out = append(out, *a)
	}
	return out
}

// Check returns an alert for each running worker that has written nothing
// for SilentAfter: crashed, hung, or stopped without its last line.
func (w *Watcher) Check(now time.Time) []Alert {
	var out []Alert
	for file := range w.live {
		if w.silent[file] || now.Sub(w.last[file]) < w.cfg.SilentAfter {
			continue
		}
		w.silent[file] = true
		out = append(out, Alert{Key: "silent " + file, Title: w.component[file],
			Text: fmt.Sprintf("silent for %s: crashed or hung?", w.cfg.SilentAfter.Round(time.Second)), Sound: true})
	}
	return out
}

// Resync treats every file as heard from at now. Call it after the watcher
// itself was paused (the Mac slept), so the pause does not read as silence.
func (w *Watcher) Resync(now time.Time) {
	for file := range w.last {
		w.last[file] = now
	}
}

// due reports whether key may be sent at now, and marks it sent.
func (w *Watcher) due(key string, now time.Time) bool {
	if t, ok := w.sent[key]; ok && now.Sub(t) < w.cfg.RepeatAfter {
		return false
	}
	w.sent[key] = now
	return true
}
