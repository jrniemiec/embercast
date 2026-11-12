// Package config is embercast's configuration, in three layers: the
// built-in defaults (Default), one JSONC file over them (Load), and the
// command-line flags over both, applied in cmd/embercast. A key the file
// leaves out keeps its default; an unknown key is an error, so a typo is not
// silently ignored.
//
// Paths are relative to the working directory, like everything under local/.
// Durations are Go duration strings: "5s", "15m".
package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/jrniemiec/embercast/archive"
	"github.com/jrniemiec/embercast/bus"
	"github.com/jrniemiec/embercast/internal/elog"
	"github.com/jrniemiec/embercast/internal/jsonc"
	"github.com/jrniemiec/embercast/source"
)

// DefaultPath is where the config file is looked for when -config is not
// given. examples/config/embercast.jsonc is the template for it.
var DefaultPath = filepath.Join("local", "config", "embercast.jsonc")

// Config is everything embercast reads from the config file.
type Config struct {
	Paths   Paths   `json:"paths"`
	Log     Log     `json:"log"`
	Kafka   Kafka   `json:"kafka"`
	Bsky    Bsky    `json:"bsky"`
	Wiki    Wiki    `json:"wiki"`
	Archive Archive `json:"archive"`
}

// Paths are the directories every command shares.
type Paths struct {
	LogDir     string `json:"log_dir"`     // one log file per command
	RunDir     string `json:"run_dir"`     // locks and cursors; must be a local disk
	ArchiveDir string `json:"archive_dir"` // Parquet tables: written by work archive, read by eval, digest, web
}

// Log configures internal/elog.
type Log struct {
	Level   string `json:"level"`    // trace|debug|info|warn|error
	MaxMB   int    `json:"max_mb"`   // rotate at this size
	Backups int    `json:"backups"`  // rotated files kept
	MaxDays int    `json:"max_days"` // rotated files deleted after this

	// TraceAutoOff drops a trace level back to info after this long, so
	// trace left on by hand cannot fill the disk overnight. 0 never does.
	TraceAutoOff Duration `json:"trace_auto_off"`

	// TraceEvery keeps 1 in N per-item Trace lines; 1 keeps all.
	TraceEvery int `json:"trace_every"`
}

// Kafka is the broker connection.
type Kafka struct {
	Brokers []string `json:"brokers"`

	// FlushTimeout is how long a producer waits for Kafka to acknowledge
	// what it sent before giving up, so a dead broker stops the reader
	// instead of hanging it.
	FlushTimeout Duration `json:"flush_timeout"`
}

// Bsky configures read bsky. Every field but Dir and CheckpointEvery maps
// onto source.Bsky.
type Bsky struct {
	Dir             string   `json:"dir"` // -sink=file: one JSONL file per UTC day
	URL             string   `json:"url"` // the Jetstream endpoint
	Lang            string   `json:"lang"`
	MinRunes        int      `json:"min_runes"`
	ReadTimeout     Duration `json:"read_timeout"`
	FirstRetry      Duration `json:"first_retry"`
	MaxRetry        Duration `json:"max_retry"`
	HealthyAfter    Duration `json:"healthy_after"`
	LostWarn        Duration `json:"lost_warn"`
	StatsEvery      Duration `json:"stats_every"`
	CheckpointEvery Duration `json:"checkpoint_every"`
}

// Wiki configures read wiki. Every field but Dir and CheckpointEvery maps
// onto source.Wiki.
type Wiki struct {
	Dir             string   `json:"dir"`        // -sink=file: one JSONL file per UTC day
	URL             string   `json:"url"`        // the EventStreams endpoint
	UserAgent       string   `json:"user_agent"` // Wikimedia asks for contact details in it
	Wiki            string   `json:"wiki"`       // the project to keep
	ReadTimeout     Duration `json:"read_timeout"`
	FirstRetry      Duration `json:"first_retry"`
	MaxRetry        Duration `json:"max_retry"`
	HealthyAfter    Duration `json:"healthy_after"`
	LostWarn        Duration `json:"lost_warn"`
	StatsEvery      Duration `json:"stats_every"`
	CheckpointEvery Duration `json:"checkpoint_every"`
}

// Archive configures work archive. Where it writes is paths.archive_dir,
// since other commands read the same files.
type Archive struct {
	RollEvery Duration `json:"roll_every"` // how much of the stream one file holds
}

// Source returns the reader b describes.
func (b Bsky) Source() source.Bsky {
	return source.Bsky{
		URL:          b.URL,
		Lang:         b.Lang,
		MinRunes:     b.MinRunes,
		ReadTimeout:  b.ReadTimeout.D(),
		FirstRetry:   b.FirstRetry.D(),
		MaxRetry:     b.MaxRetry.D(),
		HealthyAfter: b.HealthyAfter.D(),
		LostWarn:     b.LostWarn.D(),
		StatsEvery:   b.StatsEvery.D(),
	}
}

// Source returns the reader w describes.
func (w Wiki) Source() source.Wiki {
	return source.Wiki{
		URL:          w.URL,
		UserAgent:    w.UserAgent,
		Wiki:         w.Wiki,
		ReadTimeout:  w.ReadTimeout.D(),
		FirstRetry:   w.FirstRetry.D(),
		MaxRetry:     w.MaxRetry.D(),
		HealthyAfter: w.HealthyAfter.D(),
		LostWarn:     w.LostWarn.D(),
		StatsEvery:   w.StatsEvery.D(),
	}
}

// Default returns the built-in configuration. The source values come from the
// source package's Default constants, so the reader and the config file
// cannot disagree about a default.
func Default() Config {
	return Config{
		Paths: Paths{
			LogDir:     filepath.Join("local", "logs"),
			RunDir:     filepath.Join("local", "run"),
			ArchiveDir: filepath.Join("local", "data", "archive"),
		},
		Log: Log{
			Level:        "info",
			MaxMB:        50,
			Backups:      5,
			MaxDays:      30,
			TraceAutoOff: Duration(15 * time.Minute), // SPEC section 9
			TraceEvery:   1,
		},
		Kafka: Kafka{
			Brokers:      []string{"localhost:9092"},
			FlushTimeout: Duration(bus.DefaultFlushTimeout),
		},
		Bsky: Bsky{
			Dir:             filepath.Join("local", "data", "raw", "bsky"),
			URL:             source.JetstreamURL,
			Lang:            source.DefaultLang,
			MinRunes:        source.DefaultMinRunes,
			ReadTimeout:     Duration(source.DefaultReadTimeout),
			FirstRetry:      Duration(source.DefaultFirstRetry),
			MaxRetry:        Duration(source.DefaultMaxRetry),
			HealthyAfter:    Duration(source.DefaultHealthyAfter),
			LostWarn:        Duration(source.DefaultLostWarn),
			StatsEvery:      Duration(source.DefaultStatsEvery),
			CheckpointEvery: Duration(source.DefaultCheckpointEvery),
		},
		Wiki: Wiki{
			Dir:             filepath.Join("local", "data", "raw", "wiki"),
			URL:             source.WikiStreamURL,
			UserAgent:       source.DefaultUserAgent,
			Wiki:            source.DefaultWiki,
			ReadTimeout:     Duration(source.DefaultReadTimeout),
			FirstRetry:      Duration(source.DefaultFirstRetry),
			MaxRetry:        Duration(source.DefaultMaxRetry),
			HealthyAfter:    Duration(source.DefaultHealthyAfter),
			LostWarn:        Duration(source.DefaultLostWarn),
			StatsEvery:      Duration(source.DefaultStatsEvery),
			CheckpointEvery: Duration(source.DefaultCheckpointEvery),
		},
		Archive: Archive{
			RollEvery: Duration(archive.DefaultRollEvery),
		},
	}
}

// Load returns the defaults with the file at path laid over them. A missing
// file is an error that matches fs.ErrNotExist; the caller decides whether
// that means defaults. Load does not validate, since flags still apply on
// top: call Validate once they have.
func Load(path string) (Config, error) {
	cfg := Default()
	data, err := os.ReadFile(path)
	if err != nil {
		return cfg, fmt.Errorf("config: %w", err)
	}
	if err := jsonc.Unmarshal(data, &cfg); err != nil {
		return cfg, fmt.Errorf("config %s: %w", path, err)
	}
	return cfg, nil
}

// Validate reports every bad value at once, so fixing a file takes one run.
func (c Config) Validate() error {
	var errs []error
	bad := func(key, format string, args ...any) {
		errs = append(errs, fmt.Errorf("%s: "+format, append([]any{key}, args...)...))
	}

	if c.Paths.LogDir == "" {
		bad("paths.log_dir", "empty")
	}
	if c.Paths.RunDir == "" {
		bad("paths.run_dir", "empty")
	}
	if c.Paths.ArchiveDir == "" {
		bad("paths.archive_dir", "empty")
	}

	if _, ok := elog.ParseLevel(c.Log.Level); !ok {
		bad("log.level", "%q is not trace|debug|info|warn|error", c.Log.Level)
	}
	if c.Log.MaxMB < 1 {
		bad("log.max_mb", "%d is below 1", c.Log.MaxMB)
	}
	if c.Log.Backups < 0 {
		bad("log.backups", "%d is negative", c.Log.Backups)
	}
	if c.Log.MaxDays < 0 {
		bad("log.max_days", "%d is negative", c.Log.MaxDays)
	}
	if c.Log.TraceAutoOff < 0 {
		bad("log.trace_auto_off", "%s is negative", c.Log.TraceAutoOff)
	}
	if c.Log.TraceEvery < 1 {
		bad("log.trace_every", "%d is below 1", c.Log.TraceEvery)
	}

	if len(c.Kafka.Brokers) == 0 {
		bad("kafka.brokers", "empty")
	}
	for _, b := range c.Kafka.Brokers {
		if strings.TrimSpace(b) == "" {
			bad("kafka.brokers", "has an empty entry")
			break
		}
	}
	if c.Kafka.FlushTimeout <= 0 {
		bad("kafka.flush_timeout", "%s is not positive", c.Kafka.FlushTimeout)
	}

	b := c.Bsky
	if b.Dir == "" {
		bad("bsky.dir", "empty")
	}
	if !strings.HasPrefix(b.URL, "wss://") && !strings.HasPrefix(b.URL, "ws://") {
		bad("bsky.url", "%q is not a ws:// or wss:// URL", b.URL)
	}
	if b.Lang == "" {
		bad("bsky.lang", "empty")
	}
	if b.MinRunes < 1 {
		bad("bsky.min_runes", "%d is below 1", b.MinRunes)
	}
	for _, d := range []struct {
		key string
		v   Duration
	}{
		{"bsky.read_timeout", b.ReadTimeout},
		{"bsky.first_retry", b.FirstRetry},
		{"bsky.max_retry", b.MaxRetry},
		{"bsky.healthy_after", b.HealthyAfter},
		{"bsky.lost_warn", b.LostWarn},
		{"bsky.stats_every", b.StatsEvery},
		{"bsky.checkpoint_every", b.CheckpointEvery},
	} {
		if d.v <= 0 {
			bad(d.key, "%s is not positive", d.v)
		}
	}
	if b.MaxRetry < b.FirstRetry {
		bad("bsky.max_retry", "%s is below first_retry %s", b.MaxRetry, b.FirstRetry)
	}

	w := c.Wiki
	if w.Dir == "" {
		bad("wiki.dir", "empty")
	}
	if !strings.HasPrefix(w.URL, "https://") && !strings.HasPrefix(w.URL, "http://") {
		bad("wiki.url", "%q is not an http:// or https:// URL", w.URL)
	}
	if strings.TrimSpace(w.UserAgent) == "" {
		bad("wiki.user_agent", "empty; Wikimedia refuses requests without one")
	}
	if w.Wiki == "" {
		bad("wiki.wiki", "empty")
	}
	for _, d := range []struct {
		key string
		v   Duration
	}{
		{"wiki.read_timeout", w.ReadTimeout},
		{"wiki.first_retry", w.FirstRetry},
		{"wiki.max_retry", w.MaxRetry},
		{"wiki.healthy_after", w.HealthyAfter},
		{"wiki.lost_warn", w.LostWarn},
		{"wiki.stats_every", w.StatsEvery},
		{"wiki.checkpoint_every", w.CheckpointEvery},
	} {
		if d.v <= 0 {
			bad(d.key, "%s is not positive", d.v)
		}
	}
	if w.MaxRetry < w.FirstRetry {
		bad("wiki.max_retry", "%s is below first_retry %s", w.MaxRetry, w.FirstRetry)
	}

	if c.Archive.RollEvery <= 0 {
		bad("archive.roll_every", "%s is not positive", c.Archive.RollEvery)
	}
	return errors.Join(errs...)
}

// Duration is a time.Duration written as a Go duration string ("5s", "15m")
// in the config file and in `embercast config`. Copied from arc's config.
type Duration time.Duration

// D returns the value as a time.Duration.
func (d Duration) D() time.Duration { return time.Duration(d) }

func (d Duration) String() string { return time.Duration(d).String() }

func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(time.Duration(d).String())
}

// UnmarshalJSON accepts only a string: a bare number would be ambiguous
// between seconds and Go's nanoseconds.
func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("duration %s must be a string like \"5s\" or \"15m\"", b)
	}
	parsed, err := time.ParseDuration(s)
	if err != nil {
		return fmt.Errorf("parse duration %q: %w", s, err)
	}
	*d = Duration(parsed)
	return nil
}
