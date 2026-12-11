// Package config is embercast's configuration, in three layers: the
// built-in defaults (Default), one JSONC file over them (Load), and the
// command-line flags over both, applied in cmd/embercast. A key the file
// leaves out keeps its default; an unknown key is an error, so a typo is not
// silently ignored.
//
// Paths default to the prod home (Home: ~/.embercast). A path in the file may
// start with ~/, the user's home directory; any other relative path is
// relative to the working directory. Durations are Go duration strings: "5s", "15m".
package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/jrniemiec/embercast/archive"
	"github.com/jrniemiec/embercast/burst"
	"github.com/jrniemiec/embercast/bus"
	"github.com/jrniemiec/embercast/classify"
	"github.com/jrniemiec/embercast/cluster"
	"github.com/jrniemiec/embercast/embed"
	"github.com/jrniemiec/embercast/event"
	"github.com/jrniemiec/embercast/internal/elog"
	"github.com/jrniemiec/embercast/internal/jsonc"
	"github.com/jrniemiec/embercast/internal/watch"
	"github.com/jrniemiec/embercast/match"
	"github.com/jrniemiec/embercast/source"
	"github.com/jrniemiec/embercast/web"
	"github.com/jrniemiec/embercast/wikiwatch"
	"github.com/jrniemiec/llm"
)

// DefaultPath is where the config file is looked for when -config is not
// given. examples/config/embercast.jsonc is the template for it.
var DefaultPath = filepath.Join(Home(), "config", "embercast.jsonc")

// Home is the prod home: configs, data, cursors and logs, outside the
// checkout so that git clean or a fresh clone cannot lose them.
// $EMBERCAST_HOME, else ~/.embercast.
func Home() string {
	if h := os.Getenv("EMBERCAST_HOME"); h != "" {
		return h
	}
	return expandHome("~/.embercast")
}

// expandHome replaces a leading ~/ with the user's home directory.
func expandHome(p string) string {
	if !strings.HasPrefix(p, "~/") {
		return p
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return p
	}
	return filepath.Join(home, p[2:])
}

// Config is everything embercast reads from the config file.
type Config struct {
	Paths     Paths     `json:"paths"`
	Log       Log       `json:"log"`
	Kafka     Kafka     `json:"kafka"`
	Bsky      Bsky      `json:"bsky"`
	Wiki      Wiki      `json:"wiki"`
	Archive   Archive   `json:"archive"`
	Embed     Embed     `json:"embed"`
	Cluster   Cluster   `json:"cluster"`
	Burst     Burst     `json:"burst"`
	Classify  Classify  `json:"classify"`
	Wikiwatch Wikiwatch `json:"wikiwatch"`
	Watch     Watch     `json:"watch"`
	Event     Event     `json:"event"`
	Match     Match     `json:"match"`
	Web       Web       `json:"web"`
	Metrics   Metrics   `json:"metrics"`
}

// Event configures the event state machine; it maps onto event.Config.
type Event struct {
	OpenWindow Duration `json:"open_window"` // an unconfirmed event expires this long after first seen
	FadeAfter  Duration `json:"fade_after"`  // a confirmed event with no active sighting for this long fades
	CloseAfter Duration `json:"close_after"` // a fading event quiet for this long closes
}

// Config returns the event settings e describes.
func (e Event) Config() event.Config {
	return event.Config{OpenWindow: e.OpenWindow.D(), FadeAfter: e.FadeAfter.D(), CloseAfter: e.CloseAfter.D()}
}

// Match configures work match's candidate rule; with Event it maps onto
// match.Config.
type Match struct {
	MinCosine       float64  `json:"min_cosine"`        // a sighting and an open event this similar are candidates; a page sharing a word joins
	JoinCosine      float64  `json:"join_cosine"`       // this similar, a cluster joins a candidate
	PageJoinCosine  float64  `json:"page_join_cosine"`  // this similar, a page joins a candidate without a shared word
	MergeCosine     float64  `json:"merge_cosine"`      // two open events with clusters this similar merge
	PageMergeCosine float64  `json:"page_merge_cosine"` // two open events with a page and another sighting this similar merge
	Replay          Duration `json:"replay"`            // both topics read again at every start, to rebuild the open events

	SummaryMinSightings int      `json:"summary_min_sightings"` // events with fewer sightings keep the best sighting's title and description
	SummaryAfter        int      `json:"summary_after"`         // new sightings since the last summary that ask for another
	SummaryEvery        Duration `json:"summary_every"`         // at most one summary per event this often
}

// Config returns the match settings m and e describe.
func (m Match) Config(e Event) match.Config {
	return match.Config{Event: e.Config(), MinCosine: m.MinCosine, JoinCosine: m.JoinCosine, PageJoinCosine: m.PageJoinCosine,
		MergeCosine: m.MergeCosine, PageMergeCosine: m.PageMergeCosine}
}

// Web configures embercast web, the Today page.
type Web struct {
	Addr          string   `json:"addr"`           // where the page is served
	SeriesWindow  Duration `json:"series_window"`  // how far back the sparklines go; read again at every start
	StripEvery    Duration `json:"strip_every"`    // how often the top strip and panels are pushed to open pages
	PublicAddr    string   `json:"public_addr"`    // a second listener for the internet (Tailscale Funnel), behind public_token; empty: none
	PublicToken   string   `json:"public_token"`   // signs visitor cookies; an old key link carries it (?key=); at least 32 characters
	PublicCookie  Duration `json:"public_cookie"`  // how long a visitor cookie lets a browser in
	NoticeVersion int      `json:"notice_version"` // the welcome notice's version; raising it shows everyone the notice again
	InviteCode    string   `json:"invite_code"`    // the invite link's code (/invite/<code>), XXXX-XXXX-XXXX; empty: no invite link
}

// Config returns the web settings w describes.
func (w Web) Config() web.Config {
	return web.Config{Addr: w.Addr, SeriesWindow: w.SeriesWindow.D(), StripEvery: w.StripEvery.D(),
		PublicAddr: w.PublicAddr, PublicToken: w.PublicToken, PublicCookie: w.PublicCookie.D(),
		NoticeVersion: w.NoticeVersion, InviteCode: w.InviteCode}
}

// Metrics configures each process's /metrics port.
type Metrics struct {
	// Ports maps a process name, the command words before any flag as the
	// log file is named, to its /metrics port. web serves /metrics on
	// web.addr instead; -metrics-addr overrides for one run.
	Ports map[string]int `json:"ports"`
}

// Watch configures embercast watch.
type Watch struct {
	Poll           Duration `json:"poll"`            // how often the logs are read
	SilentAfter    Duration `json:"silent_after"`    // a worker that wrote stats lines and then nothing for this long
	RepeatAfter    Duration `json:"repeat_after"`    // the same alert is not repeated sooner
	ReconnectBurst int      `json:"reconnect_burst"` // this many "source reconnecting" within repeat_after
	Notify         bool     `json:"notify"`          // macOS notifications; false only prints
}

// Config returns the watch settings w describes.
func (w Watch) Config() watch.Config {
	return watch.Config{SilentAfter: w.SilentAfter.D(), RepeatAfter: w.RepeatAfter.D(), ReconnectBurst: w.ReconnectBurst}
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
	Dir             string   `json:"dir"`            // -sink=file: one JSONL file per UTC day
	URLs            []string `json:"urls"`           // Jetstream hosts, the primary first
	FailoverAfter   int      `json:"failover_after"` // connections in a row delivering nothing before the next host
	Lang            string   `json:"lang"`
	MinRunes        int      `json:"min_runes"`
	MinLatin        float64  `json:"min_latin"`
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

// Embed configures work embed. The API key is not here: it comes from the
// OPENAI_API_KEY environment variable, so the config file can be shared.
type Embed struct {
	URL         string   `json:"url"`         // the OpenAI embeddings endpoint
	Model       string   `json:"model"`       //
	Dims        int      `json:"dims"`        // numbers per vector; OpenAI shortens to this
	Prefix      string   `json:"prefix"`      // put before every text; "" for OpenAI
	Batch       int      `json:"batch"`       // texts per call
	Concurrency int      `json:"concurrency"` // calls in flight
	Seen        int      `json:"seen"`        // recent texts remembered, so a repeat costs nothing
	MinRunes    int      `json:"min_runes"`   // prepared text shorter than this is dropped
	MaxRunes    int      `json:"max_runes"`   // prepared text is cut to this
	Timeout     Duration `json:"timeout"`     // one call
	FirstRetry  Duration `json:"first_retry"` // after a rate limit, 5xx or network error; doubles
	MaxRetry    Duration `json:"max_retry"`
	Price       float64  `json:"price"`     // dollars per million tokens, for the cost metric
	DailyUSD    float64  `json:"daily_usd"` // spend cap per process per UTC day; 0: no cap
}

// Cluster configures work cluster. Every field but Replay and Title maps
// onto cluster.Config.
type Cluster struct {
	Threshold    float32  `json:"threshold"`     // cosine similarity a post needs to join a cluster
	Window       Duration `json:"window"`        // posts and authors are counted over this much post time
	Bucket       Duration `json:"bucket"`        // the window drops one bucket at a time
	SingletonTTL Duration `json:"singleton_ttl"` // a cluster nobody joined is evicted after this long
	Samples      int      `json:"samples"`       // example posts kept per cluster
	MinAuthors   int      `json:"min_authors"`   // distinct authors a bursting cluster needs to rise
	Replay       Duration `json:"replay"`        // bsky.vectors read again at every start, to rebuild clusters and baselines
	Title        bool     `json:"title"`         // label rising clusters with classify

	AdultTags      []string `json:"adult_tags"`       // hashtags that mark a post as adult, lower-case, without #
	AdultShare     float64  `json:"adult_share"`      // a cluster is adult when this share of its window's posts are marked
	AdultAuthorTTL Duration `json:"adult_author_ttl"` // an author's later posts count as marked for this long after a marked post
}

// Wikiwatch configures work wikiwatch. Window to Samples map onto
// wikiwatch.Config; Burst is its own burst detector, tuned for pages. The
// User-Agent for page info is wiki.user_agent.
type Wikiwatch struct {
	Window       Duration `json:"window"`        // edits and distinct editors are counted over this much edit time
	Bucket       Duration `json:"bucket"`        // the window drops one bucket at a time
	MinEditors   int      `json:"min_editors"`   // a bursting page spikes only with this many distinct editors
	IdleTTL      Duration `json:"idle_ttl"`      // a page with no edit for this long, and not spiking, is forgotten
	Samples      int      `json:"samples"`       // newest edits carried by each spike message
	Replay       Duration `json:"replay"`        // wiki.edits read again at every start, to rebuild pages and baselines
	Summary      bool     `json:"summary"`       // fetch each spiking page's first lines from Wikipedia
	SummaryURL   string   `json:"summary_url"`   // the REST page summary endpoint; the title is appended
	FetchTimeout Duration `json:"fetch_timeout"` // one page summary request
	Burst        Burst    `json:"burst"`
}

// Config returns the wikiwatch settings w describes.
func (w Wikiwatch) Config() wikiwatch.Config {
	return wikiwatch.Config{Window: w.Window.D(), Bucket: w.Bucket.D(), MinEditors: w.MinEditors,
		IdleTTL: w.IdleTTL.D(), Samples: w.Samples}
}

// Classify configures the LLM calls. The API key is not here: it comes from
// the provider's environment variable (KeyEnv), so the file can be shared.
type Classify struct {
	Provider string   `json:"provider"` // openai | anthropic | ollama
	Model    string   `json:"model"`    //
	Timeout  Duration `json:"timeout"`  // one call
	Tries    int      `json:"tries"`    // calls per job: a failed call or an invalid reply is asked again

	// Ollama only.
	Host       string `json:"host"`        // its API; "": http://localhost:11434
	NumCtx     int    `json:"num_ctx"`     // context window in tokens; 0: Ollama's default
	Think      bool   `json:"think"`       // thinking mode (qwen3): better answers, much slower
	NoTruncate bool   `json:"no_truncate"` // a prompt longer than num_ctx is an error, not cut from the start

	DailyUSD  float64                   `json:"daily_usd"`  // no calls once today's (UTC) spend reaches this; 0: no cap
	PerMinute int                       `json:"per_minute"` // calls per minute; a call over it waits; 0: no limit
	Prices    map[string]classify.Price `json:"prices"`     // by model name, dollars per million tokens; the cap needs Model's
}

// KeyEnv names the environment variable that holds c.Provider's API key;
// "" for ollama, which needs none.
func (c Classify) KeyEnv() string {
	switch c.Provider {
	case "anthropic":
		return "ANTHROPIC_API_KEY"
	case "ollama":
		return ""
	}
	return "OPENAI_API_KEY"
}

// Classifier returns the classifier c describes, with key.
func (c Classify) Classifier(key string) (*classify.Classifier, error) {
	p, err := llm.New(llm.ProviderConfig{Provider: c.Provider, Model: c.Model, APIKey: key, Timeout: c.Timeout.D(),
		Host: c.Host, NumCtx: c.NumCtx, Think: c.Think, NoTruncate: c.NoTruncate})
	if err != nil {
		return nil, err
	}
	price := c.Prices[c.Model]
	return &classify.Classifier{LLM: p, Timeout: c.Timeout.D(), Tries: c.Tries, Budget: &classify.Budget{
		DailyUSD: c.DailyUSD, PerMinute: c.PerMinute, PriceIn: price.In, PriceOut: price.Out,
	}}, nil
}

// Burst configures the burst detector work cluster runs per cluster; it
// maps onto burst.Config.
type Burst struct {
	Bucket     Duration `json:"bucket"`      // posts are counted per bucket of post time
	Recent     int      `json:"recent"`      // closed buckets scored together
	HalfLife   Duration `json:"half_life"`   // the baseline moves half way to a new level in this long
	Floor      float64  `json:"floor"`       // lowest baseline per bucket, so a new cluster expects this many
	StartRatio float64  `json:"start_ratio"` // a burst starts at this burst score ...
	StartZ     float64  `json:"start_z"`     // ... and this z-score ...
	MinCount   int      `json:"min_count"`   // ... with at least this many posts in the recent buckets
	EndRatio   float64  `json:"end_ratio"`   // a burst ends after the burst score stays below this ...
	EndAfter   int      `json:"end_after"`   // ... for this many buckets in a row
}

// Config returns the cluster settings c describes.
func (c Cluster) Config() cluster.Config {
	return cluster.Config{
		Threshold:    c.Threshold,
		Window:       c.Window.D(),
		Bucket:       c.Bucket.D(),
		SingletonTTL: c.SingletonTTL.D(),
		Samples:      c.Samples,
		MinAuthors:   c.MinAuthors,

		AdultTags:      c.AdultTags,
		AdultShare:     c.AdultShare,
		AdultAuthorTTL: c.AdultAuthorTTL.D(),
	}
}

// burstSection is the config form of b.
func burstSection(b burst.Config) Burst {
	return Burst{
		Bucket:     Duration(b.Bucket),
		Recent:     b.Recent,
		HalfLife:   Duration(b.HalfLife),
		Floor:      b.Floor,
		StartRatio: b.StartRatio,
		StartZ:     b.StartZ,
		MinCount:   b.MinCount,
		EndRatio:   b.EndRatio,
		EndAfter:   b.EndAfter,
	}
}

// Config returns the burst settings b describes.
func (b Burst) Config() burst.Config {
	return burst.Config{
		Bucket:     b.Bucket.D(),
		Recent:     b.Recent,
		HalfLife:   b.HalfLife.D(),
		Floor:      b.Floor,
		StartRatio: b.StartRatio,
		StartZ:     b.StartZ,
		MinCount:   b.MinCount,
		EndRatio:   b.EndRatio,
		EndAfter:   b.EndAfter,
	}
}

// Source returns the reader b describes.
func (b Bsky) Source() source.Bsky {
	return source.Bsky{
		URLs:          b.URLs,
		FailoverAfter: b.FailoverAfter,
		Lang:          b.Lang,
		MinRunes:      b.MinRunes,
		MinLatin:      b.MinLatin,
		ReadTimeout:   b.ReadTimeout.D(),
		FirstRetry:    b.FirstRetry.D(),
		MaxRetry:      b.MaxRetry.D(),
		HealthyAfter:  b.HealthyAfter.D(),
		LostWarn:      b.LostWarn.D(),
		StatsEvery:    b.StatsEvery.D(),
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
			LogDir:     filepath.Join(Home(), "logs"),
			RunDir:     filepath.Join(Home(), "run"),
			ArchiveDir: filepath.Join(Home(), "data", "archive"),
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
			Dir:             filepath.Join(Home(), "data", "raw", "bsky"),
			URLs:            slices.Clone(source.JetstreamURLs),
			FailoverAfter:   source.DefaultFailoverAfter,
			Lang:            source.DefaultLang,
			MinRunes:        source.DefaultMinRunes,
			MinLatin:        source.DefaultMinLatin,
			ReadTimeout:     Duration(source.DefaultReadTimeout),
			FirstRetry:      Duration(source.DefaultFirstRetry),
			MaxRetry:        Duration(source.DefaultMaxRetry),
			HealthyAfter:    Duration(source.DefaultHealthyAfter),
			LostWarn:        Duration(source.DefaultLostWarn),
			StatsEvery:      Duration(source.DefaultStatsEvery),
			CheckpointEvery: Duration(source.DefaultCheckpointEvery),
		},
		Wiki: Wiki{
			Dir:             filepath.Join(Home(), "data", "raw", "wiki"),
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
		Embed: Embed{
			URL:         embed.OpenAIURL,
			Model:       embed.DefaultModel,
			Dims:        embed.DefaultDims,
			Batch:       embed.DefaultBatch,
			Concurrency: embed.DefaultConcurrency,
			Seen:        embed.DefaultSeen,
			MinRunes:    embed.DefaultMinRunes,
			MaxRunes:    embed.DefaultMaxRunes,
			Timeout:     Duration(embed.DefaultTimeout),
			FirstRetry:  Duration(embed.DefaultFirstRetry),
			MaxRetry:    Duration(embed.DefaultMaxRetry),
			Price:       embed.DefaultPrice,
			DailyUSD:    embed.DefaultDailyUSD,
		},
		Cluster: Cluster{
			Threshold:    cluster.DefaultThreshold,
			Window:       Duration(cluster.DefaultWindow),
			Bucket:       Duration(cluster.DefaultBucket),
			SingletonTTL: Duration(cluster.DefaultSingletonTTL),
			Samples:      cluster.DefaultSamples,
			MinAuthors:   cluster.DefaultMinAuthors,
			Replay:       Duration(cluster.DefaultReplay),
			Title:        true,

			AdultTags:      cluster.DefaultAdultTags,
			AdultShare:     cluster.DefaultAdultShare,
			AdultAuthorTTL: Duration(cluster.DefaultAdultAuthorTTL),
		},
		Burst: Burst{
			Bucket:     Duration(burst.DefaultBucket),
			Recent:     burst.DefaultRecent,
			HalfLife:   Duration(burst.DefaultHalfLife),
			Floor:      burst.DefaultFloor,
			StartRatio: burst.DefaultStartRatio,
			StartZ:     burst.DefaultStartZ,
			MinCount:   burst.DefaultMinCount,
			EndRatio:   burst.DefaultEndRatio,
			EndAfter:   burst.DefaultEndAfter,
		},
		Wikiwatch: Wikiwatch{
			Window:       Duration(wikiwatch.DefaultWindow),
			Bucket:       Duration(wikiwatch.DefaultBucket),
			MinEditors:   wikiwatch.DefaultMinEditors,
			IdleTTL:      Duration(wikiwatch.DefaultIdleTTL),
			Samples:      wikiwatch.DefaultSamples,
			Replay:       Duration(wikiwatch.DefaultReplay),
			Summary:      true,
			SummaryURL:   wikiwatch.SummaryURL,
			FetchTimeout: Duration(wikiwatch.DefaultFetchTimeout),
			Burst:        burstSection(wikiwatch.DefaultBurst()),
		},
		Event: Event{
			OpenWindow: Duration(event.DefaultOpenWindow),
			FadeAfter:  Duration(event.DefaultFadeAfter),
			CloseAfter: Duration(event.DefaultCloseAfter),
		},
		Match: Match{MinCosine: match.DefaultMinCosine, JoinCosine: match.DefaultJoinCosine,
			PageJoinCosine: match.DefaultPageJoinCosine, MergeCosine: match.DefaultMergeCosine,
			PageMergeCosine: match.DefaultPageMergeCosine, Replay: Duration(match.DefaultReplay),
			SummaryMinSightings: match.DefaultSummaryMinSightings, SummaryAfter: match.DefaultSummaryAfter,
			SummaryEvery: Duration(match.DefaultSummaryEvery)},
		Web: Web{
			Addr:          web.DefaultAddr,
			SeriesWindow:  Duration(web.DefaultSeriesWindow),
			StripEvery:    Duration(web.DefaultStripEvery),
			PublicCookie:  Duration(web.DefaultPublicCookie),
			NoticeVersion: web.DefaultNoticeVersion,
		},
		Metrics: Metrics{Ports: map[string]int{
			"read bsky": 9101, "read wiki": 9102,
			"work embed": 9103, "work cluster": 9104, "work wikiwatch": 9105, "work match": 9106,
			"work archive bsky.posts": 9107, "work archive llm.calls": 9108, "work archive wiki.edits": 9109,
			"watch": 9110,
		}},
		Watch: Watch{
			Poll:           Duration(watch.DefaultPoll),
			SilentAfter:    Duration(watch.DefaultSilentAfter),
			RepeatAfter:    Duration(watch.DefaultRepeatAfter),
			ReconnectBurst: watch.DefaultReconnectBurst,
			Notify:         true,
		},
		Classify: Classify{
			Provider: classify.DefaultProvider,
			Model:    classify.DefaultModel,
			Timeout:  Duration(classify.DefaultTimeout),
			Tries:    classify.DefaultTries,

			NumCtx:     classify.DefaultNumCtx,
			NoTruncate: true,

			DailyUSD:  classify.DefaultDailyUSD,
			PerMinute: classify.DefaultPerMinute,
			Prices:    classify.DefaultPrices(),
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
	for _, p := range []*string{&cfg.Paths.LogDir, &cfg.Paths.RunDir, &cfg.Paths.ArchiveDir, &cfg.Bsky.Dir, &cfg.Wiki.Dir} {
		*p = expandHome(*p)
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
	if len(b.URLs) == 0 {
		bad("bsky.urls", "empty")
	}
	for _, u := range b.URLs {
		if !strings.HasPrefix(u, "wss://") && !strings.HasPrefix(u, "ws://") {
			bad("bsky.urls", "%q is not a ws:// or wss:// URL", u)
		}
	}
	if b.FailoverAfter < 1 {
		bad("bsky.failover_after", "%d is below 1", b.FailoverAfter)
	}
	if b.Lang == "" {
		bad("bsky.lang", "empty")
	}
	if b.MinRunes < 1 {
		bad("bsky.min_runes", "%d is below 1", b.MinRunes)
	}
	if b.MinLatin <= 0 || b.MinLatin > 1 {
		bad("bsky.min_latin", "%g is not above 0 and at most 1", b.MinLatin)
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

	e := c.Embed
	if !strings.HasPrefix(e.URL, "https://") && !strings.HasPrefix(e.URL, "http://") {
		bad("embed.url", "%q is not an http:// or https:// URL", e.URL)
	}
	if e.Model == "" {
		bad("embed.model", "empty")
	}
	for _, n := range []struct {
		key string
		v   int
	}{
		{"embed.dims", e.Dims},
		{"embed.batch", e.Batch},
		{"embed.concurrency", e.Concurrency},
		{"embed.min_runes", e.MinRunes},
		{"embed.max_runes", e.MaxRunes},
	} {
		if n.v < 1 {
			bad(n.key, "%d is below 1", n.v)
		}
	}
	if e.Batch > 2048 {
		bad("embed.batch", "%d is above OpenAI's 2048 inputs per call", e.Batch)
	}
	if e.Seen < 0 {
		bad("embed.seen", "%d is negative", e.Seen)
	}
	if e.MaxRunes < e.MinRunes {
		bad("embed.max_runes", "%d is below min_runes %d", e.MaxRunes, e.MinRunes)
	}
	for _, d := range []struct {
		key string
		v   Duration
	}{
		{"embed.timeout", e.Timeout},
		{"embed.first_retry", e.FirstRetry},
		{"embed.max_retry", e.MaxRetry},
	} {
		if d.v <= 0 {
			bad(d.key, "%s is not positive", d.v)
		}
	}
	if e.MaxRetry < e.FirstRetry {
		bad("embed.max_retry", "%s is below first_retry %s", e.MaxRetry, e.FirstRetry)
	}
	if e.Price < 0 {
		bad("embed.price", "%g is negative", e.Price)
	}
	if e.DailyUSD < 0 {
		bad("embed.daily_usd", "%g is negative", e.DailyUSD)
	}

	if err := c.Cluster.Config().Validate(); err != nil {
		bad("cluster", "%v", err)
	}
	if c.Cluster.Replay < 0 {
		bad("cluster.replay", "%s is negative", c.Cluster.Replay)
	}
	if err := c.Burst.Config().Validate(); err != nil {
		bad("burst", "%v", err)
	}

	ww := c.Wikiwatch
	if err := ww.Config().Validate(); err != nil {
		bad("wikiwatch", "%v", err)
	}
	if ww.Replay < 0 {
		bad("wikiwatch.replay", "%s is negative", ww.Replay)
	}
	if !strings.HasPrefix(ww.SummaryURL, "https://") && !strings.HasPrefix(ww.SummaryURL, "http://") {
		bad("wikiwatch.summary_url", "%q is not an http:// or https:// URL", ww.SummaryURL)
	}
	if ww.FetchTimeout <= 0 {
		bad("wikiwatch.fetch_timeout", "%s is not positive", ww.FetchTimeout)
	}
	if err := ww.Burst.Config().Validate(); err != nil {
		bad("wikiwatch.burst", "%v", err)
	}

	for _, d := range []struct {
		key string
		v   Duration
	}{
		{"watch.poll", c.Watch.Poll}, {"watch.silent_after", c.Watch.SilentAfter}, {"watch.repeat_after", c.Watch.RepeatAfter},
	} {
		if d.v <= 0 {
			bad(d.key, "%s is not positive", d.v)
		}
	}
	if err := c.Web.Config().Validate(); err != nil {
		bad("web", "%v", err)
	}
	byPort := map[int]string{}
	for name, p := range c.Metrics.Ports {
		if p < 1 || p > 65535 {
			bad("metrics.ports", "%q: %d is not a port", name, p)
		}
		if other, ok := byPort[p]; ok {
			bad("metrics.ports", "%q and %q share port %d", min(name, other), max(name, other), p)
		}
		byPort[p] = name
	}
	if c.Watch.ReconnectBurst < 1 {
		bad("watch.reconnect_burst", "%d is below 1", c.Watch.ReconnectBurst)
	}

	if err := c.Event.Config().Validate(); err != nil {
		bad("event", "%v", err)
	}
	if m := c.Match.MinCosine; m <= 0 || m > 1 {
		bad("match.min_cosine", "%g is not in (0, 1]", m)
	}
	if j := c.Match.JoinCosine; j < c.Match.MinCosine || j > 1 {
		bad("match.join_cosine", "%g is not in [match.min_cosine, 1]", j)
	}
	if j := c.Match.PageJoinCosine; j < c.Match.MinCosine || j > 1 {
		bad("match.page_join_cosine", "%g is not in [match.min_cosine, 1]", j)
	}
	if j := c.Match.MergeCosine; j < c.Match.MinCosine || j > 1 {
		bad("match.merge_cosine", "%g is not in [match.min_cosine, 1]", j)
	}
	if j := c.Match.PageMergeCosine; j < c.Match.MinCosine || j > 1 {
		bad("match.page_merge_cosine", "%g is not in [match.min_cosine, 1]", j)
	}
	if c.Match.Replay < 0 {
		bad("match.replay", "%s is negative", c.Match.Replay)
	}
	if c.Match.SummaryMinSightings < 1 {
		bad("match.summary_min_sightings", "%d is below 1", c.Match.SummaryMinSightings)
	}
	if c.Match.SummaryAfter < 1 {
		bad("match.summary_after", "%d is below 1", c.Match.SummaryAfter)
	}
	if c.Match.SummaryEvery <= 0 {
		bad("match.summary_every", "%s is not positive", c.Match.SummaryEvery)
	}

	k := c.Classify
	if k.Provider != "openai" && k.Provider != "anthropic" && k.Provider != "ollama" {
		bad("classify.provider", "%q is not openai|anthropic|ollama", k.Provider)
	}
	if k.NumCtx < 0 {
		bad("classify.num_ctx", "%d is negative", k.NumCtx)
	}
	if k.Model == "" {
		bad("classify.model", "empty")
	}
	if k.Timeout <= 0 {
		bad("classify.timeout", "%s is not positive", k.Timeout)
	}
	if k.Tries < 1 {
		bad("classify.tries", "%d is below 1", k.Tries)
	}
	for _, n := range []struct {
		key string
		v   float64
	}{
		{"classify.daily_usd", k.DailyUSD}, {"classify.per_minute", float64(k.PerMinute)},
	} {
		if n.v < 0 {
			bad(n.key, "%v is negative", n.v)
		}
	}
	for m, p := range k.Prices {
		if p.In < 0 || p.Out < 0 {
			bad("classify.prices", "%s has a negative price", m)
		}
	}
	// Without the model's price the spend stays 0 and the cap never holds. A
	// local model costs nothing, so there is nothing to cap.
	if p, ok := k.Prices[k.Model]; k.Provider != "ollama" && k.DailyUSD > 0 && (!ok || p.In+p.Out == 0) {
		bad("classify.prices", "no price for model %q, so daily_usd cannot be enforced: add it, or set daily_usd to 0", k.Model)
	}
	return errors.Join(errs...)
}

// NeedsKey reports whether e.URL is OpenAI's, which needs OPENAI_API_KEY; a
// local OpenAI-compatible server (Ollama, MLX) needs none.
func (e Embed) NeedsKey() bool { return strings.Contains(e.URL, "api.openai.com") }

// OpenAI returns the client e describes, with key.
func (e Embed) OpenAI(key string) *embed.OpenAI {
	return &embed.OpenAI{
		URL:        e.URL,
		Key:        key,
		Model:      e.Model,
		Dims:       e.Dims,
		Prefix:     e.Prefix,
		Timeout:    e.Timeout.D(),
		FirstRetry: e.FirstRetry.D(),
		MaxRetry:   e.MaxRetry.D(),
		Price:      e.Price,
		DailyUSD:   e.DailyUSD,
	}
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
