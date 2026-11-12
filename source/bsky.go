// Package source reads the external streams and turns them into bus
// messages. Each source has its own loop for now; what they share gets
// pulled out once there are two of them to compare.
package source

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/coder/websocket"
	"github.com/jrniemiec/embercast/bus"
	"github.com/jrniemiec/embercast/internal/elog"
)

// JetstreamURL is the public Jetstream endpoint.
//
// Checked against the live service on 2026-11-10: `?cursor=N` resumes at
// event N itself, and the cursor is global — jetstream2 returns the same
// events for the same cursor — so any host can resume another's position.
// The replay window was about 38 hours; a cursor older than that silently
// starts at the oldest event Jetstream still has.
const JetstreamURL = "wss://jetstream1.us-east.bsky.network/subscribe"

// Defaults for the Bsky fields, which the config file can change. Starting
// values: the stats line counts every drop by reason, so these get tuned from
// a night of data, not guessed.
const (
	DefaultLang         = "en"
	DefaultMinRunes     = 32               // shorter posts rarely say what happened
	DefaultReadTimeout  = 30 * time.Second // silence this long means the connection is dead
	DefaultFirstRetry   = time.Second
	DefaultMaxRetry     = time.Minute
	DefaultHealthyAfter = time.Minute      // a connection up this long resets the retry delay
	DefaultLostWarn     = 10 * time.Second // a resume skipping more than this of the stream lost data
	DefaultStatsEvery   = time.Minute
)

// maxSkew is how far createdAt may be from arrival before it is not trusted.
// Not configurable: it guards the time windows downstream, not this reader.
const maxSkew = time.Hour

// Drop reasons, as they appear in the stats line.
const (
	dropBadJSON   = "bad json"
	dropNotCreate = "not a create"
	dropNoLang    = "no lang"
	dropOtherLang = "other language"
	dropShort     = "too short"
)

// Bsky reads Bluesky posts from Jetstream. Every zero field takes its
// default: JetstreamURL, or the Default constant of the same name.
type Bsky struct {
	URL          string
	Lang         string        // the declared language to keep; "en" also keeps "en-US", "en-GB"
	MinRunes     int           // shorter posts are dropped
	ReadTimeout  time.Duration // silence this long means the connection is dead
	FirstRetry   time.Duration // the first reconnect delay; it doubles up to MaxRetry
	MaxRetry     time.Duration
	HealthyAfter time.Duration // a connection up this long resets the retry delay
	LostWarn     time.Duration // a resume losing more than this logs a WARN
	StatsEvery   time.Duration // how often the stats line is written
}

// withDefaults returns b with every zero field set to its default.
func (b Bsky) withDefaults() Bsky {
	if b.URL == "" {
		b.URL = JetstreamURL
	}
	if b.Lang == "" {
		b.Lang = DefaultLang
	}
	if b.MinRunes == 0 {
		b.MinRunes = DefaultMinRunes
	}
	if b.ReadTimeout == 0 {
		b.ReadTimeout = DefaultReadTimeout
	}
	if b.FirstRetry == 0 {
		b.FirstRetry = DefaultFirstRetry
	}
	if b.MaxRetry == 0 {
		b.MaxRetry = DefaultMaxRetry
	}
	if b.HealthyAfter == 0 {
		b.HealthyAfter = DefaultHealthyAfter
	}
	if b.LostWarn == 0 {
		b.LostWarn = DefaultLostWarn
	}
	if b.StatsEvery == 0 {
		b.StatsEvery = DefaultStatsEvery
	}
	return b
}

// Emit receives each post that passed the filter, with the cursor and
// time_us of its Jetstream event. The caller saves both once the post is
// safely written, and passes them back to Run after a restart.
type Emit func(p bus.Post, cursor, timeUS int64) error

// Run reads posts from cursor onwards — 0 means the live edge — and calls
// emit for each one, reconnecting whenever the connection drops. timeUS is
// the saved cursor's time_us, 0 if unknown; it is compared with the first
// event after the cursor to detect data lost past the replay window. Run
// returns nil when ctx is cancelled, and the error when emit fails: a sink
// that cannot write is not fixed by reconnecting.
func (b *Bsky) Run(ctx context.Context, cursor, timeUS int64, emit Emit) error {
	log := elog.Default().With(elog.Source, "bsky")
	st := newStats()
	defer st.write(log)

	cfg := b.withDefaults()
	pos := position{cursor, timeUS}
	delay := cfg.FirstRetry
	for {
		started := time.Now()
		c, _, err := websocket.Dial(ctx, cfg.endpoint(pos.cursor), nil)
		if err != nil {
			err = fmt.Errorf("dial: %w", err)
		} else {
			c.SetReadLimit(1 << 20) // the default 32 KB is smaller than some posts with embeds
			if pos.cursor == 0 {
				log.Info(elog.MsgConnected, elog.Cursor, "live")
			}
			err = readLoop(ctx, c, &cfg, &pos, emit, log, st)
			c.CloseNow()
		}
		if ctx.Err() != nil {
			return nil
		}
		var se sinkError
		if errors.As(err, &se) {
			return se.err
		}

		if time.Since(started) >= cfg.HealthyAfter {
			delay = cfg.FirstRetry
		}
		log.Warn(elog.MsgDisconnected, elog.Err, err.Error(), elog.Cursor, pos.cursor)
		log.Info(elog.MsgReconnecting, "in", delay.String())
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(delay):
		}
		delay = min(2*delay, cfg.MaxRetry)
	}
}

// sinkError marks an error from emit, so Run stops instead of reconnecting.
type sinkError struct{ err error }

func (e sinkError) Error() string { return "emit: " + e.err.Error() }

// position is the last event read: where a reconnect resumes.
type position struct {
	cursor, timeUS int64
}

// readLoop reads events from one connection until it fails. *pos advances
// past every event read, kept or dropped, so a reconnect does not re-read
// events the filter already rejected. b has its defaults filled in.
func readLoop(ctx context.Context, c *websocket.Conn, b *Bsky, pos *position, emit Emit, log *elog.Logger, st *stats) error {
	resuming := pos.cursor != 0
	for {
		rctx, cancel := context.WithTimeout(ctx, b.ReadTimeout)
		_, data, err := c.Read(rctx)
		cancel()
		if err != nil {
			return fmt.Errorf("read: %w", err)
		}

		var ev jetstreamEvent
		if err := json.Unmarshal(data, &ev); err != nil {
			st.drop(dropBadJSON)
			continue
		}
		// Resuming at N re-sends event N, which was handled last time.
		if ev.Cursor <= pos.cursor {
			continue
		}
		if resuming {
			var saved time.Time
			if pos.timeUS != 0 {
				saved = time.UnixMicro(pos.timeUS)
			}
			logResumed(log, pos.cursor, saved, time.UnixMicro(ev.TimeUS), b.LostWarn)
			resuming = false
		}

		st.read++
		p, reason, clamped := toPost(ev, b.Lang, b.MinRunes)
		if reason != "" {
			st.drop(reason)
			if elog.IsTrace() {
				elog.TraceSample(elog.MsgItemDropped, elog.Source, "bsky", elog.Cursor, ev.Cursor, elog.Reason, reason)
			}
		} else {
			if elog.IsTrace() {
				elog.TraceSample(elog.MsgItemRead, elog.Source, "bsky", elog.Cursor, ev.Cursor,
					"uri", p.URI, "lang", p.Lang, "text", p.Text)
			}
			if err := emit(p, ev.Cursor, ev.TimeUS); err != nil {
				return sinkError{err}
			}
			st.kept++
			if clamped {
				st.clamped++
			}
		}
		*pos = position{ev.Cursor, ev.TimeUS}

		if time.Since(st.since) >= b.StatsEvery {
			st.write(log)
		}
	}
}

// logResumed reports the first event after a resume, for any source. Gap is
// how far behind live the stream picks up again: seconds after a clean
// restart, hours after the laptop slept. Lost is the stretch of stream
// skipped between saved (the time of the cursor's event, zero if unknown)
// and first: near zero within the replay window, and the size of the hole
// when the cursor had already fallen out of it. Lost above lostWarn is a
// WARN.
func logResumed(log *elog.Logger, cursor any, saved, first time.Time, lostWarn time.Duration) {
	gap := time.Since(first).Round(time.Second)
	if saved.IsZero() {
		log.Info(elog.MsgResumed, elog.Cursor, cursor, elog.Gap, gap.String())
		return
	}
	lost := first.Sub(saved).Round(time.Second)
	args := []any{elog.Cursor, cursor, elog.Gap, gap.String(), elog.Lost, lost.String()}
	if lost > lostWarn {
		log.Warn(elog.MsgResumed, args...)
		return
	}
	log.Info(elog.MsgResumed, args...)
}

func (b *Bsky) endpoint(cursor int64) string {
	base := b.URL
	if base == "" {
		base = JetstreamURL
	}
	q := url.Values{"wantedCollections": {"app.bsky.feed.post"}}
	if cursor > 0 {
		q.Set("cursor", strconv.FormatInt(cursor, 10))
	}
	return base + "?" + q.Encode()
}

// jetstreamEvent is one item on the stream. "Event" is Jetstream's own term;
// each arrives as one WebSocket message. Named with the Jetstream prefix
// because unqualified "event" means embercast's joined story (SPEC section 0).
// Reduced to the fields embercast reads. Besides commits the stream carries
// identity and account events, which have no Commit.
type jetstreamEvent struct {
	DID    string  `json:"did"`
	TimeUS int64   `json:"time_us"` // when Jetstream saw it
	Cursor int64   `json:"cursor"`  // the resume position
	Kind   string  `json:"kind"`    // commit | identity | account
	Commit *commit `json:"commit"`
}

type commit struct {
	Operation  string  `json:"operation"` // create | update | delete
	Collection string  `json:"collection"`
	RKey       string  `json:"rkey"`
	Record     *record `json:"record"` // absent on delete
}

type record struct {
	Text      string   `json:"text"`
	CreatedAt string   `json:"createdAt"`
	Langs     []string `json:"langs"`
	Reply     *struct {
		Parent struct {
			URI string `json:"uri"`
		} `json:"parent"`
	} `json:"reply"`
}

// toPost applies the filter and builds the post. It returns the drop reason
// when the event is rejected, and clamped when createdAt was not trusted.
// Posts shorter than minRunes are dropped.
func toPost(ev jetstreamEvent, lang string, minRunes int) (p bus.Post, drop string, clamped bool) {
	if ev.Kind != "commit" || ev.Commit == nil || ev.Commit.Operation != "create" || ev.Commit.Record == nil {
		return bus.Post{}, dropNotCreate, false
	}
	r := ev.Commit.Record
	if len(r.Langs) == 0 {
		return bus.Post{}, dropNoLang, false
	}
	if !hasLang(r.Langs, lang) {
		return bus.Post{}, dropOtherLang, false
	}
	text := strings.TrimSpace(r.Text)
	if utf8.RuneCountInString(text) < minRunes {
		return bus.Post{}, dropShort, false
	}

	at, clamped := eventTime(r.CreatedAt, ev.TimeUS)
	p = bus.Post{
		V:      bus.PostV,
		At:     at,
		URI:    "at://" + ev.DID + "/app.bsky.feed.post/" + ev.Commit.RKey,
		Author: ev.DID,
		Text:   text,
		Lang:   r.Langs,
	}
	if r.Reply != nil {
		p.ReplyTo = r.Reply.Parent.URI
	}
	return p, "", clamped
}

// hasLang reports whether any declared language is want, with or without a
// region: for "en", "en", "en-US" and "en-GB" all count. Tags are compared
// ignoring case, as BCP 47 language tags are.
func hasLang(langs []string, want string) bool {
	want = strings.ToLower(want)
	for _, l := range langs {
		l = strings.ToLower(l)
		if l == want || strings.HasPrefix(l, want+"-") {
			return true
		}
	}
	return false
}

// eventTime is the post's event time. createdAt is set by the client and is
// sometimes wrong — 1970, or next year — which would break every time window
// downstream, so when it is unparseable or more than maxSkew from when
// Jetstream saw the post, the arrival time is used instead.
func eventTime(createdAt string, timeUS int64) (t time.Time, clamped bool) {
	seen := time.UnixMicro(timeUS).UTC()
	t, err := time.Parse(time.RFC3339Nano, createdAt)
	if err != nil || t.Sub(seen).Abs() > maxSkew {
		return seen, true
	}
	return t.UTC(), false
}

// stats counts one interval for the stats line. With metrics postponed, this
// line is the only record of volume and of what the filter throws away.
type stats struct {
	read, kept, clamped int
	dropped             map[string]int
	since               time.Time
}

func newStats() *stats { return &stats{dropped: map[string]int{}, since: time.Now()} }

func (s *stats) drop(reason string) { s.dropped[reason]++ }

func (s *stats) write(log *elog.Logger) {
	log.Info(elog.MsgStats,
		"read", s.read,
		"kept", s.kept,
		"clamped", s.clamped,
		elog.Dropped, s.dropped,
		elog.Took, time.Since(s.since).Round(time.Second).String())
	*s = *newStats()
}
