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
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/coder/websocket"
	"github.com/jrniemiec/embercast/bus"
	"github.com/jrniemiec/embercast/internal/elog"
)

// JetstreamURLs are the public Jetstream hosts, in the order read tries
// them: us-west first, the region nearest the machine this runs on.
//
// Checked against the live service on 2026-11-10: `?cursor=N` resumes at
// event N itself. The replay window was about 38 hours; a cursor older than
// that silently starts at the oldest event Jetstream still has.
//
// Checked on 2026-11-14: a cursor is shared by the two hosts of one region,
// but us-east and us-west number events differently, so an east cursor on a
// west host starts at the oldest event. Every host also takes a time_us as
// the cursor and starts at the first event at or after it; that is what a
// resume on another host uses (see endpoint).
var JetstreamURLs = []string{
	"wss://jetstream1.us-west.bsky.network/subscribe",
	"wss://jetstream2.us-west.bsky.network/subscribe",
	"wss://jetstream1.us-east.bsky.network/subscribe",
	"wss://jetstream2.us-east.bsky.network/subscribe",
}

// Defaults for the Bsky fields, which the config file can change. Starting
// values: the stats line counts every drop by reason, so these get tuned from
// a night of data, not guessed.
const (
	DefaultLang         = "en"
	DefaultMinRunes     = 32               // shorter posts rarely say what happened
	DefaultMinLatin     = 0.5              // share of a post's letters that must be Latin
	DefaultReadTimeout  = 30 * time.Second // silence this long means the connection is dead
	DefaultFirstRetry   = time.Second
	DefaultMaxRetry     = time.Minute
	DefaultHealthyAfter = time.Minute      // a connection up this long resets the retry delay
	DefaultLostWarn     = 10 * time.Second // a resume skipping more than this of the stream lost data
	DefaultStatsEvery   = time.Minute

	// DefaultFailoverAfter is how many connections in a row may fail —
	// deliver nothing, or stall within HealthyAfter — before read moves to
	// the next host: about 2 minutes with the default timeout and retries.
	// On 2026-11-13 jetstream1.us-east accepted every connection and sent
	// nothing for 5h40m.
	DefaultFailoverAfter = 3
)

// switchRollback is how far before the last event a resume on another host
// starts. Hosts stamp time_us when they receive an event, so one post's
// time_us differs between them (by 92 ms between regions when checked); the
// posts re-read are removed downstream by URI.
const switchRollback = 10 * time.Second

// maxSkew is how far createdAt may be from arrival before it is not trusted.
// Not configurable: it guards the time windows downstream, not this reader.
const maxSkew = time.Hour

// behindAfter is how many posts in a row older than maxSkew, none kept in
// between, mark the host as behind: it serves old posts as new, and read
// moves to the next host. A healthy host sends about one such post a minute
// (a backdated import); on 2026-11-29 jetstream1.us-west fell 7 to 12 hours
// behind and served only old posts for 23 hours.
const behindAfter = 200

// errBehind ends a connection to a host that is behind.
var errBehind = errors.New("host is behind: only posts older than " + maxSkew.String())

// Drop reasons, as they appear in the stats line.
const (
	dropBadJSON   = "bad json"
	dropNotCreate = "not a create"
	dropNoLang    = "no lang"
	dropOtherLang = "other language"
	dropShort     = "too short"
	dropScript    = "other script"
	dropTooOld    = "too old"
)

// Bsky reads Bluesky posts from Jetstream. Every zero field takes its
// default: JetstreamURLs, or the Default constant of the same name.
type Bsky struct {
	URLs          []string      // hosts, tried in order; the first is the primary
	FailoverAfter int           // connections in a row delivering nothing before moving to the next host
	Lang          string        // the declared language to keep; "en" also keeps "en-US", "en-GB"
	MinRunes      int           // shorter posts are dropped
	MinLatin      float64       // share of letters that must be Latin, 0 to 1: a post declared English but written in Cyrillic, CJK, ... is dropped
	ReadTimeout   time.Duration // silence this long means the connection is dead
	FirstRetry    time.Duration // the first reconnect delay; it doubles up to MaxRetry
	MaxRetry      time.Duration
	HealthyAfter  time.Duration // a connection up this long resets the retry delay
	LostWarn      time.Duration // a resume losing more than this logs a WARN
	StatsEvery    time.Duration // how often the stats line is written
}

// withDefaults returns b with every zero field set to its default.
func (b Bsky) withDefaults() Bsky {
	if len(b.URLs) == 0 {
		b.URLs = JetstreamURLs
	}
	if b.FailoverAfter == 0 {
		b.FailoverAfter = DefaultFailoverAfter
	}
	if b.Lang == "" {
		b.Lang = DefaultLang
	}
	if b.MinRunes == 0 {
		b.MinRunes = DefaultMinRunes
	}
	if b.MinLatin == 0 {
		b.MinLatin = DefaultMinLatin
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

// Emit receives each post that passed the filter, with the position of its
// Jetstream event. The caller saves it once the post is safely written, and
// passes it back to Run after a restart.
type Emit func(p bus.Post, at BskyCursor) error

// Run reads posts after from — the zero cursor means the live edge — and
// calls emit for each one, reconnecting whenever the connection drops.
// from.TimeUS is compared with the first event read to detect data lost
// past the replay window.
//
// Run starts on the first host. After FailoverAfter connections in a row
// fail — refused, silent, or stalled before HealthyAfter — it moves to the
// next host, wrapping around, and stays there until that one fails too. A
// host that is behind (behindAfter) is left at once.
//
// Run returns nil when ctx is cancelled, and the error when emit fails: a
// sink that cannot write is not fixed by reconnecting.
func (b *Bsky) Run(ctx context.Context, from BskyCursor, emit Emit) error {
	log := elog.Default().With(elog.Source, "bsky")
	st := newStats("bsky")
	defer st.write(log)

	cfg := b.withDefaults()
	pos := from
	host, failures := 0, 0
	delay := cfg.FirstRetry
	for {
		u := cfg.URLs[host]
		hlog := log.With("url", u)
		endpoint, exact := cfg.endpoint(u, pos)
		started := time.Now()
		n := 0
		c, _, err := websocket.Dial(ctx, endpoint, nil)
		if err != nil {
			err = fmt.Errorf("dial: %w", err)
		} else {
			c.SetReadLimit(1 << 20) // the default 32 KB is smaller than some posts with embeds
			connected.WithLabelValues("bsky").Set(1)
			if pos == (BskyCursor{}) {
				hlog.Info(elog.MsgConnected, elog.Cursor, "live")
			}
			n, err = readLoop(ctx, c, &cfg, u, exact, &pos, emit, hlog, st)
			c.CloseNow()
			connected.WithLabelValues("bsky").Set(0)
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
		hlog.Warn(elog.MsgDisconnected, elog.Err, err.Error(), elog.Cursor, pos.Cursor)
		reconnectsTotal.WithLabelValues("bsky").Inc()

		// A connection fails the host if it delivered nothing, or if it
		// stalled before it was healthy: a host that sends a few seconds and
		// then goes quiet, over and over, falls further behind each time.
		// Jetstream's routine disconnects come after minutes, and end with
		// a close, not a timeout.
		stalled := time.Since(started) < cfg.HealthyAfter && errors.Is(err, context.DeadlineExceeded)
		switch {
		case errors.Is(err, errBehind):
			failures = cfg.FailoverAfter
		case n > 0 && !stalled:
			failures = 0
		default:
			failures++
		}
		if failures >= cfg.FailoverAfter && len(cfg.URLs) > 1 {
			next := (host + 1) % len(cfg.URLs)
			hlog.Warn(elog.MsgFailover, "to", cfg.URLs[next], "failures", failures)
			host, failures, delay = next, 0, cfg.FirstRetry
		}
		hlog.Info(elog.MsgReconnecting, "in", delay.String())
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

// readLoop reads events from one connection to host u until it fails, and
// returns how many new events it read. *pos advances past every event read,
// kept or dropped, so a reconnect does not re-read events the filter already
// rejected. exact says the connection resumed at pos's own cursor, which
// Jetstream sends again. b has its defaults filled in.
func readLoop(ctx context.Context, c *websocket.Conn, b *Bsky, u string, exact bool, pos *BskyCursor, emit Emit, log *elog.Logger, st *stats) (int, error) {
	resuming := *pos != (BskyCursor{})
	n := 0
	old := 0 // posts too old in a row
	for {
		rctx, cancel := context.WithTimeout(ctx, b.ReadTimeout)
		_, data, err := c.Read(rctx)
		cancel()
		if err != nil {
			return n, fmt.Errorf("read: %w", err)
		}

		var ev jetstreamEvent
		if err := json.Unmarshal(data, &ev); err != nil {
			st.drop(dropBadJSON)
			continue
		}
		// Resuming at N re-sends event N, which was handled last time. Only
		// on the host that numbered it: another host's cursors are not
		// comparable.
		if exact && ev.Cursor <= pos.Cursor {
			continue
		}
		n++
		if resuming {
			var saved time.Time
			if pos.TimeUS != 0 {
				saved = time.UnixMicro(pos.TimeUS)
			}
			logResumed(log, "bsky", pos.Cursor, saved, time.UnixMicro(ev.TimeUS), b.LostWarn)
			resuming = false
		}

		st.readOne(time.UnixMicro(ev.TimeUS))
		p, reason, clamped := toPost(ev, b.Lang, b.MinRunes, b.MinLatin)
		switch reason {
		case "":
			old = 0
		case dropTooOld:
			if old++; old >= behindAfter {
				*pos = BskyCursor{ev.Cursor, ev.TimeUS, u}
				st.drop(reason)
				return n, errBehind
			}
		}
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
			if err := emit(p, BskyCursor{ev.Cursor, ev.TimeUS, u}); err != nil {
				return n, sinkError{err}
			}
			st.keep()
			if clamped {
				st.clamp()
			}
		}
		*pos = BskyCursor{ev.Cursor, ev.TimeUS, u}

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
func logResumed(log *elog.Logger, src string, cursor any, saved, first time.Time, lostWarn time.Duration) {
	gap := time.Since(first).Round(time.Second)
	if saved.IsZero() {
		log.Info(elog.MsgResumed, elog.Cursor, cursor, elog.Gap, gap.String())
		return
	}
	lost := first.Sub(saved).Round(time.Second)
	args := []any{elog.Cursor, cursor, elog.Gap, gap.String(), elog.Lost, lost.String()}
	if lost > lostWarn {
		lostSecondsTotal.WithLabelValues(src).Add(lost.Seconds())
		log.Warn(elog.MsgResumed, args...)
		return
	}
	log.Info(elog.MsgResumed, args...)
}

// endpoint returns the URL to dial on host u to resume after at, and
// whether the resume is exact. On the host at came from, it resumes at the
// cursor itself. On any other host — after a failover, or a restart that
// saved a cursor elsewhere — the cursor means nothing, so it resumes by time:
// at.TimeUS less switchRollback, which re-reads a few seconds of posts
// rather than skip any.
func (b *Bsky) endpoint(u string, at BskyCursor) (string, bool) {
	q := url.Values{"wantedCollections": {"app.bsky.feed.post"}}
	exact := false
	switch {
	case at.Cursor > 0 && at.URL == u:
		q.Set("cursor", strconv.FormatInt(at.Cursor, 10))
		exact = true
	case at.TimeUS > 0:
		q.Set("cursor", strconv.FormatInt(at.TimeUS-switchRollback.Microseconds(), 10))
	case at.Cursor > 0: // no time to go by: the cursor is the best there is
		q.Set("cursor", strconv.FormatInt(at.Cursor, 10))
		exact = true
	}
	return u + "?" + q.Encode(), exact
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
	Embed  *recordEmbed `json:"embed"`
	Facets []struct {
		Features []struct {
			Type string `json:"$type"`
			URI  string `json:"uri"`
			Tag  string `json:"tag"`
		} `json:"features"`
	} `json:"facets"`
	Tags []string `json:"tags"` // extra hashtags not in the text
	// Self-labels (com.atproto.label.defs#selfLabels): what the author
	// marked the post as, e.g. porn or graphic-media.
	Labels *struct {
		Values []struct {
			Val string `json:"val"`
		} `json:"values"`
	} `json:"labels"`
}

// tags returns the post's hashtags, from the text's tag facets and then the
// record's extra tags: lower-cased, without the leading # or repeats.
func (r *record) tags() []string {
	var out []string
	add := func(t string) {
		t = strings.ToLower(strings.TrimPrefix(strings.TrimSpace(t), "#"))
		if t != "" && !slices.Contains(out, t) {
			out = append(out, t)
		}
	}
	for _, f := range r.Facets {
		for _, x := range f.Features {
			if x.Type == facetTag {
				add(x.Tag)
			}
		}
	}
	for _, t := range r.Tags {
		add(t)
	}
	return out
}

// labels returns the post's self-labels, without empty values or repeats.
func (r *record) labels() []string {
	if r.Labels == nil {
		return nil
	}
	var out []string
	for _, v := range r.Labels.Values {
		if v.Val != "" && !slices.Contains(out, v.Val) {
			out = append(out, v.Val)
		}
	}
	return out
}

// recordEmbed is a post's embed, reduced to its link card: an external embed
// has it directly, a quote with media (recordWithMedia) under media.
type recordEmbed struct {
	External *external `json:"external"`
	Media    *struct {
		External *external `json:"external"`
	} `json:"media"`
}

type external struct {
	URI         string `json:"uri"`
	Title       string `json:"title"`
	Description string `json:"description"`
}

const (
	facetLink = "app.bsky.richtext.facet#link"
	facetTag  = "app.bsky.richtext.facet#tag"
)

// card returns the post's link card, or nil.
func (r *record) card() *bus.Card {
	if r.Embed == nil {
		return nil
	}
	x := r.Embed.External
	if x == nil && r.Embed.Media != nil {
		x = r.Embed.Media.External
	}
	if x == nil || x.URI == "" || gifHost(x.URI) {
		return nil
	}
	return &bus.Card{URL: x.URI, Title: strings.TrimSpace(x.Title), Description: strings.TrimSpace(x.Description)}
}

// gifHosts serve the GIFs Bluesky's GIF picker posts as link cards: a
// reaction, not a share, titled by the GIF ("Scooby Doo's Fred Humping Air
// Vent"). Their cards are ignored, so they neither keep a short post nor
// name a cluster.
var gifHosts = []string{"tenor.com", "klipy.com", "giphy.com"}

func gifHost(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil {
		return false
	}
	h := u.Hostname()
	for _, g := range gifHosts {
		if h == g || strings.HasSuffix(h, "."+g) {
			return true
		}
	}
	return false
}

// links returns the full URLs the text links to, in order, without repeats.
// The text itself often shows them shortened ("nytimes.com/2026/11/...").
func (r *record) links() []string {
	var out []string
	for _, f := range r.Facets {
		for _, x := range f.Features {
			if x.Type == facetLink && x.URI != "" && !slices.Contains(out, x.URI) {
				out = append(out, x.URI)
			}
		}
	}
	return out
}

// toPost applies the filter and builds the post. It returns the drop reason
// when the event is rejected, and clamped when createdAt was not trusted.
// Posts shorter than minRunes are dropped, counting the link card's title:
// a bare link to an article ("newrepublic.com/post/218138/...", 31 runes)
// is a news share, and its card says what it is about. Posts where less than
// minLatin of the letters are Latin are dropped: the declared language is
// the posting app's setting, and many posts declared English are not.
func toPost(ev jetstreamEvent, lang string, minRunes int, minLatin float64) (p bus.Post, drop string, clamped bool) {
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
	card := r.card()
	n := utf8.RuneCountInString(text)
	if card != nil {
		n += utf8.RuneCountInString(card.Title)
	}
	if n < minRunes {
		return bus.Post{}, dropShort, false
	}
	title := ""
	if card != nil {
		title = card.Title
	}
	if latinShare(text, title) < minLatin {
		return bus.Post{}, dropScript, false
	}

	if tooOld(r.CreatedAt, ev.TimeUS) {
		return bus.Post{}, dropTooOld, false
	}
	at, clamped := eventTime(r.CreatedAt, ev.TimeUS)
	p = bus.Post{
		V:      bus.PostV,
		At:     at,
		URI:    "at://" + ev.DID + "/app.bsky.feed.post/" + ev.Commit.RKey,
		Author: ev.DID,
		Text:   text,
		Lang:   r.Langs,
		Card:   card,
		Links:  r.links(),
		Labels: r.labels(),
		Tags:   r.tags(),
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

// latinShare returns the share of text's letters that are Latin script (a-z
// with any accents), or of title's when text has none (a bare link): 1 when
// neither has a letter. Digits, punctuation and emoji are not letters.
func latinShare(text, title string) float64 {
	for _, s := range []string{text, title} {
		letters, latin := 0, 0
		for _, r := range s {
			if unicode.IsLetter(r) {
				letters++
				if unicode.Is(unicode.Latin, r) {
					latin++
				}
			}
		}
		if letters > 0 {
			return float64(latin) / float64(letters)
		}
	}
	return 1
}

// tooOld reports whether createdAt is more than maxSkew before Jetstream saw
// the post: an old post, or a host serving old posts as new. Not news now.
func tooOld(createdAt string, timeUS int64) bool {
	t, err := time.Parse(time.RFC3339Nano, createdAt)
	return err == nil && time.UnixMicro(timeUS).Sub(t) > maxSkew
}

// eventTime is the post's event time. createdAt is set by the client and is
// sometimes wrong — next year, or unparseable — which would break every time
// window downstream, so then the arrival time is used instead. (A createdAt
// more than maxSkew in the past is dropped before this: tooOld.)
func eventTime(createdAt string, timeUS int64) (t time.Time, clamped bool) {
	seen := time.UnixMicro(timeUS).UTC()
	t, err := time.Parse(time.RFC3339Nano, createdAt)
	if err != nil || t.Sub(seen).Abs() > maxSkew {
		return seen, true
	}
	return t.UTC(), false
}

// stats counts one interval for the stats line, and the same events as
// metrics, which count since the process started.
type stats struct {
	src                 string
	read, kept, clamped int
	dropped             map[string]int
	since               time.Time
}

func newStats(src string) *stats {
	return &stats{src: src, dropped: map[string]int{}, since: time.Now()}
}

// readOne counts an event read; at is its stream time, zero if unknown.
func (s *stats) readOne(at time.Time) {
	s.read++
	itemsTotal.WithLabelValues(s.src).Inc()
	if !at.IsZero() {
		lastItemTime.WithLabelValues(s.src).Set(float64(at.UnixMilli()) / 1000)
	}
}

func (s *stats) keep() {
	s.kept++
	keptTotal.WithLabelValues(s.src).Inc()
}

func (s *stats) clamp() {
	s.clamped++
	clampedTotal.WithLabelValues(s.src).Inc()
}

func (s *stats) drop(reason string) {
	s.dropped[reason]++
	droppedTotal.WithLabelValues(s.src, reason).Inc()
}

func (s *stats) write(log *elog.Logger) {
	log.Info(elog.MsgStats,
		"read", s.read,
		"kept", s.kept,
		"clamped", s.clamped,
		elog.Dropped, s.dropped,
		elog.Took, time.Since(s.since).Round(time.Second).String())
	*s = *newStats(s.src)
}
