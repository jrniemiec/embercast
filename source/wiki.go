package source

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/jrniemiec/embercast/bus"
	"github.com/jrniemiec/embercast/internal/elog"
)

// WikiStreamURL is Wikimedia's EventStreams feed of every change on every
// wiki, served as server-sent events.
//
// Checked against the live service on 2026-11-11 and 2026-11-12:
//   - About 34 events/s across all wikis; English Wikipedia edits and page
//     creations are about 2.5/s.
//   - Each event's id is a JSON array with one position per datacenter,
//     usually a Kafka timestamp in milliseconds. Sending it back as
//     Last-Event-ID resumes AFTER that event, so nothing is re-sent. Events
//     in the same millisecond share an id, so a stop between two of them
//     skips the second: rare, and accepted.
//   - The replay window is about 7 days; an older position silently starts
//     at the oldest event still kept, with no error.
//   - A request without a User-Agent is refused with 403 (Wikimedia's
//     policy asks for one with contact details).
const WikiStreamURL = "https://stream.wikimedia.org/v2/stream/recentchange"

// DefaultUserAgent identifies the reader to Wikimedia, as its policy asks.
const DefaultUserAgent = "embercast/0.1 (https://github.com/jrniemiec/embercast)"

// DefaultWiki is the one project kept from the stream, which carries every
// Wikimedia wiki: about one change in eight is English Wikipedia's
// (measured 2026-11-11).
const DefaultWiki = "enwiki"

// errReadTimeout marks a connection closed by the read timeout, so the log
// says why instead of "context canceled".
var errReadTimeout = errors.New("no event within the read timeout")

// Wiki reads Wikipedia edits from EventStreams. Every zero field takes its
// default: WikiStreamURL, DefaultUserAgent, DefaultWiki, or the bsky
// Default constant of the same name.
type Wiki struct {
	URL          string
	UserAgent    string
	Wiki         string        // the project to keep, e.g. "enwiki"
	ReadTimeout  time.Duration // silence this long means the connection is dead
	FirstRetry   time.Duration // the first reconnect delay; it doubles up to MaxRetry
	MaxRetry     time.Duration
	HealthyAfter time.Duration // a connection up this long resets the retry delay
	LostWarn     time.Duration // a resume losing more than this logs a WARN
	StatsEvery   time.Duration // how often the stats line is written
}

// withDefaults returns w with every zero field set to its default.
func (w Wiki) withDefaults() Wiki {
	if w.URL == "" {
		w.URL = WikiStreamURL
	}
	if w.UserAgent == "" {
		w.UserAgent = DefaultUserAgent
	}
	if w.Wiki == "" {
		w.Wiki = DefaultWiki
	}
	if w.ReadTimeout == 0 {
		w.ReadTimeout = DefaultReadTimeout
	}
	if w.FirstRetry == 0 {
		w.FirstRetry = DefaultFirstRetry
	}
	if w.MaxRetry == 0 {
		w.MaxRetry = DefaultMaxRetry
	}
	if w.HealthyAfter == 0 {
		w.HealthyAfter = DefaultHealthyAfter
	}
	if w.LostWarn == 0 {
		w.LostWarn = DefaultLostWarn
	}
	if w.StatsEvery == 0 {
		w.StatsEvery = DefaultStatsEvery
	}
	return w
}

// WikiEmit receives each edit that passed the filter, with its event's id
// and the time the stream got it. The caller saves both once the edit is
// safely written, and passes them back to Run after a restart.
type WikiEmit func(e bus.Edit, lastID string, at time.Time) error

// wikiPosition is the last event read: where a reconnect resumes.
type wikiPosition struct {
	lastID string
	at     time.Time // the event's meta.dt; zero if unknown
}

// Run reads edits from lastID onwards and calls emit for each one,
// reconnecting whenever the connection drops. at is the time of lastID's
// event, zero if unknown; it is compared with the first event after the
// resume to detect data lost past the replay window.
//
// With no lastID, a non-zero at is where to start instead: the stream
// replays from that time (EventStreams' since), inside the ~7-day window.
// With neither, Run starts at the live edge.
//
// Run returns nil when ctx is cancelled, and the error when emit fails: a
// sink that cannot write is not fixed by reconnecting.
func (w *Wiki) Run(ctx context.Context, lastID string, at time.Time, emit WikiEmit) error {
	log := elog.Default().With(elog.Source, "wiki")
	st := newStats("wiki")
	defer st.write(log)

	cfg := w.withDefaults()
	pos := wikiPosition{lastID, at}
	delay := cfg.FirstRetry
	for {
		started := time.Now()
		err := wikiConnection(ctx, &cfg, &pos, emit, log, st)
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
		connected.WithLabelValues("wiki").Set(0)
		log.Warn(elog.MsgDisconnected, elog.Err, err.Error(), elog.Cursor, pos.lastID)
		reconnectsTotal.WithLabelValues("wiki").Inc()
		log.Info(elog.MsgReconnecting, "in", delay.String())
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(delay):
		}
		delay = min(2*delay, cfg.MaxRetry)
	}
}

// wikiConnection opens one stream, resuming at pos, and reads it until it
// fails. A timer cancels the request when no event arrives within
// ReadTimeout: an HTTP body has no per-read deadline, and at this volume
// silence is a dead connection. w has its defaults filled in.
func wikiConnection(ctx context.Context, w *Wiki, pos *wikiPosition, emit WikiEmit, log *elog.Logger, st *stats) error {
	cctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	timer := time.AfterFunc(w.ReadTimeout, func() { cancel(errReadTimeout) })
	defer timer.Stop()

	u := w.URL
	if pos.lastID == "" && !pos.at.IsZero() {
		u += "?" + url.Values{"since": {pos.at.UTC().Format("2006-01-02T15:04:05.000Z")}}.Encode()
	}
	req, err := http.NewRequestWithContext(cctx, http.MethodGet, u, nil)
	if err != nil {
		return fmt.Errorf("request: %w", err)
	}
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("User-Agent", w.UserAgent)
	if pos.lastID != "" {
		req.Header.Set("Last-Event-ID", pos.lastID)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("dial: %w", timeoutCause(cctx, err))
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("dial: %s", resp.Status)
	}
	connected.WithLabelValues("wiki").Set(1)
	switch {
	case pos.lastID != "":
	case pos.at.IsZero():
		log.Info(elog.MsgConnected, elog.Cursor, "live")
	default:
		log.Info(elog.MsgConnected, elog.Cursor, "since", "since", pos.at.UTC().Format(time.RFC3339))
	}

	resuming := pos.lastID != "" || !pos.at.IsZero()
	r := newSSEReader(resp.Body)
	for {
		ev, err := r.Next()
		if err != nil {
			if errors.Is(err, io.EOF) {
				err = io.ErrUnexpectedEOF // the stream never ends on its own
			}
			return fmt.Errorf("read: %w", timeoutCause(cctx, err))
		}
		timer.Reset(w.ReadTimeout)

		var rc recentChange
		if err := json.Unmarshal([]byte(ev.Data), &rc); err != nil {
			st.drop(dropBadJSON)
			continue
		}
		if resuming {
			// A since start logs no lost: the stream interleaves each
			// datacenter's feed, and the first event can come from the quiet
			// one minutes after since while the busy one starts on time
			// (seen 2026-11-12: lost=1m48s, nothing missing).
			cursor, saved := pos.lastID, pos.at
			if cursor == "" {
				cursor, saved = "since "+pos.at.UTC().Format(time.RFC3339), time.Time{}
			}
			logResumed(log, "wiki", cursor, saved, rc.Meta.DT, w.LostWarn)
			resuming = false
		}

		st.readOne(rc.Meta.DT)
		e, reason := toEdit(rc, w.Wiki)
		if reason != "" {
			st.drop(reason)
			if elog.IsTrace() {
				elog.TraceSample(elog.MsgItemDropped, elog.Source, "wiki", elog.Reason, reason,
					"wiki", rc.Wiki, "type", rc.Type)
			}
		} else {
			if elog.IsTrace() {
				elog.TraceSample(elog.MsgItemRead, elog.Source, "wiki",
					"title", e.Title, "user", e.User, "bot", e.Bot, "new", e.New)
			}
			if err := emit(e, ev.ID, rc.Meta.DT); err != nil {
				return sinkError{err}
			}
			st.keep()
		}
		*pos = wikiPosition{ev.ID, rc.Meta.DT}

		if time.Since(st.since) >= w.StatsEvery {
			st.write(log)
		}
	}
}

// timeoutCause returns errReadTimeout when the read timeout ended the
// connection, and err otherwise.
func timeoutCause(ctx context.Context, err error) error {
	if errors.Is(context.Cause(ctx), errReadTimeout) {
		return errReadTimeout
	}
	return err
}

// Drop reasons for the wiki reader, as they appear in the stats line.
// dropBadJSON is shared with bsky.
const (
	dropOtherWiki = "other wiki"
	dropNotEdit   = "not an edit"
)

// recentChange is one event on Wikimedia's recentchange stream, reduced to
// the fields embercast reads. Shape checked against the live stream on
// 2026-11-11. On a page creation, length.old and revision.old are absent
// and decode as 0.
type recentChange struct {
	ID        int64  `json:"id"`        // recentchanges id
	Type      string `json:"type"`      // edit | new | log | categorize
	Wiki      string `json:"wiki"`      // "enwiki", "commonswiki", "wikidatawiki", …
	Namespace int    `json:"namespace"` //
	Title     string `json:"title"`     //
	User      string `json:"user"`      //
	Bot       bool   `json:"bot"`       //
	Comment   string `json:"comment"`   //
	Timestamp int64  `json:"timestamp"` // the revision's time, unix seconds
	Length    struct {
		Old int `json:"old"`
		New int `json:"new"`
	} `json:"length"`
	Revision struct {
		Old int64 `json:"old"`
		New int64 `json:"new"`
	} `json:"revision"`
	Meta struct {
		DT time.Time `json:"dt"` // when the stream got it, like Jetstream's time_us
	} `json:"meta"`
}

// toEdit applies the reader's filter and builds the edit. It keeps edits and
// page creations on wiki, and returns the drop reason for anything else:
// another project, category bookkeeping (categorize) or an admin action
// (log). Everything finer — articles only, people rather than bots — is
// wikiwatch's filter, not the reader's.
func toEdit(rc recentChange, wiki string) (e bus.Edit, drop string) {
	if rc.Wiki != wiki {
		return bus.Edit{}, dropOtherWiki
	}
	if rc.Type != "edit" && rc.Type != "new" {
		return bus.Edit{}, dropNotEdit
	}
	return bus.Edit{
		V:         bus.EditV,
		At:        time.Unix(rc.Timestamp, 0).UTC(),
		ID:        rc.ID,
		Wiki:      rc.Wiki,
		Title:     rc.Title,
		Namespace: rc.Namespace,
		New:       rc.Type == "new",
		User:      rc.User,
		Bot:       rc.Bot,
		Comment:   rc.Comment,
		SizeOld:   rc.Length.Old,
		SizeNew:   rc.Length.New,
		RevOld:    rc.Revision.Old,
		RevNew:    rc.Revision.New,
	}, ""
}

// sseEvent is one event from a server-sent events stream: the text between
// two blank lines, reduced to the two fields embercast reads.
type sseEvent struct {
	ID   string // the last id: seen, sent back as Last-Event-ID to resume
	Data string // the data: lines, joined with "\n"
}

// sseReader splits a text/event-stream body into events, following the
// server-sent events rules in the HTML standard: a line is "field: value",
// a line starting with ":" is a comment, and a blank line ends an event.
// Fields other than id and data (event, retry, unknown ones) are ignored.
//
// The id carries over: an event without an id: line keeps the previous
// event's, as the standard says, so ID is always the position to resume
// from.
//
// Lines may end in "\n" or "\r\n". A bare "\r", which the standard also
// allows, is not handled; Wikimedia sends "\n" (checked 2026-11-11).
type sseReader struct {
	sc *bufio.Scanner
	id string
}

// maxSSELine is the longest line accepted. Wikimedia's data lines are a few
// KB; a longer line means the stream is not what we think it is.
const maxSSELine = 1 << 20

func newSSEReader(r io.Reader) *sseReader {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64<<10), maxSSELine)
	return &sseReader{sc: sc}
}

// Next returns the next event. It returns io.EOF when the stream ends; an
// event cut off before its blank line is discarded, as the standard says,
// since it may be incomplete. Events with no data are skipped.
func (r *sseReader) Next() (sseEvent, error) {
	var data []string
	for r.sc.Scan() {
		line := r.sc.Text()
		if line == "" {
			if data == nil {
				continue
			}
			return sseEvent{ID: r.id, Data: strings.Join(data, "\n")}, nil
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		field, value, _ := strings.Cut(line, ":")
		value = strings.TrimPrefix(value, " ")
		switch field {
		case "id":
			r.id = value
		case "data":
			data = append(data, value)
		}
	}
	if err := r.sc.Err(); err != nil {
		return sseEvent{}, err
	}
	return sseEvent{}, io.EOF
}
