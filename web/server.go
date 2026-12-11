// Package web serves the Today page: the open events as a table, newest
// first, with live updates over server-sent events; and the front page: the
// same events as a newspaper. It only displays; the model (Live) is fed from
// the topics by the caller.
package web

import (
	"bytes"
	"context"
	"embed"
	"errors"
	"fmt"
	"html/template"
	"io/fs"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/jrniemiec/embercast/event"
	"github.com/jrniemiec/embercast/internal/elog"
	"github.com/jrniemiec/embercast/metrics"
)

// Defaults for Config.
const (
	DefaultAddr          = ":8080"
	DefaultSeriesWindow  = 6 * time.Hour
	DefaultStripEvery    = 5 * time.Second
	DefaultGrafana       = "http://mini.local:3000/d/embercast-pipeline" // the Pipeline health dashboard
	DefaultPublicCookie  = 365 * 24 * time.Hour                          // how long a visitor cookie lets a browser in
	DefaultNoticeVersion = 1
)

// techFocus is the focus area the nav's Tech link filters the table on.
const techFocus = "tech"

// Timings that need no config.
const (
	pingEvery  = 20 * time.Second // an SSE comment, so nothing on the way closes an idle stream
	pruneEvery = time.Minute
	lagHigh    = time.Minute // the strip shows the lag in red above this
	subBuffer  = 64          // SSE messages a page may fall behind before it is dropped
)

// Config is how the page is served.
type Config struct {
	Addr         string        // where the page is served
	SeriesWindow time.Duration // how far back the sparklines go
	StripEvery   time.Duration // how often the strip and panels are pushed
	Grafana      string        // dashboard the table links to; empty: no link
	PublicAddr   string        // a second listener for the internet, behind PublicToken; empty: none
	PublicToken  string        // signs visitor cookies; an old key link carries it (?key=)
	PublicCookie time.Duration // how long a visitor cookie lets a browser in
	InviteCode   string        // the code of the invite link (/invite/<code>), XXXX-XXXX-XXXX; empty: none
	// NoticeVersion is the welcome notice's version: a visitor cookie set
	// under another is ignored, so raising it shows everyone the notice again.
	NoticeVersion int
}

// Validate reports the first bad value.
func (c Config) Validate() error {
	switch {
	case c.Addr == "":
		return errors.New("addr is empty")
	case c.SeriesWindow < slot:
		return fmt.Errorf("series_window %s is below %s", c.SeriesWindow, slot)
	case c.StripEvery <= 0:
		return fmt.Errorf("strip_every %s is not positive", c.StripEvery)
	case c.PublicAddr != "" && len(c.PublicToken) < MinTokenLen:
		return fmt.Errorf("public_token must be at least %d characters with public_addr set (openssl rand -hex 24)", MinTokenLen)
	case c.PublicAddr != "" && c.PublicCookie < time.Minute:
		return fmt.Errorf("public_cookie %s is below 1m", c.PublicCookie)
	case c.PublicAddr != "" && c.InviteCode != "" && !ValidInviteCode(c.InviteCode):
		return fmt.Errorf("invite_code %q is not XXXX-XXXX-XXXX from %s", c.InviteCode, inviteAlphabet)
	case c.PublicAddr != "" && c.NoticeVersion < 1:
		return fmt.Errorf("notice_version %d is below 1", c.NoticeVersion)
	case c.PublicAddr != "" && c.PublicAddr == c.Addr:
		return errors.New("public_addr is the same as addr")
	}
	return nil
}

//go:embed templates/*.html
var templateFS embed.FS

//go:embed static
var staticFS embed.FS

// subscriber is one open page's SSE stream.
type subscriber struct {
	f         filter
	public    bool // came through the public listener: no Grafana link
	lastVisit time.Time
	ch        chan []byte // SSE messages; closed when the page is dropped
	panels    []byte      // the panels last sent; only pushStrip touches it
}

// Server is the page's HTTP server and SSE hub.
type Server struct {
	cfg  Config
	live *Live
	log  *elog.Logger
	tmpl *template.Template

	mu    sync.Mutex
	subs  map[*subscriber]bool
	strip stripView
	// the counters at the last strip, for the rates
	lastPosts, lastEdits int64
	lastAt               time.Time
}

// NewServer returns a server for live.
func NewServer(cfg Config, live *Live, log *elog.Logger) (*Server, error) {
	tmpl, err := template.New("").ParseFS(templateFS, "templates/*.html")
	if err != nil {
		return nil, err
	}
	return &Server{cfg: cfg, live: live, log: log, tmpl: tmpl, subs: map[*subscriber]bool{}}, nil
}

// ApplyEvent stores e in the model and pushes the change to every open page
// whose filter shows e, or showed it: a changed row replaces the old one, a
// row new to the page goes on top, a row the page no longer shows is removed.
func (s *Server) ApplyEvent(e *event.Event) {
	old := s.live.ApplyEvent(e)
	subs := s.subscribers()
	if len(subs) == 0 {
		return
	}
	now := time.Now()
	day := s.live.today()
	for _, sub := range subs {
		was, is := sub.f.match(old, day), sub.f.match(e, day)
		switch {
		case is:
			html, err := s.render("row", s.live.rowOf(e, now, sub.lastVisit))
			if err != nil {
				s.log.Error(elog.MsgRenderFailed, "template", "row", elog.Event, e.ID, elog.Err, err.Error())
				return
			}
			name := "new"
			if was {
				name = "row-" + e.ID
			}
			s.send(sub, sse(name, html))
		case was:
			s.send(sub, sse("row-"+e.ID, []byte(`<tr hidden></tr>`))) // SSE drops an event with empty data
		}
	}
}

// routes returns the handler for one listener. The public one has the
// pages only, behind the token: no /metrics or /debug/level.
func (s *Server) routes(public bool) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", s.front)
	mux.HandleFunc("GET /table", s.page)
	mux.HandleFunc("GET /event/{id}", s.event)
	mux.HandleFunc("GET /updates", s.updates)
	mux.HandleFunc("GET /front", s.front)
	mux.HandleFunc("GET /front/edition", s.frontEdition)
	mux.HandleFunc("GET /front/{id}", s.story)
	mux.HandleFunc("POST /notice", s.notice)
	static, _ := fs.Sub(staticFS, "static")
	mux.Handle("GET /static/", http.StripPrefix("/static/", http.FileServerFS(static)))
	if public {
		return s.logRequests(s.gate(mux), true)
	}
	metrics.Mount(mux)
	return s.logRequests(mux, false)
}

// Run serves until ctx is done, pushing the strip and panels every
// StripEvery and pruning the model every minute.
func (s *Server) Run(ctx context.Context) error {
	pagesConnected.WithLabelValues().Set(0)
	type listener struct {
		addr   string
		public bool
	}
	listeners := []listener{{s.cfg.Addr, false}}
	if s.cfg.PublicAddr != "" {
		listeners = append(listeners, listener{s.cfg.PublicAddr, true})
	}

	// Requests share ctx, so open SSE streams end when it does; no write
	// timeout, since an SSE response never finishes.
	var servers []*http.Server
	errc := make(chan error, len(listeners))
	for _, l := range listeners {
		ln, err := net.Listen("tcp", l.addr)
		if err != nil {
			for _, hs := range servers {
				hs.Close()
			}
			return err
		}
		hs := &http.Server{Handler: s.routes(l.public), ReadHeaderTimeout: 10 * time.Second,
			BaseContext: func(net.Listener) context.Context { return ctx }}
		servers = append(servers, hs)
		s.log.Info(elog.MsgServing, "addr", ln.Addr().String(), "public", l.public)
		go func() { errc <- hs.Serve(ln) }()
	}
	shutdown := func() error {
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		var first error
		for _, hs := range servers {
			if err := hs.Shutdown(sctx); err != nil && first == nil {
				first = err
			}
		}
		return first
	}

	s.tickStrip(time.Now())
	strip := time.NewTicker(s.cfg.StripEvery)
	defer strip.Stop()
	prune := time.NewTicker(pruneEvery)
	defer prune.Stop()
	for {
		select {
		case <-ctx.Done():
			return shutdown()
		case err := <-errc:
			shutdown()
			return err
		case now := <-strip.C:
			s.tickStrip(now)
			s.pushStrip(now)
		case now := <-prune.C:
			s.live.Prune(now)
		}
	}
}

// tickStrip recomputes the strip: rates since the last tick, rising
// clusters, today's LLM cost and the lag behind Bluesky.
func (s *Server) tickStrip(now time.Time) {
	posts, edits, newest := s.live.counts()
	st := stripView{Rising: s.live.risingCount(), Cost: fmt.Sprintf("$%.2f", s.live.todayCost()), Clock: now.Format("15:04:05"), Grafana: s.cfg.Grafana,
		PostsPerSec: "—", EditsPerSec: "—", Lag: "—"}
	s.mu.Lock()
	defer s.mu.Unlock()
	if secs := now.Sub(s.lastAt).Seconds(); !s.lastAt.IsZero() && secs > 0 {
		st.PostsPerSec = fmt.Sprintf("%.1f", float64(posts-s.lastPosts)/secs)
		st.EditsPerSec = fmt.Sprintf("%.1f", float64(edits-s.lastEdits)/secs)
	}
	if !newest.IsZero() {
		lag := max(now.Sub(newest), 0)
		st.Lag, st.LagHigh = fmt.Sprintf("%.1f s", lag.Seconds()), lag > lagHigh
	}
	s.strip, s.lastPosts, s.lastEdits, s.lastAt = st, posts, edits, now
}

// pushStrip sends the strip, and each page's panels when they changed:
// replacing them every tick would drop a bar's hover text.
func (s *Server) pushStrip(now time.Time) {
	subs := s.subscribers()
	if len(subs) == 0 {
		return
	}
	s.mu.Lock()
	st := s.strip
	s.mu.Unlock()
	// The strip differs by listener (Grafana link) and by the nav's
	// current page (Table or Tech): rendered once per kind of page.
	type kind struct{ public, tech bool }
	strips := map[kind][]byte{}
	stripFor := func(k kind) ([]byte, error) {
		if b, ok := strips[k]; ok {
			return b, nil
		}
		v := st
		v.Tech = k.tech
		if k.public {
			v.Grafana = ""
		}
		b, err := s.render("strip", v)
		strips[k] = b
		return b, err
	}
	for _, sub := range subs {
		strip, err := stripFor(kind{sub.public, sub.f.Focus == techFocus})
		if err != nil {
			s.log.Error(elog.MsgRenderFailed, "template", "strip", elog.Err, err.Error())
			return
		}
		panels, err := s.render("panels", s.live.panels(sub.f, now))
		if err != nil {
			s.log.Error(elog.MsgRenderFailed, "template", "panels", elog.Err, err.Error())
			return
		}
		msg := sse("strip", strip)
		if !bytes.Equal(panels, sub.panels) {
			sub.panels = panels
			msg = append(msg, sse("panels", panels)...)
		}
		s.send(sub, msg)
	}
}

// chip is a filter link.
type chip struct {
	Label, URL, Tip string
	On              bool
}

// pageView is the whole page.
type pageView struct {
	Notice   *noticeView // the welcome notice's form; nil: no notice
	Strip    stripView
	Panels   panelsView
	Views    []chip
	Kinds    []chip
	Focuses  []chip // focus areas ("tech"): the events their clusters found
	Adult    *chip  // shows or hides adult events; nil on the public listener, which never shows them
	Rows     []rowView
	NewCount int
	Since    string
	SSE      string // the updates URL: the filter, and the visit before this one; "" on a day table
	Closed   bool
	// A day table: the day's events, not live.
	Day        string // e.g. "Sunday, November 29, 2026"; "" on the live table
	Prev, Next string // links to the day before and after; "" when none
	NextToday  bool   // Next is the live table
}

// adultChip turns adult events on or off, keeping the rest of f; nil on
// the public listener.
func adultChip(r *http.Request, f filter) *chip {
	if isPublic(r) {
		return nil
	}
	to := f
	to.Adult = !f.Adult
	return &chip{"adult", "/table" + to.query(), "Sexual content, hidden by default; again to hide", f.Adult}
}

// seenCookie holds the time of the last page load, for "new since".
const seenCookie = "embercast_seen"

func (s *Server) page(w http.ResponseWriter, r *http.Request) {
	now := time.Now()
	f := filterOf(r)
	if day, ok := pastDay(f.Day, now); ok {
		s.dayPage(w, r, f, day, now)
		return
	}
	f.Day = ""
	lastVisit := now
	if c, err := r.Cookie(seenCookie); err == nil {
		if sec, err := strconv.ParseInt(c.Value, 10, 64); err == nil {
			lastVisit = time.Unix(sec, 0)
		}
	}
	http.SetCookie(w, &http.Cookie{Name: seenCookie, Value: strconv.FormatInt(now.Unix(), 10), Path: "/",
		MaxAge: 30 * 24 * 3600, SameSite: http.SameSiteLaxMode})

	s.mu.Lock()
	st := s.strip
	s.mu.Unlock()
	if isPublic(r) {
		st.Grafana = ""
	}
	st.Tech = f.Focus == techFocus
	pv := pageView{Strip: st, Panels: s.live.panels(f, now), Rows: s.live.rows(f, now, lastVisit),
		Since: clock(lastVisit, now), Closed: f.View == ViewClosed}
	for _, v := range []struct{ View, Label, Tip string }{
		{ViewOpen, "open", "Events in progress"}, {ViewClosed, "closed today", "Confirmed events that ended today"}} {
		pv.Views = append(pv.Views, chip{v.Label, "/table" + filter{View: v.View, Kind: f.Kind, Focus: f.Focus, Adult: f.Adult}.query(), v.Tip, v.View == f.View})
	}
	for _, k := range kindChips {
		if k.Kind == KindAll && isPublic(r) {
			continue
		}
		pv.Kinds = append(pv.Kinds, chip{k.Label, "/table" + filter{View: f.View, Kind: k.Kind, Focus: f.Focus, Adult: f.Adult}.query(), k.Tip, k.Kind == f.Kind})
	}
	// One chip per focus area seen in events; the one on turns it off.
	for _, name := range s.live.focuses(f.Focus) {
		to := filter{View: f.View, Kind: f.Kind, Focus: name, Adult: f.Adult}
		if name == f.Focus {
			to.Focus = ""
		}
		pv.Focuses = append(pv.Focuses, chip{name, "/table" + to.query(),
			"Only events its own " + name + " cluster found, with easier limits; again for all", name == f.Focus})
	}
	pv.Adult = adultChip(r, f)
	for _, row := range pv.Rows {
		if row.New {
			pv.NewCount++
		}
	}
	q := f.query()
	sep := "?"
	if q != "" {
		sep = "&"
	}
	pv.SSE = "/updates" + q + sep + "since=" + strconv.FormatInt(lastVisit.Unix(), 10)
	pv.Notice = noticeFor(r)
	s.write(w, "page", pv)
}

// dayPage is the table of the events that ran on a past day: kind and
// focus filters, the day's totals, no updates stream. It leaves the "new
// since" cookie alone: that is the live table's.
func (s *Server) dayPage(w http.ResponseWriter, r *http.Request, f filter, day, now time.Time) {
	f.View = ViewOpen
	s.mu.Lock()
	st := s.strip
	s.mu.Unlock()
	if isPublic(r) {
		st.Grafana = ""
	}
	st.Tech, st.Day = f.Focus == techFocus, f.Day
	pv := pageView{Strip: st, Rows: s.live.dayRows(f, day, now), Day: day.Format("Monday, January 2, 2006")}
	pv.Prev, pv.Next, pv.NextToday = s.live.dayNav(f, day, now)
	for _, k := range kindChips {
		if k.Kind == KindAll && isPublic(r) {
			continue
		}
		pv.Kinds = append(pv.Kinds, chip{k.Label, "/table" + filter{View: ViewOpen, Kind: k.Kind, Focus: f.Focus, Day: f.Day, Adult: f.Adult}.query(), k.Tip, k.Kind == f.Kind})
	}
	for _, name := range s.live.focuses(f.Focus) {
		to := filter{View: ViewOpen, Kind: f.Kind, Focus: name, Day: f.Day, Adult: f.Adult}
		if name == f.Focus {
			to.Focus = ""
		}
		pv.Focuses = append(pv.Focuses, chip{name, "/table" + to.query(), "Only events its own " + name + " cluster found; again for all", name == f.Focus})
	}
	pv.Adult = adultChip(r, f)
	pv.Notice = noticeFor(r)
	s.write(w, "page", pv)
}

func (s *Server) event(w http.ResponseWriter, r *http.Request) {
	d, ok := s.live.detail(r.PathValue("id"), time.Now())
	if !ok || isPublic(r) && s.live.isAdult(r.PathValue("id")) {
		http.Error(w, "no such event", http.StatusNotFound)
		return
	}
	s.write(w, "detail", d)
}

// updates is a page's SSE stream: rows, the strip and panels, as rendered
// HTML named for the element that takes it.
func (s *Server) updates(w http.ResponseWriter, r *http.Request) {
	fl, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	sub := &subscriber{f: filterOf(r), public: isPublic(r), lastVisit: time.Now(), ch: make(chan []byte, subBuffer)}
	if sec, err := strconv.ParseInt(r.URL.Query().Get("since"), 10, 64); err == nil {
		sub.lastVisit = time.Unix(sec, 0)
	}
	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	s.mu.Lock()
	s.subs[sub] = true
	n := len(s.subs)
	pagesConnected.WithLabelValues().Set(float64(n))
	s.mu.Unlock()
	ip := clientIP(r, sub.public)
	user := userOf(r)
	s.log.Info(elog.MsgPageConnected, "pages", n, elog.Remote, ip, elog.Public, sub.public, elog.User, user)
	defer func() {
		s.drop(sub)
		s.log.Info(elog.MsgPageDisconnected, elog.Remote, ip, elog.Public, sub.public, elog.User, user)
	}()

	fmt.Fprint(w, ": connected\n\n")
	fl.Flush()
	ping := time.NewTicker(pingEvery)
	defer ping.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case msg, ok := <-sub.ch:
			if !ok {
				return // fell behind; the browser reconnects and reloads
			}
			if _, err := w.Write(msg); err != nil {
				return
			}
			fl.Flush()
		case <-ping.C:
			if _, err := fmt.Fprint(w, ": ping\n\n"); err != nil {
				return
			}
			fl.Flush()
		}
	}
}

// subscribers returns the open pages.
func (s *Server) subscribers() []*subscriber {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*subscriber, 0, len(s.subs))
	for sub := range s.subs {
		out = append(out, sub)
	}
	return out
}

// send queues msg for sub, dropping sub if its queue is full.
func (s *Server) send(sub *subscriber, msg []byte) {
	select {
	case sub.ch <- msg:
	default:
		s.log.Warn(elog.MsgPageDropped)
		s.drop(sub)
	}
}

// drop removes sub and closes its queue, once.
func (s *Server) drop(sub *subscriber) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.subs[sub] {
		delete(s.subs, sub)
		close(sub.ch)
		pagesConnected.WithLabelValues().Set(float64(len(s.subs)))
	}
}

// render executes the named template.
func (s *Server) render(name string, data any) ([]byte, error) {
	var b bytes.Buffer
	err := s.tmpl.ExecuteTemplate(&b, name, data)
	return b.Bytes(), err
}

// write renders the named template as an HTML response.
func (s *Server) write(w http.ResponseWriter, name string, data any) {
	b, err := s.render(name, data)
	if err != nil {
		s.log.Error(elog.MsgRenderFailed, "template", name, elog.Err, err.Error())
		http.Error(w, "render failed", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Write(b)
}

// sse formats one SSE message: every line of data gets its own "data:".
func sse(name string, data []byte) []byte {
	var b bytes.Buffer
	b.WriteString("event: " + name + "\n")
	for line := range bytes.Lines(data) {
		b.WriteString("data: ")
		b.Write(bytes.TrimRight(line, "\r\n"))
		b.WriteByte('\n')
	}
	b.WriteByte('\n')
	return b.Bytes()
}
