package web

import (
	"cmp"
	"fmt"
	"html/template"
	"math"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/jrniemiec/embercast/event"
)

// The front page (/front) shows the open stories as a newspaper: the biggest
// large, the rest as briefs by category, and a page per story. It is
// rendered once per request; front.js asks every minute whether there are
// stories the page does not have (a new edition). A day page
// (/front?day=YYYY-MM-DD) is the same layout over the stories that ran on a
// past day, without the live parts.

// Sizes that need no config.
const (
	leadVoices   = 50 // the lead has this many voices, or both source families
	frontSide    = 4  // stories beside the lead
	frontMid     = 4  // stories in the row under it
	sectionMin   = 3  // a category with fewer briefs goes to Other
	leadQuotes   = 3  // posts quoted under the lead
	storyPosts   = 40 // posts on a story's page
	storyShown   = 8  // of them, shown at once
	storyLinks   = 7  // shared links on a story's page
	storyEdits   = 4  // edits shown per Wikipedia page
	storyTopics  = 12 // clusters listed on a story's page
	editorWeight = 5  // one Wikipedia editor ranks like this many voices
	dayBriefs    = 50 // briefs on a day page beyond the top places; the rest are left out
	dayWiki      = 10 // Wikipedia-only stories on a day page
)

// tally is an event's current numbers. An open event's count its active
// sightings only: a sighting that ended keeps its last numbers, which say
// nothing about now. A closed event's are the last numbers of all of them.
type tally struct {
	HasB, HasW, BActive, WActive bool // has such a sighting; has an active one
	Posts, Edits                 int
	Voices, Editors              int     // of the largest sighting: the same person may be in two
	Burst                        float64 // the highest of both sources
	BskyBurst                    float64 // the highest of Bluesky's
	CountB, CountW               bool    // a counted sighting of that source
	Topics                       int     // clusters, active or not
	LastSeen                     time.Time
}

// Active reports whether any sighting is.
func (t tally) Active() bool { return t.BActive || t.WActive }

// tallyOf counts e's sightings.
func tallyOf(e *event.Event) tally {
	t := tally{LastSeen: e.LastSeen()}
	for _, s := range e.Sightings {
		counted := s.Active || !open(e)
		switch s.Source {
		case "bsky":
			t.HasB, t.BActive = true, t.BActive || s.Active
			t.Topics++
			if counted {
				t.CountB, t.Posts, t.Voices = true, t.Posts+s.Size, max(t.Voices, s.Voices)
				t.BskyBurst = max(t.BskyBurst, s.Burst)
			}
		case "wiki":
			t.HasW, t.WActive = true, t.WActive || s.Active
			if counted {
				t.CountW, t.Edits, t.Editors = true, t.Edits+s.Size, max(t.Editors, s.Voices)
			}
		}
		if counted {
			t.Burst = max(t.Burst, s.Burst)
		}
	}
	return t
}

// frontItem is one event on the front page.
type frontItem struct {
	e *event.Event
	t tally
}

// news reports whether the item is an active news story or live event:
// those get the large places first.
func (f frontItem) news() bool { return f.t.Active() && f.wasNews() }

// wasNews reports whether the item is a news story or live event, active or
// not: a day page's ranking.
func (f frontItem) wasNews() bool { return f.e.Kind == "news" || f.e.Kind == "live_event" }

// canLead keeps a small burst the LLM called news off the top.
func (f frontItem) canLead() bool { return f.t.Active() && f.couldLead() }

// couldLead is canLead without being active: a day page's.
func (f frontItem) couldLead() bool { return f.t.HasB && f.t.HasW || f.t.Voices >= leadVoices }

// frontSection is one heading of briefs.
type frontSection struct {
	Name  string
	items []frontItem
}

// frontLayout is which event goes where.
type frontLayout struct {
	top      []frontItem // the lead first, then the side and middle ones
	sections []frontSection
}

// ids returns the events in reading order.
func (f frontLayout) ids() []string {
	var out []string
	for _, it := range f.top {
		out = append(out, it.e.ID)
	}
	for _, s := range f.sections {
		for _, it := range s.items {
			out = append(out, it.e.ID)
		}
	}
	return out
}

// frontLayout ranks the open stories. Call it with l.mu held.
func (l *Live) frontLayout() frontLayout {
	var items []frontItem
	for _, e := range l.events {
		if (filter{View: ViewOpen, Kind: KindStories}).match(e, l.day) {
			items = append(items, frontItem{e, tallyOf(e)})
		}
	}
	return layout(items, false)
}

// onDay reports whether e ran during the local day starting at day: started
// before the day ended, and still open or closed after it began.
func onDay(e *event.Event, day time.Time) bool {
	return e.FirstSeen.Before(day.AddDate(0, 0, 1)) && (open(e) || !e.ClosedAt.Before(day))
}

// dayLayout ranks the stories that ran on the local day starting at day.
// Call it with l.mu held.
func (l *Live) dayLayout(day time.Time) frontLayout {
	var items []frontItem
	for _, e := range l.past {
		if (filter{Kind: KindStories}).kindOK(e) && onDay(e, day) {
			items = append(items, frontItem{e, tallyOf(e)})
		}
	}
	return layout(items, true)
}

// layout places items: active news and live events, then other active ones,
// then quiet ones; within each by voices and editors, then newest.
// Wikipedia-only ones have their own section. For a past day (past) being
// active does not count, and only the top places, dayBriefs and dayWiki are
// kept.
func layout(all []frontItem, past bool) frontLayout {
	var items, wiki []frontItem
	for _, it := range all {
		if it.t.HasB {
			items = append(items, it)
		} else {
			wiki = append(wiki, it)
		}
	}
	news, lead, active := frontItem.news, frontItem.canLead, func(it frontItem) bool { return it.t.Active() }
	if past {
		news, lead, active = frontItem.wasNews, frontItem.couldLead, func(frontItem) bool { return false }
	}
	rank := func(a, b frontItem) int {
		return cmp.Or(
			first(news(a), news(b)),
			first(active(a), active(b)),
			cmp.Compare(b.t.Voices+editorWeight*b.t.Editors, a.t.Voices+editorWeight*a.t.Editors),
			b.t.LastSeen.Compare(a.t.LastSeen),
			cmp.Compare(a.e.ID, b.e.ID))
	}
	slices.SortFunc(items, rank)
	slices.SortFunc(wiki, rank)
	if i := slices.IndexFunc(items, lead); i > 0 {
		it := items[i]
		items = slices.Insert(slices.Delete(items, i, i+1), 0, it)
	}
	if past {
		items = items[:min(len(items), 1+frontSide+frontMid+dayBriefs)]
		wiki = wiki[:min(len(wiki), dayWiki)]
	}

	n := min(len(items), 1+frontSide+frontMid)
	out := frontLayout{top: items[:n]}
	byCat := map[string][]frontItem{}
	for _, it := range items[n:] {
		c := cmp.Or(it.e.Category, "other")
		byCat[c] = append(byCat[c], it)
	}
	var other []frontItem
	for c, its := range byCat {
		if c == "other" || len(its) < sectionMin {
			other = append(other, its...)
			continue
		}
		out.sections = append(out.sections, frontSection{c, its})
	}
	slices.SortFunc(out.sections, func(a, b frontSection) int {
		return cmp.Or(cmp.Compare(len(b.items), len(a.items)), cmp.Compare(a.Name, b.Name))
	})
	slices.SortFunc(other, rank)
	if len(other) > 0 {
		out.sections = append(out.sections, frontSection{"other", other})
	}
	if len(wiki) > 0 {
		out.sections = append(out.sections, frontSection{"on Wikipedia", wiki})
	}
	return out
}

// first orders a true before a false.
func first(a, b bool) int {
	switch {
	case a == b:
		return 0
	case a:
		return -1
	}
	return 1
}

// frontIDs returns the stories on the front page now, in reading order.
func (l *Live) frontIDs() []string {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.frontLayout().ids()
}

// clock12 formats t as "2:30 pm", with the date when it is not today's.
func clock12(t, now time.Time) string {
	t, now = t.Local(), now.Local()
	if midnight(t).Equal(midnight(now)) {
		return t.Format("3:04 pm")
	}
	return t.Format("Jan 2 3:04 pm")
}

var numberWords = []string{"", "One", "Two", "Three", "Four", "Five", "Six", "Seven", "Eight", "Nine"}

// word spells n below ten.
func word(n int) string {
	if n > 0 && n < len(numberWords) {
		return numberWords[n]
	}
	return comma(n)
}

// level says how far a burst score is above the usual.
func level(burst float64) string {
	switch n := int(math.Round(burst)); {
	case burst >= 1.5 && n == 2:
		return "Twice the usual chatter"
	case burst >= 1.5:
		return word(n) + " times the usual chatter"
	case burst >= 1.15:
		return "A little above its usual level"
	case burst >= 0.85:
		return "About its usual level"
	}
	return "Cooling off"
}

// sentence puts e's numbers into words: "Since 2:30 pm. Twice the usual
// chatter; 52 voices."
func sentence(e *event.Event, t tally, now time.Time) string {
	s := "Since " + clock12(e.FirstSeen, now) + "."
	if !open(e) {
		return s + " Ended " + clock12(e.ClosedAt, now) + "."
	}
	if !t.Active() {
		return s + " Quiet now."
	}
	if t.BActive {
		s += " " + level(t.BskyBurst)
		switch {
		case t.Voices == 0:
		case t.Topics > 1:
			s += "; " + comma(t.Voices) + " voices on the largest topic"
		default:
			s += "; " + comma(t.Voices) + " voices"
		}
		s += "."
	}
	if t.WActive && t.Editors > 0 {
		noun := " editors"
		if t.Editors == 1 {
			noun = " editor"
		}
		s += " " + word(t.Editors) + noun + " at work on Wikipedia."
	}
	return s
}

// frontStory is one story on the front page.
type frontStory struct {
	ID, Title, Category, Summary, Sentence string
	Spark                                  template.HTML
	Quotes                                 []string // the lead's
	Since, Burst, Posts, Edits             string   // a brief's line; "" when not counted
	Voices, Editors                        string   // a day page brief's line instead; "" when none
	Quiet                                  bool
	Day                                    bool // on a day page
}

// frontStory builds it's story, w by h the size of its chart. Call it with
// l.mu held.
func (l *Live) frontStory(it frontItem, now time.Time, w, h float64) frontStory {
	e, t := it.e, it.t
	s := frontStory{ID: e.ID, Title: e.Title, Category: cmp.Or(e.Category, "other"), Summary: e.Summary,
		Sentence: sentence(e, t, now), Spark: l.sparkFor(e, now).svg(w, h, false),
		Since: clock12(e.FirstSeen, now), Quiet: !t.Active()}
	if t.CountB {
		s.Burst, s.Posts = fmt.Sprintf("%.1f×", t.BskyBurst), comma(t.Posts)
	}
	if t.CountW {
		s.Edits = comma(t.Edits)
	}
	return s
}

// dayStory builds it's story on the page of day: no chart, and its numbers
// as people rather than rates, which say nothing about a past day.
func dayStory(it frontItem, day time.Time) frontStory {
	e, t := it.e, it.t
	s := frontStory{ID: e.ID, Title: e.Title, Category: cmp.Or(e.Category, "other"), Summary: e.Summary,
		Sentence: daySentence(e, day), Since: clock12(e.FirstSeen, day), Day: true}
	if t.Voices > 0 {
		s.Voices = comma(t.Voices)
	}
	if t.Editors > 0 {
		s.Editors = comma(t.Editors)
	}
	return s
}

// daySentence is sentence on the page of day: "Since 2:30 pm. Ended 9:10
// pm.", or "Still running." for an event not closed yet.
func daySentence(e *event.Event, day time.Time) string {
	if open(e) {
		return "Since " + clock12(e.FirstSeen, day) + ". Still running."
	}
	return sentence(e, tally{}, day)
}

// quotes returns the longest posts of e's largest active cluster, or of its
// largest one when e has closed.
func quotes(e *event.Event) []string {
	var big *event.Sighting
	for i, s := range e.Sightings {
		if s.Source == "bsky" && (s.Active || !open(e)) && (big == nil || s.Size > big.Size) {
			big = &e.Sightings[i]
		}
	}
	if big == nil {
		return nil
	}
	var out []string
	for _, p := range big.Posts {
		if q := postText(p.Text); q != "" && !slices.Contains(out, q) {
			out = append(out, q)
		}
	}
	slices.SortStableFunc(out, func(a, b string) int { return cmp.Compare(len(b), len(a)) })
	return out[:min(len(out), leadQuotes)]
}

var urlRE = regexp.MustCompile(`(https?://|www\.)\S+`)

// postText is a post's text without URLs, or "" when too little is left to
// read.
func postText(s string) string {
	s = strings.TrimSpace(urlRE.ReplaceAllString(s, ""))
	if len([]rune(s)) < 15 {
		return ""
	}
	return s
}

// weatherView is the box under the masthead: how busy the hour is.
type weatherView struct {
	Word      string // Blazing, Heating up, Steady, Cooling, Calm
	NewHour   int
	Average   string // new stories per completed hour today; "" before the first
	Bars      []weatherBar
	Open      int
	Rising    int
	Bsky      string
	Wiki      string
	Lag       string
	LagIsHigh bool
}

type weatherBar struct {
	Height int // px, of 24
	Tip    string
}

// weather puts the panels' and strip's numbers into the box.
func weather(p panelsView, st stripView) weatherView {
	w := weatherView{Word: "Steady", NewHour: p.NewHour, Open: p.Open, Rising: st.Rising,
		Bsky: st.PostsPerSec, Wiki: st.EditsPerSec, Lag: st.Lag, LagIsHigh: st.LagHigh}
	top := 1
	for _, n := range p.PerHour {
		top = max(top, n)
	}
	for h, n := range p.PerHour {
		w.Bars = append(w.Bars, weatherBar{max(1, 24*n/top), fmt.Sprintf("%02d:00 · %d new", h, n)})
	}
	if done := len(p.PerHour) - 1; done > 0 {
		sum := 0
		for _, n := range p.PerHour[:done] {
			sum += n
		}
		avg := float64(sum) / float64(done)
		w.Average = fmt.Sprintf("%.0f", avg)
		if avg > 0 {
			w.Word = weatherWord(float64(p.NewHour) / avg)
		}
	}
	return w
}

// weatherWord names a ratio of new stories to the average.
func weatherWord(ratio float64) string {
	switch {
	case ratio >= 2:
		return "Blazing"
	case ratio >= 1.25:
		return "Heating up"
	case ratio >= 0.75:
		return "Steady"
	case ratio >= 0.4:
		return "Cooling"
	}
	return "Calm"
}

// frontView is the whole front page.
type frontView struct {
	Notice      *noticeView // the welcome notice's form; nil: no notice
	Date, Clock string
	Day         string // a day page's date, YYYY-MM-DD; "" on the live page
	Prev, Next  string // links to the day before and after; "" when none
	Count       int
	Weather     weatherView
	Lead        *frontStory // nil: no stories
	Side, Mid   []frontStory
	Sections    []frontSectionView
	IDs         string // space separated, for front.js
}

type frontSectionView struct {
	Name    string
	Stories []frontStory
}

// front builds the front page; st is the strip now.
func (l *Live) front(st stripView, now time.Time) frontView {
	w := weather(l.panels(filter{View: ViewOpen, Kind: KindStories}, now), st)
	l.mu.RLock()
	defer l.mu.RUnlock()
	v := l.edition(l.frontLayout(), func(it frontItem, w, h float64) frontStory { return l.frontStory(it, now, w, h) })
	v.Date, v.Clock, v.Weather = now.Format("Monday, January 2, 2006"), now.Format("3:04 pm"), w
	if l.firstDay().Before(l.day) {
		v.Prev = dayURL(l.day.AddDate(0, 0, -1))
	}
	return v
}

// frontDay builds the page of the past local day starting at day; now is
// the time it is built.
func (l *Live) frontDay(day, now time.Time) frontView {
	l.mu.RLock()
	defer l.mu.RUnlock()
	v := l.edition(l.dayLayout(day), func(it frontItem, _, _ float64) frontStory { return dayStory(it, day) })
	v.Date, v.Day = day.Format("Monday, January 2, 2006"), day.Format(time.DateOnly)
	if day.After(l.firstDay()) {
		v.Prev = dayURL(day.AddDate(0, 0, -1))
	}
	v.Next = "/front"
	if next := day.AddDate(0, 0, 1); next.Before(midnight(now)) {
		v.Next = dayURL(next)
	}
	return v
}

// dayURL is the link to the page of day.
func dayURL(day time.Time) string { return "/front?day=" + day.Format(time.DateOnly) }

// firstDay returns the local midnight of the oldest event held for the day
// pages; today's when none is. Call it with l.mu held.
func (l *Live) firstDay() time.Time {
	first := l.day
	for _, e := range l.past {
		if d := midnight(e.FirstSeen.In(l.day.Location())); d.Before(first) {
			first = d
		}
	}
	return first
}

// edition fills a page's stories from lay, building each with story, w by
// h the size of its chart. Call it with l.mu held.
func (l *Live) edition(lay frontLayout, story func(it frontItem, w, h float64) frontStory) frontView {
	ids := lay.ids()
	v := frontView{Count: len(ids), IDs: strings.Join(ids, " ")}
	for i, it := range lay.top {
		switch {
		case i == 0:
			s := story(it, 600, 90)
			s.Quotes = quotes(it.e)
			v.Lead = &s
		case i <= frontSide:
			v.Side = append(v.Side, story(it, 150, 22))
		default:
			v.Mid = append(v.Mid, story(it, 150, 22))
		}
	}
	for _, sec := range lay.sections {
		sv := frontSectionView{Name: sec.Name}
		for _, it := range sec.items {
			sv.Stories = append(sv.Stories, story(it, 150, 22))
		}
		v.Sections = append(v.Sections, sv)
	}
	return v
}

// storyView is a story's own page.
type storyView struct {
	frontStory
	Notice     *noticeView // the welcome notice's form; nil: no notice
	Gone       bool        // not held any more: closed, or merged into another
	Mixed      bool
	Prev, Next string // IDs; "" at the ends
	Chart      bool   // something to draw
	Marks      []chartMark
	Facts      []fact
	Posts      []postView // all but the first storyShown are Hidden
	MorePosts  int
	Links      []linkView
	Pages      []wikiPageView
	Topics     []topicView
	MoreTopics int
	TopicCount int
}

// chartMark is a labelled line on the chart.
type chartMark struct {
	Left  string // percent from the left
	Right bool   // the label goes left of the line
	Wiki  bool
	Label string
}

type fact struct{ Name, Value string }

type wikiPageView struct {
	Title, URL, Desc string
	Edits            string
	Ended            bool
	Newest           []editView
}

type topicView struct {
	Title, Posts string
	Ended        bool
}

// peak returns how long before now d's line was highest; false when it is
// flat or empty.
func (d sparkData) peak() (time.Duration, bool) {
	if len(d.slots) == 0 {
		return 0, false
	}
	k := 0
	for i, v := range d.slots {
		if v > d.slots[k] {
			k = i
		}
	}
	return time.Duration(k) * slot, d.slots[k] > slices.Min(d.slots)
}

// mark places a labelled line at ago before now on a chart of window.
func mark(label string, ago, window time.Duration, right float64, wiki bool) chartMark {
	x := 100 * (1 - float64(ago)/float64(window))
	return chartMark{Left: fmt.Sprintf("%.1f", x), Right: x > right, Wiki: wiki, Label: label}
}

// story builds the page of the event id, false if not held.
// isAdult reports whether the event id, open or closed, is adult.
func (l *Live) isAdult(id string) bool {
	l.mu.RLock()
	defer l.mu.RUnlock()
	e := l.events[id]
	if e == nil {
		e = l.past[id]
	}
	return e != nil && e.Adult
}

func (l *Live) story(id string, now time.Time) (storyView, bool) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	e := l.events[id]
	if e == nil {
		e = l.past[id] // closed, from a day page
	}
	if e == nil {
		return storyView{}, false
	}
	t := tallyOf(e)
	v := storyView{frontStory: l.frontStory(frontItem{e, t}, now, 600, 110), Mixed: e.Mixed}
	ids := l.frontLayout().ids()
	if i := slices.Index(ids, id); i >= 0 {
		if i > 0 {
			v.Prev = ids[i-1]
		}
		if i < len(ids)-1 {
			v.Next = ids[i+1]
		}
	}

	// The chart's marks, and the figures.
	d := l.sparkFor(e, now)
	ago, peaked := d.peak()
	v.Chart = peaked || len(d.edits) > 0
	src := "Bluesky"
	if e.FirstSource == "wiki" {
		src = "Wikipedia"
	}
	v.Facts = append(v.Facts, fact{"Started", clock12(e.FirstSeen, now)}, fact{"First seen on", src})
	if peaked {
		at := clock12(now.Add(-ago), now)
		v.Marks = append(v.Marks, mark("Peak "+at, ago, l.window, 70, false))
		v.Facts = append(v.Facts, fact{"Busiest", at})
	}
	if t.HasB {
		posts, voices, usual := "quiet", "quiet", "quiet"
		if t.CountB {
			posts, voices, usual = comma(t.Posts), comma(t.Voices), fmt.Sprintf("%.1f×", t.BskyBurst)
		}
		name := "Voices"
		if t.Topics > 1 {
			name = "Voices, largest topic"
		}
		v.Facts = append(v.Facts, fact{"Posts an hour", posts}, fact{name, voices}, fact{"Against usual", usual})
	}
	if t.HasW {
		edits, editors := "quiet", "quiet"
		if t.CountW {
			edits, editors = comma(t.Edits), comma(t.Editors)
		}
		v.Facts = append(v.Facts, fact{"Wikipedia edits an hour", edits}, fact{"Editors", editors})
		var from time.Time
		for _, s := range e.Sightings {
			if s.Source == "wiki" && (from.IsZero() || s.FirstSeen.Before(from)) {
				from = s.FirstSeen
			}
		}
		name := "Edits spiked"
		if src == "Bluesky" {
			name = "Joined by Wikipedia"
		}
		at := clock12(from, now)
		v.Facts = append(v.Facts, fact{name, at})
		if ago := now.Sub(from); ago >= 0 && ago <= l.window {
			v.Marks = append(v.Marks, mark("Wikipedia "+at, ago, l.window, 70, true))
		}
	}
	if t.Topics > 1 {
		v.Facts = append(v.Facts, fact{"Topics", fmt.Sprint(t.Topics)})
	}

	// Active sightings first, then the largest.
	ss := slices.Clone(e.Sightings)
	slices.SortStableFunc(ss, func(a, b event.Sighting) int {
		return cmp.Or(first(a.Active, b.Active), cmp.Compare(b.Size, a.Size))
	})
	v.TopicCount = t.Topics
	seen := map[string]bool{}
	links := map[string]int{} // URL → index in v.Links
	for _, s := range ss {
		if s.Source == "wiki" {
			p := wikiPageView{Title: s.Title, URL: s.URL, Desc: s.Description, Edits: comma(s.Size), Ended: !s.Active}
			for _, ed := range s.Edits[:min(len(s.Edits), storyEdits)] {
				p.Newest = append(p.Newest, editViewOf(ed, now))
			}
			v.Pages = append(v.Pages, p)
			continue
		}
		if len(v.Topics) < storyTopics {
			v.Topics = append(v.Topics, topicView{s.Title, comma(s.Size), !s.Active})
		} else {
			v.MoreTopics++
		}
		for _, k := range s.Links {
			if i, ok := links[k.URL]; ok {
				v.Links[i].Shares = max(v.Links[i].Shares, k.Shares)
				continue
			}
			links[k.URL] = len(v.Links)
			v.Links = append(v.Links, linkView{URL: k.URL, Title: cmp.Or(k.Title, k.URL), Host: host(k.URL), Shares: k.Shares})
		}
		for _, p := range s.Posts {
			q := postText(p.Text)
			if q == "" || seen[strings.ToLower(q)] || len(v.Posts) == storyPosts {
				continue
			}
			seen[strings.ToLower(q)] = true
			pv := postView{Text: q, URL: p.URL, Hidden: len(v.Posts) >= storyShown}
			if p.Card != nil {
				pv.CardURL, pv.CardTitle = p.Card.URL, cmp.Or(p.Card.Title, host(p.Card.URL))
			}
			v.Posts = append(v.Posts, pv)
		}
	}
	slices.SortStableFunc(v.Links, func(a, b linkView) int { return cmp.Compare(b.Shares, a.Shares) })
	v.Links = v.Links[:min(len(v.Links), storyLinks)]
	v.MorePosts = max(len(v.Posts)-storyShown, 0)
	return v, true
}

func (s *Server) front(w http.ResponseWriter, r *http.Request) {
	now := time.Now()
	if day, ok := pastDay(r.URL.Query().Get("day"), now); ok {
		v := s.live.frontDay(day, now)
		v.Notice = noticeFor(r)
		s.write(w, "front", v)
		return
	}
	s.mu.Lock()
	st := s.strip
	s.mu.Unlock()
	v := s.live.front(st, now)
	v.Notice = noticeFor(r)
	s.write(w, "front", v)
}

// pastDay parses q, YYYY-MM-DD, as a local day before now's; false when q is
// empty, bad, today or later: the live page.
func pastDay(q string, now time.Time) (time.Time, bool) {
	if q == "" {
		return time.Time{}, false
	}
	d, err := time.ParseInLocation(time.DateOnly, q, now.Location())
	if err != nil || !d.Before(midnight(now)) {
		return time.Time{}, false
	}
	return d, true
}

// frontEdition lists the stories on the front page now, for front.js to
// compare with the page's own.
func (s *Server) frontEdition(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	fmt.Fprint(w, strings.Join(s.live.frontIDs(), " "))
}

func (s *Server) story(w http.ResponseWriter, r *http.Request) {
	v, ok := s.live.story(r.PathValue("id"), time.Now())
	v.Notice = noticeFor(r)
	if !ok || isPublic(r) && s.live.isAdult(r.PathValue("id")) { // the public listener never shows adult stories
		v = storyView{frontStory: frontStory{Title: "This story has ended"}, Gone: true, Notice: noticeFor(r)}
		b, err := s.render("story", v)
		if err != nil {
			http.Error(w, "no such story", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(http.StatusNotFound)
		w.Write(b)
		return
	}
	s.write(w, "story", v)
}
