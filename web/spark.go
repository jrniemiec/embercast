package web

import (
	"fmt"
	"html/template"
	"strings"
	"time"

	"github.com/jrniemiec/embercast/event"
)

// slot is the sparkline's resolution: the burst counters' bucket.
const slot = 5 * time.Minute

// sparkData is what a sparkline draws, in minutes before now.
type sparkData struct {
	window time.Duration
	slots  []float64 // index k: the highest burst score k slots before now; 0 where no cluster published
	edits  []float64 // one tick per edit of the event's pages
}

// sparkFor collects e's sparkline data from the series and edits. Call it
// with l.mu held.
func (l *Live) sparkFor(e *event.Event, now time.Time) sparkData {
	d := sparkData{window: l.window, slots: make([]float64, int(l.window/slot)+1)}
	mins := func(t time.Time) float64 { return now.Sub(t).Minutes() }
	for _, s := range e.Sightings {
		switch s.Source {
		case "bsky":
			for _, p := range l.series[s.Ref] {
				k := int((now.Sub(p.at) + slot/2) / slot)
				if k >= 0 && k < len(d.slots) {
					d.slots[k] = max(d.slots[k], p.burst)
				}
			}
		case "wiki":
			for _, t := range l.edits[s.Ref] {
				if m := mins(t); m >= 0 && m <= l.window.Minutes() {
					d.edits = append(d.edits, m)
				}
			}
		}
	}
	return d
}

// svg draws d w by h: the burst line and the edit ticks, with hour labels
// when labels is set (the expanded row's chart).
func (d sparkData) svg(w, h float64, labels bool) template.HTML {
	span := d.window.Minutes()
	x := func(m float64) float64 { return w - m/span*w }
	top := 8.0 // the y scale never goes below a burst score of 8, so small bursts stay small
	for _, v := range d.slots {
		top = max(top, v)
	}
	top *= 1.05
	base := h - 1
	if labels {
		base = h - 12
	}
	y := func(v float64) float64 { return base - v/top*(base-2) }

	var b strings.Builder
	size := fmt.Sprintf(` width="%g" height="%g"`, w, h)
	if labels {
		size = ""
	}
	fmt.Fprintf(&b, `<svg class="spark"%s viewBox="0 0 %g %g" preserveAspectRatio="none">`, size, w, h)
	drawn := false
	for _, v := range d.slots {
		drawn = drawn || v > 0
	}
	if drawn {
		var pts []string
		for k := len(d.slots) - 1; k >= 0; k-- { // oldest first, left to right
			pts = append(pts, fmt.Sprintf("%.1f,%.1f", x(float64(k)*slot.Minutes()), y(d.slots[k])))
		}
		line := strings.Join(pts, " L")
		fmt.Fprintf(&b, `<path class="a" d="M0,%g L%s L%g,%g Z"/><path class="l" d="M%s"/>`, base, line, w, base, line)
	}
	tick := 5.0
	if labels {
		tick = 10
	}
	for _, m := range d.edits {
		fmt.Fprintf(&b, `<line class="w" x1="%.1f" x2="%.1f" y1="%g" y2="%g"/>`, x(m), x(m), base, base-tick)
	}
	if labels {
		hours := int(span / 60)
		for hr := hours; hr >= 0; hr -= 2 {
			text := "now"
			if hr > 0 {
				text = fmt.Sprintf("-%dh", hr)
			}
			fmt.Fprintf(&b, `<text class="lbl" x="%.1f" y="%g">%s</text>`, min(x(float64(hr*60)), w-24), h-1, text)
		}
	}
	b.WriteString("</svg>")
	return template.HTML(b.String()) // built from numbers only
}
