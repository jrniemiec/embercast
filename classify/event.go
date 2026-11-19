package classify

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"
)

// EventPrompt is the version of the event prompt in use.
const EventPrompt = "event-v2"

//go:embed prompts/event-v2.txt
var eventPrompt string

// Limits on an event reply and its input.
const (
	MaxSummaryRunes    = 400 // the prompt asks for 300; longer is cut, not retried
	MaxEventSightings  = 15  // the largest; the rest are left out of the input
	maxSightingRunes   = 300 // a description or a page's first lines
	maxEventLinksShown = 3
)

// EventInput is what the model sees of an event.
type EventInput struct {
	Families  []string
	Sightings []EventSighting // largest first; see MaxEventSightings
}

// EventSighting is one sighting as the model sees it.
type EventSighting struct {
	Source      string // bsky | wiki
	Kind        string // a cluster's kind; empty for a page
	Voices      int    // authors or editors
	Title       string
	Description string   // a cluster's description, a page's first lines
	Links       []string // headlines of the pages a cluster's posts link to, most shared first
}

// EventReply is the model's headline and summary of one event.
type EventReply struct {
	Title   string `json:"title"`
	Summary string `json:"summary"`
	Mixed   bool   `json:"mixed"` // the sightings are about more than one story
}

// Summarize writes an event's headline and summary from its sightings. The
// calls are returned on error too.
func (c *Classifier) Summarize(ctx context.Context, in EventInput) (EventReply, []Call, error) {
	var r EventReply
	calls, err := c.ask(ctx, "event", EventPrompt, eventPrompt, eventInput(in), func(s string) error {
		var err error
		r, err = parseEvent(s)
		return err
	})
	return r, calls, err
}

func eventInput(in EventInput) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Event: %d sightings, seen by %s.\nSightings, largest first:\n", len(in.Sightings), strings.Join(in.Families, " and "))
	for i, s := range in.Sightings {
		if i == MaxEventSightings {
			fmt.Fprintf(&b, "(%d smaller sightings left out)\n", len(in.Sightings)-i)
			break
		}
		what := "Bluesky cluster, " + s.Kind + fmt.Sprintf(", %d authors", s.Voices)
		if s.Source != "bsky" {
			what = fmt.Sprintf("Wikipedia page, %d editors", s.Voices)
		}
		fmt.Fprintf(&b, "%d. [%s] %s", i+1, what, oneLine(s.Title, MaxTitleRunes))
		if d := oneLine(s.Description, maxSightingRunes); d != "" {
			b.WriteString(" — " + d)
		}
		b.WriteString("\n")
		if n := min(len(s.Links), maxEventLinksShown); n > 0 {
			ls := make([]string, n)
			for j := range n {
				ls[j] = oneLine(s.Links[j], MaxTitleRunes)
			}
			b.WriteString("   linked: " + strings.Join(ls, " | ") + "\n")
		}
	}
	return b.String()
}

func oneLine(s string, maxRunes int) string {
	s = strings.Join(strings.Fields(s), " ")
	if r := []rune(s); len(r) > maxRunes {
		s = string(r[:maxRunes])
	}
	return s
}

// parseEvent reads a reply: one JSON object, possibly wrapped.
func parseEvent(s string) (EventReply, error) {
	var r EventReply
	i, j := strings.Index(s, "{"), strings.LastIndex(s, "}")
	if i < 0 || j < i {
		return r, errors.New("no JSON object in the reply")
	}
	if err := json.Unmarshal([]byte(s[i:j+1]), &r); err != nil {
		return r, err
	}
	r.Title = strings.TrimSpace(r.Title)
	r.Summary = oneLine(r.Summary, MaxSummaryRunes)
	var errs []error
	if r.Title == "" {
		errs = append(errs, errors.New("title is empty"))
	}
	if n := utf8.RuneCountInString(r.Title); n > MaxTitleRunes {
		errs = append(errs, fmt.Errorf("title has %d runes, above %d", n, MaxTitleRunes))
	}
	if r.Summary == "" {
		errs = append(errs, errors.New("summary is empty"))
	}
	return r, errors.Join(errs...)
}
