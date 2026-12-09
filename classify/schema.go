package classify

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"
)

// Kinds are the values TitleReply.Kind may take. Only news and live_event
// are stories; the rest are what else rises on Bluesky.
var Kinds = []string{"news", "live_event", "broadcast", "discussion", "meme", "game", "promo", "spam", "bot", "other"}

// Categories are the values TitleReply.Category may take; parseTitle turns
// any other into "other".
var Categories = []string{"politics", "world", "business", "tech", "science", "health", "sports",
	"entertainment", "culture", "weather", "crime", "other"}

// Limits on a title reply.
const (
	MaxTitleRunes       = 100 // the prompt asks for 80
	MaxDescriptionRunes = 300 // the prompt asks for 240; longer is cut, not retried
	MaxKeywords         = 6
	MaxEntities         = 6
)

// TitleReply is the model's answer for one cluster.
type TitleReply struct {
	Title       string   `json:"title"`
	Description string   `json:"description"` // may be empty: the title is what a retry is for
	Category    string   `json:"category"`
	Keywords    []string `json:"keywords"`
	Entities    []string `json:"entities"`
	Kind        string   `json:"kind"`
	Reason      string   `json:"reason"`
	Sexual      bool     `json:"sexual"` // mainly sexual content; a reply without it is false
}

// parseTitle reads a reply: one JSON object, possibly wrapped in a code
// fence or a sentence, as models sometimes do despite the prompt.
func parseTitle(s string) (TitleReply, error) {
	var r TitleReply
	i, j := strings.Index(s, "{"), strings.LastIndex(s, "}")
	if i < 0 || j < i {
		return r, errors.New("no JSON object in the reply")
	}
	if err := json.Unmarshal([]byte(s[i:j+1]), &r); err != nil {
		return r, err
	}
	r.Title = strings.TrimSpace(r.Title)
	r.Description = strings.Join(strings.Fields(r.Description), " ")
	if d := []rune(r.Description); len(d) > MaxDescriptionRunes {
		r.Description = string(d[:MaxDescriptionRunes])
	}
	r.Category = strings.ToLower(strings.TrimSpace(r.Category))
	r.Kind = strings.ToLower(strings.TrimSpace(r.Kind))
	r.Reason = strings.TrimSpace(r.Reason)
	if !slices.Contains(Categories, r.Category) {
		r.Category = "other" // models make up categories ("education", "technology"); not worth a retry
	}
	// Models list more than asked now and then; the first ones are kept, not
	// retried, as a long description is cut.
	r.Keywords = first(clean(r.Keywords), MaxKeywords)
	r.Entities = first(clean(r.Entities), MaxEntities)
	return r, r.validate()
}

func (r TitleReply) validate() error {
	var errs []error
	if r.Title == "" {
		errs = append(errs, errors.New("title is empty"))
	}
	if n := utf8.RuneCountInString(r.Title); n > MaxTitleRunes {
		errs = append(errs, fmt.Errorf("title has %d runes, above %d", n, MaxTitleRunes))
	}
	if !slices.Contains(Kinds, r.Kind) {
		errs = append(errs, fmt.Errorf("kind %q is not one of %s", r.Kind, strings.Join(Kinds, ", ")))
	}
	return errors.Join(errs...)
}

// first returns at most the first n of ss.
func first(ss []string, n int) []string {
	return ss[:min(len(ss), n)]
}

// clean trims each string and drops empty ones and repeats.
func clean(ss []string) []string {
	out := []string{}
	for _, s := range ss {
		s = strings.TrimSpace(s)
		if s != "" && !slices.Contains(out, s) {
			out = append(out, s)
		}
	}
	return out
}
