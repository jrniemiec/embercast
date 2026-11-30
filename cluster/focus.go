package cluster

import (
	"net/url"
	"strings"
	"unicode"

	"github.com/jrniemiec/embercast/bus"
)

// Filter decides which posts a focus area's cluster takes: those whose text
// has one of its keywords, or whose links or link card point to one of its
// domains. The zero Filter takes nothing; use NewFilter.
type Filter struct {
	words   map[string]bool // one-word keywords
	phrases []string        // keywords of several words, as " a b "
	domains []string        // hosts, without "www."
	authors map[string]bool // DIDs whose every post is kept (feed accounts)
}

// NewFilter returns the filter for keywords and domains. Keywords match
// whole words in any case; punctuation and # are ignored, so "#Rust" and
// "rust," match "rust", and "node.js" matches "node js". Domains match the
// host and its subdomains: "github.com" takes gist.github.com.
func NewFilter(keywords, domains []string) *Filter {
	f := &Filter{words: map[string]bool{}}
	for _, k := range keywords {
		switch ws := words(k); len(ws) {
		case 0:
		case 1:
			f.words[ws[0]] = true
		default:
			f.phrases = append(f.phrases, " "+strings.Join(ws, " ")+" ")
		}
	}
	for _, d := range domains {
		if d = host(d); d != "" {
			f.domains = append(f.domains, d)
		}
	}
	return f
}

// KeepAuthors makes f keep every post of these DIDs: a feed's accounts,
// whose posts go to the feed's cluster whatever they say.
func (f *Filter) KeepAuthors(dids ...string) {
	if f.authors == nil {
		f.authors = map[string]bool{}
	}
	for _, d := range dids {
		f.authors[d] = true
	}
}

// Keeps reports whether v belongs to the focus area.
func (f *Filter) Keeps(v bus.Vector) bool {
	if f.authors[v.Author] {
		return true
	}
	for _, l := range v.Links {
		if f.domain(l) {
			return true
		}
	}
	if v.Card != nil && f.domain(v.Card.URL) {
		return true
	}
	ws := words(v.Text)
	for _, w := range ws {
		if f.words[w] {
			return true
		}
	}
	if len(f.phrases) > 0 {
		text := " " + strings.Join(ws, " ") + " "
		for _, p := range f.phrases {
			if strings.Contains(text, p) {
				return true
			}
		}
	}
	return false
}

// domain reports whether link's host is one of f's domains or under one.
func (f *Filter) domain(link string) bool {
	u, err := url.Parse(link)
	if err != nil {
		return false
	}
	h := host(u.Hostname())
	for _, d := range f.domains {
		if h == d || strings.HasSuffix(h, "."+d) {
			return true
		}
	}
	return false
}

// words splits s into lower-case runs of letters and digits.
func words(s string) []string {
	return strings.FieldsFunc(strings.ToLower(s), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
}

// host lower-cases h and drops a leading "www.".
func host(h string) string {
	return strings.TrimPrefix(strings.ToLower(strings.TrimSpace(h)), "www.")
}
