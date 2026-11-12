package embed

import (
	"regexp"
	"strings"
)

var (
	// A URL says where, not what: two posts linking the same story in
	// different words should meet on the words. Bluesky shows long links
	// shortened without the scheme ("nytimes.com/2026/11/…"), so a word
	// with a dot before a slash counts too.
	urlRe = regexp.MustCompile(`https?://\S+|\b[\w-]+(?:\.[\w-]+)+/\S*`)
	// A mention names who is talked to, which every reply in a thread
	// shares; it would pull a thread together regardless of its topic.
	mentionRe = regexp.MustCompile(`(^|\s)@[\w.-]+`)
	// A hashtag keeps its word: #earthquake is about an earthquake.
	hashtagRe = regexp.MustCompile(`#(\w+)`)
)

// Prepare returns text as the model should see it: without URLs and
// mentions, hashtags as plain words, whitespace collapsed, and cut to at
// most maxRunes. The original text is what travels on; this is only what is
// embedded.
func Prepare(text string, maxRunes int) string {
	text = urlRe.ReplaceAllString(text, " ")
	text = mentionRe.ReplaceAllString(text, "$1")
	text = hashtagRe.ReplaceAllString(text, "$1")
	text = strings.Join(strings.Fields(text), " ")
	if r := []rune(text); len(r) > maxRunes {
		text = strings.TrimSpace(string(r[:maxRunes]))
	}
	return text
}
