package wikiwatch

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Defaults for fetching page info.
const (
	SummaryURL          = "https://en.wikipedia.org/api/rest_v1/page/summary/"
	DefaultFetchTimeout = 15 * time.Second
	maxSummaryRunes     = 600
)

// Fetcher gets a page's first lines from Wikipedia's REST API. Wikimedia
// refuses requests without a User-Agent.
type Fetcher struct {
	URL       string // SummaryURL; the escaped title is appended
	UserAgent string
	Timeout   time.Duration

	HTTP *http.Client // nil: http.DefaultClient
}

// Summary returns the page's lead: its short description and first lines.
// A redirect is followed to its target.
func (f *Fetcher) Summary(ctx context.Context, title string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, f.Timeout)
	defer cancel()
	u := f.URL + url.PathEscape(strings.ReplaceAll(title, " ", "_"))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("User-Agent", f.UserAgent)
	req.Header.Set("Accept", "application/json")
	cl := f.HTTP
	if cl == nil {
		cl = http.DefaultClient
	}
	resp, err := cl.Do(req)
	if err != nil {
		return "", fmt.Errorf("page summary: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return "", fmt.Errorf("page summary: %d: %s", resp.StatusCode, strings.TrimSpace(string(b)))
	}
	var r struct {
		Description string `json:"description"`
		Extract     string `json:"extract"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&r); err != nil {
		return "", fmt.Errorf("page summary: %w", err)
	}
	s := strings.Join(strings.Fields(r.Extract), " ")
	if d := strings.TrimSpace(r.Description); d != "" {
		s = d + ". " + s
	}
	if rs := []rune(s); len(rs) > maxSummaryRunes {
		s = string(rs[:maxSummaryRunes])
	}
	return s, nil
}
