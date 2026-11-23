package embed

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jrniemiec/embercast/internal/elog"
)

// Defaults for OpenAI and the embed config section.
const (
	OpenAIURL         = "https://api.openai.com/v1/embeddings"
	DefaultModel      = "text-embedding-3-small"
	DefaultDims       = 512 // OpenAI shortens the vector itself; 512 keeps most of 1536's quality
	DefaultTimeout    = time.Minute
	DefaultFirstRetry = time.Second
	DefaultMaxRetry   = time.Minute
	DefaultPrice      = 0.02 // dollars per million tokens, text-embedding-3-small list price 2026-11
	DefaultDailyUSD   = 3.0  // ~3 times the measured ~$0.95 a day for work embed
)

// ErrBudget is returned, and no call made, once the UTC day's spend has
// reached DailyUSD. Spend resets at midnight UTC, and at a restart.
var ErrBudget = errors.New("embed: daily budget reached")

// OpenAI calls OpenAI's embeddings endpoint. Retryable failures (rate
// limits, 5xx, network errors, timeouts) are retried with backoff for as long
// as ctx allows, so an outage makes work embed fall behind and catch up
// instead of exiting. Anything else (a bad key, a bad request) is returned:
// retrying it would fail the same way forever.
type OpenAI struct {
	URL        string
	Key        string
	Model      string
	Dims       int
	Prefix     string        // put before every text, as some models' cards ask ("clustering: " for nomic-embed-text)
	Timeout    time.Duration // one request
	FirstRetry time.Duration // doubles up to MaxRetry
	MaxRetry   time.Duration
	Price      float64 // dollars per million tokens, for embercast_embed_cost_usd_total
	DailyUSD   float64 // spend cap per UTC day; 0: no cap

	HTTP *http.Client // nil: http.DefaultClient

	mu     sync.Mutex
	day    string           // the UTC day spent is for
	spent  float64          // dollars, today
	warned bool             // MsgEmbedBudget logged today
	now    func() time.Time // time.Now; tests replace it
}

// overBudget reports whether today's spend has reached DailyUSD, logging it
// once a day, and starts a new day's spend at midnight UTC.
func (o *OpenAI) overBudget() bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	now := time.Now
	if o.now != nil {
		now = o.now
	}
	if d := now().UTC().Format(time.DateOnly); d != o.day {
		o.day, o.spent, o.warned = d, 0, false
	}
	reached := o.DailyUSD > 0 && o.spent >= o.DailyUSD
	v := 0.0
	if reached {
		v = 1
		if !o.warned {
			o.warned = true
			elog.Warn(elog.MsgEmbedBudget, elog.Model, o.Model, "daily_usd", o.DailyUSD, "spent_usd", o.spent)
		}
	}
	budgetReached.WithLabelValues(o.Model).Set(v)
	return reached
}

// spend adds a call's cost to today's spend and to the cost metric.
func (o *OpenAI) spend(tokens int) {
	cost := float64(tokens) * o.Price / 1e6
	o.mu.Lock()
	o.spent += cost
	o.mu.Unlock()
	costTotal.WithLabelValues(o.Model).Add(cost)
}

// apiError is a reply other than 200.
type apiError struct {
	status     int
	body       string
	retryAfter time.Duration // from the Retry-After header; 0 if none
}

func (e *apiError) Error() string { return fmt.Sprintf("openai: %d: %s", e.status, e.body) }

func (e *apiError) retryable() bool {
	return e.status == http.StatusTooManyRequests || e.status >= 500 || e.runnerLost()
}

// runnerLost reports Ollama's 400 for a call whose model runner dropped the
// connection: under parallel calls (or large batches) the runner resets or
// crashes and Ollama restarts it, so the same call succeeds again. Seen on
// Ollama 0.40.17: 400 Post "http://127.0.0.1:<port>/tokenize": dial tcp ...:
// connection reset by peer; also reported as ...: EOF (ollama/ollama#6094).
func (e *apiError) runnerLost() bool {
	return e.status == http.StatusBadRequest &&
		(strings.Contains(e.body, "connection reset by peer") || strings.Contains(e.body, `": EOF`))
}

// Embed returns one vector per text, in order, and the tokens OpenAI billed.
// Texts must not be empty: OpenAI rejects an empty input. Once today's spend
// has reached DailyUSD it returns ErrBudget without calling.
func (o *OpenAI) Embed(ctx context.Context, texts []string) ([][]float32, int, error) {
	if o.overBudget() {
		return nil, 0, ErrBudget
	}
	wait := o.FirstRetry
	for {
		vecs, tokens, err := o.call(ctx, texts)
		if err == nil {
			o.spend(tokens)
			return vecs, tokens, nil
		}
		if ctx.Err() == nil {
			apiErrorsTotal.WithLabelValues(o.Model).Inc()
		}
		var ae *apiError
		if errors.As(err, &ae) && !ae.retryable() {
			return nil, 0, err
		}
		if ctx.Err() != nil {
			return nil, 0, ctx.Err()
		}
		d := wait
		if ae != nil && ae.retryAfter > d {
			d = ae.retryAfter
		}
		elog.Warn(elog.MsgEmbedRetry, elog.Model, o.Model, elog.Count, len(texts), "retry_in", d.String(), elog.Err, err.Error())
		select {
		case <-time.After(d):
		case <-ctx.Done():
			return nil, 0, ctx.Err()
		}
		wait = min(2*wait, o.MaxRetry)
	}
}

func (o *OpenAI) call(ctx context.Context, texts []string) ([][]float32, int, error) {
	input := texts
	if o.Prefix != "" {
		input = make([]string, len(texts))
		for i, t := range texts {
			input[i] = o.Prefix + t
		}
	}
	in := map[string]any{"model": o.Model, "input": input}
	if o.Dims > 0 { // 0: the model's own size; local OpenAI-compatible servers need no dimensions
		in["dimensions"] = o.Dims
	}
	body, err := json.Marshal(in)
	if err != nil {
		return nil, 0, err
	}
	ctx, cancel := context.WithTimeout(ctx, o.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, o.URL, bytes.NewReader(body))
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	if o.Key != "" { // a local server needs none
		req.Header.Set("Authorization", "Bearer "+o.Key)
	}
	cl := o.HTTP
	if cl == nil {
		cl = http.DefaultClient
	}
	resp, err := cl.Do(req)
	if err != nil {
		return nil, 0, fmt.Errorf("openai: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		secs, _ := strconv.Atoi(resp.Header.Get("Retry-After"))
		return nil, 0, &apiError{status: resp.StatusCode, body: string(bytes.TrimSpace(b)), retryAfter: time.Duration(secs) * time.Second}
	}
	var r struct {
		Data []struct {
			Index     int       `json:"index"`
			Embedding []float32 `json:"embedding"`
		} `json:"data"`
		Usage struct {
			TotalTokens int `json:"total_tokens"`
		} `json:"usage"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&r); err != nil {
		return nil, 0, fmt.Errorf("openai: decode reply: %w", err)
	}
	if len(r.Data) != len(texts) {
		return nil, 0, fmt.Errorf("openai: %d vectors for %d texts", len(r.Data), len(texts))
	}
	vecs := make([][]float32, len(texts))
	for _, d := range r.Data {
		if d.Index < 0 || d.Index >= len(texts) || vecs[d.Index] != nil {
			return nil, 0, fmt.Errorf("openai: bad or repeated index %d", d.Index)
		}
		vecs[d.Index] = d.Embedding
	}
	return vecs, r.Usage.TotalTokens, nil
}
