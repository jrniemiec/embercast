package embed

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

// fakeOpenAI answers like the embeddings endpoint: text i gets vector
// {len(text), 1}, returned in reverse order to check that Index is used.
// fail decides, per call number, a status to fail with first.
func fakeOpenAI(t *testing.T, fail func(call int) int) (*OpenAI, *atomic.Int32) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := int(calls.Add(1))
		if r.Header.Get("Authorization") != "Bearer k" {
			t.Errorf("Authorization = %q", r.Header.Get("Authorization"))
		}
		if status := fail(n); status != 0 {
			w.Header().Set("Retry-After", "0")
			http.Error(w, `{"error":"no"}`, status)
			return
		}
		var req struct {
			Model      string   `json:"model"`
			Input      []string `json:"input"`
			Dimensions int      `json:"dimensions"`
		}
		json.NewDecoder(r.Body).Decode(&req)
		if req.Model != "m" || req.Dimensions != 2 {
			t.Errorf("request = %+v", req)
		}
		type item struct {
			Index     int       `json:"index"`
			Embedding []float32 `json:"embedding"`
		}
		var data []item
		for i := len(req.Input) - 1; i >= 0; i-- {
			data = append(data, item{i, []float32{float32(len(req.Input[i])), 1}})
		}
		json.NewEncoder(w).Encode(map[string]any{"data": data, "usage": map[string]int{"total_tokens": 7}})
	}))
	t.Cleanup(srv.Close)
	return &OpenAI{URL: srv.URL, Key: "k", Model: "m", Dims: 2, Timeout: 5 * time.Second,
		FirstRetry: time.Millisecond, MaxRetry: time.Millisecond}, &calls
}

func TestOpenAIKeepsOrder(t *testing.T) {
	o, _ := fakeOpenAI(t, func(int) int { return 0 })
	vs, tok, err := o.Embed(context.Background(), []string{"a", "bbb", "cc"})
	if err != nil {
		t.Fatal(err)
	}
	if tok != 7 || vs[0][0] != 1 || vs[1][0] != 3 || vs[2][0] != 2 {
		t.Errorf("got %v, %d tokens", vs, tok)
	}
}

func TestOpenAIRetriesRateLimitAnd5xx(t *testing.T) {
	o, calls := fakeOpenAI(t, func(n int) int {
		return map[int]int{1: http.StatusTooManyRequests, 2: http.StatusBadGateway}[n]
	})
	if _, _, err := o.Embed(context.Background(), []string{"a"}); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 3 {
		t.Errorf("calls = %d, want 3", calls.Load())
	}
}

func TestOpenAIDoesNotRetryBadKey(t *testing.T) {
	o, calls := fakeOpenAI(t, func(int) int { return http.StatusUnauthorized })
	_, _, err := o.Embed(context.Background(), []string{"a"})
	if err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("err = %v, want a 401", err)
	}
	if calls.Load() != 1 {
		t.Errorf("calls = %d, want 1", calls.Load())
	}
}

func TestOpenAIStopsRetryingWhenCancelled(t *testing.T) {
	o, _ := fakeOpenAI(t, func(int) int { return http.StatusServiceUnavailable })
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, _, err := o.Embed(ctx, []string{"a"}); err == nil {
		t.Fatal("no error after cancel")
	}
}

func TestOpenAICountsCost(t *testing.T) {
	o, _ := fakeOpenAI(t, func(int) int { return 0 })
	o.Model, o.Price = "m", 2 // $2 per million tokens; the fake bills 7 tokens a call
	before := testutil.ToFloat64(costTotal.WithLabelValues("m"))
	if _, _, err := o.Embed(context.Background(), []string{"a"}); err != nil {
		t.Fatal(err)
	}
	if got := testutil.ToFloat64(costTotal.WithLabelValues("m")) - before; got != 14e-6 {
		t.Errorf("cost = %g, want 14e-6", got)
	}
}

func TestOpenAIStopsAtDailyBudget(t *testing.T) {
	o, calls := fakeOpenAI(t, func(int) int { return 0 })
	day := time.Date(2026, 11, 20, 23, 0, 0, 0, time.UTC)
	o.Price, o.DailyUSD = 1e6, 10 // $1 a token; the fake bills 7 tokens a call
	o.now = func() time.Time { return day }
	ctx := context.Background()
	for i, want := range []error{nil, nil, ErrBudget} { // $7, $14: the third call is refused
		if _, _, err := o.Embed(ctx, []string{"a"}); err != want {
			t.Fatalf("call %d: err = %v, want %v", i+1, err, want)
		}
	}
	if calls.Load() != 2 {
		t.Errorf("calls = %d, want 2", calls.Load())
	}
	day = day.Add(2 * time.Hour) // past midnight UTC: a new day's spend
	if _, _, err := o.Embed(ctx, []string{"a"}); err != nil {
		t.Errorf("next day: err = %v", err)
	}
}

// Dims 0 sends no dimensions: local OpenAI-compatible servers (Ollama, MLX)
// return the model's own size.
func TestOpenAIOmitsZeroDims(t *testing.T) {
	var body map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewDecoder(r.Body).Decode(&body)
		w.Write([]byte(`{"data":[{"index":0,"embedding":[1,0]}],"usage":{"total_tokens":0}}`))
	}))
	defer srv.Close()
	o := &OpenAI{URL: srv.URL, Model: "m", Timeout: 5 * time.Second}
	if _, _, err := o.Embed(context.Background(), []string{"a"}); err != nil {
		t.Fatal(err)
	}
	if _, ok := body["dimensions"]; ok {
		t.Errorf("request has dimensions: %v", body)
	}
}

// A local server (Ollama) gets the prefix before every text and no
// Authorization header when there is no key.
func TestOpenAIPrefixAndNoKey(t *testing.T) {
	var got []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if h := r.Header.Get("Authorization"); h != "" {
			t.Errorf("Authorization = %q, want none", h)
		}
		var req struct {
			Input []string `json:"input"`
		}
		json.NewDecoder(r.Body).Decode(&req)
		got = req.Input
		data := []map[string]any{}
		for i := range req.Input {
			data = append(data, map[string]any{"index": i, "embedding": []float32{1, 0}})
		}
		json.NewEncoder(w).Encode(map[string]any{"data": data})
	}))
	defer srv.Close()
	o := &OpenAI{URL: srv.URL, Model: "nomic-embed-text", Dims: 2, Prefix: "clustering: ", Timeout: 5 * time.Second}
	texts := []string{"a", "b"}
	if _, _, err := o.Embed(context.Background(), texts); err != nil {
		t.Fatal(err)
	}
	if strings.Join(got, "|") != "clustering: a|clustering: b" {
		t.Errorf("input = %q", got)
	}
	if texts[0] != "a" {
		t.Errorf("caller's texts changed: %q", texts)
	}
}

// Ollama's 400 for a lost model runner is retried; another 400 is not.
func TestOpenAIRetriesLostRunner(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch calls.Add(1) {
		case 1:
			http.Error(w, `{"error":{"message":"Post \"http://127.0.0.1:60618/tokenize\": dial tcp 127.0.0.1:60618: connect: connection reset by peer"}}`, 400)
		case 2:
			http.Error(w, `{"error":{"message":"Post \"http://127.0.0.1:60618/tokenize\": EOF"}}`, 400)
		default:
			json.NewEncoder(w).Encode(map[string]any{"data": []map[string]any{{"index": 0, "embedding": []float32{1, 0}}}})
		}
	}))
	defer srv.Close()
	o := &OpenAI{URL: srv.URL, Model: "m", Dims: 2, Timeout: 5 * time.Second, FirstRetry: time.Millisecond, MaxRetry: time.Millisecond}
	if _, _, err := o.Embed(context.Background(), []string{"a"}); err != nil {
		t.Fatal(err)
	}
	if n := calls.Load(); n != 3 {
		t.Errorf("calls = %d, want 3", n)
	}
	bad := &apiError{status: 400, body: `{"error":"invalid input"}`}
	if bad.retryable() {
		t.Error("a plain 400 is retryable")
	}
}
