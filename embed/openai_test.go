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
