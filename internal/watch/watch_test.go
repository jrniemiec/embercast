package watch

import (
	"fmt"
	"testing"
	"time"
)

var t0 = time.Date(2026, 11, 17, 18, 0, 0, 0, time.UTC)

func line(level, msg, extra string) []byte {
	return []byte(fmt.Sprintf(`{"time":"2026-11-17T10:00:00-08:00","level":%q,"msg":%q,"component":"read bsky"%s}`, level, msg, extra))
}

func TestLineAlerts(t *testing.T) {
	tests := []struct {
		name string
		line []byte
		want string
	}{
		{"error", line("ERROR", "publish failed", `,"err":"broker down"`), "error: publish failed broker down"},
		{"lost data", line("WARN", "source resumed", `,"gap":"2s","lost":"55s"`), "resumed after 2s, lost 55s of the stream"},
		{"resumed fine", line("INFO", "source resumed", `,"gap":"1s","lost":"0s"`), ""},
		{"budget", line("WARN", "llm budget reached", ""), "LLM budget reached: no titles until midnight UTC"},
		{"embed budget", line("WARN", "embedding budget reached", ""), "Embedding budget reached: no embeddings until midnight UTC"},
		{"stats", line("INFO", "stats", ""), ""},
		{"not json", []byte("panic: boom"), ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			as := New(DefaultConfig()).Line("read-bsky.jsonl", tt.line, t0)
			got := ""
			if len(as) > 0 {
				got = as[0].Text
				if as[0].Title != "read bsky" {
					t.Errorf("title = %q", as[0].Title)
				}
			}
			if got != tt.want || len(as) > 1 {
				t.Errorf("alerts = %+v, want %q", as, tt.want)
			}
		})
	}
}

// Two chains run the same commands: an alert names the env, and the same
// error in each chain is two alerts, not one suppressed.
func TestEnvInTitle(t *testing.T) {
	w := New(DefaultConfig())
	l := func(env string) []byte {
		return []byte(`{"level":"ERROR","msg":"publish failed","component":"work cluster","env":"` + env + `"}`)
	}
	a := w.Line("local/logs/work-cluster.jsonl", l("prod"), t0)
	b := w.Line("local/logs/nomic/work-cluster.jsonl", l("shadow"), t0)
	if len(a) != 1 || a[0].Title != "work cluster (prod)" || len(b) != 1 || b[0].Title != "work cluster (shadow)" {
		t.Errorf("alerts = %+v, %+v", a, b)
	}
}

func TestRepeatSuppressed(t *testing.T) {
	w := New(DefaultConfig())
	l := line("ERROR", "publish failed", "")
	if len(w.Line("f", l, t0)) != 1 || len(w.Line("f", l, t0.Add(time.Minute))) != 0 {
		t.Fatal("a repeat within repeat_after was not suppressed")
	}
	if len(w.Line("f", l, t0.Add(DefaultRepeatAfter))) != 1 {
		t.Error("the alert did not come back after repeat_after")
	}
}

func TestReconnectBurst(t *testing.T) {
	w := New(DefaultConfig())
	n := 0
	for i := 0; i < DefaultReconnectBurst; i++ {
		n += len(w.Line("f", line("INFO", "source reconnecting", ""), t0.Add(time.Duration(i)*30*time.Second)))
	}
	if n != 1 {
		t.Errorf("%d alerts for %d reconnects in 5 minutes, want 1", n, DefaultReconnectBurst)
	}
}

func TestSilence(t *testing.T) {
	w := New(DefaultConfig())
	w.Line("w.jsonl", line("INFO", "stats", ""), t0)
	w.Line("once.jsonl", line("INFO", "config loaded", ""), t0) // a one-off command: never silent
	if as := w.Check(t0.Add(2 * time.Minute)); len(as) != 0 {
		t.Fatalf("silent after 2m: %+v", as)
	}
	as := w.Check(t0.Add(4 * time.Minute))
	if len(as) != 1 || as[0].Title != "read bsky" {
		t.Fatalf("after 4m: %+v, want one silence alert", as)
	}
	if len(w.Check(t0.Add(5*time.Minute))) != 0 {
		t.Error("silence alert repeated")
	}
	if as := w.Line("w.jsonl", line("INFO", "stats", ""), t0.Add(6*time.Minute)); len(as) != 1 || as[0].Text != "writing again" {
		t.Errorf("on return: %+v", as)
	}
	w.Resync(t0.Add(20 * time.Minute))
	if len(w.Check(t0.Add(21*time.Minute))) != 0 {
		t.Error("a pause of the watcher read as silence")
	}
	w.Line("w.jsonl", line("INFO", "stopped", ""), t0.Add(22*time.Minute))
	if len(w.Check(t0.Add(30*time.Minute))) != 0 {
		t.Error("a clean stop read as silence")
	}
}
