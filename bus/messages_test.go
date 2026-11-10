package bus

import (
	"encoding/json"
	"testing"
	"time"
)

// Event time must survive the wire unchanged, including its location offset
// collapsing to UTC — matching and lateness depend only on the instant.
func TestRoundTrip(t *testing.T) {
	at := time.Date(2026, 11, 9, 8, 12, 30, 0, time.UTC)
	in := Post{
		V:      PostV,
		At:     at,
		URI:    "at://did:plc:abc/app.bsky.feed.post/3k",
		Author: "did:plc:abc",
		Text:   "quake in valparaiso",
		Lang:   []string{"en"},
	}
	b, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	var out Post
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatal(err)
	}
	if !out.At.Equal(at) {
		t.Errorf("At = %v, want %v", out.At, at)
	}
	if out.URI != in.URI || out.Author != in.Author || out.Text != in.Text {
		t.Errorf("got %+v, want %+v", out, in)
	}
}

// A consumer reading an older message must see its V, not the current one.
func TestVersionIsCarriedNotAssumed(t *testing.T) {
	var p Post
	if err := json.Unmarshal([]byte(`{"v":0,"uri":"at://x"}`), &p); err != nil {
		t.Fatal(err)
	}
	if p.V != 0 {
		t.Errorf("V = %d, want 0 as sent", p.V)
	}
}

func TestKeys(t *testing.T) {
	tests := []struct {
		name string
		msg  Message
		want string
	}{
		{"post keys on author", Post{Author: "did:plc:abc", URI: "at://x"}, "did:plc:abc"},
		{"edit keys on page title", Edit{Title: "2026 Chile earthquake", ID: 7}, "2026 Chile earthquake"},
		{"cluster keys on id", Cluster{ID: "c-8812"}, "c-8812"},
		{"spike keys on page title", Spike{Title: "GPT-6"}, "GPT-6"},
		{"gdelt keys on id", GdeltEvent{ID: "1234567890"}, "1234567890"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.msg.Key(); got != tt.want {
				t.Errorf("Key() = %q, want %q", got, tt.want)
			}
		})
	}
}

// A key must never be empty: an empty key makes Kafka partition at random,
// which breaks per-author and per-page ordering.
func TestKeyIsNeverEmptyForRealMessages(t *testing.T) {
	msgs := []Message{
		Post{Author: "did:plc:abc"},
		Edit{Title: "X"},
		Cluster{ID: "c1"},
		Spike{Title: "X"},
		GdeltEvent{ID: "1"},
	}
	for _, m := range msgs {
		if m.Key() == "" {
			t.Errorf("%T.Key() is empty", m)
		}
	}
}

func TestEditBytes(t *testing.T) {
	if got := (Edit{SizeOld: 5000, SizeNew: 120}).Bytes(); got != -4880 {
		t.Errorf("Bytes() = %d, want -4880", got)
	}
	if got := (Edit{SizeOld: 100, SizeNew: 400}).Bytes(); got != 300 {
		t.Errorf("Bytes() = %d, want 300", got)
	}
}
