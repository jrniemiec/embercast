package config

import "testing"

func TestEmbedNeedsKey(t *testing.T) {
	for url, want := range map[string]bool{
		"https://api.openai.com/v1/embeddings": true,
		"http://localhost:11434/v1/embeddings": false,
		"http://localhost:8090/v1/embeddings":  false,
	} {
		if got := (Embed{URL: url}).NeedsKey(); got != want {
			t.Errorf("NeedsKey(%s) = %v, want %v", url, got, want)
		}
	}
}
