package config

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func writeFile(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "embercast.jsonc")
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestDefaultIsValid(t *testing.T) {
	if err := Default().Validate(); err != nil {
		t.Fatalf("Default().Validate() = %v", err)
	}
}

// The example lists every key at its default; this keeps it from drifting.
func TestExampleMatchesDefault(t *testing.T) {
	got, err := Load(filepath.Join("..", "..", "examples", "config", "embercast.jsonc"))
	if err != nil {
		t.Fatal(err)
	}
	if want := Default(); !reflect.DeepEqual(got, want) {
		t.Errorf("example config differs from Default():\n got %+v\nwant %+v", got, want)
	}
}

func TestLoadKeepsDefaultsForMissingKeys(t *testing.T) {
	path := writeFile(t, `{
		// only two keys
		"log": {"level": "debug"},
		"bsky": {"checkpoint_every": "2s",},
	}`)
	got, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	want := Default()
	want.Log.Level = "debug"
	want.Bsky.CheckpointEvery = Duration(2 * time.Second)
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Load = %+v\nwant %+v", got, want)
	}
}

func TestLoadErrors(t *testing.T) {
	tests := []struct {
		name, body, want string
	}{
		{"unknown key", `{"bsky": {"min_rune": 10}}`, `unknown field "min_rune"`},
		{"number for a duration", `{"bsky": {"lost_warn": 10}}`, `must be a string`},
		{"bad duration", `{"bsky": {"lost_warn": "10 seconds"}}`, `parse duration`},
	}
	for _, tt := range tests {
		_, err := Load(writeFile(t, tt.body))
		if err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s: Load error = %v, want it to contain %q", tt.name, err, tt.want)
		}
	}
}

func TestLoadMissingFile(t *testing.T) {
	_, err := Load(filepath.Join(t.TempDir(), "none.jsonc"))
	if !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("Load of a missing file = %v, want fs.ErrNotExist", err)
	}
}

func TestValidateReportsEveryError(t *testing.T) {
	c := Default()
	c.Log.Level = "loud"
	c.Kafka.Brokers = nil
	c.Bsky.URLs = []string{"https://example.com"}
	c.Bsky.MaxRetry = Duration(time.Millisecond)
	c.Metrics.Ports = map[string]int{"read bsky": 9101, "read wiki": 9101}
	err := c.Validate()
	if err == nil {
		t.Fatal("Validate = nil")
	}
	for _, key := range []string{"log.level", "kafka.brokers", "bsky.urls", "bsky.max_retry", "metrics.ports"} {
		if !strings.Contains(err.Error(), key) {
			t.Errorf("Validate error %q does not mention %s", err, key)
		}
	}
}

func TestSourceCarriesEveryField(t *testing.T) {
	for _, src := range []any{Default().Bsky.Source(), Default().Wiki.Source()} {
		v := reflect.ValueOf(src)
		for i := range v.NumField() {
			if v.Field(i).IsZero() {
				t.Errorf("%s.%s is zero: Source does not set it", v.Type(), v.Type().Field(i).Name)
			}
		}
	}
}

// Ollama needs no key and no price: a local model costs nothing to cap.
func TestClassifyOllama(t *testing.T) {
	c := Default()
	c.Classify.Provider, c.Classify.Model = "ollama", "qwen3:8b"
	if err := c.Validate(); err != nil {
		t.Fatalf("Validate = %v", err)
	}
	if env := c.Classify.KeyEnv(); env != "" {
		t.Errorf("KeyEnv = %q", env)
	}
	if _, err := c.Classify.Classifier(""); err != nil {
		t.Errorf("Classifier = %v", err)
	}
	c.Classify.Provider, c.Classify.NumCtx = "llama", -1
	err := c.Validate()
	for _, key := range []string{"classify.provider", "classify.num_ctx"} {
		if err == nil || !strings.Contains(err.Error(), key) {
			t.Errorf("Validate error %v does not mention %s", err, key)
		}
	}
}
