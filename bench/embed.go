// Package bench runs the local-model benchmarks against golden sets in
// local/bench/ (local/embercast-benchmark-local-llms.md). It reads files only:
// no Kafka, no running processes.
package bench

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"time"

	"github.com/parquet-go/parquet-go"

	"github.com/jrniemiec/embercast/embed"
)

// Runtimes, and where each serves an OpenAI-compatible /v1/embeddings.
const (
	OpenAI = "openai"
	Ollama = "ollama"
	MLX    = "mlx"

	OllamaURL = "http://localhost:11434/v1/embeddings"
	MLXURL    = "http://localhost:8090/v1/embeddings" // deploy/mlx/server.py, make up-mlx
)

// Model is one embedding model in the benchmark.
type Model struct {
	Name    string // in vectors_<Name>.parquet and the results
	Runtime string // OpenAI | Ollama | MLX
	Model   string // as the endpoint names it
	Dims    int    // OpenAI shortens to this; 0: the model's own size
	Prefix  string // put before every text, as the model's card recommends for clustering
}

// Task prefixes from the model cards. Without them these models score worse.
const (
	nomicPrefix = "clustering: "
	gemmaPrefix = "task: clustering | query: "
	qwenPrefix  = "Instruct: Identify the topic or event the given social media post is about\nQuery: "
)

// Models are the runs agreed in the benchmark doc (rows 1, 2, 5–12; row 13,
// MLX embeddinggemma, only if Ollama's embeddinggemma is among the best).
var Models = []Model{
	{"openai-3-small-512", OpenAI, "text-embedding-3-small", 512, ""},
	{"openai-3-small-1536", OpenAI, "text-embedding-3-small", 1536, ""},
	{"ollama-nomic-embed-text", Ollama, "nomic-embed-text", 0, nomicPrefix},
	{"ollama-qwen3-embedding-0.6b", Ollama, "qwen3-embedding:0.6b", 0, qwenPrefix},
	{"ollama-qwen3-embedding-4b", Ollama, "qwen3-embedding:4b", 0, qwenPrefix},
	{"ollama-bge-m3", Ollama, "bge-m3", 0, ""},
	{"ollama-embeddinggemma", Ollama, "embeddinggemma", 0, gemmaPrefix},
	{"mlx-qwen3-embedding-0.6b-8bit", MLX, "mlx-community/Qwen3-Embedding-0.6B-8bit", 0, qwenPrefix},
	{"mlx-qwen3-embedding-4b-4bit-dwq", MLX, "mlx-community/Qwen3-Embedding-4B-4bit-DWQ", 0, qwenPrefix},
	{"mlx-bge-m3-fp16", MLX, "mlx-community/bge-m3-mlx-fp16", 0, ""},
}

// Optional is row 13, run by name only.
var Optional = []Model{
	{"mlx-embeddinggemma-300m-bf16", MLX, "mlx-community/embeddinggemma-300m-bf16", 0, gemmaPrefix},
}

// Post is one row of golden_set_embed.parquet.
type Post struct {
	Kind      string `parquet:"kind"`           // story | unrelated
	Story     string `parquet:"story,optional"` // "" for unrelated
	Bot       bool   `parquet:"bot"`            // a story of weather or earthquake alerts
	URI       string `parquet:"uri"`
	EmbedText string `parquet:"embed_text"` // bus.Post.EmbedText
}

// LoadSet reads a golden set and prepares each text as work embed does
// (embed.Prepare). Posts left shorter than minRunes are dropped, as work
// embed drops them; dropped is how many.
func LoadSet(path string, minRunes, maxRunes int) (posts []Post, texts []string, dropped int, err error) {
	rows, err := parquet.ReadFile[Post](path)
	if err != nil {
		return nil, nil, 0, err
	}
	for _, p := range rows {
		t := embed.Prepare(p.EmbedText, maxRunes)
		if len([]rune(t)) < minRunes {
			dropped++
			continue
		}
		posts = append(posts, p)
		texts = append(texts, t)
	}
	return posts, texts, dropped, nil
}

// Speed is how fast a model embedded the set, saved next to its vectors so a
// rerun that reuses them still reports it.
type Speed struct {
	PostsPerSec float64 `json:"posts_per_sec"` // after the warm-up batch
	Posts       int     `json:"posts"`         // timed, so without the warm-up batch
	Seconds     float64 `json:"seconds"`
	WarmupSec   float64 `json:"warmup_sec"` // the first batch, model loading included
	Tokens      int     `json:"tokens"`     // as billed; local servers report 0
	Batch       int     `json:"batch"`
}

type vectorRow struct {
	URI    string    `parquet:"uri"`
	Vector []float32 `parquet:"vector"`
}

// Embed returns one unit vector per text, from out/vectors_<name>.parquet when
// an earlier run left one for the same posts (and force is false), else from
// the model, one batch at a time (calls in flight would make local runtimes
// compete for the GPU). The first batch is a warm-up, not timed.
func Embed(ctx context.Context, c *embed.OpenAI, m Model, posts []Post, texts []string, batch int, out string, force bool) ([][]float32, Speed, bool, error) {
	vpath := filepath.Join(out, "vectors_"+m.Name+".parquet")
	spath := filepath.Join(out, "vectors_"+m.Name+".json")
	if !force {
		if vecs, sp, err := loadVectors(vpath, spath, posts); err == nil {
			return vecs, sp, true, nil
		}
	}
	if err := reachable(c.URL); err != nil {
		return nil, Speed{}, false, err
	}
	in := make([]string, len(texts))
	for i, t := range texts {
		in[i] = m.Prefix + t
	}
	vecs := make([][]float32, 0, len(in))
	sp := Speed{Batch: batch}
	var start time.Time
	for i := 0; i < len(in); i += batch {
		if i == batch {
			start = time.Now()
		}
		t0 := time.Now()
		vs, tokens, err := c.Embed(ctx, in[i:min(i+batch, len(in))])
		if err != nil {
			return nil, Speed{}, false, err
		}
		if i == 0 {
			sp.WarmupSec = time.Since(t0).Seconds()
		}
		sp.Tokens += tokens
		for _, v := range vs {
			if !embed.Normalize(v) {
				return nil, Speed{}, false, fmt.Errorf("%s: zero vector", m.Name)
			}
		}
		vecs = append(vecs, vs...)
	}
	if !start.IsZero() {
		sp.Posts = len(in) - batch
		sp.Seconds = time.Since(start).Seconds()
		sp.PostsPerSec = float64(sp.Posts) / sp.Seconds
	}
	if err := saveVectors(vpath, spath, posts, vecs, sp); err != nil {
		return nil, Speed{}, false, err
	}
	return vecs, sp, false, nil
}

// reachable fails fast when nothing listens at u: embed.OpenAI retries a
// network error for as long as its context allows.
func reachable(u string) error {
	pu, err := url.Parse(u)
	if err != nil {
		return err
	}
	host := pu.Host
	if pu.Port() == "" {
		host = net.JoinHostPort(pu.Hostname(), "443")
	}
	conn, err := net.DialTimeout("tcp", host, 3*time.Second)
	if err != nil {
		return fmt.Errorf("%s not reachable: %w", pu.Host, err)
	}
	return conn.Close()
}

func loadVectors(vpath, spath string, posts []Post) ([][]float32, Speed, error) {
	rows, err := parquet.ReadFile[vectorRow](vpath)
	if err != nil {
		return nil, Speed{}, err
	}
	if len(rows) != len(posts) {
		return nil, Speed{}, errors.New("different posts")
	}
	vecs := make([][]float32, len(rows))
	for i, r := range rows {
		if r.URI != posts[i].URI {
			return nil, Speed{}, errors.New("different posts")
		}
		vecs[i] = r.Vector
	}
	var sp Speed
	b, err := os.ReadFile(spath)
	if err != nil {
		return nil, Speed{}, err
	}
	if err := json.Unmarshal(b, &sp); err != nil {
		return nil, Speed{}, err
	}
	return vecs, sp, nil
}

func saveVectors(vpath, spath string, posts []Post, vecs [][]float32, sp Speed) error {
	rows := make([]vectorRow, len(posts))
	for i := range posts {
		rows[i] = vectorRow{URI: posts[i].URI, Vector: vecs[i]}
	}
	if err := parquet.WriteFile(vpath, rows); err != nil {
		return err
	}
	b, err := json.MarshalIndent(sp, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(spath, append(b, '\n'), 0o644)
}
