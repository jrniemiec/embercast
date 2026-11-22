package bench

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/parquet-go/parquet-go"

	"github.com/jrniemiec/embercast/classify"
)

// OllamaHost is Ollama's native API, for chat and for its loaded models.
const OllamaHost = "http://127.0.0.1:11434"

// LLMModel is one local LLM in the benchmark, served by Ollama.
type LLMModel struct {
	Name  string // ollama model, e.g. qwen3:8b
	Think bool   // thinking mode; off for every model, as production would run it
}

// LLMModels are the models agreed in the benchmark doc.
var LLMModels = []LLMModel{
	{Name: "qwen3:8b"},
	{Name: "gemma3:12b"},
	{Name: "llama3.1:8b"},
}

// Case is one row of golden_set_llm.parquet: a recorded gpt-4o-mini call.
type Case struct {
	Job       string `parquet:"job"`     // title | event
	Stratum   string `parquet:"stratum"` // category for titles, "source size" for events
	Subject   string `parquet:"subject"` // cluster or event ID
	Prompt    string `parquet:"prompt"`  // prompt version of the recorded call
	Model     string `parquet:"model"`
	Input     string `parquet:"input"`
	Output    string `parquet:"output"` // gpt-4o-mini's answer
	TokensIn  int32  `parquet:"tokens_in"`
	TokensOut int32  `parquet:"tokens_out"`
	TookMs    int64  `parquet:"took_ms"`
}

// LoadCases reads the golden set. Every case must have been recorded under
// the prompt version in use, or the comparison is not like for like.
func LoadCases(path string) ([]Case, error) {
	cs, err := parquet.ReadFile[Case](path)
	if err != nil {
		return nil, err
	}
	for _, c := range cs {
		want := map[string]string{"title": classify.TitlePrompt, "event": classify.EventPrompt}[c.Job]
		if c.Prompt != want {
			return nil, fmt.Errorf("%s %s: recorded under %s, the prompt in use is %s", c.Job, c.Subject, c.Prompt, want)
		}
	}
	return cs, nil
}

// Reply is one model's answer to one case: the last call's output, and
// every call's time and tokens.
type Reply struct {
	Job       string  `json:"job"`
	Subject   string  `json:"subject"`
	Output    string  `json:"output"`
	Err       string  `json:"err,omitempty"` // why the last call failed: a call error or failed validation
	Calls     int     `json:"calls"`         // 2 = asked again once
	Took      []int64 `json:"took_ms"`       // per call
	TokensIn  int     `json:"tokens_in"`     // all calls
	TokensOut int     `json:"tokens_out"`
}

// NewReply sums a case's calls.
func NewReply(c Case, calls []classify.Call, err error) Reply {
	r := Reply{Job: c.Job, Subject: c.Subject, Calls: len(calls)}
	for _, call := range calls {
		r.Took = append(r.Took, call.Took.Milliseconds())
		r.TokensIn += call.Usage.InputTokens
		r.TokensOut += call.Usage.OutputTokens
		r.Output = call.Output
	}
	if err != nil {
		r.Err = err.Error()
	}
	return r
}

// SaveReplies writes one JSON line per reply.
func SaveReplies(path string, rs []Reply) error {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	for _, r := range rs {
		if err := enc.Encode(r); err != nil {
			return err
		}
	}
	return os.WriteFile(path, b.Bytes(), 0o644)
}

// LoadReplies reads replies saved by SaveReplies, if they answer exactly cs.
func LoadReplies(path string, cs []Case) ([]Reply, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var rs []Reply
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		var r Reply
		if err := json.Unmarshal(sc.Bytes(), &r); err != nil {
			return nil, err
		}
		rs = append(rs, r)
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	if len(rs) != len(cs) {
		return nil, errors.New("different cases")
	}
	for i := range rs {
		if rs[i].Job != cs[i].Job || rs[i].Subject != cs[i].Subject {
			return nil, errors.New("different cases")
		}
	}
	return rs, nil
}

// LLMStats are one model's measures for one job.
type LLMStats struct {
	Cases     int
	FirstTry  int // valid on the first call
	Retried   int // valid on a later call
	Failed    int // no valid reply
	P50, P95  time.Duration
	OutPerSec float64 // output tokens over the time of all calls (includes reading the prompt)
	TokensOut float64 // average per call
}

// Stats measures rs for job. Latency is per call, retries included.
func Stats(rs []Reply, job string) LLMStats {
	var s LLMStats
	var took []int64
	var ms, out int64
	calls := 0
	for _, r := range rs {
		if r.Job != job {
			continue
		}
		s.Cases++
		switch {
		case r.Err != "":
			s.Failed++
		case r.Calls == 1:
			s.FirstTry++
		default:
			s.Retried++
		}
		for _, t := range r.Took {
			took = append(took, t)
			ms += t
		}
		out += int64(r.TokensOut)
		calls += r.Calls
	}
	if len(took) == 0 {
		return s
	}
	slices.Sort(took)
	pct := func(p float64) time.Duration {
		return time.Duration(took[int(p*float64(len(took)-1)+0.5)]) * time.Millisecond
	}
	s.P50, s.P95 = pct(0.5), pct(0.95)
	if ms > 0 {
		s.OutPerSec = float64(out) / (float64(ms) / 1000)
	}
	s.TokensOut = float64(out) / float64(calls)
	return s
}

// RecordedStats measures gpt-4o-mini's recorded calls the same way; each
// case is one successful call.
func RecordedStats(cs []Case, job string) LLMStats {
	var rs []Reply
	for _, c := range cs {
		rs = append(rs, Reply{Job: c.Job, Calls: 1, Took: []int64{c.TookMs}, TokensOut: int(c.TokensOut)})
	}
	return Stats(rs, job)
}

// Memory is what one loaded Ollama model takes.
type Memory struct {
	Ollama int64 // Ollama's own figure (/api/ps size): weights plus buffers for the context
	RSS    int64 // resident memory of its llama-server process; 0 if not found
}

type psModel struct {
	Name string `json:"name"`
	Size int64  `json:"size"`
}

func loaded(ctx context.Context, host string) ([]psModel, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, host+"/api/ps", nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var out struct {
		Models []psModel `json:"models"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	return out.Models, nil
}

// UnloadAll asks Ollama to unload every loaded model, so the next model runs
// alone on the GPU and its memory can be measured.
func UnloadAll(ctx context.Context, host string) error {
	ms, err := loaded(ctx, host)
	if err != nil {
		return err
	}
	for _, m := range ms {
		body, _ := json.Marshal(map[string]any{"model": m.Name, "keep_alive": 0})
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, host+"/api/generate", bytes.NewReader(body))
		if err != nil {
			return err
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return err
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}
	for range 30 { // unloading is asynchronous
		if ms, err := loaded(ctx, host); err == nil && len(ms) == 0 {
			return nil
		}
		time.Sleep(time.Second)
	}
	return errors.New("ollama: models still loaded after 30 s")
}

// MeasureMemory reads the memory of model, loaded alone (after UnloadAll).
func MeasureMemory(ctx context.Context, host, model string) (Memory, error) {
	var m Memory
	ms, err := loaded(ctx, host)
	if err != nil {
		return m, err
	}
	for _, p := range ms {
		if p.Name == model || p.Name == model+":latest" {
			m.Ollama = p.Size
		}
	}
	if len(ms) != 1 || m.Ollama == 0 {
		return m, fmt.Errorf("ollama: want only %s loaded, have %v", model, ms)
	}
	out, err := exec.CommandContext(ctx, "pgrep", "-f", "llama-server").Output()
	if err != nil {
		return m, nil // no runner process found: RSS stays 0
	}
	pids := strings.Fields(string(out))
	if len(pids) != 1 {
		return m, nil
	}
	out, err = exec.CommandContext(ctx, "ps", "-o", "rss=", "-p", pids[0]).Output()
	if err != nil {
		return m, nil
	}
	kb, err := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64)
	if err == nil {
		m.RSS = kb * 1024
	}
	return m, nil
}
