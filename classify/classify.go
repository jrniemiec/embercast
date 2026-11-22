// Package classify is the only package that calls an LLM. Each job (title a
// rising cluster now; label a Wikipedia edit and summarize an event later)
// sends a versioned prompt from prompts/, checks the JSON reply against the
// job's schema and asks again when it does not fit.
package classify

import (
	"context"
	"errors"
	"time"

	"github.com/jrniemiec/llm"

	"github.com/jrniemiec/embercast/internal/elog"
)

// Defaults for the classify config section.
const (
	DefaultProvider = "openai"
	DefaultModel    = "gpt-4o-mini"
	DefaultTimeout  = 30 * time.Second
	DefaultTries    = 2
	DefaultNumCtx   = 4096 // Ollama only; the longest input is ~1,500 tokens with the prompt
)

// Classifier makes classify's calls to one model. It is safe for concurrent
// use if its Provider is.
type Classifier struct {
	LLM     llm.Provider
	Timeout time.Duration // one call
	Tries   int           // calls per job: an error or a reply that fails validation is asked again
	Budget  *Budget       // nil: no cap, no rate limit
}

// Call is one LLM call: what record.go will archive, so the same inputs can
// be replayed against another model.
type Call struct {
	At     time.Time
	Job    string // "title"
	Prompt string // prompt version: "title-v1"
	Model  string // "openai:gpt-4o-mini"
	Input  string
	Output string
	Usage  llm.Usage
	Took   time.Duration
	Err    string // the call's error, or why its reply failed validation
}

// ask sends input under system up to c.Tries times, until parse accepts
// the reply. It returns every call made.
func (c *Classifier) ask(ctx context.Context, job, prompt, system, input string, parse func(string) error) ([]Call, error) {
	var calls []Call
	var err error
	for range max(c.Tries, 1) {
		if err = c.Budget.take(ctx); err != nil {
			if errors.Is(err, ErrBudget) {
				llmCallsTotal.WithLabelValues(c.LLM.Name(), job, "refused").Inc()
			}
			break // ErrBudget, or ctx done while waiting: no call made
		}
		call := Call{Job: job, Prompt: prompt, Model: c.LLM.Name(), Input: input}
		cctx, cancel := context.WithTimeout(ctx, c.Timeout)
		began := time.Now()
		call.At = began
		call.Output, call.Usage, err = c.LLM.Chat(cctx, system, []llm.Message{{Role: llm.RoleUser, Content: input}})
		call.Took = time.Since(began)
		cancel()
		cost := c.Budget.spend(call.Usage)
		if err == nil {
			if err = parse(call.Output); err != nil {
				elog.Warn(elog.MsgLLMInvalid, "job", job, elog.Model, call.Model, elog.Err, err.Error(),
					"reply", call.Output)
			}
		}
		if err != nil {
			call.Err = err.Error()
		}
		countCall(call, cost)
		calls = append(calls, call)
		if err == nil || ctx.Err() != nil || errors.Is(err, llm.ErrContextFull) {
			break
		}
	}
	return calls, err
}
