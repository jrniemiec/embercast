package classify

import "github.com/jrniemiec/embercast/bus"

// Message returns c as a message for llm.calls, which work archive keeps
// forever in llm_calls. subject is what the call was about: a cluster ID;
// env is the calling process's -env, so both chains can share llm.calls.
func (c Call) Message(subject, env string) bus.LLMCall {
	return bus.LLMCall{
		V:         bus.LLMCallV,
		At:        c.At,
		Job:       c.Job,
		Prompt:    c.Prompt,
		Model:     c.Model,
		Subject:   subject,
		Input:     c.Input,
		Output:    c.Output,
		TokensIn:  c.Usage.InputTokens,
		TokensOut: c.Usage.OutputTokens,
		TookMS:    c.Took.Milliseconds(),
		Err:       c.Err,
		Env:       env,
	}
}
