package classify

import (
	"context"
	"fmt"
)

// Replay asks again for a recorded call's input, under the job's current
// prompt and validation, as Title and Summarize do. embercast bench llm uses
// it to compare models on the inputs gpt-4o-mini answered in production.
func (c *Classifier) Replay(ctx context.Context, job, input string) ([]Call, error) {
	switch job {
	case "title":
		return c.ask(ctx, job, TitlePrompt, titlePrompt, input, func(s string) error {
			_, err := parseTitle(s)
			return err
		})
	case "event":
		return c.ask(ctx, job, EventPrompt, eventPrompt, input, func(s string) error {
			_, err := parseEvent(s)
			return err
		})
	}
	return nil, fmt.Errorf("classify: unknown job %q", job)
}
