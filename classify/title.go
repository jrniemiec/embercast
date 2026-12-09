package classify

import (
	"context"
	_ "embed"
	"fmt"
	"strings"
)

// TitlePrompt is the version of the title prompt in use.
const TitlePrompt = "title-v4"

//go:embed prompts/title-v4.txt
var titlePrompt string

// maxSampleRunes cuts each example post; a Bluesky post is at most 300
// graphemes, so this only trims runaway text.
const maxSampleRunes = 400

// TitleInput is what the model sees of a rising cluster.
type TitleInput struct {
	Posts   int      // in the window
	Authors int      // distinct, in the window
	Texts   []string // example posts, one per author
	Links   []string // each example post's link card title, in the same order; empty for none
}

// Title names a rising cluster and says what kind of thing it is. The
// calls are returned on error too.
func (c *Classifier) Title(ctx context.Context, in TitleInput) (TitleReply, []Call, error) {
	var r TitleReply
	calls, err := c.ask(ctx, "title", TitlePrompt, titlePrompt, titleInput(in), func(s string) error {
		var err error
		r, err = parseTitle(s)
		return err
	})
	return r, calls, err
}

func titleInput(in TitleInput) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Cluster: %d posts from %d authors in the last hour.\nExample posts:\n", in.Posts, in.Authors)
	for i, t := range in.Texts {
		t = strings.Join(strings.Fields(t), " ")
		if r := []rune(t); len(r) > maxSampleRunes {
			t = string(r[:maxSampleRunes])
		}
		if i < len(in.Links) && in.Links[i] != "" {
			t += " [link: " + strings.Join(strings.Fields(in.Links[i]), " ") + "]"
		}
		fmt.Fprintf(&b, "%d. %s\n", i+1, t)
	}
	return b.String()
}
