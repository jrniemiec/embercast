// Package archive is embercast's long-term memory: it consumes Kafka topics
// and writes them as Parquet files, which DuckDB queries in place. Kafka
// forgets after days; the archive keeps what evals, the digest, history and
// replays need (SPEC section 5, Archive tables).
//
// Each table has its own row type here, separate from the bus message it is
// made from, so a message change does not silently change a table. Columns
// follow the same rule as messages: add only, never rename or retype, since
// old files keep the schema they were written with and DuckDB reads old and
// new together (read_parquet(..., union_by_name=true)).
package archive

import (
	"time"

	"github.com/jrniemiec/embercast/bus"
)

// Post is one row of the bsky_posts table: every post read from bsky.posts.
//
// Timestamps are microseconds, DuckDB's native TIMESTAMPTZ: its date
// functions (date_trunc, extract) reject nanosecond columns. Some clients
// send createdAt in nanoseconds (0.13% of posts on 2026-11-11); PostFrom
// truncates them, dropping digits that mean nothing for a post. The event
// time is created_at, not at as on the wire, because AT is a keyword in
// DuckDB and would need quoting in every query.
type Post struct {
	CreatedAt   time.Time `parquet:"created_at,timestamp(microsecond)"`   // bus.Post.At: event time
	PublishedAt time.Time `parquet:"published_at,timestamp(microsecond)"` // the Kafka record time: when read bsky sent it
	URI         string    `parquet:"uri,zstd"`
	Author      string    `parquet:"author,dict,zstd"` // a DID; repeats, so dictionary-encoded
	Text        string    `parquet:"text,zstd"`
	Lang        []string  `parquet:"lang,list"`
	ReplyTo     string    `parquet:"reply_to,zstd"` // empty if not a reply
	Card        *Card     `parquet:"card,optional"` // the link card; null without one, and in files from before 2026-11-19
	Links       []string  `parquet:"links,list"`    // full URLs linked in the text
	V           int32     `parquet:"v"`             // the message's schema version, bus.PostV
	Labels      []string  `parquet:"labels,list"`   // the author's self-labels; null in files from before 2026-12-08
	Tags        []string  `parquet:"tags,list"`     // hashtags, lower-cased, without #; null in files from before 2026-12-08
}

// Card is a post's link card, a struct column: card.url, card.title,
// card.description.
type Card struct {
	URL         string `parquet:"url,zstd"`
	Title       string `parquet:"title,zstd"`
	Description string `parquet:"description,zstd"`
}

// PostFrom makes the row for p, published to Kafka at publishedAt. Times
// are truncated to microseconds, the column's precision, so a row reads back
// exactly as PostFrom made it.
// published_at cannot be rebuilt once Kafka has expired the message, which
// is why it is stored: created_at to published_at is how late a post
// arrived.
func PostFrom(p bus.Post, publishedAt time.Time) Post {
	return Post{
		CreatedAt:   p.At.Truncate(time.Microsecond),
		PublishedAt: publishedAt.Truncate(time.Microsecond),
		URI:         p.URI,
		Author:      p.Author,
		Text:        p.Text,
		Lang:        p.Lang,
		ReplyTo:     p.ReplyTo,
		Card:        cardFrom(p.Card),
		Links:       p.Links,
		V:           int32(p.V),
		Labels:      p.Labels,
		Tags:        p.Tags,
	}
}

func cardFrom(c *bus.Card) *Card {
	if c == nil {
		return nil
	}
	return &Card{URL: c.URL, Title: c.Title, Description: c.Description}
}

// Edit is one row of the wiki_edits table: every edit read from wiki.edits,
// bots and non-articles included, so wikiwatch's filter can be replayed and
// tuned later. Microsecond timestamps, as in Post. The event time is
// edited_at: the revision's time, which Wikimedia gives in whole seconds.
type Edit struct {
	EditedAt    time.Time `parquet:"edited_at,timestamp(microsecond)"`    // bus.Edit.At: event time
	PublishedAt time.Time `parquet:"published_at,timestamp(microsecond)"` // the Kafka record time: when read wiki sent it
	ID          int64     `parquet:"id"`                                  // recentchanges id, unique within the wiki
	Wiki        string    `parquet:"wiki,dict,zstd"`                      // "enwiki"
	Title       string    `parquet:"title,dict,zstd"`                     // busy pages repeat
	Namespace   int32     `parquet:"namespace"`                           // 0 is an article
	New         bool      `parquet:"new"`                                 // the edit created the page
	User        string    `parquet:"user,dict,zstd"`                      //
	Bot         bool      `parquet:"bot"`                                 //
	Comment     string    `parquet:"comment,zstd"`                        // edit summary
	SizeOld     int32     `parquet:"size_old"`                            // bytes; 0 for a new page
	SizeNew     int32     `parquet:"size_new"`                            //
	RevOld      int64     `parquet:"rev_old"`                             // 0 for a new page
	RevNew      int64     `parquet:"rev_new"`                             //
	V           int32     `parquet:"v"`                                   // the message's schema version, bus.EditV
}

// EditFrom makes the row for e, published to Kafka at publishedAt, with
// PostFrom's rules for times.
func EditFrom(e bus.Edit, publishedAt time.Time) Edit {
	return Edit{
		EditedAt:    e.At.Truncate(time.Microsecond),
		PublishedAt: publishedAt.Truncate(time.Microsecond),
		ID:          e.ID,
		Wiki:        e.Wiki,
		Title:       e.Title,
		Namespace:   int32(e.Namespace),
		New:         e.New,
		User:        e.User,
		Bot:         e.Bot,
		Comment:     e.Comment,
		SizeOld:     int32(e.SizeOld),
		SizeNew:     int32(e.SizeNew),
		RevOld:      e.RevOld,
		RevNew:      e.RevNew,
		V:           int32(e.V),
	}
}

// Call is one row of the llm_calls table: every LLM call, with its exact
// input and raw output, for replaying against another model. Microsecond
// timestamps, as in Post; the call time is called_at.
type Call struct {
	CalledAt    time.Time `parquet:"called_at,timestamp(microsecond)"`
	PublishedAt time.Time `parquet:"published_at,timestamp(microsecond)"`
	Job         string    `parquet:"job,dict,zstd"`
	Prompt      string    `parquet:"prompt,dict,zstd"`
	Model       string    `parquet:"model,dict,zstd"`
	Subject     string    `parquet:"subject,zstd"`
	Input       string    `parquet:"input,zstd"`
	Output      string    `parquet:"output,zstd"`
	TokensIn    int32     `parquet:"tokens_in"`
	TokensOut   int32     `parquet:"tokens_out"`
	TookMS      int64     `parquet:"took_ms"`
	Err         string    `parquet:"err,zstd"`
	V           int32     `parquet:"v"`
	Env         string    `parquet:"env,dict,zstd"` // the calling process's -env; empty in files before 2026-11-24
}

// CallFrom makes the row for c, published to Kafka at publishedAt, with
// PostFrom's rules for times.
func CallFrom(c bus.LLMCall, publishedAt time.Time) Call {
	return Call{
		CalledAt:    c.At.Truncate(time.Microsecond),
		PublishedAt: publishedAt.Truncate(time.Microsecond),
		Job:         c.Job,
		Prompt:      c.Prompt,
		Model:       c.Model,
		Subject:     c.Subject,
		Input:       c.Input,
		Output:      c.Output,
		TokensIn:    int32(c.TokensIn),
		TokensOut:   int32(c.TokensOut),
		TookMS:      c.TookMS,
		Err:         c.Err,
		V:           int32(c.V),
		Env:         c.Env,
	}
}
