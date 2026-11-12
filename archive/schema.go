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
// Timestamps are nanoseconds: Bluesky clients send createdAt at millisecond,
// microsecond and nanosecond precision, and anything coarser would make a
// row differ from the message it came from. The event time is created_at,
// not at as on the wire, because AT is a keyword in DuckDB and would need
// quoting in every query.
type Post struct {
	CreatedAt   time.Time `parquet:"created_at,timestamp(nanosecond)"`   // bus.Post.At: event time
	PublishedAt time.Time `parquet:"published_at,timestamp(nanosecond)"` // the Kafka record time: when read bsky sent it
	URI         string    `parquet:"uri,zstd"`
	Author      string    `parquet:"author,dict,zstd"` // a DID; repeats, so dictionary-encoded
	Text        string    `parquet:"text,zstd"`
	Lang        []string  `parquet:"lang,list"`
	ReplyTo     string    `parquet:"reply_to,zstd"` // empty if not a reply
	V           int32     `parquet:"v"`             // the message's schema version, bus.PostV
}

// PostFrom makes the row for p, published to Kafka at publishedAt.
// published_at cannot be rebuilt once Kafka has expired the message, which
// is why it is stored: created_at to published_at is how late a post
// arrived.
func PostFrom(p bus.Post, publishedAt time.Time) Post {
	return Post{
		CreatedAt:   p.At,
		PublishedAt: publishedAt,
		URI:         p.URI,
		Author:      p.Author,
		Text:        p.Text,
		Lang:        p.Lang,
		ReplyTo:     p.ReplyTo,
		V:           int32(p.V),
	}
}
