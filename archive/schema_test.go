package archive

import (
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/jrniemiec/embercast/bus"
	"github.com/parquet-go/parquet-go"
)

// A row must come back from a Parquet file exactly as written, including a
// post with no declared language.
func TestPostRoundTrip(t *testing.T) {
	published := time.Date(2026, 11, 11, 21, 52, 41, 123456789, time.UTC)
	rows := []Post{
		PostFrom(bus.Post{
			V:       bus.PostV,
			At:      time.Date(2026, 11, 10, 22, 45, 31, 868440096, time.UTC),
			URI:     "at://did:plc:abc/app.bsky.feed.post/3k",
			Author:  "did:plc:abc",
			Text:    "quake in valparaiso",
			Lang:    []string{"en", "en-US"},
			ReplyTo: "at://did:plc:xyz/app.bsky.feed.post/3j",
		}, published),
		PostFrom(bus.Post{V: bus.PostV, At: published, URI: "at://did:plc:def/app.bsky.feed.post/3m", Author: "did:plc:def"}, published),
	}

	path := filepath.Join(t.TempDir(), "posts.parquet")
	if err := parquet.WriteFile(path, rows); err != nil {
		t.Fatal(err)
	}
	back, err := parquet.ReadFile[Post](path)
	if err != nil {
		t.Fatal(err)
	}
	if len(back) != len(rows) {
		t.Fatalf("read %d rows, wrote %d", len(back), len(rows))
	}
	for i := range rows {
		got, want := back[i], rows[i]
		if !got.CreatedAt.Equal(want.CreatedAt) || !got.PublishedAt.Equal(want.PublishedAt) {
			t.Errorf("row %d times: got %v, %v; want %v, %v", i, got.CreatedAt, got.PublishedAt, want.CreatedAt, want.PublishedAt)
		}
		got.CreatedAt, got.PublishedAt = want.CreatedAt, want.PublishedAt
		if len(got.Lang) == 0 && len(want.Lang) == 0 {
			got.Lang = want.Lang // nil and empty are the same list
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("row %d:\n got %+v\nwant %+v", i, got, want)
		}
	}
}

// A nanosecond createdAt is truncated to the column's microseconds, not
// rounded: the row must never claim a later time than the post.
func TestPostFromTruncatesToMicroseconds(t *testing.T) {
	at := time.Date(2026, 11, 10, 22, 45, 31, 868440996, time.UTC)
	row := PostFrom(bus.Post{At: at}, at)
	want := time.Date(2026, 11, 10, 22, 45, 31, 868440000, time.UTC)
	if !row.CreatedAt.Equal(want) || !row.PublishedAt.Equal(want) {
		t.Errorf("times %v, %v; want %v", row.CreatedAt, row.PublishedAt, want)
	}
}

// The column names are the table's interface: queries depend on them.
func TestPostColumns(t *testing.T) {
	var got []string
	for _, f := range parquet.SchemaOf(Post{}).Fields() {
		got = append(got, f.Name())
	}
	want := []string{"created_at", "published_at", "uri", "author", "text", "lang", "reply_to", "v"}
	if !slices.Equal(got, want) {
		t.Errorf("columns %v, want %v", got, want)
	}
}

// A field added to bus.Post must reach the archive, or it is lost when
// Kafka expires the message. This fails until PostFrom carries it.
func TestPostFromCarriesEveryField(t *testing.T) {
	p := bus.Post{
		V: 1, At: time.Unix(1, 0), URI: "u", Author: "a", Text: "t", Lang: []string{"en"}, ReplyTo: "r",
	}
	v := reflect.ValueOf(p)
	for i := range v.NumField() {
		if v.Field(i).IsZero() {
			t.Fatalf("bus.Post.%s is not set in this test: add it here and to PostFrom", v.Type().Field(i).Name)
		}
	}
	row := PostFrom(p, time.Unix(2, 0))
	r := reflect.ValueOf(row)
	for i := range r.NumField() {
		if r.Field(i).IsZero() {
			t.Errorf("archive.Post.%s is zero: PostFrom does not set it", r.Type().Field(i).Name)
		}
	}
	if n, m := v.NumField(), r.NumField()-1; n != m {
		t.Errorf("bus.Post has %d fields, archive.Post %d besides published_at: a field is not archived", n, m)
	}
}
