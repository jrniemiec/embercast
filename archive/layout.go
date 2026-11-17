package archive

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Table names: one directory each under the archive root.
const (
	TablePosts = "bsky_posts" // Post, from bsky.posts: every post, not only clustered ones
	TableEdits = "wiki_edits" // Edit, from wiki.edits: every English Wikipedia edit read
	TableCalls = "llm_calls"  // Call, from llm.calls: every LLM call, kept forever
)

// Path is where the file holding one Kafka partition's messages from offset
// on goes:
//
//	<root>/<table>/dt=YYYY-MM-DD/p<partition>-o<offset>.parquet
//
// day is the UTC day the messages were published to Kafka, not their event
// time: messages arrive roughly in publish order, so the writer only ever
// fills today's directory, while late and backdated posts would scatter by
// event time. Queries filter on created_at across directories.
//
// The name comes from the first offset, so a file is rewritten under the
// same name after a crash: the writer resumes at the committed offset, which
// is where the unfinished file began, and the rename replaces it. Offsets are
// zero-padded so names sort in stream order within a partition.
func Path(root, table string, day time.Time, partition int32, offset int64) string {
	return filepath.Join(root, table, "dt="+day.UTC().Format("2006-01-02"),
		fmt.Sprintf("p%d-o%012d.parquet", partition, offset))
}

// TempPath is where the file for path is written before it is renamed into
// place. The leading dot keeps it out of *.parquet globs, so a query never
// reads a half-written file.
func TempPath(path string) string {
	return filepath.Join(filepath.Dir(path), "."+filepath.Base(path)+".tmp")
}

// RemoveTemp deletes the temp files a crash left under root/table and
// returns how many. Call it before writing: their messages were never
// committed, so they are written again.
func RemoveTemp(root, table string) (int, error) {
	n := 0
	err := filepath.WalkDir(filepath.Join(root, table), func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			if os.IsNotExist(err) && path == filepath.Join(root, table) {
				return fs.SkipAll // nothing archived yet
			}
			return err
		}
		name := d.Name()
		if d.Type().IsRegular() && strings.HasPrefix(name, ".") && strings.HasSuffix(name, ".tmp") {
			if err := os.Remove(path); err != nil {
				return err
			}
			n++
		}
		return nil
	})
	if err != nil {
		return n, fmt.Errorf("archive: remove temp files: %w", err)
	}
	return n, nil
}
