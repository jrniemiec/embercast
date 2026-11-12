package archive

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/jrniemiec/embercast/bus"
	"github.com/jrniemiec/embercast/internal/elog"
	"github.com/parquet-go/parquet-go"
)

// DefaultRollEvery is how much of the stream one file holds, and how long a
// file stays open on a quiet partition.
const DefaultRollEvery = time.Hour

// Writer turns bsky.posts into bsky_posts files: one open file per Kafka
// partition, finished and committed when it holds RollEvery of the stream,
// when the UTC day of publishing changes, or on Close.
//
// Finishing a file is: write the Parquet footer, fsync, rename the temp file
// into place, fsync the directory, and only then commit the partition up to
// the file's last record. A crash before the commit makes the restart read
// those records again from the file's first offset, which writes a file of
// the same name and replaces the old one; so a crash leaves neither a gap
// nor a duplicate file.
//
// Methods are called from one goroutine, the consumer's poll loop; Discard
// too, since the consumer runs revocations only between polls.
type Writer struct {
	root   string
	roll   time.Duration
	commit func(bus.Record) error
	log    *elog.Logger
	now    func() time.Time // the clock for quiet partitions; tests replace it

	open map[int32]*file
	st   writerStats
}

// file is one partition's file being written.
type file struct {
	path, tmp string
	f         *os.File
	pw        *parquet.GenericWriter[Post]
	day       string    // dt= of the directory: the UTC publish day
	first     int64     // offset of the first row: the file's name
	firstAt   time.Time // publish time of the first row
	opened    time.Time // wall clock, for quiet partitions
	last      bus.Record
	rows      int
}

type writerStats struct {
	records, skipped, files int
	since                   time.Time
}

// NewWriter writes under root, rolling files every roll (DefaultRollEvery
// when zero). commit marks a partition done up to and including a record;
// it is called only after the file holding that record is in place. Temp
// files left by a crash are removed first.
func NewWriter(root string, roll time.Duration, commit func(bus.Record) error) (*Writer, error) {
	if roll == 0 {
		roll = DefaultRollEvery
	}
	w := &Writer{
		root:   root,
		roll:   roll,
		commit: commit,
		log:    elog.Default().With(elog.Topic, bus.TopicPosts),
		now:    time.Now,
		open:   map[int32]*file{},
		st:     writerStats{since: time.Now()},
	}
	n, err := RemoveTemp(root, TablePosts)
	if err != nil {
		return nil, err
	}
	if n > 0 {
		w.log.Info(elog.MsgTempRemoved, elog.Count, n, elog.Path, filepath.Join(root, TablePosts))
	}
	return w, nil
}

// Add writes r into its partition's file, finishing that file first if r
// belongs in the next one. A record that does not decode is skipped and
// logged: a restart would only fail on it again.
func (w *Writer) Add(r bus.Record) error {
	w.st.records++
	var p bus.Post
	if err := json.Unmarshal(r.Value, &p); err != nil {
		w.st.skipped++
		w.log.Warn(elog.MsgConsumeErr, "partition", r.Partition, elog.Offset, r.Offset,
			elog.Reason, "bad message", elog.Err, err)
		return nil
	}

	day := r.Time.UTC().Format("2006-01-02")
	f := w.open[r.Partition]
	// Only a later day rolls: a clock step back near midnight must not
	// start a tiny file in the day before.
	if f != nil && (day > f.day || r.Time.Sub(f.firstAt) >= w.roll) {
		if err := w.finish(r.Partition, f); err != nil {
			return err
		}
		f = nil
	}
	if f == nil {
		var err error
		if f, err = w.create(r, day); err != nil {
			return err
		}
		w.open[r.Partition] = f
	}
	if _, err := f.pw.Write([]Post{PostFrom(p, r.Time)}); err != nil {
		return fmt.Errorf("archive %s: %w", f.tmp, err)
	}
	f.last = r
	f.rows++
	return nil
}

// RollDue finishes files that have been open for the roll interval, so a
// quiet partition's posts do not wait for its next message to be archived.
func (w *Writer) RollDue() error {
	for part, f := range w.open {
		if w.now().Sub(f.opened) >= w.roll {
			if err := w.finish(part, f); err != nil {
				return err
			}
		}
	}
	return nil
}

// Close finishes and commits every open file, for a clean shutdown: the
// next start has nothing to redo.
func (w *Writer) Close() error {
	for part, f := range w.open {
		if err := w.finish(part, f); err != nil {
			return err
		}
	}
	return nil
}

// Discard drops the open files of partitions this process no longer owns.
// Their records were never committed, so the new owner writes them again.
func (w *Writer) Discard(partitions []int32) {
	for _, part := range partitions {
		if f := w.open[part]; f != nil {
			f.f.Close()
			os.Remove(f.tmp)
			delete(w.open, part)
			w.log.Info(elog.MsgFileDiscarded, "partition", part, elog.Path, f.tmp, elog.Records, f.rows)
		}
	}
}

// LogStats writes the stats line and starts a new interval.
func (w *Writer) LogStats() {
	w.log.Info(elog.MsgStats,
		"read", w.st.records,
		"skipped", w.st.skipped,
		"files", w.st.files,
		"open", len(w.open),
		elog.Took, time.Since(w.st.since).Round(time.Second).String())
	w.st = writerStats{since: time.Now()}
}

func (w *Writer) create(r bus.Record, day string) (*file, error) {
	path := Path(w.root, TablePosts, r.Time, r.Partition, r.Offset)
	tmp := TempPath(path)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("archive: %w", err)
	}
	f, err := os.Create(tmp)
	if err != nil {
		return nil, fmt.Errorf("archive: %w", err)
	}
	return &file{
		path: path, tmp: tmp, f: f,
		pw:    parquet.NewGenericWriter[Post](f),
		day:   day,
		first: r.Offset, firstAt: r.Time,
		opened: w.now(),
	}, nil
}

// finish puts f in place and commits its partition; see Writer.
func (w *Writer) finish(part int32, f *file) error {
	delete(w.open, part)
	err := f.pw.Close()
	if err == nil {
		err = f.f.Sync()
	}
	if cerr := f.f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(f.tmp, f.path)
	}
	if err == nil {
		err = syncDir(filepath.Dir(f.path))
	}
	if err != nil {
		return fmt.Errorf("archive %s: %w", f.path, err)
	}
	if err := w.commit(f.last); err != nil {
		return err
	}
	w.st.files++
	size := int64(-1)
	if info, err := os.Stat(f.path); err == nil {
		size = info.Size()
	}
	w.log.Info(elog.MsgFileWritten, elog.Path, f.path, "partition", part, elog.Records, f.rows,
		elog.Offset, f.first, "last_offset", f.last.Offset, "bytes", size)
	return nil
}

// syncDir fsyncs a directory, so a rename in it survives a power cut.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	err = d.Sync()
	if cerr := d.Close(); err == nil {
		err = cerr
	}
	return err
}
