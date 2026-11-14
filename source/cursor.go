package source

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// BskyCursor is where the Bluesky reader stopped: the Jetstream cursor of the
// last post saved, that event's time_us, and the host it came from. TimeUS is
// what reveals a resume past the replay window: Jetstream then starts at its
// oldest event without an error, and only the jump from TimeUS to the first
// event's time_us shows the hole. URL is there because a cursor only applies
// on its own host; a file saved before URL existed has none, and resumes by
// time.
type BskyCursor struct {
	Cursor int64  `json:"cursor"`
	TimeUS int64  `json:"time_us"`
	URL    string `json:"url,omitempty"`
}

// LoadBskyCursor reads the cursor saved at path. A missing file is the zero
// cursor, which starts at the live edge. A damaged file is an error: falling
// back to the live edge would lose everything since the last save without a
// trace.
func LoadBskyCursor(path string) (BskyCursor, error) {
	var c BskyCursor
	err := loadCursor(path, &c)
	return c, err
}

// Save writes the cursor to path atomically: a temp file in the same
// directory, fsynced, then renamed over the old one. A crash leaves either
// the old cursor or the new, never half of one.
func (c BskyCursor) Save(path string) error { return saveCursor(path, c) }

// WikiCursor is where the Wikipedia reader stopped: the SSE id of the last
// edit saved, sent back as Last-Event-ID, and when the stream got that edit
// (its meta.dt). The id is kept exactly as the server sent it: its format
// (a JSON array of Kafka positions) is the server's business. At reveals a
// resume past the ~7-day replay window, as BskyCursor's TimeUS does.
type WikiCursor struct {
	LastEventID string    `json:"last_event_id"`
	At          time.Time `json:"at"`
}

// LoadWikiCursor reads the cursor saved at path, with LoadBskyCursor's
// rules: missing is the live edge, damaged is an error.
func LoadWikiCursor(path string) (WikiCursor, error) {
	var c WikiCursor
	err := loadCursor(path, &c)
	return c, err
}

// Save writes the cursor to path atomically, as BskyCursor.Save does.
func (c WikiCursor) Save(path string) error { return saveCursor(path, c) }

// loadCursor decodes the JSON file at path into c, leaving c zero when the
// file does not exist.
func loadCursor(path string, c any) error {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("load cursor: %w", err)
	}
	if err := json.Unmarshal(data, c); err != nil {
		return fmt.Errorf("load cursor %s: %w", path, err)
	}
	return nil
}

func saveCursor(path string, c any) error {
	data, err := json.Marshal(c)
	if err != nil {
		return fmt.Errorf("save cursor: %w", err)
	}
	if err := writeFileAtomic(path, append(data, '\n')); err != nil {
		return fmt.Errorf("save cursor: %w", err)
	}
	return nil
}

func writeFileAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp, path)
	}
	if err != nil {
		os.Remove(tmp)
		return err
	}
	// The rename lives in the directory; fsync it too, or a power cut can
	// bring back the old cursor.
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
