package event

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"
)

// NewID returns a stable ID for the event opened by s: the same sighting
// opens the same ID on a replay. The first-seen time is part of it, since a
// page title, unlike a cluster ID, comes back for every story about it.
func NewID(s Sighting) string {
	h := sha256.Sum256([]byte(s.Source + "\x00" + s.Ref + "\x00" + strconv.FormatInt(s.FirstSeen.Unix(), 10)))
	return "e" + hex.EncodeToString(h[:6])
}
