package embed

import "hash/maphash"

// Seen remembers the vectors of the last n distinct texts, so a text posted
// again — by a bot, a copy-paste chain, or a redelivery after a restart — is
// not paid for twice. The oldest text is forgotten first.
//
// Texts are kept as 64-bit hashes: at n = 20,000 the chance of any two
// colliding is about 1 in 10^10.
type Seen struct {
	seed maphash.Seed
	vecs map[uint64][]float32
	ring []uint64 // insertion order, for eviction
	next int
}

// NewSeen returns a Seen holding up to n texts; n = 0 remembers nothing.
func NewSeen(n int) *Seen {
	return &Seen{seed: maphash.MakeSeed(), vecs: make(map[uint64][]float32, n), ring: make([]uint64, 0, n)}
}

// Get returns the vector of text, if it is remembered.
func (s *Seen) Get(text string) ([]float32, bool) {
	v, ok := s.vecs[maphash.String(s.seed, text)]
	return v, ok
}

// Put remembers text's vector, forgetting the oldest text when full.
func (s *Seen) Put(text string, v []float32) {
	if cap(s.ring) == 0 {
		return
	}
	h := maphash.String(s.seed, text)
	if _, ok := s.vecs[h]; ok {
		return
	}
	if len(s.ring) < cap(s.ring) {
		s.ring = append(s.ring, h)
	} else {
		delete(s.vecs, s.ring[s.next])
		s.ring[s.next] = h
		s.next = (s.next + 1) % len(s.ring)
	}
	s.vecs[h] = v
}

// Len returns how many texts are remembered.
func (s *Seen) Len() int { return len(s.vecs) }
