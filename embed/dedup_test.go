package embed

import (
	"fmt"
	"testing"
)

func TestSeenForgetsOldestFirst(t *testing.T) {
	s := NewSeen(3)
	for i := range 4 {
		s.Put(fmt.Sprint(i), []float32{float32(i)})
	}
	if _, ok := s.Get("0"); ok {
		t.Error("oldest text still remembered")
	}
	for _, k := range []string{"1", "2", "3"} {
		if v, ok := s.Get(k); !ok || fmt.Sprint(v[0]) != k {
			t.Errorf("Get(%q) = %v, %v", k, v, ok)
		}
	}
	s.Put("3", []float32{9}) // already there: no second slot
	if s.Len() != 3 {
		t.Errorf("Len = %d, want 3", s.Len())
	}
}

func TestSeenZeroRemembersNothing(t *testing.T) {
	s := NewSeen(0)
	s.Put("a", []float32{1})
	if _, ok := s.Get("a"); ok {
		t.Error("NewSeen(0) remembered a text")
	}
}
