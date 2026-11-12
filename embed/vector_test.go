package embed

import (
	"math"
	"testing"
)

func near(a, b float32) bool { return math.Abs(float64(a-b)) < 1e-6 }

func TestNormalizeAndDot(t *testing.T) {
	v := []float32{3, 4}
	if !Normalize(v) || !near(v[0], 0.6) || !near(v[1], 0.8) {
		t.Errorf("Normalize = %v", v)
	}
	if !near(Dot(v, v), 1) {
		t.Errorf("Dot(v, v) = %v, want 1", Dot(v, v))
	}
	if Normalize([]float32{0, 0}) {
		t.Error("Normalize of a zero vector reported true")
	}
}

func TestCosine(t *testing.T) {
	if got := Cosine([]float32{1, 0}, []float32{5, 0}); !near(got, 1) {
		t.Errorf("same direction = %v, want 1", got)
	}
	if got := Cosine([]float32{1, 0}, []float32{0, 2}); !near(got, 0) {
		t.Errorf("orthogonal = %v, want 0", got)
	}
	if got := Cosine([]float32{0, 0}, []float32{1, 0}); got != 0 {
		t.Errorf("zero vector = %v, want 0", got)
	}
}

func TestCentroid(t *testing.T) {
	c := Centroid([][]float32{{1, 0}, {0, 1}})
	if !near(c[0], float32(math.Sqrt2/2)) || !near(c[1], float32(math.Sqrt2/2)) {
		t.Errorf("Centroid = %v", c)
	}
	if Centroid(nil) != nil {
		t.Error("Centroid(nil) not nil")
	}
}
