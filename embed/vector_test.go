package embed

import (
	"math"
	"math/rand/v2"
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

// dotSimple is Dot without the four sums, as the reference.
func dotSimple(a, b []float32) float32 {
	var s float32
	for i := range a {
		s += a[i] * b[i]
	}
	return s
}

func randVec(r *rand.Rand, n int) []float32 {
	v := make([]float32, n)
	for i := range v {
		v[i] = float32(r.NormFloat64())
	}
	Normalize(v)
	return v
}

func TestDotMatchesSimple(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	for _, n := range []int{0, 1, 3, 4, 5, 7, 8, 9, 511, 512, 1536} {
		a, b := randVec(r, n), randVec(r, n)
		if got, want := Dot(a, b), dotSimple(a, b); !near(got, want) {
			t.Errorf("n=%d: Dot = %v, want %v", n, got, want)
		}
	}
}

func BenchmarkDot512(b *testing.B) {
	r := rand.New(rand.NewPCG(1, 2))
	x, y := randVec(r, 512), randVec(r, 512)
	for b.Loop() {
		Dot(x, y)
	}
}
