package embed

import "math"

// Normalize scales v to unit length in place, so a dot product of two
// vectors is their cosine. It reports false for a zero vector, which has no
// direction and is left as it is.
func Normalize(v []float32) bool {
	var s float64
	for _, x := range v {
		s += float64(x) * float64(x)
	}
	if s == 0 {
		return false
	}
	inv := float32(1 / math.Sqrt(s))
	for i := range v {
		v[i] *= inv
	}
	return true
}

// Dot returns the dot product of a and b, which must have the same length.
// For unit vectors it is the cosine: 1 is the same direction, 0 unrelated.
// It keeps four independent sums so the CPU can overlap the additions
// instead of waiting for each one; cluster calls it once per live cluster
// for every post.
func Dot(a, b []float32) float32 {
	b = b[:len(a)] // lets the compiler drop the bounds checks on b
	var s0, s1, s2, s3 float32
	i := 0
	for ; i+4 <= len(a); i += 4 {
		s0 += a[i] * b[i]
		s1 += a[i+1] * b[i+1]
		s2 += a[i+2] * b[i+2]
		s3 += a[i+3] * b[i+3]
	}
	for ; i < len(a); i++ {
		s0 += a[i] * b[i]
	}
	return s0 + s1 + s2 + s3
}

// Cosine returns the cosine similarity of a and b, of any length; 0 when
// either is a zero vector.
func Cosine(a, b []float32) float32 {
	var ab, aa, bb float64
	for i := range a {
		ab += float64(a[i]) * float64(b[i])
		aa += float64(a[i]) * float64(a[i])
		bb += float64(b[i]) * float64(b[i])
	}
	if aa == 0 || bb == 0 {
		return 0
	}
	return float32(ab / math.Sqrt(aa*bb))
}

// Centroid returns the mean of vs, normalized: the direction a cluster's
// members share. nil for no vectors.
func Centroid(vs [][]float32) []float32 {
	if len(vs) == 0 {
		return nil
	}
	c := make([]float32, len(vs[0]))
	for _, v := range vs {
		for i, x := range v {
			c[i] += x
		}
	}
	Normalize(c)
	return c
}
