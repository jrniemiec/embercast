package version

import "testing"

func TestString(t *testing.T) {
	// A version stamped by the Makefile wins over anything in the build info.
	if got := String("v1.2.3"); got != "v1.2.3" {
		t.Errorf("String(%q) = %q, want %q", "v1.2.3", got, "v1.2.3")
	}
	// "dev" falls through to the build info. Under `go test` the main module
	// has no version, so the fallback returns "dev" unchanged.
	if got := String("dev"); got != "dev" {
		t.Errorf("String(%q) = %q, want %q", "dev", got, "dev")
	}
}
