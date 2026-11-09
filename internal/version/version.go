// Package version gives the version every embercast process reports: in
// `embercast version`, in the `version` field of every log line, and as a
// label on the build-info metric. Copied from keel (keel/internal/version).
package version

import "runtime/debug"

// String returns set, the version given at build time with -X (the Makefile
// and the release build do); if it is "dev", the module version go install
// records, e.g. "v0.8.0"; else "dev".
func String(set string) string {
	if set != "dev" {
		return set
	}
	if info, ok := debug.ReadBuildInfo(); ok && info.Main.Version != "" && info.Main.Version != "(devel)" {
		return info.Main.Version
	}
	return set
}
