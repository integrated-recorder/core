package bootstrap

import "regexp"

var numericRelease = regexp.MustCompile(`^v?(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$`)

// Automatic installation is forward-only. Compare canonical decimal components
// without integer overflow, including when crossing e.g. 0.2.9 -> 0.2.10.
func newerStableVersion(candidate, current string) bool {
	next, old := numericRelease.FindStringSubmatch(candidate), numericRelease.FindStringSubmatch(current)
	if next == nil || old == nil {
		return false
	}
	for i := 1; i <= 3; i++ {
		if len(next[i]) != len(old[i]) {
			return len(next[i]) > len(old[i])
		}
		if next[i] != old[i] {
			return next[i] > old[i]
		}
	}
	return false
}
