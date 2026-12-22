//go:build !linux

package replication

func restoreNeedsLink(string) (bool, error) { return false, nil }
