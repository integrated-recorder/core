//go:build !linux

package replication

import "os"

func restoreNeedsLink(string) (bool, error) { return false, nil }

func restoreStageUnpublished(metadata string) (bool, error) {
	info, err := os.Lstat(metadata)
	if os.IsNotExist(err) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	return info.Mode().IsRegular() && singleRestoreLink(info), nil
}
