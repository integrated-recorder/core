//go:build linux

package replication

import (
	"os"

	"golang.org/x/sys/unix"
)

func replicationRenameNoReplace(oldPath, newPath string) error {
	err := unix.Renameat2(unix.AT_FDCWD, oldPath, unix.AT_FDCWD, newPath, unix.RENAME_NOREPLACE)
	if err == unix.EEXIST {
		return os.ErrExist
	}
	return err
}

func restoreNeedsLink(root string) (bool, error) {
	var fs unix.Statfs_t
	if err := unix.Statfs(root, &fs); err != nil {
		return false, err
	}
	return fs.Type == unix.NFS_SUPER_MAGIC, nil
}
