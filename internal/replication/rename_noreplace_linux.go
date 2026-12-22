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

// Refresh server attributes instead of trusting a cached link count after
// a lost LINK reply. If the mount cannot confirm the count, fail closed.
func restoreStageUnpublished(metadata string) (bool, error) {
	var st unix.Statx_t
	const fields = unix.STATX_TYPE | unix.STATX_NLINK
	err := unix.Statx(unix.AT_FDCWD, metadata, unix.AT_SYMLINK_NOFOLLOW|unix.AT_STATX_FORCE_SYNC, fields, &st)
	if err == unix.ENOENT {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	return st.Mask&fields == fields && st.Mode&unix.S_IFMT == unix.S_IFREG && st.Nlink == 1, nil
}
