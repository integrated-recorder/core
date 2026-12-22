package storagelocal

import (
	"github.com/integrated-recorder/core/internal/storageproto"
	"syscall"
)

// Capacity opens only the configured archive directory, never its parent.
// The descriptor pins the mount through the statfs call.
func (p *Provider) Capacity() (storageproto.Capacity, error) {
	fd, err := p.openConfiguredRoot()
	if err != nil {
		return storageproto.Capacity{}, err
	}
	defer closeFD(fd)
	var fs syscall.Statfs_t
	if err := syscall.Fstatfs(fd, &fs); err != nil {
		return storageproto.Capacity{}, err
	}
	if fs.Bsize <= 0 {
		return storageproto.Capacity{}, storageproto.ErrProtocol
	}
	return storageproto.Capacity{Blocks: uint64(fs.Blocks), Free: uint64(fs.Bfree), Available: uint64(fs.Bavail), BlockSize: uint64(fs.Bsize)}, nil
}
