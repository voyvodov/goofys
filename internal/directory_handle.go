package internal

import (
	"context"
	"syscall"

	gofs "github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
)

var (
	_ gofs.NodeOpendirHandler = (*Inode)(nil)
	_ gofs.FileReaddirenter   = (*directoryHandle)(nil)
	_ gofs.FileSeekdirer      = (*directoryHandle)(nil)
	_ gofs.FileReleasedirer   = (*directoryHandle)(nil)
)

// The library still owns handle registration, directory offsets, and seeking.
// This wrapper only tracks open directories for eviction. Listing remains lazy,
// as with go-fuse's default adapter for NodeReaddirer.
type directoryHandle struct {
	inode  *Inode
	stream gofs.DirStream
}

func (in *Inode) OpendirHandle(ctx context.Context, flags uint32) (gofs.FileHandle, uint32, syscall.Errno) {
	in.recordAccess()
	in.dirHandles.Add(1)
	return &directoryHandle{inode: in}, 0, 0
}

func (h *directoryHandle) load(ctx context.Context) syscall.Errno {
	h.inode.recordAccess()
	if h.stream == nil {
		var code syscall.Errno
		h.stream, code = h.inode.Readdir(ctx)
		return code
	}
	return 0
}

func (h *directoryHandle) Readdirent(ctx context.Context) (*fuse.DirEntry, syscall.Errno) {
	if code := h.load(ctx); code != 0 {
		return nil, code
	}
	return h.stream.(gofs.FileReaddirenter).Readdirent(ctx)
}

func (h *directoryHandle) Seekdir(ctx context.Context, off uint64) syscall.Errno {
	if code := h.load(ctx); code != 0 {
		return code
	}
	return h.stream.(gofs.FileSeekdirer).Seekdir(ctx, off)
}

func (h *directoryHandle) Releasedir(ctx context.Context, releaseFlags uint32) {
	if h.stream != nil {
		h.stream.Close()
	}
	h.inode.recordAccess()
	h.inode.dirHandles.Add(-1)
}
