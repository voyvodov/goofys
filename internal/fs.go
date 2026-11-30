package internal

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	gofs "github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/sirupsen/logrus"
	. "github.com/voyvodov/goofys/api/common"
)

var (
	_ gofs.NodeLookuper  = (*Inode)(nil)
	_ gofs.NodeGetattrer = (*Inode)(nil)
	_ gofs.NodeSetattrer = (*Inode)(nil)
	_ gofs.NodeReaddirer = (*Inode)(nil)
	_ gofs.NodeCreater   = (*Inode)(nil)
	_ gofs.NodeMkdirer   = (*Inode)(nil)
	_ gofs.NodeRenamer   = (*Inode)(nil)
	_ gofs.NodeUnlinker  = (*Inode)(nil)
	_ gofs.NodeRmdirer   = (*Inode)(nil)
	_ gofs.NodeOpener    = (*Inode)(nil)
	_ gofs.FileReader    = (*FileHandle)(nil)
	_ gofs.FileWriter    = (*FileHandle)(nil)
	_ gofs.FileFlusher   = (*FileHandle)(nil)
	_ gofs.FileReleaser  = (*FileHandle)(nil)
)

// NodeOptions is shared by mounted filesystems and tests using go-fuse's bridge.
func (fs *Goofys) NodeOptions() *gofs.Options {
	flags := fs.flags
	options := &gofs.Options{
		EntryTimeout:    &flags.AttrCacheTTL,
		AttrTimeout:     &flags.AttrCacheTTL,
		NullPermissions: true,
		// FirstAutomaticIno: 2,
		RootStableAttr: &gofs.StableAttr{Ino: 1},
	}
	options.MountOptions = fuse.MountOptions{
		FsName: fs.bucket, Name: "goofys", Debug: flags.DebugFuse,
		Logger:             GetStdLogger(NewLogger("fuse"), logrus.DebugLevel),
		SyncRead:           !flags.EnableAsyncReads,
		DisableReadDirPlus: flags.DisableReaddirplus,
		// Cache reuse is controlled by Open, matching Goofys close-to-open semantics.
		DisabledCapabilities: fuse.CAP_WRITEBACK_CACHE | fuse.CAP_AUTO_INVAL_DATA,
		PanicHandler:         func(value any) fuse.Status { return fuse.Status(FusePanicHandler(value)) },
	}
	if flags.EnableAsyncDIO {
		options.ExtraCapabilities |= fuse.CAP_ASYNC_DIO
	}
	for key, value := range flags.MountOptions {
		option := key
		if value != "" {
			option += "=" + value
		}
		options.MountOptions.Options = append(options.MountOptions.Options, option)
	}
	options.Logger = options.MountOptions.Logger
	sort.Strings(options.MountOptions.Options)
	return options
}

// MountServer serves the library's node bridge. Goofys implements no raw FUSE
// operations and keeps no node or handle ID tables.
func (fs *Goofys) MountServer(mountpoint string) (*fuse.Server, error) {
	if err := fs.flags.ValidateInodeCache(); err != nil {
		return nil, err
	}
	options := fs.NodeOptions()
	server, err := fuse.NewServer(fs.raw, mountpoint, &options.MountOptions)
	if err != nil {
		return nil, err
	}
	go server.Serve()
	if err := server.WaitMount(); err != nil {
		_ = server.Unmount()
		return nil, err
	}
	fs.startInodeEviction()
	go func() { server.Wait(); fs.Destroy() }()
	return server, nil
}

func (in *Inode) OnAdd(ctx context.Context) { in.initialized = true }

func (in *Inode) OnForget() {
	if in.fs.blockCache != nil {
		in.fs.blockCache.RemoveCache(in)
	}
}

func caller(ctx context.Context) fuse.Caller {
	value, ok := fuse.FromContext(ctx)
	if !ok || value == nil {
		return fuse.Caller{}
	}
	return *value
}

func errno(err error) syscall.Errno {
	if err == nil || err == io.EOF {
		return 0
	}
	var code syscall.Errno
	if errors.As(err, &code) {
		return code
	}
	switch {
	case errors.Is(err, os.ErrNotExist):
		return syscall.ENOENT
	case errors.Is(err, os.ErrPermission):
		return syscall.EACCES
	case errors.Is(err, os.ErrExist):
		return syscall.EEXIST
	case errors.Is(err, os.ErrInvalid):
		return syscall.EINVAL
	case errors.Is(err, context.Canceled):
		return syscall.EINTR
	case errors.Is(err, context.DeadlineExceeded):
		return syscall.ETIMEDOUT
	default:
		return syscall.EIO
	}
}

func (in *Inode) entry(out *fuse.EntryOut) {
	in.recordAccess()
	in.mu.Lock()
	out.Attr = in.InflateAttributes()
	in.mu.Unlock()
	out.SetEntryTimeout(in.fs.flags.AttrCacheTTL)
	out.SetAttrTimeout(in.fs.flags.AttrCacheTTL)
}

func (in *Inode) newChild(ctx context.Context, name string, child *Inode) *Inode {
	mode := uint32(syscall.S_IFREG)
	if child.isDir() {
		mode = syscall.S_IFDIR
	}
	in.Inode.NewInode(ctx, child, gofs.StableAttr{Mode: mode})
	in.AddChild(name, &child.Inode, true)
	return child
}

func (in *Inode) findChild(name string) *Inode {
	child := in.GetChild(name)
	if child == nil {
		return nil
	}
	return child.Operations().(*Inode)
}

func (in *Inode) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*gofs.Inode, syscall.Errno) {
	in.recordAccess()
	in.fs.namespaceMu.RLock()
	defer in.fs.namespaceMu.RUnlock()
	child := in.findChild(name)
	if child != nil {
		child.mu.Lock()
		fresh := !expired(child.AttrTime, in.fs.flags.AttrCacheTTL) || atomic.LoadInt32(&child.fileHandles) != 0
		child.mu.Unlock()
		if fresh {
			child.entry(out)
			return &child.Inode, 0
		}
	}
	// Listings cache object metadata, not Inodes. A FUSE node is created only
	// when a name is looked up (including the bridge's READDIRPLUS lookups).
	var discovered *Inode
	if cached, ok := in.cachedEntry(name); ok {
		discovered = NewInode(in.fs, in, &name)
		if cached.directory {
			discovered.ToDir()
		}
		discovered.SetFromBlobItem(&cached.item)
		if cached.directory {
			discovered.Attributes.Size = 4096
		}
	} else {
		var err error
		discovered, err = in.LookUp(name)
		if err != nil {
			if err == syscall.ENOENT && child != nil && child.isDir() {
				child.entry(out)
				return &child.Inode, 0
			}
			return nil, errno(err)
		}
	}
	// Backend requests for different names may run concurrently. Only publishing
	// and refreshing nodes needs serialization within this directory.
	in.lookupMu.Lock()
	defer in.lookupMu.Unlock()
	child = in.findChild(name)
	if child != nil && atomic.LoadInt32(&child.fileHandles) != 0 {
		child.entry(out)
		return &child.Inode, 0
	}
	if child == nil || child.isDir() != discovered.isDir() {
		child = in.newChild(ctx, name, discovered)
	} else {
		child.mu.Lock()
		if atomic.LoadInt32(&child.fileHandles) != 0 {
			child.mu.Unlock()
			child.entry(out)
			return &child.Inode, 0
		}
		changed := !child.Attributes.Equal(discovered.Attributes) ||
			(child.knownETag != nil && discovered.knownETag != nil && *child.knownETag != *discovered.knownETag)
		if changed {
			child.invalidateCache = true
			if in.fs.blockCache != nil {
				in.fs.blockCache.RemoveCache(child)
			}
		}
		if discovered.Attributes.Mtime.IsZero() {
			discovered.Attributes.Mtime = child.Attributes.Mtime
		}
		child.Attributes, child.KnownSize = discovered.Attributes, discovered.KnownSize
		child.knownETag = discovered.knownETag
		// LIST responses omit user metadata. An unchanged object can retain
		// metadata already fetched by HEAD, avoiding a new HEAD for every
		// file when tools such as ls probe extended attributes again.
		if discovered.userMetadata != nil || changed {
			child.userMetadata = discovered.userMetadata
		}
		child.s3Metadata = discovered.s3Metadata
		child.AttrTime = time.Now()
		child.mu.Unlock()
	}
	child.entry(out)
	return &child.Inode, 0
}

func (in *Inode) Getattr(ctx context.Context, fh gofs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	in.recordAccess()
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.Invalid {
		return syscall.ENOENT
	}
	out.Attr = in.InflateAttributes()
	out.SetTimeout(in.fs.flags.AttrCacheTTL)
	return 0
}

// Goofys exposes fixed modes and accepts attribute changes without persisting
// them, preserving its existing object-storage semantics.
func (in *Inode) Setattr(ctx context.Context, fh gofs.FileHandle, input *fuse.SetAttrIn, out *fuse.AttrOut) syscall.Errno {
	return in.Getattr(ctx, fh, out)
}

func (in *Inode) Statfs(ctx context.Context, out *fuse.StatfsOut) syscall.Errno {
	const blocks = uint64(1<<50) / 4096
	*out = fuse.StatfsOut{Blocks: blocks, Bfree: blocks, Bavail: blocks,
		Files: 1_000_000_000, Ffree: 1_000_000_000, Bsize: 4096, Frsize: 4096, NameLen: 255}
	return 0
}

func (in *Inode) Open(ctx context.Context, flags uint32) (gofs.FileHandle, uint32, syscall.Errno) {
	in.recordAccess()
	fh, err := in.OpenFile(caller(ctx))
	if err != nil {
		return nil, 0, errno(err)
	}
	in.mu.Lock()
	fh.keepPageCache = !in.invalidateCache
	in.invalidateCache = false
	in.mu.Unlock()
	var openFlags uint32
	if fh.keepPageCache {
		openFlags = fuse.FOPEN_KEEP_CACHE
	}
	return fh, openFlags, 0
}

func (in *Inode) Create(ctx context.Context, name string, flags uint32, mode uint32, out *fuse.EntryOut) (*gofs.Inode, gofs.FileHandle, uint32, syscall.Errno) {
	in.recordAccess()
	in.fs.namespaceMu.Lock()
	defer in.fs.namespaceMu.Unlock()
	child, fh := in.createObject(name, caller(ctx))
	in.newChild(ctx, name, child)
	in.cacheLocalChild(name, child)
	child.entry(out)
	return &child.Inode, fh, 0, 0
}

func (in *Inode) Mkdir(ctx context.Context, name string, mode uint32, out *fuse.EntryOut) (*gofs.Inode, syscall.Errno) {
	in.recordAccess()
	in.fs.namespaceMu.Lock()
	defer in.fs.namespaceMu.Unlock()
	child, err := in.MkDir(name)
	if err != nil {
		return nil, errno(err)
	}
	in.newChild(ctx, name, child)
	in.cacheLocalChild(name, child)
	child.entry(out)
	return &child.Inode, 0
}

func (in *Inode) Unlink(ctx context.Context, name string) syscall.Errno {
	in.recordAccess()
	in.fs.namespaceMu.Lock()
	defer in.fs.namespaceMu.Unlock()
	cloud, key := in.cloud()
	_, err := cloud.DeleteBlob(&DeleteBlobInput{Key: appendChildName(key, name)})
	if err != nil && err != syscall.ENOENT {
		return errno(err)
	}
	if child := in.findChild(name); child != nil {
		child.mu.Lock()
		child.deleted = true
		child.mu.Unlock()
	}
	in.RmChild(name)
	in.updateListing(name, nil)
	return 0
}

func (in *Inode) Rmdir(ctx context.Context, name string) syscall.Errno {
	in.recordAccess()
	in.fs.namespaceMu.Lock()
	defer in.fs.namespaceMu.Unlock()
	if err := in.RmDir(name); err != nil {
		return errno(err)
	}
	in.RmChild(name)
	in.updateListing(name, nil)
	return 0
}

func (in *Inode) Rename(ctx context.Context, name string, newParent gofs.InodeEmbedder, newName string, flags uint32) syscall.Errno {
	in.recordAccess()
	// Object stores cannot atomically implement exchange or no-replace.
	if flags != 0 {
		return syscall.ENOTSUP
	}
	to, ok := newParent.(*Inode)
	if !ok || to.fs != in.fs {
		return syscall.EXDEV
	}
	to.recordAccess()
	in.fs.namespaceMu.Lock()
	defer in.fs.namespaceMu.Unlock()
	if in == to && name == newName {
		return 0
	}
	err := in.renameStorage(name, to, newName)
	child := in.findChild(name)
	if err == syscall.ENOENT && child != nil && atomic.LoadInt32(&child.fileHandles) != 0 {
		err = nil
	}
	if err != nil {
		return errno(err)
	}
	if replaced := to.findChild(newName); replaced != nil {
		replaced.mu.Lock()
		replaced.deleted = true
		replaced.mu.Unlock()
	}
	if child != nil {
		child.mu.Lock()
		child.Name = &newName
		child.mu.Unlock()
	}
	// go-fuse's bridge moves the child after this callback succeeds.
	in.updateListing(name, nil)
	if child != nil {
		to.cacheLocalChild(newName, child)
	} else {
		to.invalidateListing()
	}
	return 0
}

func (fh *FileHandle) Read(ctx context.Context, dest []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	n, err := fh.ReadFile(off, dest)
	return fuse.ReadResultData(dest[:n]), errno(err)
}

func (fh *FileHandle) Write(ctx context.Context, data []byte, off int64) (uint32, syscall.Errno) {
	if err := fh.WriteFile(off, data); err != nil {
		return 0, errno(err)
	}
	return uint32(len(data)), 0
}

func (fh *FileHandle) Fsync(ctx context.Context, flags uint32) syscall.Errno { return 0 }

func (fh *FileHandle) Flush(ctx context.Context) syscall.Errno {
	if fh.Tgid != nil {
		tgid, err := GetTgid(caller(ctx).Pid)
		if err != nil {
			return syscall.EIO
		}
		if *fh.Tgid != *tgid {
			return 0
		}
	}
	if err := fh.FlushFile(); err != nil {
		fh.inode.mu.Lock()
		if fh.inode.KnownSize == nil {
			fh.inode.AttrTime = time.Time{}
		}
		fh.inode.mu.Unlock()
		return errno(err)
	}
	if name, parent := fh.inode.Inode.Parent(); parent != nil {
		parent.Operations().(*Inode).cacheLocalChild(name, fh.inode)
	}
	return 0
}

func (fh *FileHandle) Release(ctx context.Context) syscall.Errno {
	fh.inode.recordAccess()
	fh.release()
	return 0
}

func copyXattr(dest, value []byte) (uint32, syscall.Errno) {
	if len(dest) != 0 && len(dest) < len(value) {
		return uint32(len(value)), syscall.ERANGE
	}
	copy(dest, value)
	return uint32(len(value)), 0
}

func (in *Inode) Getxattr(ctx context.Context, name string, dest []byte) (uint32, syscall.Errno) {
	in.recordAccess()
	value, err := in.GetXattr(name)
	if err != nil {
		return 0, errno(err)
	}
	return copyXattr(dest, value)
}

func (in *Inode) Listxattr(ctx context.Context, dest []byte) (uint32, syscall.Errno) {
	in.recordAccess()
	if in == in.fs.root {
		return 0, 0
	}
	names, err := in.ListXattr()
	if err != nil {
		return 0, errno(err)
	}
	var data []byte
	for _, name := range names {
		data = append(data, name...)
		data = append(data, 0)
	}
	return copyXattr(dest, data)
}

func (in *Inode) Setxattr(ctx context.Context, name string, value []byte, flags uint32) syscall.Errno {
	in.recordAccess()
	return errno(in.SetXattr(name, value, flags))
}

func (in *Inode) Removexattr(ctx context.Context, name string) syscall.Errno {
	in.recordAccess()
	return errno(in.RemoveXattr(name))
}

func (fs *Goofys) mount(mp *Inode, mount *Mount) {
	if mount.mounted {
		return
	}
	fs.namespaceMu.Lock()
	defer fs.namespaceMu.Unlock()
	parts := strings.Split(strings.Trim(mount.name, "/"), "/")
	for _, name := range parts {
		if name == "" {
			continue
		}
		child := mp.findChild(name)
		if child == nil {
			child = NewInode(fs, mp, &name)
			child.ToDir()
			mp.Inode.NewPersistentInode(context.Background(), child, gofs.StableAttr{Mode: syscall.S_IFDIR})
			mp.AddChild(name, &child.Inode, true)
		}
		if !child.isDir() {
			panic(fmt.Sprintf("%s is not a directory", *child.FullName()))
		}
		child.AttrTime = timeMax
		mp.invalidateListing()
		mp = child
	}
	mp.resetDirTimeRec()
	mp.mu.Lock()
	mp.dir.cloud, mp.dir.mountPrefix = mount.cloud, mount.prefix
	mp.AttrTime = timeMax
	mp.mu.Unlock()
	mount.mounted = true
}

func (fs *Goofys) MountAll(mounts []*Mount) {
	for _, mount := range mounts {
		fs.Mount(mount)
	}
}
func (fs *Goofys) Mount(mount *Mount) { fs.mount(fs.root, mount) }

func (fs *Goofys) Unmount(path string) {
	fs.namespaceMu.Lock()
	defer fs.namespaceMu.Unlock()
	node := fs.root.findPath(strings.Trim(path, "/"))
	if node != nil {
		node.ResetForUnmount()
	}
}

// DirInodeData caches backend listing metadata, never child Inodes. The live
// namespace is exclusively the tree owned by go-fuse.
type DirInodeData struct {
	cloud       StorageBackend
	mountPrefix string
	DirTime     time.Time
	entries     []listingEntry
}

type listingEntry struct {
	name      string
	directory bool
	item      BlobItemOutput
	observed  time.Time
}

func (in *Inode) invalidateListing() {
	in.mu.Lock()
	if in.dir != nil {
		in.dir.DirTime = time.Time{}
	}
	in.mu.Unlock()
}

func (in *Inode) cacheLocalChild(name string, child *Inode) {
	child.mu.Lock()
	mtime := child.Attributes.Mtime
	entry := listingEntry{name: name, directory: child.isDir(), observed: child.AttrTime,
		item: BlobItemOutput{Size: child.Attributes.Size, LastModified: &mtime}}
	child.mu.Unlock()
	in.updateListing(name, &entry)
}

// Mutations update a complete cached listing without extending its freshness.
// They never make an incomplete listing appear complete.
func (in *Inode) updateListing(name string, entry *listingEntry) {
	in.mu.Lock()
	defer in.mu.Unlock()
	entries := make([]listingEntry, 0, len(in.dir.entries)+1)
	for _, old := range in.dir.entries {
		if old.name != name {
			entries = append(entries, old)
		}
	}
	if entry != nil {
		entries = append(entries, *entry)
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].name < entries[j].name })
	in.dir.entries = entries
}

func (in *Inode) cachedEntry(name string) (listingEntry, bool) {
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.dir == nil || expired(in.dir.DirTime, in.fs.flags.AttrCacheTTL) {
		return listingEntry{}, false
	}
	i := sort.Search(len(in.dir.entries), func(i int) bool { return in.dir.entries[i].name >= name })
	if i == len(in.dir.entries) || in.dir.entries[i].name != name || expired(in.dir.entries[i].observed, in.fs.flags.AttrCacheTTL) {
		return listingEntry{}, false
	}
	return in.dir.entries[i], true
}

func (in *Inode) listing() ([]listingEntry, error) {
	in.listingMu.Lock()
	defer in.listingMu.Unlock()
	in.mu.Lock()
	if !expired(in.dir.DirTime, in.fs.flags.AttrCacheTTL) {
		entries := append([]listingEntry(nil), in.dir.entries...)
		in.mu.Unlock()
		return entries, nil
	}
	in.mu.Unlock()
	cloud, prefix := in.cloud()
	if prefix != "" {
		prefix += "/"
	}
	entries := make(map[string]listingEntry)
	var token *string
	started := time.Now()
	for {
		response, err := listBlobsSafe(cloud, &ListBlobsInput{Prefix: &prefix, Delimiter: PString("/"), ContinuationToken: token})
		if err != nil {
			return nil, err
		}
		for _, dir := range response.Prefixes {
			name := strings.TrimSuffix(strings.TrimPrefix(*dir.Prefix, prefix), "/")
			if name != "" {
				entries[name] = listingEntry{name: name, directory: true}
			}
		}
		for _, obj := range response.Items {
			name := strings.TrimPrefix(*obj.Key, prefix)
			if name == "" {
				continue
			}
			isDir := strings.HasSuffix(name, "/")
			name = strings.TrimSuffix(name, "/")
			if strings.Contains(name, "/") {
				continue
			}
			if old, exists := entries[name]; exists && old.directory && !isDir {
				continue
			}
			entries[name] = listingEntry{name: name, directory: isDir, item: deepCopyBlobItemOputput(&obj)}
		}
		if !response.IsTruncated {
			break
		}
		if response.NextContinuationToken == nil {
			return nil, syscall.EIO
		}
		token = response.NextContinuationToken
	}
	// Cache freshness begins when the complete listing is available. Starting
	// its TTL before fetching pages can expire it before the first lookup and
	// turn a large directory listing into individual backend requests per file.
	completed := time.Now()
	for name, entry := range entries {
		entry.observed = completed
		entries[name] = entry
	}
	// Preserve local unflushed files and virtual backend mount points.
	for name, embedded := range in.Children() {
		child := embedded.Operations().(*Inode)
		child.mu.Lock()
		if !child.deleted && (atomic.LoadInt32(&child.fileHandles) > 0 || child.AttrTime.After(started)) {
			mtime := child.Attributes.Mtime
			entries[name] = listingEntry{name: name, directory: child.isDir(), observed: child.AttrTime,
				item: BlobItemOutput{Size: child.Attributes.Size, LastModified: &mtime}}
		}
		child.mu.Unlock()
	}
	result := make([]listingEntry, 0, len(entries))
	for _, entry := range entries {
		result = append(result, entry)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].name < result[j].name })
	in.mu.Lock()
	in.dir.entries, in.dir.DirTime = result, completed
	for _, entry := range result {
		if entry.item.LastModified != nil && entry.item.LastModified.After(in.Attributes.Mtime) {
			in.Attributes.Mtime = *entry.item.LastModified
		}
	}
	in.mu.Unlock()
	return result, nil
}

func (in *Inode) Readdir(ctx context.Context) (gofs.DirStream, syscall.Errno) {
	in.recordAccess()
	in.fs.namespaceMu.RLock()
	defer in.fs.namespaceMu.RUnlock()
	entries, err := in.listing()
	if err != nil {
		return nil, errno(err)
	}
	list := make([]fuse.DirEntry, 0, len(entries)+2)
	list = append(list, fuse.DirEntry{Name: ".", Mode: syscall.S_IFDIR}, fuse.DirEntry{Name: "..", Mode: syscall.S_IFDIR})
	for _, entry := range entries {
		mode := uint32(syscall.S_IFREG)
		if entry.directory {
			mode = syscall.S_IFDIR
		}
		list = append(list, fuse.DirEntry{Name: entry.name, Mode: mode})
	}
	return gofs.NewListDirStream(list), 0
}

func (in *Inode) resetDirTimeRec() {
	in.invalidateListing()
	for _, child := range in.Children() {
		child.Operations().(*Inode).resetDirTimeRec()
	}
}

func (in *Inode) ResetForUnmount() {
	in.mu.Lock()
	in.dir.cloud, in.dir.mountPrefix = nil, ""
	in.userMetadata, in.s3Metadata = nil, nil
	in.Attributes = InodeAttributes{}
	in.Invalid, in.ImplicitDir = false, false
	in.AttrTime = time.Time{}
	in.mu.Unlock()
	in.resetDirTimeRec()
}

func (in *Inode) findPath(path string) *Inode {
	if path == "" {
		return in
	}
	for _, part := range strings.Split(path, "/") {
		in = in.findChild(part)
		if in == nil {
			return nil
		}
	}
	return in
}
