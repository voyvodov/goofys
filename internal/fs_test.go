package internal

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	gofs "github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	. "github.com/voyvodov/goofys/api/common"
)

func newTestFS() *Goofys {
	fs := &Goofys{flags: &FlagStorage{AttrCacheTTL: time.Minute, FileMode: 0644, DirMode: 0755}}
	fs.root = NewInode(fs, nil, PString(""))
	fs.root.ToDir()
	fs.raw = gofs.NewNodeFS(fs.root, fs.NodeOptions())
	return fs
}

func testAttributes(in *Inode) (*InodeAttributes, error) {
	var out fuse.AttrOut
	if code := in.Getattr(testContext(), nil, &out); code != 0 {
		return nil, code
	}
	return &InodeAttributes{Size: out.Size, Mtime: time.Unix(int64(out.Mtime), int64(out.Mtimensec))}, nil
}

func testContext() context.Context {
	return fuse.NewContext(context.Background(), &fuse.Caller{Pid: uint32(os.Getpid())})
}

func testError(code syscall.Errno) error {
	if code == 0 {
		return nil
	}
	return code
}

func testLookup(parent *Inode, name string) (*Inode, error) {
	child, code := parent.Lookup(testContext(), name, &fuse.EntryOut{})
	if code != 0 {
		return nil, code
	}
	return child.Operations().(*Inode), nil
}

func testMkdir(parent *Inode, name string) (*Inode, error) {
	child, code := parent.Mkdir(testContext(), name, 0755, &fuse.EntryOut{})
	if code != 0 {
		return nil, code
	}
	return child.Operations().(*Inode), nil
}

func testCreate(parent *Inode, name string, metadata fuse.Caller) (*Inode, *FileHandle) {
	child, handle, _, code := parent.Create(fuse.NewContext(context.Background(), &metadata), name, 0, 0644, &fuse.EntryOut{})
	if code != 0 {
		panic(code)
	}
	return child.Operations().(*Inode), handle.(*FileHandle)
}

func testRename(parent *Inode, name string, to *Inode, newName string) error {
	code := parent.Rename(testContext(), name, to, newName, 0)
	if code == 0 {
		parent.MvChild(name, &to.Inode, newName, true)
	}
	return testError(code)
}

func testUnlink(parent *Inode, name string) error {
	return testError(parent.Unlink(testContext(), name))
}

// Only the test suite uses offset-based access. Production returns the library's
// DirStream and lets go-fuse manage open directories and seek cookies.
type DirHandleEntry struct {
	Name   string
	Type   uint32
	Offset uint64
}
type DirHandle struct {
	inode  *Inode
	mu     sync.Mutex
	stream gofs.DirStream
}

func testOpenDir(in *Inode) *DirHandle { return &DirHandle{inode: in} }
func (h *DirHandle) CloseDir() error {
	if h.stream != nil {
		h.stream.Close()
	}
	return nil
}
func (h *DirHandle) ReadDir(offset uint64) (*DirHandleEntry, error) {
	if h.stream == nil {
		var code syscall.Errno
		h.stream, code = h.inode.Readdir(testContext())
		if code != 0 {
			return nil, code
		}
	}
	if code := h.stream.(gofs.FileSeekdirer).Seekdir(testContext(), offset); code != 0 {
		return nil, code
	}
	if !h.stream.HasNext() {
		return nil, nil
	}
	entry, code := h.stream.Next()
	return &DirHandleEntry{Name: entry.Name, Type: entry.Mode, Offset: entry.Off}, testError(code)
}

type nodeBackend struct {
	StorageBackend
	mu        sync.Mutex
	objects   map[string]BlobItemOutput
	headCalls int
	listCalls int
	data      map[string][]byte
	metadata  map[string]map[string]*string
}

func (b *nodeBackend) Capabilities() *Capabilities { return &Capabilities{Name: "test"} }
func (b *nodeBackend) Delegate() interface{}       { return b }
func (b *nodeBackend) HeadBlob(in *HeadBlobInput) (*HeadBlobOutput, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.headCalls++
	item, exists := b.objects[in.Key]
	if !exists {
		return nil, syscall.ENOENT
	}
	return &HeadBlobOutput{BlobItemOutput: item, IsDirBlob: strings.HasSuffix(in.Key, "/"), Metadata: b.metadata[in.Key]}, nil
}
func (b *nodeBackend) ListBlobs(in *ListBlobsInput) (*ListBlobsOutput, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.listCalls++
	out := &ListBlobsOutput{}
	dirs := map[string]bool{}
	for key, item := range b.objects {
		if !strings.HasPrefix(key, NilStr(in.Prefix)) {
			continue
		}
		rel := strings.TrimPrefix(key, NilStr(in.Prefix))
		if slash := strings.IndexByte(rel, '/'); in.Delimiter != nil && slash >= 0 {
			dirs[NilStr(in.Prefix)+rel[:slash+1]] = true
		} else {
			out.Items = append(out.Items, item)
		}
	}
	for prefix := range dirs {
		out.Prefixes = append(out.Prefixes, BlobPrefixOutput{Prefix: PString(prefix)})
	}
	return out, nil
}
func (b *nodeBackend) DeleteBlob(in *DeleteBlobInput) (*DeleteBlobOutput, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.objects, in.Key)
	delete(b.data, in.Key)
	return &DeleteBlobOutput{}, nil
}

func (b *nodeBackend) PutBlob(in *PutBlobInput) (*PutBlobOutput, error) {
	var data []byte
	var err error
	if in.Body != nil {
		data, err = io.ReadAll(in.Body)
		if err != nil {
			return nil, err
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.data == nil {
		b.data = map[string][]byte{}
	}
	b.data[in.Key] = data
	now := time.Now()
	b.objects[in.Key] = BlobItemOutput{Key: PString(in.Key), Size: uint64(len(data)), LastModified: &now}
	return &PutBlobOutput{LastModified: &now}, nil
}

func (b *nodeBackend) RenameBlob(in *RenameBlobInput) (*RenameBlobOutput, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	item, ok := b.objects[in.Source]
	if !ok {
		return nil, syscall.ENOENT
	}
	item.Key = PString(in.Destination)
	b.objects[in.Destination] = item
	delete(b.objects, in.Source)
	if b.data != nil {
		b.data[in.Destination] = b.data[in.Source]
		delete(b.data, in.Source)
	}
	return &RenameBlobOutput{}, nil
}

func (b *nodeBackend) CopyBlob(in *CopyBlobInput) (*CopyBlobOutput, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	item, exists := b.objects[in.Source]
	if !exists {
		return nil, syscall.ENOENT
	}
	item.Key = PString(in.Destination)
	b.objects[in.Destination] = item
	if b.metadata == nil {
		b.metadata = map[string]map[string]*string{}
	}
	b.metadata[in.Destination] = in.Metadata
	return &CopyBlobOutput{}, nil
}

func backendFS(names ...string) (*Goofys, *nodeBackend) {
	fs := newTestFS()
	b := &nodeBackend{objects: map[string]BlobItemOutput{}}
	for _, name := range names {
		b.objects[name] = BlobItemOutput{Key: PString(name), Size: 42, ETag: PString("first")}
	}
	fs.root.dir.cloud = b
	return fs, b
}

func TestListingDoesNotCreateNodes(t *testing.T) {
	fs, backend := backendFS()
	for i := 0; i < 2000; i++ {
		name := fmt.Sprintf("file-%04d", i)
		backend.objects[name] = BlobItemOutput{Key: PString(name)}
	}
	stream, code := fs.root.Readdir(testContext())
	if code != 0 {
		t.Fatal(code)
	}
	defer stream.Close()
	count := 0
	for stream.HasNext() {
		if _, code := stream.Next(); code != 0 {
			t.Fatal(code)
		}
		count++
	}
	if count != 2002 || fs.InodeCount() != 1 {
		t.Fatalf("entries=%d, live nodes=%d", count, fs.InodeCount())
	}
	if _, err := testLookup(fs.root, "file-0001"); err != nil {
		t.Fatal(err)
	}
	if fs.InodeCount() != 2 || backend.headCalls != 0 {
		t.Fatalf("lookup did not reuse listing metadata: nodes=%d HEADs=%d", fs.InodeCount(), backend.headCalls)
	}
}

func TestBridgeForgetReleasesNode(t *testing.T) {
	fs, _ := backendFS("a")
	var out fuse.EntryOut
	if code := fs.raw.Lookup(nil, &fuse.InHeader{NodeId: 1}, "a", &out); code != 0 {
		t.Fatal(code)
	}
	if fs.InodeCount() != 2 {
		t.Fatal("lookup did not register child")
	}
	fs.raw.Forget(out.NodeId, 1)
	if fs.InodeCount() != 1 {
		t.Fatal("go-fuse did not release forgotten child")
	}
	if code := fs.raw.Lookup(nil, &fuse.InHeader{NodeId: 1}, "a", &fuse.EntryOut{}); code != 0 {
		t.Fatal("forgotten object could not be rediscovered", code)
	}
}

func TestBridgeReadDirPlusSmallBufferAndForget(t *testing.T) {
	fs, _ := backendFS("a", "b")
	var open fuse.OpenOut
	if code := fs.raw.OpenDir(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: 1}}, &open); code != 0 {
		t.Fatal(code)
	}
	defer fs.raw.ReleaseDir(&fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: 1}, Fh: open.Fh})
	read := func(off uint64, size int) []byte {
		t.Helper()
		buf := make([]byte, size)
		list := fuse.NewDirEntryList(buf, off)
		if code := fs.raw.ReadDirPlus(nil, &fuse.ReadIn{InHeader: fuse.InHeader{NodeId: 1}, Fh: open.Fh, Offset: off, Size: uint32(size)}, list); code != 0 {
			t.Fatal(code)
		}
		return buf
	}
	read(2, 8)
	if fs.InodeCount() != 1 {
		t.Fatal("entry that did not fit created a node")
	}
	buf := read(2, 160)
	id := binary.NativeEndian.Uint64(buf[:8])
	if id == 0 || binary.NativeEndian.Uint64(buf[48:56]) != 42 {
		t.Fatal("READDIRPLUS did not return inode and attributes")
	}
	fs.raw.Forget(id, 1)
	if fs.root.findChild("a") != nil {
		t.Fatal("READDIRPLUS lookup reference was not released")
	}
	buf = read(3, 160)
	if binary.NativeEndian.Uint64(buf[:8]) == 0 || fs.root.findChild("b") == nil {
		t.Fatal("directory resume skipped the following entry")
	}
}

func TestLookupRefreshInvalidatesPageCache(t *testing.T) {
	fs, b := backendFS("a")
	child, err := testLookup(fs.root, "a")
	if err != nil {
		t.Fatal(err)
	}
	child.mu.Lock()
	child.AttrTime = time.Time{}
	child.mu.Unlock()
	b.mu.Lock()
	item := b.objects["a"]
	item.ETag = PString("changed")
	b.objects["a"] = item
	b.mu.Unlock()
	again, err := testLookup(fs.root, "a")
	if err != nil {
		t.Fatal(err)
	}
	if again != child || !child.invalidateCache {
		t.Fatal("refresh lost identity or failed to invalidate page cache")
	}
}

func TestNativeCapabilityOptions(t *testing.T) {
	fs := newTestFS()
	options := fs.NodeOptions()
	cacheMask := uint64(fuse.CAP_WRITEBACK_CACHE | fuse.CAP_AUTO_INVAL_DATA)
	if !options.SyncRead || options.DisableReadDirPlus || options.DisabledCapabilities&cacheMask != cacheMask {
		t.Fatal("default capabilities changed")
	}
	fs.flags.EnableAsyncReads, fs.flags.EnableAsyncDIO, fs.flags.DisableReaddirplus = true, true, true
	options = fs.NodeOptions()
	if options.SyncRead || !options.DisableReadDirPlus || options.ExtraCapabilities&fuse.CAP_ASYNC_DIO == 0 {
		t.Fatal("explicit capabilities ignored")
	}
}

func TestReadOnlyFlushDoesNotExtendMetadataFreshness(t *testing.T) {
	fs, _ := backendFS("a")
	stream, code := fs.root.Readdir(testContext())
	if code != 0 {
		t.Fatal(code)
	}
	stream.Close()
	child, err := testLookup(fs.root, "a")
	if err != nil {
		t.Fatal(err)
	}
	child.mu.Lock()
	child.AttrTime = time.Now().Add(-time.Hour)
	child.mu.Unlock()
	handle, _, code := child.Open(testContext(), 0)
	if code != 0 {
		t.Fatal(code)
	}
	fh := handle.(*FileHandle)
	defer fh.Release(testContext())
	if code := fh.Flush(testContext()); code != 0 {
		t.Fatal(code)
	}
	if _, fresh := fs.root.cachedEntry("a"); fresh {
		t.Fatal("closing a read-only handle extended metadata freshness")
	}
}

func TestBridgeRenameBeforeFlushAndUnlinkBeforeFlush(t *testing.T) {
	fs, backend := backendFS()
	fs.bufferPool = BufferPool{}.Init()
	fs.replicators = Ticket{Total: 2}.Init()
	ctx := testContext()
	stream, code := fs.root.Readdir(ctx)
	if code != 0 {
		t.Fatal(code)
	}
	stream.Close()
	var created fuse.CreateOut
	if code := fs.raw.Create(ctx.Done(), &fuse.CreateIn{InHeader: fuse.InHeader{NodeId: 1, Caller: caller(ctx)}}, "new", &created); code != 0 {
		t.Fatal(code)
	}
	header := fuse.InHeader{NodeId: created.NodeId, Caller: caller(ctx)}
	if written, code := fs.raw.Write(ctx.Done(), &fuse.WriteIn{InHeader: header, Fh: created.Fh}, []byte("contents")); code != 0 || written != 8 {
		t.Fatal(written, code)
	}
	if code := fs.raw.Rename(ctx.Done(), &fuse.RenameIn{InHeader: fuse.InHeader{NodeId: 1}, Newdir: 1}, "new", "renamed"); code != 0 {
		t.Fatal(code)
	}
	if code := fs.raw.Flush(ctx.Done(), &fuse.FlushIn{InHeader: header, Fh: created.Fh}); code != 0 {
		t.Fatal(code)
	}
	if string(backend.data["renamed"]) != "contents" {
		t.Fatal("flush used the old storage key after rename")
	}
	if _, exists := backend.objects["new"]; exists {
		t.Fatal("flush recreated the old name")
	}
	fs.raw.Release(ctx.Done(), &fuse.ReleaseIn{InHeader: header, Fh: created.Fh})
	fs.raw.Forget(created.NodeId, 1)
	rediscovered, err := testLookup(fs.root, "renamed")
	if err != nil || rediscovered.Attributes.Size != 8 {
		t.Fatalf("cached size after flush: node=%v err=%v", rediscovered, err)
	}
	created = fuse.CreateOut{}
	if code := fs.raw.Create(ctx.Done(), &fuse.CreateIn{InHeader: fuse.InHeader{NodeId: 1, Caller: caller(ctx)}}, "deleted", &created); code != 0 {
		t.Fatal(code)
	}
	header = fuse.InHeader{NodeId: created.NodeId, Caller: caller(ctx)}
	if code := fs.raw.Unlink(ctx.Done(), &fuse.InHeader{NodeId: 1}, "deleted"); code != 0 {
		t.Fatal(code)
	}
	if code := fs.raw.Flush(ctx.Done(), &fuse.FlushIn{InHeader: header, Fh: created.Fh}); code != 0 {
		t.Fatal(code)
	}
	fs.raw.Release(ctx.Done(), &fuse.ReleaseIn{InHeader: header, Fh: created.Fh})
	if _, exists := backend.objects["deleted"]; exists {
		t.Fatal("closing an unlinked file recreated its object")
	}
}

func TestNativeErrorMapping(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want syscall.Errno
	}{
		{nil, 0}, {io.EOF, 0}, {fmt.Errorf("wrapped: %w", syscall.EACCES), syscall.EACCES},
		{errors.New("backend unavailable"), syscall.EIO}, {os.ErrNotExist, syscall.ENOENT},
		{context.Canceled, syscall.EINTR},
	} {
		if got := errno(tc.err); got != tc.want {
			t.Errorf("errno(%v)=%v, want %v", tc.err, got, tc.want)
		}
	}
}

func TestDirectoryXattrsUseBackendMarker(t *testing.T) {
	fs, backend := backendFS()
	_, err := testMkdir(fs.root, "dir")
	if err != nil {
		t.Fatal(err)
	}
	// A subsequent lookup may populate metadata from the explicit marker.
	fs.flags.AttrCacheTTL = 0
	dir, err := testLookup(fs.root, "dir")
	if err != nil {
		t.Fatal(err)
	}
	if code := dir.Setxattr(testContext(), "user.name", []byte("value"), 0); code != 0 {
		t.Fatal(code)
	}
	marker, err := backend.HeadBlob(&HeadBlobInput{Key: "dir/"})
	if err != nil {
		t.Fatal(err)
	}
	if marker.Metadata["name"] == nil || *marker.Metadata["name"] != "value" {
		t.Fatal("directory metadata was not written to the backend marker")
	}
}

func TestConcurrentNativeLookupKeepsIdentity(t *testing.T) {
	fs, _ := backendFS("same")
	var wg sync.WaitGroup
	results := make(chan *Inode, 16)
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			node, err := testLookup(fs.root, "same")
			if err != nil {
				t.Error(err)
				return
			}
			results <- node
		}()
	}
	wg.Wait()
	close(results)
	var first *Inode
	for node := range results {
		if first == nil {
			first = node
		}
		if node != first {
			t.Fatal("concurrent lookups created different live nodes")
		}
	}
	if fs.InodeCount() != 2 {
		t.Fatalf("live nodes=%d", fs.InodeCount())
	}
}
