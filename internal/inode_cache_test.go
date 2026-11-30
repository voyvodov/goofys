package internal

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"syscall"
	"testing"
	"time"

	gofs "github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	. "github.com/voyvodov/goofys/api/common"
)

type entryNotifications struct {
	gofs.ServerCallbacks
	notify func(uint64, string) fuse.Status
}

func (n entryNotifications) EntryNotify(parent uint64, name string) fuse.Status {
	return n.notify(parent, name)
}

func evictionFS(callback func(uint64, string) fuse.Status, names ...string) *Goofys {
	fs := &Goofys{flags: &FlagStorage{
		AttrCacheTTL: time.Hour, InodeCacheLimit: 1, InodeEvictionInterval: time.Minute,
		FileMode: 0644, DirMode: 0755,
	}}
	fs.root = NewInode(fs, nil, PString(""))
	fs.root.ToDir()
	b := &nodeBackend{objects: map[string]BlobItemOutput{}}
	for _, name := range names {
		b.objects[name] = BlobItemOutput{Key: PString(name), Size: 42}
	}
	fs.root.dir.cloud = b
	options := fs.NodeOptions()
	options.ServerCallbacks = entryNotifications{notify: callback}
	fs.raw = gofs.NewNodeFS(fs.root, options)
	return fs
}

func lookupForEviction(t *testing.T, fs *Goofys, parent uint64, name string, age time.Duration) (*Inode, uint64) {
	t.Helper()
	var out fuse.EntryOut
	if code := fs.raw.Lookup(nil, &fuse.InHeader{NodeId: parent}, name, &out); code != 0 {
		t.Fatalf("lookup %s: %v", name, code)
	}
	var child *Inode
	// Stable inode numbers and protocol node IDs are independent. Find the
	// returned inode by its attributes rather than interpreting parent as Ino.
	pending := []*gofs.Inode{&fs.root.Inode}
	for len(pending) != 0 {
		last := len(pending) - 1
		node := pending[last]
		pending = pending[:last]
		if node.StableAttr().Ino == out.Ino {
			child = node.Operations().(*Inode)
			break
		}
		for _, next := range node.Children() {
			pending = append(pending, next)
		}
	}
	if child == nil {
		t.Fatalf("lookup did not attach %s", name)
	}
	child.lastUsed.Store(time.Now().Add(-age).UnixNano())
	return child, out.NodeId
}

func TestInodeEvictionOldestFirstAndKernelOwnsForget(t *testing.T) {
	var notified []string
	var fs *Goofys
	fs = evictionFS(func(parent uint64, name string) fuse.Status {
		if parent != 1 {
			t.Fatalf("parent=%d", parent)
		}
		if !fs.namespaceMu.TryLock() {
			t.Fatal("notification holds namespace lock")
		}
		fs.namespaceMu.Unlock()
		child := fs.root.findChild(name)
		if !child.mu.TryLock() {
			t.Fatal("notification holds inode lock")
		}
		child.mu.Unlock()
		notified = append(notified, name)
		return fuse.OK
	}, "oldest", "middle", "youngest")
	fs.flags.InodeCacheLimit = 2
	_, oldest := lookupForEviction(t, fs, 1, "oldest", 3*time.Hour)
	_, middle := lookupForEviction(t, fs, 1, "middle", 2*time.Hour)
	_, youngest := lookupForEviction(t, fs, 1, "youngest", time.Hour)
	if code := fs.evictInodes(context.Background()); code != 0 {
		t.Fatal(code)
	}
	if !reflect.DeepEqual(notified, []string{"oldest", "middle"}) {
		t.Fatalf("notifications=%v", notified)
	}
	if fs.InodeCount() != 4 {
		t.Fatal("notification prematurely removed library nodes")
	}
	// A pinned oldest entry must not starve other eviction candidates.
	if code := fs.evictInodes(context.Background()); code != 0 {
		t.Fatal(code)
	}
	if !reflect.DeepEqual(notified, []string{"oldest", "middle", "youngest"}) {
		t.Fatalf("retry notifications=%v", notified)
	}
	for _, id := range []uint64{oldest, middle, youngest} {
		fs.raw.Forget(id, 1)
	}
	if fs.InodeCount() != 1 {
		t.Fatal("FORGET did not reclaim library nodes")
	}
	if code := fs.raw.Lookup(nil, &fuse.InHeader{NodeId: 1}, "oldest", &fuse.EntryOut{}); code != 0 {
		t.Fatalf("evicted entry could not be rediscovered: %v", code)
	}
}

func TestInodeEvictionProtectsActiveAndMountedNodes(t *testing.T) {
	var notified []string
	fs := evictionFS(func(_ uint64, name string) fuse.Status {
		notified = append(notified, name)
		return fuse.OK
	}, "file", "dir/", "parent/child", "idle/")
	file, _ := lookupForEviction(t, fs, 1, "file", time.Hour)
	fh, _, code := file.Open(testContext(), 0)
	if code != 0 {
		t.Fatal(code)
	}
	defer fh.(*FileHandle).Release(testContext())
	file.lastUsed.Store(time.Now().Add(-time.Hour).UnixNano())
	dir, dirID := lookupForEviction(t, fs, 1, "dir", time.Hour)
	var opened fuse.OpenOut
	if code := fs.raw.OpenDir(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: dirID}}, &opened); code != 0 {
		t.Fatal(code)
	}
	defer fs.raw.ReleaseDir(&fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: dirID}, Fh: opened.Fh})
	dir.lastUsed.Store(time.Now().Add(-time.Hour).UnixNano())
	parent, parentID := lookupForEviction(t, fs, 1, "parent", time.Hour)
	lookupForEviction(t, fs, parentID, "child", 0)
	parent.lastUsed.Store(time.Now().Add(-time.Hour).UnixNano())
	lookupForEviction(t, fs, 1, "idle", time.Hour)
	fs.Mount(&Mount{name: "mount/path", cloud: fs.root.dir.cloud})
	anchor := fs.root.findPath("mount/path")
	anchor.lastUsed.Store(time.Now().Add(-time.Hour).UnixNano())
	if dir.dirHandles.Load() != 1 {
		t.Fatal("unread open directory was not tracked")
	}
	if code := fs.evictInodes(context.Background()); code != 0 {
		t.Fatal(code)
	}
	if !reflect.DeepEqual(notified, []string{"idle"}) {
		t.Fatalf("invalidated active or mounted nodes: %v", notified)
	}
}

func TestInodeEvictionRechecksActivityAndStopsOnCancel(t *testing.T) {
	var notified []string
	var second *Inode
	fs := evictionFS(func(_ uint64, name string) fuse.Status {
		notified = append(notified, name)
		if code := second.Getattr(testContext(), nil, &fuse.AttrOut{}); code != 0 {
			t.Fatal(code)
		}
		return fuse.OK
	}, "first", "second")
	lookupForEviction(t, fs, 1, "first", 2*time.Hour)
	second, _ = lookupForEviction(t, fs, 1, "second", time.Hour)
	if code := fs.evictInodes(context.Background()); code != 0 {
		t.Fatal(code)
	}
	if !reflect.DeepEqual(notified, []string{"first"}) {
		t.Fatalf("invalidated an entry accessed during the pass: %v", notified)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if code := fs.evictInodes(ctx); code != 0 || len(notified) != 1 {
		t.Fatal("cancelled pass sent notifications")
	}
	fs.flags.InodeCacheLimit = 0
	if code := fs.evictInodes(context.Background()); code != 0 || len(notified) != 1 {
		t.Fatal("disabled eviction sent notifications")
	}
}

func TestInodeEvictionWorkerLifecycle(t *testing.T) {
	for _, status := range []fuse.Status{fuse.OK, fuse.ENOSYS} {
		t.Run(status.String(), func(t *testing.T) {
			calls := make(chan struct{}, 10)
			fs := evictionFS(func(_ uint64, _ string) fuse.Status {
				calls <- struct{}{}
				return status
			}, "file")
			fs.flags.InodeEvictionInterval = 5 * time.Millisecond
			lookupForEviction(t, fs, 1, "file", time.Hour)
			fs.startInodeEviction()
			defer fs.Destroy()
			select {
			case <-calls:
			case <-time.After(5 * time.Second):
				t.Fatal("periodic eviction did not run")
			}
			if status == fuse.ENOSYS {
				select {
				case <-fs.evictionDone:
				case <-time.After(5 * time.Second):
					t.Fatal("unsupported notification did not stop worker")
				}
			}
			fs.Destroy()
			select {
			case <-fs.evictionDone:
			default:
				t.Fatal("Destroy returned before worker stopped")
			}
		})
	}
}

func TestInodeEvictionNotificationErrors(t *testing.T) {
	var notified []string
	fs := evictionFS(func(_ uint64, name string) fuse.Status {
		notified = append(notified, name)
		if name == "failed" {
			return fuse.EIO
		}
		return fuse.ENOENT // Already absent from the kernel's dentry cache.
	}, "failed", "absent")
	failed, _ := lookupForEviction(t, fs, 1, "failed", 2*time.Hour)
	absent, _ := lookupForEviction(t, fs, 1, "absent", time.Hour)
	if code := fs.evictInodes(context.Background()); code != syscall.EIO {
		t.Fatalf("notification error=%v; want EIO", code)
	}
	if !reflect.DeepEqual(notified, []string{"failed", "absent"}) {
		t.Fatalf("one failed notification prevented others: %v", notified)
	}
	if failed.lastNotify.Load() != 0 || absent.lastNotify.Load() == 0 || fs.InodeCount() != 3 {
		t.Fatal("notification errors changed inode lifetime or marked a failure successful")
	}
	fs.flags.InodeCacheLimit = uint64(fs.InodeCount())
	if code := fs.evictInodes(context.Background()); code != 0 || len(notified) != 2 {
		t.Fatal("eviction ran at or below the limit")
	}
}

func TestMountedInodeEviction(t *testing.T) {
	if _, err := os.Stat("/dev/fuse"); err != nil {
		t.Skip("/dev/fuse is unavailable")
	}
	var names []string
	for i := 0; i < 100; i++ {
		names = append(names, fmt.Sprintf("file-%03d", i))
	}
	names = append(names, "dir/")
	fs := evictionFS(nil, names...)
	fs.flags.InodeCacheLimit = 10
	fs.flags.InodeEvictionInterval = 20 * time.Millisecond
	mountpoint := t.TempDir()
	server, err := fs.MountServer(mountpoint)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := server.Unmount(); err != nil {
			fs.Destroy()
			t.Error(err)
			return
		}
		server.Wait()
		select {
		case <-fs.evictionDone:
		case <-time.After(5 * time.Second):
			t.Error("unmount did not stop the eviction worker")
		}
		fs.Destroy()
	}()
	file, err := os.Open(filepath.Join(mountpoint, names[0]))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	dir, err := os.Open(filepath.Join(mountpoint, "dir"))
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	for _, name := range names[:100] {
		if _, err := os.Stat(filepath.Join(mountpoint, name)); err != nil {
			t.Fatal(err)
		}
	}
	for deadline := time.Now().Add(5 * time.Second); ; {
		count := fs.InodeCount()
		if count <= int(fs.flags.InodeCacheLimit) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("inode count stayed at %d, limit=%d", count, fs.flags.InodeCacheLimit)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := file.Stat(); err != nil {
		t.Fatalf("open file lost during eviction: %v", err)
	}
	if _, err := dir.Readdirnames(-1); err != nil {
		t.Fatalf("open directory lost during eviction: %v", err)
	}
	// Exercise path lookup while notifications and FORGET run concurrently.
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for _, name := range names[:100] {
				if _, err := os.Stat(filepath.Join(mountpoint, name)); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	wg.Wait()
}
