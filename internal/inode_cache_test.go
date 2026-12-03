package internal

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	gofs "github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/sirupsen/logrus"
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
	for _, ttlOnly := range []bool{false, true} {
		t.Run(fmt.Sprintf("ttlOnly=%t", ttlOnly), func(t *testing.T) {
			var notified []string
			fs := evictionFS(func(_ uint64, name string) fuse.Status {
				notified = append(notified, name)
				return fuse.OK
			}, "file", "dir/", "parent/child", "idle/")
			if ttlOnly {
				fs.flags.InodeCacheLimit = 0
				fs.flags.InodeCacheTTL = 30 * time.Minute
			}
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
		})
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
	for _, ttlOnly := range []bool{false, true} {
		t.Run(fmt.Sprintf("ttlOnly=%t", ttlOnly), func(t *testing.T) {
			for _, status := range []fuse.Status{fuse.OK, fuse.ENOSYS} {
				t.Run(status.String(), func(t *testing.T) {
					calls := make(chan struct{}, 10)
					fs := evictionFS(func(_ uint64, _ string) fuse.Status {
						calls <- struct{}{}
						return status
					}, "file")
					if ttlOnly {
						fs.flags.InodeCacheLimit = 0
						fs.flags.InodeCacheTTL = time.Minute
					}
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

func TestInodeTTLAndCountPolicies(t *testing.T) {
	for _, tc := range []struct {
		name          string
		limit         uint64
		ttl, interval time.Duration
		ages          []time.Duration
		want          []string
	}{
		{"ttl only", 0, 2 * time.Hour, time.Minute, []time.Duration{3 * time.Hour, time.Hour}, []string{"entry-0"}},
		{"ttl below count limit", 100, 2 * time.Hour, time.Minute, []time.Duration{3 * time.Hour, time.Hour}, []string{"entry-0"}},
		{"count above limit without expired entries", 2, 4 * time.Hour, time.Minute, []time.Duration{3 * time.Hour, 2 * time.Hour, time.Hour}, []string{"entry-0", "entry-1"}},
		{"ttl and count combined", 3, 2 * time.Hour, time.Minute, []time.Duration{4 * time.Hour, 3 * time.Hour, 90 * time.Minute, 80 * time.Minute, 10 * time.Second}, []string{"entry-0", "entry-1", "entry-2"}},
		{"ttl exceeds count excess", 5, 2 * time.Hour, time.Minute, []time.Duration{4 * time.Hour, 3 * time.Hour, 90 * time.Minute, 80 * time.Minute, 10 * time.Second}, []string{"entry-0", "entry-1"}},
		{"ttl shorter than cleanup interval", 0, 30 * time.Second, 5 * time.Minute, []time.Duration{time.Minute, 10 * time.Second}, []string{"entry-0"}},
		{"no expired entries", 0, 2 * time.Hour, time.Minute, []time.Duration{time.Hour, 10 * time.Second}, nil},
		{"both disabled", 0, 0, time.Minute, []time.Duration{3 * time.Hour}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var notified []string
			var names []string
			for i := range tc.ages {
				names = append(names, fmt.Sprintf("entry-%d", i))
			}
			fs := evictionFS(func(_ uint64, name string) fuse.Status { notified = append(notified, name); return fuse.OK }, names...)
			fs.flags.InodeCacheLimit, fs.flags.InodeCacheTTL, fs.flags.InodeEvictionInterval = tc.limit, tc.ttl, tc.interval
			for i, name := range names {
				lookupForEviction(t, fs, 1, name, tc.ages[i])
			}
			if code := fs.evictInodes(context.Background()); code != 0 {
				t.Fatal(code)
			}
			sort.Strings(notified)
			if !reflect.DeepEqual(notified, tc.want) {
				t.Fatalf("notifications=%v; want %v", notified, tc.want)
			}
		})
	}
}

func TestInodeTTLTracksAccessSeparatelyFromNotifications(t *testing.T) {
	calls := 0
	fs := evictionFS(func(_ uint64, _ string) fuse.Status { calls++; return fuse.OK }, "file")
	fs.flags.InodeCacheLimit = 0
	fs.flags.InodeCacheTTL = time.Hour
	child, _ := lookupForEviction(t, fs, 1, "file", 3*time.Hour)
	lastAccess := child.lastUsed.Load()
	if code := fs.evictInodes(context.Background()); code != 0 || calls != 1 {
		t.Fatalf("initial expiry: code=%v calls=%d", code, calls)
	}
	if child.lastUsed.Load() != lastAccess {
		t.Fatal("notification refreshed last access")
	}
	if code := fs.evictInodes(context.Background()); code != 0 || calls != 1 {
		t.Fatalf("notification retried before interval: code=%v calls=%d", code, calls)
	}
	// The TTL remains expired even though a previous notification is newer than
	// the last access. Once the retry interval elapses, notify the pinned entry.
	child.lastNotify.Store(time.Now().Add(-2 * fs.flags.InodeEvictionInterval).UnixNano())
	if code := fs.evictInodes(context.Background()); code != 0 || calls != 2 {
		t.Fatalf("expired pinned entry not retried: code=%v calls=%d", code, calls)
	}
	if code := child.Getattr(testContext(), nil, &fuse.AttrOut{}); code != 0 {
		t.Fatal(code)
	}
	child.lastNotify.Store(0)
	if code := fs.evictInodes(context.Background()); code != 0 || calls != 2 {
		t.Fatalf("recent access did not refresh TTL: code=%v calls=%d", code, calls)
	}
}

func TestInodeTTLStopsOnAccessAndCancellation(t *testing.T) {
	for _, cancelPass := range []bool{false, true} {
		t.Run(fmt.Sprintf("cancel=%t", cancelPass), func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var children []*Inode
			calls := 0
			fs := evictionFS(func(_ uint64, name string) fuse.Status {
				calls++
				if cancelPass {
					cancel()
				} else {
					for _, child := range children {
						if *child.Name != name {
							child.recordAccess()
						}
					}
				}
				return fuse.OK
			}, "first", "second", "third")
			fs.flags.InodeCacheLimit = 0
			fs.flags.InodeCacheTTL = time.Hour
			for _, name := range []string{"first", "second", "third"} {
				child, _ := lookupForEviction(t, fs, 1, name, 2*time.Hour)
				children = append(children, child)
			}
			if code := fs.evictInodes(ctx); code != 0 || calls != 1 {
				t.Fatalf("code=%v calls=%d; want one notification", code, calls)
			}
		})
	}
}

func TestInodeTTLFailureDoesNotConsumeCountQuota(t *testing.T) {
	var notified []string
	fs := evictionFS(func(_ uint64, name string) fuse.Status {
		notified = append(notified, name)
		if name == "expired" {
			return fuse.EIO
		}
		return fuse.OK
	}, "expired", "old", "young")
	fs.flags.InodeCacheLimit = 2
	fs.flags.InodeCacheTTL = time.Hour
	failed, _ := lookupForEviction(t, fs, 1, "expired", 2*time.Hour)
	lookupForEviction(t, fs, 1, "old", 30*time.Minute)
	lookupForEviction(t, fs, 1, "young", 20*time.Minute)
	if code := fs.evictInodes(context.Background()); code != syscall.EIO {
		t.Fatalf("code=%v; want EIO", code)
	}
	sort.Strings(notified)
	if !reflect.DeepEqual(notified, []string{"expired", "old", "young"}) || failed.lastNotify.Load() != 0 {
		t.Fatalf("failed TTL notification consumed count quota: %v", notified)
	}
}

func TestMountedInodeTTL(t *testing.T) {
	if _, err := os.Stat("/dev/fuse"); err != nil {
		t.Skip("/dev/fuse is unavailable")
	}
	fs := evictionFS(nil, "idle", "held", "dir/child")
	fs.flags.InodeCacheLimit = 0
	fs.flags.InodeCacheTTL = 30 * time.Millisecond
	fs.flags.InodeEvictionInterval = 10 * time.Millisecond
	point := t.TempDir()
	server, err := fs.MountServer(point)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := server.Unmount(); err != nil {
			t.Error(err)
		}
		server.Wait()
		fs.Destroy()
	}()
	held, err := os.Open(filepath.Join(point, "held"))
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	for _, name := range []string{"idle", "dir/child"} {
		if _, err := os.Stat(filepath.Join(point, name)); err != nil {
			t.Fatal(err)
		}
	}
	waitCount := func(want int) {
		t.Helper()
		for deadline := time.Now().Add(5 * time.Second); ; {
			if count := fs.InodeCount(); count == want {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("TTL cleanup retained %d nodes; want %d", fs.InodeCount(), want)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	// Children are forgotten before their directory becomes eligible. The
	// open file remains protected even after its TTL expires.
	waitCount(2)
	if _, err := held.Stat(); err != nil {
		t.Fatal(err)
	}
	if err := held.Close(); err != nil {
		t.Fatal(err)
	}
	waitCount(1)
}

func TestInodeCleanupStartupLogs(t *testing.T) {
	for _, tc := range []struct {
		name  string
		limit uint64
		ttl   time.Duration
		want  []string
	}{
		{"disabled", 0, 0, nil},
		{"LRU only", 100, 0, []string{"inode cache: LRU cleanup enabled limit=100 interval=1h0m0s"}},
		{"TTL only", 0, 10 * time.Minute, []string{"inode cache: TTL cleanup enabled ttl=10m0s interval=1h0m0s"}},
		{"both", 100, 10 * time.Minute, []string{"inode cache: LRU cleanup enabled limit=100 interval=1h0m0s", "inode cache: TTL cleanup enabled ttl=10m0s interval=1h0m0s"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var output bytes.Buffer
			oldOutput, oldLevel := fuseLog.Out, fuseLog.GetLevel()
			fuseLog.SetOutput(&output)
			fuseLog.SetLevel(logrus.InfoLevel)
			defer func() { fuseLog.SetOutput(oldOutput); fuseLog.SetLevel(oldLevel) }()
			fs := evictionFS(nil)
			fs.flags.InodeCacheLimit, fs.flags.InodeCacheTTL, fs.flags.InodeEvictionInterval = tc.limit, tc.ttl, time.Hour
			fs.startInodeEviction()
			fs.startInodeEviction() // Starting twice must not log or launch two workers.
			fs.Destroy()
			got := strings.TrimSpace(output.String())
			if len(tc.want) == 0 {
				if got != "" {
					t.Fatalf("disabled cleanup logged startup: %s", got)
				}
				return
			}
			lines := strings.Split(got, "\n")
			if len(lines) != len(tc.want) {
				t.Fatalf("startup logs=%q; want %d messages", got, len(tc.want))
			}
			for i, want := range tc.want {
				if !strings.Contains(lines[i], "fuse.INFO "+want) {
					t.Fatalf("startup log=%q; want INFO %q", lines[i], want)
				}
			}
		})
	}
}
