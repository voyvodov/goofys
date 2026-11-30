package internal

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"testing"
	"time"
)

// Model a directory whose paginated LIST takes longer than AttrCacheTTL.
// Falling back to individual HEADs is deliberately slower than reusing LIST.
type paginatedListingBackend struct {
	*nodeBackend
	items     []BlobItemOutput
	pageDelay time.Duration
	headDelay time.Duration
	fileHeads int
	pages     int
}

func (b *paginatedListingBackend) HeadBlob(in *HeadBlobInput) (*HeadBlobOutput, error) {
	b.mu.Lock()
	delay := b.headDelay
	if _, exists := b.objects[in.Key]; exists {
		b.fileHeads++
	}
	b.mu.Unlock()
	time.Sleep(delay)
	return b.nodeBackend.HeadBlob(in)
}

func (b *paginatedListingBackend) ListBlobs(in *ListBlobsInput) (*ListBlobsOutput, error) {
	if NilStr(in.Prefix) != "" {
		return b.nodeBackend.ListBlobs(in)
	}
	time.Sleep(b.pageDelay)
	b.mu.Lock()
	b.listCalls++
	b.pages++
	b.mu.Unlock()
	start, _ := strconv.Atoi(NilStr(in.ContinuationToken))
	end := min(start+1000, len(b.items))
	out := &ListBlobsOutput{Items: b.items[start:end], IsTruncated: end < len(b.items)}
	if out.IsTruncated {
		out.NextContinuationToken = PString(strconv.Itoa(end))
	}
	return out, nil
}

func TestMountedLargeDirectoryListing(t *testing.T) {
	if _, err := os.Stat("/dev/fuse"); err != nil {
		t.Skip("/dev/fuse is unavailable")
	}
	for _, noPlus := range []bool{true, false} {
		t.Run(fmt.Sprintf("no-readdirplus=%t", noPlus), func(t *testing.T) {
			fs, base := backendFS()
			fs.flags.AttrCacheTTL = time.Second
			fs.flags.DisableReaddirplus = noPlus
			modified := time.Now()
			fs.rootAttrs.Mtime = modified
			backend := &paginatedListingBackend{
				nodeBackend: base, pageDelay: 150 * time.Millisecond,
			}
			for i := 0; i < 8000; i++ {
				name := fmt.Sprintf("file-%05d", i)
				item := BlobItemOutput{Key: PString(name), Size: 42, LastModified: &modified, ETag: PString("version-1")}
				base.objects[name] = item
				backend.items = append(backend.items, item)
			}
			fs.root.dir.cloud = backend
			mountpoint := t.TempDir()
			server, err := fs.MountServer(mountpoint)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := server.Unmount(); err != nil {
					t.Error(err)
				}
				server.Wait()
			}()
			list := func() time.Duration {
				t.Helper()
				cmd := exec.Command("ls", "-ln", "--color=never", mountpoint)
				cmd.Env = append(os.Environ(), "LC_ALL=C")
				cmd.Stdout = io.Discard
				var stderr bytes.Buffer
				cmd.Stderr = &stderr
				started := time.Now()
				if err := cmd.Run(); err != nil {
					t.Fatalf("ls: %v\n%s", err, stderr.String())
				}
				return time.Since(started)
			}
			// Populate xattrs as a previous listing would. Modern ls also asks
			// for xattr names to detect ACLs, which legitimately requires HEAD.
			cold := list()
			time.Sleep(1100 * time.Millisecond)
			base.mu.Lock()
			backend.headDelay = time.Millisecond
			base.headCalls, base.listCalls, backend.fileHeads, backend.pages = 0, 0, 0, 0
			base.mu.Unlock()
			elapsed := list()
			base.mu.Lock()
			fileHeads, pages := backend.fileHeads, backend.pages
			heads, lists := base.headCalls, base.listCalls
			base.mu.Unlock()
			t.Logf("8000 files: initial=%s repeated=%s HEAD=%d LIST=%d", cold, elapsed, heads, lists)
			if fileHeads != 0 || pages != 8 {
				t.Fatalf("unchanged listing refetched metadata: file HEAD=%d directory pages=%d; want 0 and 8", fileHeads, pages)
			}
		})
	}
}

func TestListingMetadataSurvivesSlowResponse(t *testing.T) {
	fs, base := backendFS("a")
	fs.flags.AttrCacheTTL = time.Second
	fs.root.dir.cloud = &paginatedListingBackend{
		nodeBackend: base, items: []BlobItemOutput{base.objects["a"]}, pageDelay: 1100 * time.Millisecond,
	}
	stream, code := fs.root.Readdir(testContext())
	if code != 0 {
		t.Fatal(code)
	}
	stream.Close()
	if _, err := testLookup(fs.root, "a"); err != nil {
		t.Fatal(err)
	}
	base.mu.Lock()
	defer base.mu.Unlock()
	if base.headCalls != 0 || base.listCalls != 1 {
		t.Fatalf("slow LIST caused individual lookups: HEAD=%d LIST=%d", base.headCalls, base.listCalls)
	}
}

func TestListingRefreshPreservesUnchangedXattrs(t *testing.T) {
	fs, backend := backendFS("a")
	backend.metadata = map[string]map[string]*string{"a": {"name": PString("before")}}
	refresh := func() {
		t.Helper()
		fs.root.invalidateListing()
		stream, code := fs.root.Readdir(testContext())
		if code != 0 {
			t.Fatal(code)
		}
		stream.Close()
	}
	refresh()
	child, err := testLookup(fs.root, "a")
	if err != nil {
		t.Fatal(err)
	}
	readMetadata := func(want string, wantHeads int) {
		t.Helper()
		value, err := child.GetXattr("user.name")
		if err != nil || string(value) != want {
			t.Fatalf("metadata=%q, error=%v; want %q", value, err, want)
		}
		backend.mu.Lock()
		defer backend.mu.Unlock()
		if backend.headCalls != wantHeads {
			t.Fatalf("HEAD calls=%d; want %d", backend.headCalls, wantHeads)
		}
	}
	readMetadata("before", 1)
	child.mu.Lock()
	child.AttrTime = time.Time{}
	child.mu.Unlock()
	refresh()
	again, err := testLookup(fs.root, "a")
	if err != nil || again != child {
		t.Fatalf("refresh changed identity: %v", err)
	}
	readMetadata("before", 1)
	// Changed object versions must still refresh user metadata.
	backend.mu.Lock()
	item := backend.objects["a"]
	item.ETag = PString("changed")
	backend.objects["a"] = item
	backend.metadata["a"]["name"] = PString("after")
	backend.mu.Unlock()
	child.mu.Lock()
	child.AttrTime = time.Time{}
	child.mu.Unlock()
	refresh()
	if _, err := testLookup(fs.root, "a"); err != nil {
		t.Fatal(err)
	}
	readMetadata("after", 2)
	// Metadata-only object updates can retain the ETag but change mtime.
	backend.mu.Lock()
	modified := time.Now()
	item.LastModified = &modified
	backend.objects["a"] = item
	backend.metadata["a"]["name"] = PString("metadata-only")
	backend.mu.Unlock()
	child.mu.Lock()
	child.AttrTime = time.Time{}
	child.mu.Unlock()
	refresh()
	if _, err := testLookup(fs.root, "a"); err != nil {
		t.Fatal(err)
	}
	readMetadata("metadata-only", 3)
}
