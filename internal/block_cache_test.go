package internal

import (
	"bytes"
	"fmt"
	"io"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"
	. "github.com/voyvodov/goofys/api/common"
)

type blockCacheData struct{}

func (blockCacheData) ReadAt(buf []byte, offset int64) (int, error) {
	for i := range buf {
		buf[i] = byte((offset + int64(i)) % 251)
	}
	return len(buf), nil
}

type blockCacheReadBackend struct {
	*nodeBackend
	gets    []GetBlobInput
	readErr error
	getHook func(*GetBlobInput) (*GetBlobOutput, error)
}

func (b *blockCacheReadBackend) GetBlob(in *GetBlobInput) (*GetBlobOutput, error) {
	b.mu.Lock()
	b.gets = append(b.gets, *in)
	err, hook := b.readErr, b.getHook
	b.mu.Unlock()
	if hook != nil {
		return hook(in)
	}
	if err != nil {
		return nil, err
	}
	return &GetBlobOutput{Body: io.NopCloser(io.NewSectionReader(
		blockCacheData{}, int64(in.Start), int64(in.Count)))}, nil
}

func waitBlockCache(t *testing.T, bc *BlockCache) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for atomic.LoadInt32(&bc.numPrefetchThreads) != 0 {
		if time.Now().After(deadline) {
			t.Fatal("block cache workers did not finish")
		}
		runtime.Gosched()
	}
}

func TestBlockCacheReadAheadBoundedByCapacity(t *testing.T) {
	fh, b := blockCacheFile(t, 1024*1024*1024, 256*1024, nil)
	gate := make(chan struct{})
	b.getHook = func(in *GetBlobInput) (*GetBlobOutput, error) {
		<-gate
		return nil, syscall.EIO
	}
	defer func() { close(gate); waitBlockCache(t, fh.inode.fs.blockCache) }()
	fh.startBlockCacheReadAhead(20 * 1024 * 1024)
	// The minimum cache holds 40MiB. Reserve at least half for demand/history,
	// leaving room for just one 20MiB speculative batch.
	if got := atomic.LoadInt32(&fh.inode.fs.blockCache.numPrefetchThreads); got > 1 {
		t.Fatalf("read-ahead launched %d batches into a 40MiB cache; want at most 1", got)
	}
}

func TestBlockCacheReadAheadIncludesPartialTail(t *testing.T) {
	const chunk = uint64(20 * 1024 * 1024)
	fh, b := blockCacheFile(t, chunk+17, 256*1024, nil)
	fh.startBlockCacheReadAhead(chunk)
	waitBlockCache(t, fh.inode.fs.blockCache)
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.gets) != 1 || b.gets[0].Start != chunk || b.gets[0].Count != 17 {
		t.Fatalf("tail prefetch = %v; want one 17-byte request at %d", b.gets, chunk)
	}
}

func TestBlockCacheReadAheadFillsHoleAfterCachedHead(t *testing.T) {
	fh, b := blockCacheFile(t, 45*1024*1024, 256*1024, nil)
	bc := fh.inode.fs.blockCache
	atomic.StoreInt32(&bc.numPrefetchThreads, maxPrefetchThreads)
	if _, err := fh.ReadFile(0, make([]byte, 1)); err != nil {
		t.Fatal(err)
	}
	atomic.StoreInt32(&bc.numPrefetchThreads, 0)
	if !bc.StartReadAhead(fh, 0, 1024*1024) {
		t.Fatal("read-ahead rejected an idle cache")
	}
	waitBlockCache(t, bc)
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.gets) != 2 || b.gets[1].Start != 256*1024 || b.gets[1].Count != 768*1024 {
		t.Fatalf("hole prefetch = %v; want one request after the cached head", b.gets)
	}
}

func TestBlockCacheRetriesReadError(t *testing.T) {
	fh, b := blockCacheFile(t, 45*1024*1024, 256*1024, syscall.EACCES)
	if _, err := fh.ReadFile(0, make([]byte, 1)); err != syscall.EACCES {
		t.Fatalf("first read = %v; want EACCES", err)
	}
	waitBlockCache(t, fh.inode.fs.blockCache)
	b.mu.Lock()
	b.readErr = nil
	b.mu.Unlock()
	if n, err := fh.ReadFile(0, make([]byte, 1)); err != nil || n != 1 {
		t.Fatalf("retry = %d, %v; want successful read", n, err)
	}
	waitBlockCache(t, fh.inode.fs.blockCache)
}

func blockCacheFile(t *testing.T, size, blockSize uint64, readErr error) (*FileHandle, *blockCacheReadBackend) {
	t.Helper()
	fs, base := backendFS("file")
	base.objects["file"] = BlobItemOutput{Key: PString("file"), Size: size}
	b := &blockCacheReadBackend{nodeBackend: base, readErr: readErr}
	fs.root.dir.cloud = b
	fs.blockCache = NewBlockCache(&FlagStorage{BlockReadCacheSize: blockSize})
	fs.bufferPool = NewBufferPool(uint64(maxReadAhead))
	in, err := testLookup(fs.root, "file")
	if err != nil {
		t.Fatal(err)
	}
	fh, err := in.OpenFile(fuse.Caller{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { waitBlockCache(t, fs.blockCache); fh.release() })
	return fh, b
}

func TestBlockCacheReadsWithoutBenchmark(t *testing.T) {
	const mib = 1024 * 1024
	for _, tc := range []struct {
		name                      string
		size, blockSize, offset   uint64
		requestStart, requestSize uint64
	}{
		{"small file", 1041, 256 * 1024, 11, 0, 1041},
		{"large file", 45 * mib, 256 * 1024, 21*mib + 123, 21 * mib, 20 * mib},
		{"partial last block", 45*mib + 17, 256 * 1024, 45*mib + 1, 45 * mib, 17},
		{"block larger than batch", 64*mib + 17, 32 * mib, 17, 0, 32 * mib},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fh, backend := blockCacheFile(t, tc.size, tc.blockSize, nil)
			buf := make([]byte, min(uint64(257), tc.size-tc.offset))
			for range 2 {
				n, err := fh.ReadFile(int64(tc.offset), buf)
				if err != nil || n != len(buf) {
					t.Fatalf("read = %d, %v; want %d bytes", n, err, len(buf))
				}
				for i, got := range buf {
					if want := byte((tc.offset + uint64(i)) % 251); got != want {
						t.Fatalf("byte %d = %d; want %d", i, got, want)
					}
				}
			}
			// Wait for the rest of the batch and confirm its final block can
			// also be reused without another storage request.
			last := tc.requestStart + tc.requestSize - 1
			if n, err := fh.ReadFile(int64(last), buf[:1]); err != nil || n != 1 || buf[0] != byte(last%251) {
				t.Fatalf("last byte = %d, %v, %d", n, err, buf[0])
			}
			backend.mu.Lock()
			defer backend.mu.Unlock()
			if len(backend.gets) != 1 {
				t.Fatalf("GET requests = %v; want one data request", backend.gets)
			}
			got := backend.gets[0]
			if got.Key != "file" || got.Start != tc.requestStart || got.Count != tc.requestSize {
				t.Fatalf("GET = %+v; want start=%d count=%d", got, tc.requestStart, tc.requestSize)
			}
		})
	}
}

func TestBlockCacheBusyPrefetchReadsRequestedBlock(t *testing.T) {
	fh, backend := blockCacheFile(t, 45*1024*1024, 256*1024, nil)
	bc := fh.inode.fs.blockCache
	atomic.StoreInt32(&bc.numPrefetchThreads, maxPrefetchThreads)
	defer atomic.StoreInt32(&bc.numPrefetchThreads, 0)
	buf := make([]byte, 1)
	if n, err := fh.ReadFile(0, buf); err != nil || n != 1 {
		t.Fatalf("read = %d, %v", n, err)
	}
	backend.mu.Lock()
	defer backend.mu.Unlock()
	if len(backend.gets) != 1 || backend.gets[0].Start != 0 || backend.gets[0].Count != bc.blockSize {
		t.Fatalf("GET requests = %v; want only the requested block", backend.gets)
	}
	if got := atomic.LoadInt32(&bc.numPrefetchThreads); got != maxPrefetchThreads {
		t.Fatalf("prefetch workers = %d; want %d", got, maxPrefetchThreads)
	}
}

func TestBlockCacheReadErrorWithoutBenchmark(t *testing.T) {
	fh, backend := blockCacheFile(t, 45*1024*1024, 256*1024, syscall.EACCES)
	if n, err := fh.ReadFile(0, make([]byte, 1)); n != 0 || err != syscall.EACCES {
		t.Fatalf("read = %d, %v; want 0, EACCES", n, err)
	}
	backend.mu.Lock()
	defer backend.mu.Unlock()
	if len(backend.gets) != 1 {
		t.Fatalf("GET requests = %v; want one failed data request", backend.gets)
	}
}

func TestBlockCacheRejectsShortStorageResponse(t *testing.T) {
	fh, b := blockCacheFile(t, 45*1024*1024, 256*1024, nil)
	b.getHook = func(in *GetBlobInput) (*GetBlobOutput, error) {
		return &GetBlobOutput{Body: io.NopCloser(bytes.NewReader([]byte("short")))}, nil
	}
	if n, err := fh.ReadFile(0, make([]byte, 1)); n != 0 || err != io.ErrUnexpectedEOF {
		t.Fatalf("short response = %d, %v; want unexpected EOF", n, err)
	}
}

func TestBlockCacheRepeatedReadsDoNotEnableSequentialReadAhead(t *testing.T) {
	fh, b := blockCacheFile(t, 60*1024*1024, 256*1024, nil)
	buf := make([]byte, 128*1024)
	for range 170 {
		if n, err := fh.ReadFile(0, buf); n != len(buf) || err != nil {
			t.Fatalf("read = %d, %v", n, err)
		}
	}
	waitBlockCache(t, fh.inode.fs.blockCache)
	if fh.blockCacheReadAheadEnabled {
		t.Fatal("repeated reads of the same bytes enabled sequential read-ahead")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.gets) != 1 {
		t.Fatalf("repeated reads caused %d GETs; want one initial batch", len(b.gets))
	}
}

func TestBlockCacheSequentialReadDoesNotDownloadDuplicateBlocks(t *testing.T) {
	for _, blockSize := range []uint64{256 * 1024, 384 * 1024} {
		t.Run(fmt.Sprint(blockSize), func(t *testing.T) {
			const size = uint64(100*1024*1024 + 17)
			fh, b := blockCacheFile(t, size, blockSize, nil)
			buf := make([]byte, 128*1024)
			for offset := uint64(0); offset < size; {
				n, err := fh.ReadFile(int64(offset), buf[:min(uint64(len(buf)), size-offset)])
				if err != nil || n == 0 {
					t.Fatalf("read at %d = %d, %v", offset, n, err)
				}
				for i, got := range buf[:n] {
					if got != byte((offset+uint64(i))%251) {
						t.Fatalf("incorrect byte at %d", offset+uint64(i))
					}
				}
				offset += uint64(n)
			}
			waitBlockCache(t, fh.inode.fs.blockCache)
			b.mu.Lock()
			defer b.mu.Unlock()
			requests := append([]GetBlobInput(nil), b.gets...)
			sort.Slice(requests, func(i, j int) bool { return requests[i].Start < requests[j].Start })
			var end uint64
			for _, request := range requests {
				if request.Start != end {
					t.Fatalf("overlapping or missing data at %d: %v", end, requests)
				}
				end += request.Count
			}
			if end != size {
				t.Fatalf("downloaded %d bytes; want %d", end, size)
			}
			t.Logf("read %d bytes in %d GETs with no overlapping ranges", size, len(requests))
		})
	}
}

func TestBlockCachePendingReadsSurviveLRUEviction(t *testing.T) {
	fh, b := blockCacheFile(t, 45*1024*1024, 256*1024, nil)
	bc := fh.inode.fs.blockCache
	gate, entered := make(chan struct{}), make(chan struct{}, 2)
	b.getHook = func(in *GetBlobInput) (*GetBlobOutput, error) {
		entered <- struct{}{}
		<-gate
		return &GetBlobOutput{Body: io.NopCloser(io.NewSectionReader(blockCacheData{}, int64(in.Start), int64(in.Count)))}, nil
	}
	if !bc.StartReadAhead(fh, 0, bc.blockSize) {
		t.Fatal("could not start pending read")
	}
	<-entered
	for i := 0; i <= bc.capacity; i++ {
		bc.lru.Add(cacheKey{fh.inode.StableAttr().Ino + 1, uint64(i)}, &CacheValue{})
	}
	result := make(chan *CacheValue, 1)
	go func() { value, _, _ := bc.Get(fh, 0); result <- value }()
	close(gate)
	if value := <-result; value.Err != nil || len(value.Data) != int(bc.blockSize) {
		t.Fatalf("pending read = %+v", value)
	}
	waitBlockCache(t, bc)
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.gets) != 1 {
		t.Fatalf("pending read was downloaded %d times", len(b.gets))
	}
}

func TestBlockCacheRefreshInvalidatesObjectData(t *testing.T) {
	fs, base := backendFS("file")
	base.objects["file"] = BlobItemOutput{Key: PString("file"), Size: 42, ETag: PString("first")}
	b := &blockCacheReadBackend{nodeBackend: base}
	fs.root.dir.cloud = b
	fs.blockCache = NewBlockCache(&FlagStorage{BlockReadCacheSize: 256 * 1024})
	in, err := testLookup(fs.root, "file")
	if err != nil {
		t.Fatal(err)
	}
	fh, err := in.OpenFile(fuse.Caller{})
	if err != nil {
		t.Fatal(err)
	}
	_, readErr := fh.ReadFile(0, make([]byte, 1))
	waitBlockCache(t, fs.blockCache)
	fh.release()
	if readErr != nil {
		t.Fatal(readErr)
	}
	b.mu.Lock()
	base.objects["file"] = BlobItemOutput{Key: PString("file"), Size: 42, ETag: PString("second")}
	b.readErr = syscall.EACCES
	b.mu.Unlock()
	in.mu.Lock()
	in.AttrTime = time.Time{}
	in.mu.Unlock()
	in, err = testLookup(fs.root, "file")
	if err != nil {
		t.Fatal(err)
	}
	fh, err = in.OpenFile(fuse.Caller{})
	if err != nil {
		t.Fatal(err)
	}
	defer fh.release()
	if _, err := fh.ReadFile(0, make([]byte, 1)); err != syscall.EACCES {
		t.Fatalf("read after object changed = %v; want a fresh GET returning EACCES", err)
	}
}

func TestBlockCacheReadAheadSkipsCachedMiddleBlocks(t *testing.T) {
	fh, b := blockCacheFile(t, 45*1024*1024, 256*1024, nil)
	bc := fh.inode.fs.blockCache
	atomic.StoreInt32(&bc.numPrefetchThreads, maxPrefetchThreads)
	_, err := fh.ReadFile(int64(bc.blockSize), make([]byte, 1))
	atomic.StoreInt32(&bc.numPrefetchThreads, 0)
	if err != nil {
		t.Fatal(err)
	}
	if !bc.StartReadAhead(fh, 0, 4*bc.blockSize) {
		t.Fatal("could not fill uncached ranges")
	}
	waitBlockCache(t, bc)
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.gets) != 3 {
		t.Fatalf("requests = %v; want initial block and two missing ranges", b.gets)
	}
	for _, request := range b.gets[1:] {
		if request.Start < 2*bc.blockSize && request.Start+request.Count > bc.blockSize {
			t.Fatalf("prefetch redownloaded the cached middle block: %v", request)
		}
	}
}

func TestBlockCacheInvalidatedPendingReadCannotRepopulateCache(t *testing.T) {
	fh, b := blockCacheFile(t, 45*1024*1024, 256*1024, nil)
	bc := fh.inode.fs.blockCache
	gate, entered := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(gate) })
	defer release()
	var calls atomic.Int32
	b.getHook = func(in *GetBlobInput) (*GetBlobOutput, error) {
		if calls.Add(1) == 1 {
			close(entered)
			<-gate
			return &GetBlobOutput{Body: io.NopCloser(io.NewSectionReader(blockCacheData{}, int64(in.Start), int64(in.Count)))}, nil
		}
		return &GetBlobOutput{Body: io.NopCloser(bytes.NewReader(bytes.Repeat([]byte{7}, int(in.Count))))}, nil
	}
	if !bc.StartReadAhead(fh, 0, bc.blockSize) {
		t.Fatal("could not start pending read")
	}
	<-entered
	bc.RemoveCache(fh.inode)
	buf := make([]byte, 1)
	if n, err := fh.ReadFile(0, buf); n != 1 || err != nil || buf[0] != 7 {
		t.Fatalf("fresh read = %d, %v, %d; want new data", n, err, buf[0])
	}
	release()
	waitBlockCache(t, bc)
	if n, err := fh.ReadFile(0, buf); n != 1 || err != nil || buf[0] != 7 {
		t.Fatalf("late pending read replaced fresh data: %d, %v, %d", n, err, buf[0])
	}
}

func readCachedRange(t *testing.T, fh *FileHandle, offset, size uint64) {
	t.Helper()
	buf := make([]byte, 128*1024)
	end := offset + size
	for offset < end {
		n, err := fh.ReadFile(int64(offset), buf[:min(uint64(len(buf)), end-offset)])
		if err != nil || n == 0 {
			t.Fatalf("read at %d = %d, %v", offset, n, err)
		}
		for i, got := range buf[:n] {
			if want := byte((offset + uint64(i)) % 251); got != want {
				t.Fatalf("byte %d = %d; want %d", offset+uint64(i), got, want)
			}
		}
		offset += uint64(n)
	}
}

func TestBlockCacheAdaptiveKeepsSmallFilesCached(t *testing.T) {
	for _, size := range []uint64{1, 8 * 1024, 256*1024 + 17, 1024 * 1024, 20 * 1024 * 1024, 32*1024*1024 + 17} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			fh, b := blockCacheFile(t, size, 256*1024, nil)
			readCachedRange(t, fh, 0, size)
			waitBlockCache(t, fh.inode.fs.blockCache)
			b.mu.Lock()
			coldGETs := len(b.gets)
			b.mu.Unlock()
			readCachedRange(t, fh, 0, size)
			b.mu.Lock()
			defer b.mu.Unlock()
			if fh.blockCacheStreaming || len(b.gets) != coldGETs {
				t.Fatalf("small file lost cache reuse: streaming=%t GETs=%d->%d", fh.blockCacheStreaming, coldGETs, len(b.gets))
			}
		})
	}
}

func TestBlockCacheAdaptiveStreamsColdScanWithLatency(t *testing.T) {
	for _, delay := range []time.Duration{0, 10 * time.Millisecond} {
		t.Run(delay.String(), func(t *testing.T) {
			const size = uint64(60*1024*1024 + 17)
			fh, b := blockCacheFile(t, size, 256*1024, nil)
			var active, peak atomic.Int32
			b.getHook = func(in *GetBlobInput) (*GetBlobOutput, error) {
				n := active.Add(1)
				for old := peak.Load(); n > old; old = peak.Load() {
					if peak.CompareAndSwap(old, n) {
						break
					}
				}
				time.Sleep(delay)
				active.Add(-1)
				return &GetBlobOutput{Body: io.NopCloser(io.NewSectionReader(blockCacheData{}, int64(in.Start), int64(in.Count)))}, nil
			}
			readCachedRange(t, fh, 0, size)
			waitBlockCache(t, fh.inode.fs.blockCache)
			if !fh.blockCacheStreaming {
				t.Fatal("cold sequential scan stayed in block cache")
			}
			if delay > 0 && peak.Load() < 2 {
				t.Fatalf("streaming lost parallel GETs: peak=%d", peak.Load())
			}
			b.mu.Lock()
			defer b.mu.Unlock()
			requests := append([]GetBlobInput(nil), b.gets...)
			sort.Slice(requests, func(i, j int) bool { return requests[i].Start < requests[j].Start })
			var end uint64
			for _, request := range requests {
				if request.Start != end {
					t.Fatalf("duplicate or missing data at handoff: %v", requests)
				}
				end += request.Count
			}
			if end != size {
				t.Fatalf("requested %d bytes; want %d", end, size)
			}
		})
	}
}

func TestBlockCacheAdaptiveRetainsWarmLargeRanges(t *testing.T) {
	const chunk = uint64(20 * 1024 * 1024)
	fh, b := blockCacheFile(t, 100*1024*1024, 256*1024, nil)
	bc := fh.inode.fs.blockCache
	if !bc.StartReadAhead(fh, 0, chunk) {
		t.Fatal("could not warm initial range")
	}
	waitBlockCache(t, bc)
	readCachedRange(t, fh, 0, chunk)
	b.mu.Lock()
	gets := len(b.gets)
	b.mu.Unlock()
	if fh.blockCacheStreaming || fh.blockCacheMissed || gets != 1 {
		t.Fatalf("warm range bypassed cache: streaming=%t miss=%t GETs=%d", fh.blockCacheStreaming, fh.blockCacheMissed, gets)
	}
	readCachedRange(t, fh, chunk, chunk)
	if !fh.blockCacheStreaming {
		t.Fatal("scan did not switch after encountering cold data")
	}
}

func TestBlockCacheAdaptiveSeekRestoresCache(t *testing.T) {
	const chunk = uint64(20 * 1024 * 1024)
	fh, _ := blockCacheFile(t, 100*1024*1024, 256*1024, nil)
	readCachedRange(t, fh, 0, chunk+1)
	if !fh.blockCacheStreaming {
		t.Fatal("scan did not enter streaming mode")
	}
	readCachedRange(t, fh, 0, 1)
	if fh.blockCacheStreaming || fh.blockCacheMissed {
		t.Fatal("seek did not restore access to cached prefix")
	}
}

func TestBlockCacheAdaptiveUnalignedScanAvoidsDuplicateRequests(t *testing.T) {
	for _, offset := range []uint64{1024 * 1024, 1024*1024 + 17} {
		t.Run(fmt.Sprint(offset), func(t *testing.T) {
			const size = uint64(60*1024*1024 + 17)
			fh, b := blockCacheFile(t, size, 256*1024, nil)
			readCachedRange(t, fh, offset, size-offset)
			waitBlockCache(t, fh.inode.fs.blockCache)
			if !fh.blockCacheStreaming {
				t.Fatal("nonzero-offset scan did not enter streaming mode")
			}
			b.mu.Lock()
			defer b.mu.Unlock()
			requests := append([]GetBlobInput(nil), b.gets...)
			sort.Slice(requests, func(i, j int) bool { return requests[i].Start < requests[j].Start })
			end := offset / (256 * 1024) * (256 * 1024)
			for _, request := range requests {
				if request.Start != end {
					t.Fatalf("duplicate or missing data at %d: %v", end, requests)
				}
				end += request.Count
			}
			if end != size {
				t.Fatalf("GET ranges ended at %d; want %d", end, size)
			}
		})
	}
}
