package internal

import (
	"io"
	"sync"
	"sync/atomic"

	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/pbnjay/memory"
	. "github.com/voyvodov/goofys/api/common"
)

const blockCacheReadAllSize = 20 * 1024 * 1024 // 20MiB per storage request
const maxPrefetchThreads = int32(16)

type cacheKey struct {
	inode uint64
	blkID uint64
}

// CacheValue holds a block whose Data and Err are immutable after ready closes.
type CacheValue struct {
	ready   chan struct{}
	Data    []byte
	Err     error
	readEnd uint64 // end of the storage request that supplied this block
}

// BlockCache shares completed and in-flight reads across file handles.
type BlockCache struct {
	mu        sync.Mutex
	lru       *lru.Cache[cacheKey, *CacheValue]
	loading   map[cacheKey]*CacheValue
	blockSize uint64
	capacity  int

	readAheadBlocks    int
	prefetchBlocks     int // reserved speculative blocks, protected by mu
	numPrefetchThreads int32
}

type cacheReadResult struct {
	key      cacheKey
	block    *CacheValue
	prefetch bool
}

func NewBlockCache(flags *FlagStorage) *BlockCache {
	size := int(float64(memory.TotalMemory()/flags.BlockReadCacheSize) * flags.BlockReadCacheMemRatio)
	size = MaxInt(size, (blockCacheReadAllSize*2-1)/int(flags.BlockReadCacheSize)+1)
	cache, err := lru.New[cacheKey, *CacheValue](size)
	if err != nil {
		log.Panic("failed to allocate LRU cache", err)
	}
	log.Infof("block cache: size=%d mem=%.2fGiB", size,
		float64(size)*float64(flags.BlockReadCacheSize)/1024/1024/1024)
	return &BlockCache{
		lru:             cache,
		loading:         make(map[cacheKey]*CacheValue),
		blockSize:       flags.BlockReadCacheSize,
		capacity:        size,
		readAheadBlocks: MaxInt(1, int(blockCacheReadAllSize/flags.BlockReadCacheSize)),
	}
}

// RemoveCache also detaches pending reads so they cannot repopulate invalid data.
func (bc *BlockCache) RemoveCache(inode *Inode) {
	id := inode.StableAttr().Ino
	bc.mu.Lock()
	defer bc.mu.Unlock()
	for _, key := range bc.lru.Keys() {
		if key.inode == id {
			bc.lru.Remove(key)
		}
	}
	for key := range bc.loading {
		if key.inode == id {
			delete(bc.loading, key)
		}
	}
}

func blockCacheFileSize(inode *Inode) uint64 {
	inode.mu.Lock()
	defer inode.mu.Unlock()
	return inode.Attributes.Size
}

// cached is called with mu held. Speculation must not promote cached blocks:
// only actual reads should affect their LRU position.
func (bc *BlockCache) cached(key cacheKey, demand bool) *CacheValue {
	if block := bc.loading[key]; block != nil {
		return block
	}
	if demand {
		block, _ := bc.lru.Get(key)
		return block
	}
	block, _ := bc.lru.Peek(key)
	return block
}

func (bc *BlockCache) allocate(key cacheKey, prefetch bool) cacheReadResult {
	block := &CacheValue{ready: make(chan struct{})}
	bc.loading[key] = block
	if prefetch {
		bc.prefetchBlocks++
	}
	return cacheReadResult{key: key, block: block, prefetch: prefetch}
}

// Get waits only for the requested block, while a bounded batch may continue
// loading behind it. Pending reads stay outside the LRU so eviction cannot
// cause another handle to download the same pending block again.
// The final result reports a demand miss, excluding already pending reads.
func (bc *BlockCache) Get(fh *FileHandle, offset uint64) (*CacheValue, uint64, bool) {
	fileSize := blockCacheFileSize(fh.inode)
	assert(offset < fileSize, "invalid Get")
	key := cacheKey{fh.inode.StableAttr().Ino, offset / bc.blockSize}
	bc.mu.Lock()
	block := bc.cached(key, true)
	miss := block == nil
	var blocks []cacheReadResult
	if block == nil {
		head := bc.allocate(key, false)
		block = head.block
		blocks = append(blocks, head)
		maxBlocks := min(bc.readAheadBlocks, int(DivUpUint64(fileSize, bc.blockSize)-key.blkID))
		if maxBlocks > 1 && bc.acquirePrefetchThread() {
			for i := 1; i < maxBlocks && bc.prefetchBlocks < bc.capacity/2; i++ {
				next := cacheKey{key.inode, key.blkID + uint64(i)}
				if bc.cached(next, false) != nil {
					break
				}
				blocks = append(blocks, bc.allocate(next, true))
			}
			if len(blocks) == 1 {
				bc.releasePrefetchThread()
			}
		}
	}
	bc.mu.Unlock()
	if len(blocks) == 1 {
		bc.readMultipleBlocks(fh, blocks, fileSize, false)
	} else if len(blocks) > 1 {
		go bc.readMultipleBlocks(fh, blocks, fileSize, true)
	}
	<-block.ready
	return block, key.blkID * bc.blockSize, miss
}

// StartReadAhead fills all holes in the range, including a partial final block.
// False means that some blocks could not be scheduled; callers should retry
// that range later. All callers share the worker and speculative-block limits.
func (bc *BlockCache) StartReadAhead(fh *FileHandle, offset, size uint64) bool {
	fileSize := blockCacheFileSize(fh.inode)
	if size == 0 || offset >= fileSize {
		return true
	}
	end := DivUpUint64(offset+min(size, fileSize-offset), bc.blockSize)
	id := fh.inode.StableAttr().Ino
	bc.mu.Lock()
	var runs [][]cacheReadResult
	worker := false
	complete := true
	for blkID := offset / bc.blockSize; blkID < end; blkID++ {
		key := cacheKey{id, blkID}
		if bc.cached(key, false) != nil {
			continue
		}
		if bc.prefetchBlocks >= bc.capacity/2 || (!worker && !bc.acquirePrefetchThread()) {
			complete = false
			break
		}
		worker = true
		block := bc.allocate(key, true)
		last := len(runs) - 1
		if last < 0 || runs[last][len(runs[last])-1].key.blkID+1 != blkID {
			runs = append(runs, []cacheReadResult{block})
		} else {
			runs[last] = append(runs[last], block)
		}
	}
	bc.mu.Unlock()
	if worker {
		go func() {
			defer bc.releasePrefetchThread()
			for _, blocks := range runs {
				bc.readMultipleBlocks(fh, blocks, fileSize, false)
			}
		}()
	}
	return complete
}

func (bc *BlockCache) finish(read cacheReadResult, data []byte, err error) {
	bc.mu.Lock()
	defer bc.mu.Unlock()
	read.block.Data, read.block.Err = data, err
	if bc.loading[read.key] == read.block {
		delete(bc.loading, read.key)
		if err == nil {
			bc.lru.Add(read.key, read.block)
		}
	}
	if read.prefetch {
		bc.prefetchBlocks--
	}
	close(read.block.ready)
}

// Every run contains only newly reserved, consecutive blocks. Cached gaps are
// separate requests, so they are never downloaded or allocated a second time.
func (bc *BlockCache) readMultipleBlocks(fh *FileHandle, blocks []cacheReadResult, fileSize uint64, ownWorker bool) {
	finished := 0
	var err error
	defer func() {
		for ; finished < len(blocks); finished++ {
			bc.finish(blocks[finished], nil, err)
		}
		if ownWorker {
			bc.releasePrefetchThread()
		}
	}()
	start := blocks[0].key.blkID * bc.blockSize
	size := min(uint64(len(blocks))*bc.blockSize, fileSize-start)
	for _, read := range blocks {
		read.block.readEnd = start + size
	}
	response, err := fh.cloud.GetBlob(&GetBlobInput{Key: fh.key, Start: start, Count: size})
	if err != nil {
		return
	}
	defer response.Body.Close()
	for ; finished < len(blocks); finished++ {
		buf := make([]byte, min(size, bc.blockSize))
		_, err = io.ReadFull(response.Body, buf)
		if err != nil {
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return
		}
		size -= uint64(len(buf))
		bc.finish(blocks[finished], buf, nil)
	}
}

func (bc *BlockCache) acquirePrefetchThread() bool {
	for {
		num := atomic.LoadInt32(&bc.numPrefetchThreads)
		if num >= maxPrefetchThreads {
			return false
		}
		if atomic.CompareAndSwapInt32(&bc.numPrefetchThreads, num, num+1) {
			return true
		}
	}
}

func (bc *BlockCache) releasePrefetchThread() {
	assert(atomic.AddInt32(&bc.numPrefetchThreads, -1) >= 0, "num_prefetch_threads < 0")
}

func (bc *BlockCache) Remove(inode *Inode, offset uint64) {
	key := cacheKey{inode.StableAttr().Ino, offset / bc.blockSize}
	bc.mu.Lock()
	bc.lru.Remove(key)
	delete(bc.loading, key)
	bc.mu.Unlock()
}

func assert(cond bool, msg string) {
	if !cond {
		panic(msg)
	}
}
