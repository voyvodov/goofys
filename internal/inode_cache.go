package internal

import (
	"container/heap"
	"context"
	"sort"
	"sync/atomic"
	"syscall"
	"time"

	gofs "github.com/hanwen/go-fuse/v2/fs"
)

func (in *Inode) recordAccess() { in.lastUsed.Store(time.Now().UnixNano()) }

// The kernel cannot report accesses satisfied by its own caches. lastUsed is
// therefore recency observed by Goofys, not a POSIX access timestamp.
func (in *Inode) evictionActivity() int64 {
	return max(in.lastUsed.Load(), in.lastNotify.Load())
}

func (in *Inode) evictionEligible() bool {
	if in == in.fs.root || atomic.LoadInt32(&in.fileHandles) != 0 || in.dirHandles.Load() != 0 {
		return false
	}
	in.mu.Lock()
	protected := in.deleted || (in.dir != nil && in.dir.cloud != nil)
	in.mu.Unlock()
	// Retain ancestors of live nodes, including persistent submount paths.
	return !protected && (!in.IsDir() || len(in.Children()) == 0)
}

type evictionCandidate struct {
	inode    *Inode
	activity int64
}

// A maximum heap retains only the oldest excess nodes, rather than allocating
// and sorting a candidate slice for the entire (potentially million-node) tree.
type evictionCandidates []evictionCandidate

func (h evictionCandidates) Len() int           { return len(h) }
func (h evictionCandidates) Less(i, j int) bool { return h[i].activity > h[j].activity }
func (h evictionCandidates) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *evictionCandidates) Push(v any)        { *h = append(*h, v.(evictionCandidate)) }
func (h *evictionCandidates) Pop() any {
	last := len(*h) - 1
	v := (*h)[last]
	(*h)[last] = evictionCandidate{}
	*h = (*h)[:last]
	return v
}

// evictInodes requests invalidation only. It never removes library nodes,
// changes lookup references, or assumes that a notification caused a FORGET.
func (fs *Goofys) evictInodes(ctx context.Context) syscall.Errno {
	limit, ttl := fs.flags.InodeCacheLimit, fs.flags.InodeCacheTTL
	if (limit == 0 && ttl == 0) || fs.root == nil {
		return 0
	}
	count := fs.InodeCount()
	excess := 0
	if limit != 0 && uint64(count) > limit {
		excess = count - int(limit)
	}
	if excess == 0 && ttl == 0 {
		return 0
	}
	now := time.Now()
	cutoff := now.Add(-fs.flags.InodeEvictionInterval).UnixNano()
	ttlCutoff := now.Add(-ttl).UnixNano()
	var firstError syscall.Errno
	notified, expired := 0, 0
	notify := func(candidate evictionCandidate) bool {
		in := candidate.inode
		if ctx.Err() != nil || in.evictionActivity() != candidate.activity || !in.evictionEligible() {
			return false
		}
		name, parent := in.Parent()
		if parent == nil || parent.GetChild(name) != &in.Inode {
			return false
		}
		// Do not hold namespaceMu, inode locks, or library locks here:
		// NotifyEntry can wait for a concurrent FUSE operation to finish.
		code := parent.NotifyEntry(name)
		if code == syscall.ENOSYS {
			firstError = code
			return false
		}
		if code != 0 && code != syscall.ENOENT {
			if firstError == 0 {
				firstError = code
			}
			return false
		}
		// A notification does not constitute access. Remember it separately to
		// avoid retrying pinned entries more often than the cleanup interval.
		in.lastNotify.Store(time.Now().UnixNano())
		notified++
		return true
	}
	candidates := evictionCandidates{}
	var visit func(*gofs.Inode)
	visit = func(node *gofs.Inode) {
		if ctx.Err() != nil || firstError == syscall.ENOSYS {
			return
		}
		in := node.Operations().(*Inode)
		activity := in.evictionActivity()
		if in.evictionEligible() {
			if ttl > 0 && in.lastUsed.Load() <= ttlCutoff && in.lastNotify.Load() <= cutoff {
				// Expired entries are independent of the count target. Notify them
				// during traversal rather than buffering an unbounded candidate list.
				if notify(evictionCandidate{in, activity}) {
					expired++
				}
			} else if excess > 0 && activity <= cutoff {
				candidate := evictionCandidate{in, activity}
				if len(candidates) < excess {
					heap.Push(&candidates, candidate)
				} else if activity < candidates[0].activity {
					candidates[0] = candidate
					heap.Fix(&candidates, 0)
				}
			}
		}
		if node.IsDir() {
			for _, child := range node.Children() {
				visit(child)
			}
		}
	}
	visit(&fs.root.Inode)
	if firstError == syscall.ENOSYS {
		return firstError
	}
	// Successful TTL invalidations also count toward the count target. Keep
	// only the oldest additional LRU candidates, with no duplicate notification.
	remaining := max(0, excess-notified)
	for len(candidates) > remaining {
		heap.Pop(&candidates)
	}
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].activity < candidates[j].activity })
	for _, candidate := range candidates {
		if ctx.Err() != nil {
			break
		}
		notify(candidate)
		if firstError == syscall.ENOSYS {
			return firstError
		}
	}
	fuseLog.Infof("inode cache: observed=%d limit=%d invalidated=%d ttl=%s expired=%d", count, limit, notified, ttl, expired)
	return firstError
}

func (fs *Goofys) startInodeEviction() {
	if fs.flags.InodeCacheLimit == 0 && fs.flags.InodeCacheTTL == 0 {
		return
	}
	fs.evictionMu.Lock()
	defer fs.evictionMu.Unlock()
	if fs.evictionCancel != nil {
		return
	}
	if fs.flags.InodeCacheLimit != 0 {
		fuseLog.Infof("inode cache: LRU cleanup enabled limit=%d interval=%s", fs.flags.InodeCacheLimit, fs.flags.InodeEvictionInterval)
	}
	if fs.flags.InodeCacheTTL != 0 {
		fuseLog.Infof("inode cache: TTL cleanup enabled ttl=%s interval=%s", fs.flags.InodeCacheTTL, fs.flags.InodeEvictionInterval)
	}
	ctx, cancel := context.WithCancel(context.Background())
	fs.evictionCancel = cancel
	done := make(chan struct{})
	fs.evictionDone = done
	go func() {
		defer close(done)
		ticker := time.NewTicker(fs.flags.InodeEvictionInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if code := fs.evictInodes(ctx); code != 0 {
					fuseLog.Warnf("inode cache invalidation: %v", code)
					if code == syscall.ENOSYS {
						return
					}
				}
			}
		}
	}()
}
