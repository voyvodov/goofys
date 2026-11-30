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
	limit := fs.flags.InodeCacheLimit
	if limit == 0 || fs.root == nil {
		return 0
	}
	count := fs.InodeCount()
	if uint64(count) <= limit {
		return 0
	}
	excess := count - int(limit)
	cutoff := time.Now().Add(-fs.flags.InodeEvictionInterval).UnixNano()
	candidates := evictionCandidates{}
	var visit func(*gofs.Inode)
	visit = func(node *gofs.Inode) {
		if ctx.Err() != nil {
			return
		}
		in := node.Operations().(*Inode)
		activity := in.evictionActivity()
		if activity <= cutoff && in.evictionEligible() {
			candidate := evictionCandidate{in, activity}
			if len(candidates) < excess {
				heap.Push(&candidates, candidate)
			} else if activity < candidates[0].activity {
				candidates[0] = candidate
				heap.Fix(&candidates, 0)
			}
		}
		if node.IsDir() {
			for _, child := range node.Children() {
				visit(child)
			}
		}
	}
	visit(&fs.root.Inode)
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].activity < candidates[j].activity })
	var firstError syscall.Errno
	notified := 0
	for _, candidate := range candidates {
		if ctx.Err() != nil {
			break
		}
		in := candidate.inode
		if in.evictionActivity() != candidate.activity || !in.evictionEligible() {
			continue
		}
		name, parent := in.Parent()
		if parent == nil || parent.GetChild(name) != &in.Inode {
			continue
		}
		// Do not hold namespaceMu, inode locks, or library locks here:
		// NotifyEntry can wait for a concurrent FUSE operation to finish.
		code := parent.NotifyEntry(name)
		if code == syscall.ENOSYS {
			return code
		}
		if code != 0 && code != syscall.ENOENT {
			if firstError == 0 {
				firstError = code
			}
			continue
		}
		// A pinned dentry may survive invalidation. Rotate past it on the next
		// pass, rather than repeatedly targeting it and starving other nodes.
		in.lastNotify.Store(time.Now().UnixNano())
		notified++
	}
	fuseLog.Infof("inode cache: observed=%d limit=%d invalidated=%d", count, limit, notified)
	return firstError
}

func (fs *Goofys) startInodeEviction() {
	if fs.flags.InodeCacheLimit == 0 {
		return
	}
	fs.evictionMu.Lock()
	defer fs.evictionMu.Unlock()
	if fs.evictionCancel != nil {
		return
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
