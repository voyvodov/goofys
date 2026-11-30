package internal

import (
	"encoding/json"
	"io"
	"runtime"
	"time"
)

type filesystemState struct {
	CapturedAt  time.Time `json:"captured_at"`
	Bucket      string    `json:"bucket"`
	InodeCount  int       `json:"inode_count"`
	Goroutines  int       `json:"goroutines"`
	HeapBytes   uint64    `json:"heap_allocated_bytes"`
	HeapObjects uint64    `json:"heap_objects"`
}

// DumpState reports the library tree and runtime memory without keeping a
// duplicate registry of nodes or open handles.
func (fs *Goofys) DumpState(w io.Writer) error {
	state := filesystemState{CapturedAt: time.Now(), Bucket: fs.bucket, InodeCount: fs.InodeCount()}
	var memory runtime.MemStats
	runtime.ReadMemStats(&memory)
	state.Goroutines, state.HeapBytes, state.HeapObjects = runtime.NumGoroutine(), memory.HeapAlloc, memory.HeapObjects
	encoder := json.NewEncoder(w)
	encoder.SetIndent("", "  ")
	return encoder.Encode(state)
}
