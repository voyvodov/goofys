package internal

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"testing"
)

func TestDumpStateIncludesSummary(t *testing.T) {
	fs, _ := backendFS("file")
	fs.bucket = "test-bucket"
	if _, err := testLookup(fs.root, "file"); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := fs.DumpState(&buf); err != nil {
		t.Fatal(err)
	}
	if bytes.Count(buf.Bytes(), []byte("\n")) != 1 || !bytes.HasSuffix(buf.Bytes(), []byte("\n")) {
		t.Fatalf("state dump must occupy one newline-terminated line: %q", buf.Bytes())
	}
	var state filesystemState
	if err := json.Unmarshal(buf.Bytes(), &state); err != nil {
		t.Fatal(err)
	}
	if state.Bucket != fs.bucket || state.InodeCount != 2 {
		t.Fatalf("incorrect state: %+v", state)
	}
}

type stateDumpWriter struct{ fs *Goofys }

func (w stateDumpWriter) Write([]byte) (int, error) {
	if !w.fs.namespaceMu.TryLock() {
		return 0, errors.New("filesystem locked during dump")
	}
	w.fs.namespaceMu.Unlock()
	return 0, io.ErrClosedPipe
}
func TestDumpStateReleasesLocksAndReturnsWriteErrors(t *testing.T) {
	fs := newTestFS()
	if err := fs.DumpState(stateDumpWriter{fs}); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatal(err)
	}
}
