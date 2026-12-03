package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/voyvodov/goofys/api/common"
	"github.com/voyvodov/goofys/internal"
)

func TestSIGUSR1LogsStateDump(t *testing.T) {
	if os.Getenv("GOOFYS_TEST_SIGUSR1") == "1" {
		registerSIGINTHandler(&internal.Goofys{}, &common.FlagStorage{})
		if err := syscall.Kill(os.Getpid(), syscall.SIGUSR1); err != nil {
			t.Fatal(err)
		}
		// Keep the signal handler alive until the parent has read both dumps.
		if _, err := io.Copy(io.Discard, os.Stdin); err != nil {
			t.Fatal(err)
		}
		return
	}
	directory := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSIGUSR1LogsStateDump$")
	cmd.Env = append(os.Environ(), "GOOFYS_TEST_SIGUSR1=1", "TMPDIR="+directory)
	var stdout bytes.Buffer
	cmd.Stdout = &stdout
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	defer stdin.Close()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		cancel()
		if cmd.ProcessState == nil {
			_ = cmd.Wait()
		}
	}()
	scanner := bufio.NewScanner(stderr)
	for i := 0; i < 2; i++ {
		if i != 0 {
			if err := cmd.Process.Signal(syscall.SIGUSR1); err != nil {
				t.Fatal(err)
			}
		}
		if !scanner.Scan() {
			t.Fatalf("missing SIGUSR1 log %d: %v", i+1, scanner.Err())
		}
		prefix, payload, ok := strings.Cut(scanner.Text(), "Current state: ")
		if !ok || !strings.Contains(prefix, "main.INFO ") {
			t.Fatalf("expected INFO state dump, got %q", scanner.Text())
		}
		var state struct {
			CapturedAt time.Time `json:"captured_at"`
			InodeCount *int      `json:"inode_count"`
		}
		if err := json.Unmarshal([]byte(payload), &state); err != nil {
			t.Fatalf("SIGUSR1 dump %d in log: %v", i+1, err)
		}
		if state.CapturedAt.IsZero() || state.InodeCount == nil || *state.InodeCount != 0 {
			t.Fatalf("invalid state dump: %+v", state)
		}
	}
	if err := stdin.Close(); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("SIGUSR1 subprocess failed: %v", err)
	}
	if bytes.Contains(stdout.Bytes(), []byte("captured_at")) {
		t.Fatalf("state dump leaked to stdout: %q", stdout.Bytes())
	}
	files, err := os.ReadDir(directory)
	if err != nil || len(files) != 0 {
		t.Fatalf("unexpected dump files: %v, %v", files, err)
	}
}
