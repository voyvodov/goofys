package main

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/voyvodov/goofys/api/common"
	"github.com/voyvodov/goofys/internal"
)

func TestSIGHUPWritesStateDump(t *testing.T) {
	if os.Getenv("GOOFYS_TEST_SIGHUP") == "1" {
		registerSIGINTHandler(&internal.Goofys{}, &common.FlagStorage{})
		if err := syscall.Kill(os.Getpid(), syscall.SIGHUP); err != nil {
			t.Fatal(err)
		}
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
			files, _ := filepath.Glob(filepath.Join(os.TempDir(), "goofys-state-*.json"))
			if len(files) == 1 {
				data, err := os.ReadFile(files[0])
				if err == nil && json.Valid(data) {
					return
				}
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatal("SIGHUP did not produce a state dump")
	}
	directory := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSIGHUPWritesStateDump$")
	cmd.Env = append(os.Environ(), "GOOFYS_TEST_SIGHUP=1", "TMPDIR="+directory)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("SIGHUP subprocess failed: %v\n%s", err, output)
	}
	files, err := filepath.Glob(filepath.Join(directory, "goofys-state-*.json"))
	if err != nil || len(files) != 1 {
		t.Fatalf("dump files = %v, %v", files, err)
	}
	info, err := os.Stat(files[0])
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0600 {
		t.Fatalf("dump permissions = %v; want 0600", info.Mode().Perm())
	}
}
