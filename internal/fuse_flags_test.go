package internal

import (
	"testing"
	"time"

	"github.com/urfave/cli"
)

func TestFuseCapabilityFlags(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		want [3]bool
	}{
		{name: "defaults"},
		{name: "direct IO", args: []string{"--async-dio"}, want: [3]bool{true, false, false}},
		{name: "buffered reads", args: []string{"--async-reads"}, want: [3]bool{false, true, false}},
		{name: "disable directory attributes", args: []string{"--no-readdirplus"}, want: [3]bool{false, false, true}},
		{name: "combined", args: []string{"--async-dio", "--async-reads", "--no-readdirplus"}, want: [3]bool{true, true, true}},
		{name: "explicit defaults", args: []string{"--async-dio=false", "--async-reads=false", "--no-readdirplus=false"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			app := NewApp()
			called := false
			app.Action = func(c *cli.Context) error {
				called = true
				flags := PopulateFlags(c)
				got := [3]bool{flags.EnableAsyncDIO, flags.EnableAsyncReads, flags.DisableReaddirplus}
				if got != tc.want {
					t.Fatalf("FUSE flags = %v; want %v", got, tc.want)
				}
				return nil
			}
			args := append([]string{"goofys"}, tc.args...)
			args = append(args, "bucket", t.TempDir())
			if err := app.Run(args); err != nil {
				t.Fatal(err)
			}
			if !called {
				t.Fatal("CLI action was not invoked")
			}
		})
	}
}

func TestInodeCacheFlags(t *testing.T) {
	for _, tc := range []struct {
		name     string
		args     []string
		limit    uint64
		interval time.Duration
		invalid  bool
	}{
		{name: "defaults", interval: 5 * time.Minute},
		{name: "custom", args: []string{"--inode-cache-limit=200", "--inode-eviction-interval=30s"}, limit: 200, interval: 30 * time.Second},
		{name: "disabled", args: []string{"--inode-cache-limit=0"}, interval: 5 * time.Minute},
		{name: "disabled with zero interval", args: []string{"--inode-cache-limit=0", "--inode-eviction-interval=0s"}},
		{name: "zero interval", args: []string{"--inode-cache-limit=1", "--inode-eviction-interval=0s"}, invalid: true},
		{name: "negative interval", args: []string{"--inode-eviction-interval=-1s"}, invalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			app := NewApp()
			called := false
			app.Action = func(c *cli.Context) error {
				called = true
				flags := PopulateFlags(c)
				if tc.invalid {
					if flags != nil {
						t.Fatal("invalid eviction settings were accepted")
					}
					return nil
				}
				if flags == nil || flags.InodeCacheLimit != tc.limit || flags.InodeEvictionInterval != tc.interval {
					t.Fatalf("flags=%+v; want limit=%d interval=%v", flags, tc.limit, tc.interval)
				}
				return nil
			}
			args := append([]string{"goofys"}, tc.args...)
			args = append(args, "bucket", t.TempDir())
			if err := app.Run(args); err != nil {
				t.Fatal(err)
			}
			if !called {
				t.Fatal("CLI action was not invoked")
			}
		})
	}
}
