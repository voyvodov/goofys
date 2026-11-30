<img src="doc/goofys.png" height="32" width="32" align="middle" /> Goofys is a high-performance, POSIX-ish [Amazon S3](https://aws.amazon.com/s3/) file system written in Go

[![Build Status](https://travis-ci.org/voyvodov/goofys.svg?branch=master)](https://travis-ci.org/voyvodov/goofys)
[![Github All Releases](https://img.shields.io/github/downloads/voyvodov/goofys/total.svg)](https://github.com/voyvodov/goofys/releases/)
[![Twitter Follow](https://img.shields.io/twitter/follow/s3goofys.svg?style=social&label=Follow)](https://twitter.com/s3goofys)
[![Stack Overflow Questions](https://img.shields.io/stackexchange/stackoverflow/t/goofys?label=Stack%20Overflow%20questions)](https://stackoverflow.com/search?q=%5Bgoofys%5D+is%3Aquestion)

# Overview

Goofys allows you to mount an S3 bucket as a filey system.

It's a Filey System instead of a File System because goofys strives
for performance first and POSIX second. Particularly things that are
difficult to support on S3 or would translate into more than one
round-trip would either fail (random writes) or faked (no per-file
permission). Goofys does not have an on disk data cache (checkout
[catfs](https://github.com/voyvodov/catfs)), and consistency model is
close-to-open.

# Installation

* On Linux, install via [pre-built binaries](https://github.com/voyvodov/goofys/releases/latest/download/goofys). 
You may also need to install fuse too if you want to mount it on startup.

* On macOS, install via [Homebrew](https://brew.sh/):

```ShellSession
$ brew cask install osxfuse
$ brew install goofys
```

* Or build from source with Go 1.10 or later:

```ShellSession
$ export GOPATH=$HOME/work
$ go get github.com/voyvodov/goofys
$ go install github.com/voyvodov/goofys
```

# Usage

```ShellSession
$ cat ~/.aws/credentials
[default]
aws_access_key_id = AKID1234567890
aws_secret_access_key = MY-SECRET-KEY
$ $GOPATH/bin/goofys <bucket> <mountpoint>
$ $GOPATH/bin/goofys <bucket:prefix> <mountpoint> # if you only want to mount objects under a prefix
```

Users can also configure credentials via the
[AWS CLI](https://docs.aws.amazon.com/cli/latest/userguide/cli-chap-getting-started.html)
or the `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` environment variables.

To mount an S3 bucket on startup, make sure the credential is
configured for `root`, and can add this to `/etc/fstab`:

```
goofys#bucket   /mnt/mountpoint        fuse     _netdev,allow_other,--file-mode=0666,--dir-mode=0777    0       0
```

See also: [Instruction for Azure Blob Storage, Azure Data Lake Gen1, and Azure Data Lake Gen2](https://github.com/voyvodov/goofys/blob/master/README-azure.md).

Got more questions? Check out [questions other people asked](https://github.com/voyvodov/goofys/issues?utf8=%E2%9C%93&q=is%3Aissue%20label%3Aquestion%20)

## Optional FUSE capabilities

READDIRPLUS is enabled by default, returning inode attributes with directory
entries. Use `--no-readdirplus` to disable it. Asynchronous direct I/O and
buffered reads are disabled by default and can be enabled independently with
`--async-dio` and `--async-reads`:

```sh
goofys --async-dio --async-reads bucket /mountpoint
```

# Filesystem caching and diagnostics

Goofys uses `github.com/hanwen/go-fuse/v2/fs`. go-fuse owns the live inode
namespace, lookup references, open handle registration, and directory offsets.
Nodes are discovered on lookup and released when the kernel forgets them.
Directory listings cache object metadata without constructing a parallel inode tree.

`--attr-cache-ttl` defaults to `1s` and controls metadata freshness,
directory-entry caching, and go-fuse's `EntryTimeout` and `AttrTimeout`. The former
`--inode-cache-ttl` option and custom inode eviction worker have been removed.
Kernel-held nodes remain live until FORGET;
this timeout is not a strict limit on process memory.

`--inode-cache-limit` sets a soft target for the number of live inodes, including
the root (default: `1000000`; `0` disables eviction). Every
`--inode-eviction-interval` (default: `1m`), Goofys walks the library tree and
calls the parent's `NotifyEntry` for the oldest idle entries above that target.
For example: `--inode-cache-limit 1000000 --inode-eviction-interval 30s`.
Entries must have been idle for at least one interval. Open files, open
directories, mount anchors, and directories with live children are skipped.
Recency reflects requests seen by Goofys; kernel cache hits are invisible.
Notifications run without filesystem locks, and go-fuse releases nodes only
when the kernel sends FORGET. Pinned entries and new activity can keep the count
above the target. Successful notifications are rotated behind other candidates
to prevent pinned entries from monopolizing successive passes. This limits
inode retention on a best-effort basis, not bytes used by listing or data caches.

Send `kill -HUP <pid>` to log `Current state: <json>` at INFO level. Each dump
contains compact JSON on one log line and uses the normal logging destination.
The dump includes a count of nodes in the library tree, goroutine count, and Go
heap statistics. It does not maintain a second registry of inode references or
handles for diagnostics. SIGHUP keeps the mount running. SIGUSR1 reports node
counts and requests memory reclamation.

The public `Mount` function returns a `*fuse.Server`; call `Wait()` to wait for
unmounting. Canceling the supplied context requests an unmount. `NewGoofys`
initializes the node filesystem; `MountServer` mounts and serves it and starts
periodic inode invalidation when enabled. Unmounting or calling `Destroy` stops
that worker.

# Benchmark

Using `--attr-cache-ttl 1s` for goofys
`-ostat_cache_expire=1` for s3fs to simulate cold runs. Detail for the
benchmark can be found in
[bench.sh](https://github.com/voyvodov/goofys/blob/master/bench/bench.sh). [Raw data](https://github.com/voyvodov/goofys/blob/master/bench/)
is available as well. The test was run on an EC2 m5.4xlarge in us-west-2a
connected to a bucket in us-west-2. Units are seconds.

![Benchmark result](/bench/bench.png?raw=true "Benchmark")

To run the benchmark, configure EC2's instance role to be able to write to `$TESTBUCKET`, and then do:
```ShellSession
$ sudo docker run -e BUCKET=$TESTBUCKET -e CACHE=false --rm --privileged --net=host -v /tmp/cache:/tmp/cache voyvodov/goofys-bench
# result will be written to $TESTBUCKET
```

See also: [cached benchmark result](https://github.com/voyvodov/goofys/blob/master/bench/cache/README.md) and [result on Azure](https://github.com/voyvodov/goofys/blob/master/bench/azure/README.md).

# License

Copyright (C) 2015 - 2019 Ka-Hing Cheung

Licensed under the Apache License, Version 2.0

# Current Status

goofys has been tested under Linux and macOS.

List of non-POSIX behaviors/limitations:
  * only sequential writes supported
  * does not store file mode/owner/group
    * use `--(dir|file)-mode` or `--(uid|gid)` options
  * does not support symlink or hardlink
  * `ctime`, `atime` is always the same as `mtime`
  * cannot `rename` directories with more than 1000 children
  * `unlink` returns success even if file is not present
  * `fsync` is ignored, files are only flushed on `close`

## Running tests

Run `make test` with Go, Docker, curl, and FUSE installed. The runner starts
an isolated `rustfs/rustfs:1.0.4` container, waits for readiness, runs the
tests, and removes the container when it exits. Set `RUSTFS_IMAGE` to test
another RustFS image.

To use an existing RustFS server instead of starting a container:

```sh
TEST_ENDPOINT_URL=http://127.0.0.1:9000 make test
```

The test credentials default to `rustfsadmin` / `rustfsadmin`. Set
`RUSTFS_ACCESS_KEY` and `RUSTFS_SECRET_KEY` when using different credentials.
Use a dedicated test server: the suite creates and deletes buckets and objects.
Existing cloud test modes selected with `CLOUD`, `AWS`, or `GCS` remain available.

`./test/run-tests.local.sh` runs the suite in Docker Compose with FUSE access
and requires Docker Compose v2. For the manual parallel-read test, first start
RustFS with `docker compose -f test/docker-compose.tests.yml up -d --wait rustfs`,
then run `./test/prepare_parallel_read.sh` (requires AWS CLI). Mount its `test`
bucket at `mnt` with the RustFS endpoint and credentials before running
`./test/run_parallel_read.sh`. Stop the server afterwards with
`docker compose -f test/docker-compose.tests.yml down --volumes`.

## Compatibility with non-AWS S3

goofys has been tested with the following non-AWS S3 providers:

* Amplidata / WD ActiveScale
* Ceph (ex: Digital Ocean Spaces, DreamObjects, gridscale)
* EdgeFS
* EMC Atmos
* Google Cloud Storage
* Minio (limited)
* OpenStack Swift
* RustFS
* S3Proxy
* Scaleway
* Wasabi

Additionally, goofys also works with the following non-S3 object stores:

* Azure Blob Storage
* Azure Data Lake Gen1
* Azure Data Lake Gen2

## Integration with [meta-fuse-csi-plugin](https://github.com/pfnet-research/meta-fuse-csi-plugin/tree/main)

This repository also contains files from the the meta-fuse-csi-plugin repository with more information being found [here](https://github.com/voyvodov/aaw/blob/master/docs/dev/features/netapp-mounting/overview.md#integration-with-netapp). The initial commit to add them is [here](https://github.com/voyvodov/goofys/commit/9db676b41fd4546c06d7fd1df6afbac44d29bde5) with subsequent commits refining the process.
The purpose of this was to [simplify the process described here](https://github.com/voyvodov/aaw/blob/master/docs/dev/features/netapp-mounting/overview.md#deployment-checklist).

# References

  * Data is stored on [Amazon S3](https://aws.amazon.com/s3/)
  * [Amazon SDK for Go](https://github.com/aws/aws-sdk-go)
  * Other related fuse filesystems
    * [catfs](https://github.com/voyvodov/catfs): caching layer that can be used with goofys
    * [s3fs](https://github.com/s3fs-fuse/s3fs-fuse): another popular filesystem for S3
    * [gcsfuse](https://github.com/googlecloudplatform/gcsfuse):
      filesystem for
      [Google Cloud Storage](https://cloud.google.com/storage/). Goofys
      borrowed some skeleton code from this project.
  * [RustFS](https://rustfs.com/) is used for local and CI S3 tests
  * [go-fuse/v2](https://github.com/hanwen/go-fuse), using its higher-level `fs` API
