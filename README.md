<img src="doc/goofys.png" height="32" width="32" align="middle" /> Goofys mounts object storage as a FUSE filesystem written in Go.

[![CI](https://github.com/voyvodov/goofys/actions/workflows/ci.yml/badge.svg)](https://github.com/voyvodov/goofys/actions/workflows/ci.yml)
[![GitHub downloads](https://img.shields.io/github/downloads/voyvodov/goofys/total.svg)](https://github.com/voyvodov/goofys/releases/)

# Overview

Goofys exposes buckets and object prefixes as files and directories. It supports
S3-compatible endpoints, including RustFS and Amazon S3, and has additional
backends for Google Cloud Storage and Azure storage.

Goofys favors sequential transfers and cached metadata over full POSIX semantics.
It uses memory for buffering and caching; an optional
[catfs](https://github.com/kahing/catfs) layer provides a disk data cache.
Writes are committed through FUSE flush requests, normally issued when a file is
closed. Changes made by other clients become visible subject to metadata and
kernel caching. See [filesystem semantics and limitations](#filesystem-semantics-and-limitations)
before using applications that require local-filesystem behavior.

# Installation

The current build and CI target Linux. Install FUSE and make sure `/dev/fuse` is
available; on Debian or Ubuntu, install the `fuse3` package for the runtime
mount/unmount helpers.

[Releases](https://github.com/voyvodov/goofys/releases/) provide Linux amd64
archives and Debian packages. Extract an archive and put its `goofys` executable
on `PATH`, or install the Debian package. The executable is distributed inside
an archive, rather than as a standalone release asset named `goofys`.

This README describes the current source tree. Published v0.26.2 predates the
go-fuse migration and uses different cache flags; build from source for the
behavior and options documented here.

Building from source requires Go **1.27.3 or later**, as specified in
[go.mod](go.mod), plus Git and Make:

```sh
git clone https://github.com/voyvodov/goofys.git
cd goofys
make build
```

`make install` installs the executable with `go install`, using `GOBIN` or the
usual `$(go env GOPATH)/bin` directory. The commands below assume `goofys` is on
`PATH`; use `./goofys` when running the binary built in the repository.

# Usage

Create an empty mount directory and configure credentials for your storage
service. For an existing RustFS server and bucket:

```sh
export AWS_ACCESS_KEY_ID=rustfsadmin
export AWS_SECRET_ACCESS_KEY=rustfsadmin
mkdir -p mnt
goofys -f --endpoint http://127.0.0.1:9000 my-bucket mnt
```

Use the credentials configured on your server. The `AWS_` environment variable
names are also used for S3-compatible services such as RustFS. For Amazon S3,
omit `--endpoint`. Credentials can also come from `~/.aws/credentials`; select
a named profile with `--profile`.

```sh
goofys bucket /mountpoint
goofys bucket:prefix /mountpoint
```

`-f` runs in the foreground and logs to stderr. Without it, Goofys runs as a
daemon and uses syslog. Unmount with `fusermount3 -u /mountpoint`; a foreground
mount can also be stopped with Ctrl-C.

For mounting at startup, configure credentials for the user performing the
mount, usually root, and add an entry to `/etc/fstab`:

```fstab
goofys#bucket /mnt/mountpoint fuse _netdev,allow_other 0 0
```

Non-root mounts using `allow_other` require `user_allow_other` in
`/etc/fuse.conf`. `--private` requests a private mount, useful when bind-mounting
Goofys into containers to avoid mount propagation.

See the [GCS instructions](README-gcs.md) and
[Azure instructions](README-azure.md) for other backends.

## Optional FUSE capabilities

READDIRPLUS is enabled by default, returning inode attributes with directory
entries. Use `--no-readdirplus` to disable it. Asynchronous direct I/O and
buffered reads are disabled by default and can be enabled independently:

```sh
goofys --async-dio --async-reads bucket /mountpoint
```

# Filesystem caching and diagnostics

Goofys uses the higher-level `github.com/hanwen/go-fuse/v2/fs` API. go-fuse owns
the live inode tree, lookup references, open handles, and directory offsets.
Directory listings cache object metadata separately from the live inode tree.

| Option | Default | Effect |
| --- | --- | --- |
| `--attr-cache-ttl` | `1s` | Metadata and directory-entry freshness, including go-fuse's `EntryTimeout` and `AttrTimeout`. |
| `--inode-cache-limit` | `0` | Soft target for live inodes, including the root; zero disables eviction by count. |
| `--inode-cache-ttl` | `0` | Invalidate inodes idle for this duration; zero disables TTL cleanup. |
| `--inode-eviction-interval` | `30m` | Interval between inode invalidation passes when either count or TTL cleanup is enabled. |
| `--block-read-cache` | Off | Enables the optional in-memory block read-ahead cache. |
| `--cache` | Off | Enables the external catfs disk data cache; requires catfs and `-o allow_other`. |

The block read cache retains files that fit its capacity and reused ranges of
larger files. For a cold sequential scan of a file larger than the cache, Goofys
switches to pooled streaming after at least 20 MiB, once the current cache
request has been consumed. Seeking restores cached reads. This preserves
small-file caching while avoiding cache churn during large scans.

`--attr-cache-ttl` replaces the former `--stat-cache-ttl` and `--type-cache-ttl`
options. `--inode-cache-ttl` controls idle inode cleanup separately from metadata
freshness. Metadata TTLs affect how soon external changes can be discovered;
they do not impose a memory limit.

To request a target of one million inodes with checks every 30 seconds:

```sh
goofys --inode-cache-limit 1000000 --inode-eviction-interval 30s bucket /mountpoint
```

TTL cleanup can run independently or together with the count limit:

```sh
goofys --inode-cache-limit 1000000 --inode-cache-ttl 10m --inode-eviction-interval 30s bucket /mountpoint
```

Goofys sends `NotifyEntry` invalidations for eligible entries that have exceeded
their idle TTL, regardless of the inode count. When the count exceeds its target,
it also invalidates the oldest eligible entries needed to cover the remaining
excess. Count-based candidates must have been idle for at least one interval;
TTL candidates expire after `--inode-cache-ttl`, even when it is shorter than that
interval. Expiration is checked on each pass, rather than at an exact deadline.

Open files, open directories, mount anchors, and directories with live children
are skipped by both policies. Recency reflects requests received by Goofys;
accesses satisfied entirely by kernel caches are invisible. Notifications do not
reset the last-access time. Pinned entries are retried no more often than once
per cleanup interval, and an entry is notified only once within a pass.

**Aggressive inode TTLs can reduce performance.** When the kernel reclaims an
invalidated file inode, its kernel page cache is lost. Subsequent access requires
fresh lookups and may require additional S3 metadata requests and downloading
file data again. Short TTLs can therefore slow repeated listings and reads,
especially with remote storage. Choose a TTL that allows reuse between accesses,
or leave `--inode-cache-ttl=0` to disable TTL cleanup.

The kernel decides when to send FORGET and release lookup references, so this
is a soft target. Notifications do not guarantee immediate removal, and pinned
entries can keep the count above the target. The limit does not bound listing
metadata, data buffers, or total process memory. Active invalidation passes
normally log `inode cache: observed=... limit=... invalidated=... ttl=... expired=...`
at INFO, including the number of successful TTL invalidations.

At startup, each enabled policy logs its configuration at INFO, for example:

```text
inode cache: LRU cleanup enabled limit=1000000 interval=30s
inode cache: TTL cleanup enabled ttl=10m0s interval=30s
```

Send `kill -USR1 <pid>` to log `Current state: <json>` at INFO. The JSON is compact
and occupies one log line; it includes the live tree's inode count, goroutine
count, and Go heap statistics. SIGUSR1 and SIGHUP keeps the mount running. SIGHUP reports
node counts and tries to evict nodes.

`--pprof-addr localhost:6060` enables Go profiling under `/debug/pprof/` and a
plain inode count at `/debug/inodes`.

# Filesystem semantics and limitations

The go-fuse migration changes FUSE integration, not the object-storage model.
The following limitations still apply to the current implementation:

| Operation | Current behavior |
| --- | --- |
| Writes | Writes must move forward within a handle. Rewriting an earlier offset returns `ENOTSUP`; forward gaps are filled with zeroes. General random updates and POSIX append semantics are unsupported. |
| Modes and ownership | All files and directories use mount-wide `--file-mode`, `--dir-mode`, `--uid`, and `--gid` values. Per-object Unix permissions and ownership are not stored. |
| Attribute changes | `chmod`, `chown`, timestamp changes, and size-only truncation are not implemented by `Setattr`. Requests can report success while leaving the object unchanged. |
| Links | Creating symbolic links and hard links is unsupported. |
| Timestamps | Reported access time and change time are both set to the reported modification time. |
| Rename | On S3-compatible and other copy/delete backends, rename is not atomic. Directory renames are limited to 1,000 backend objects, counting nested objects and directory markers; exceeding the limit returns `E2BIG`. Backends with native directory rename can bypass this copy/delete limit. Rename exchange and no-replace flags are unsupported. |
| Unlink after an external deletion | If a cached name's object was already deleted elsewhere, unlink can still succeed because backend `ENOENT` is treated as success. |
| Flush and durability | `fsync` returns success without forcing an upload. Multipart parts may upload while writing, but object completion happens in FUSE `Flush`, normally on close. |
| Capacity reporting | `statfs`/`df` report synthetic capacity and inode counts, not actual bucket usage, free space, or quotas. |

The directory rename limit does not limit directory listing size: listings
follow backend pagination. Separate mounts do not provide a fully coherent
shared namespace; cached metadata can delay visibility of other clients'
changes.

# Benchmark

Benchmarks run locally against an isolated **RustFS** container. The runner
creates its own bucket through RustFS's S3-compatible API. Both compared
filesystems use the same service and bucket over a private Docker network.

The [runner](bench/run_bench.local.sh) builds the
[Debian 13 benchmark image](bench/Dockerfile) from the current working tree,
starts RustFS through [Docker Compose](bench/compose.yml), waits for readiness,
and creates the bucket. It then runs s3fs and the current Goofys build in
sequence. Filesystems are mounted separately for benchmark phases.
Containers and their data are removed when the runner exits;
result files remain on the host.

Use a Linux host with Docker, the Compose plugin (`docker compose`), and
`/dev/fuse` available. The supplied catfs binary is for Linux amd64. The build
runs in a Go container; the benchmark image contains s3fs, Python, and the
plotting tools.

```sh
# Full suite: ten measurements per operation, 1 GB I/O files.
make bench

# One measurement per operation, 100 MB I/O files.
FAST=true make bench

# Enable disk data caching for the comparison.
CACHE=true FAST=true make bench

# Run only the listing workload.
FAST=true ./bench/run_bench.local.sh ls
```

The full suite measures these workloads from [bench.sh](bench/bench.sh):

| Workload | What is timed |
| --- | --- |
| Sequential create and unlink | Creating 100 small files, then deleting 100 files. |
| Parallel create and unlink | Creating 100 small files concurrently, then deleting them concurrently. |
| Listing | Listing a directory containing 1,000 files with `ls -1 --color=always`. |
| Tree traversal | Running `find` over 90 directories and 729 files: 820 entries including the root. |
| Write | Writing 1 GB of generated data; 100 MB with `FAST=true`. |
| Read | Reading the file and verifying its MD5 checksum. |
| First byte | Reading one byte with `dd`. |

Create and unlink are separate measurements, giving nine measured operations
in total. The standalone `ls` workload uses 2,000 files; the full suite uses
1,000. I/O sizes are decimal MB/GB, and timings include the data generation,
checksum, and command overhead within each measured function.

Cache settings are explicit:

- Current Goofys uses `--attr-cache-ttl 1s`.
- s3fs uses `-ostat_cache_expire=1`.
- `CACHE=false` disables the optional disk data caches. `CACHE=true` uses catfs
  for Goofys, or s3fs's own `use_cache` option. Cached I/O primes the data cache
  before timing reads; metadata caching still applies.
- By default, the privileged benchmark container drops the host's Linux page
  cache before each timed operation, then waits two seconds. Set
  `DROP_CACHES=false` to skip page-cache dropping. RustFS and other application
  caches may remain warm.

The [formatter](bench/bench_format.py) reports wall-clock seconds. For each
operation and filesystem, it removes samples more than two population standard
deviations from the initial mean, then calculates the remaining samples' mean,
minimum, and maximum. Charts show the mean with min/max error bars; these are
not confidence intervals.

Results are written to `bench/results/` by default:

- `bench.goofys` and `bench.s3fs` contain raw timing output.
- `bench.data` is tab-separated: operation, current mean/min/max, comparison
  mean/min/max.
- Full runs generate `bench.png`, or `bench-cached.png` with `CACHE=true`.
  Individual workloads produce timing data without the combined chart.
- `mount.log` contains mount output from the latest phase. Running again
  replaces the timings and generated summary/chart.

![Benchmark result](/bench/bench.png?raw=true "Benchmark")

Other runner settings are:

| Variable | Default | Purpose |
| --- | --- | --- |
| `BENCH_RESULTS_DIR` | `bench/results/` | Set an absolute host path to change the output location. |
| `RUSTFS_IMAGE` | `rustfs/rustfs:1.0.4` | RustFS image used for the benchmark server. |
| `BUCKET` | `goofys-bench` | Bucket created on the isolated server. |
| `RUSTFS_ACCESS_KEY`, `RUSTFS_SECRET_KEY` | `rustfsadmin` for both | Credentials configured on both the server and clients. |
| `GO_VERSION` | `1.27.3` | Go toolchain used to build the current source in the image. |

To use an existing RustFS server instead of the Compose-managed server:

```sh
docker build -f bench/Dockerfile -t goofys-bench .
mkdir -p bench/results
docker run --rm --privileged --network host \
  -e ENDPOINT=http://127.0.0.1:9000 -e FAST=true \
  -v "$PWD/bench/results:/results" goofys-bench
```

Pass `RUSTFS_ACCESS_KEY` and `RUSTFS_SECRET_KEY` with `-e` when that server uses
different credentials. Use a dedicated benchmark bucket: the runner creates
and deletes workload objects under `test_dir/`.

# Running tests

Run `make test` with the required Go toolchain, Docker, curl, and FUSE installed.
The runner starts an isolated `rustfs/rustfs:1.0.4` container, waits for readiness,
runs the internal filesystem/backend tests, and removes the container on exit.
Set `RUSTFS_IMAGE` to test another RustFS image. To use an existing server:

```sh
TEST_ENDPOINT_URL=http://127.0.0.1:9000 make test
```

Credentials default to `rustfsadmin` / `rustfsadmin`; override them with
`RUSTFS_ACCESS_KEY` and `RUSTFS_SECRET_KEY`. Use a dedicated test server because
the suite creates and deletes buckets and objects. Existing cloud test modes
selected with `CLOUD`, `AWS`, or `GCS` remain available in
[test/run-tests.sh](test/run-tests.sh).

`./test/run-tests.local.sh` runs the suite in Docker Compose with FUSE access.
`make check` runs static analysis, formatting checks, and module-file checks.

For the manual parallel-read test, start RustFS with
`docker compose -f test/docker-compose.tests.yml up -d --wait rustfs`, then run
`./test/prepare_parallel_read.sh` (requires AWS CLI). Mount its `test` bucket at
`mnt` using the RustFS endpoint and credentials before running
`./test/run_parallel_read.sh`. Stop the server afterwards with
`docker compose -f test/docker-compose.tests.yml down --volumes`.

# Storage backends

The S3 backend accepts custom endpoints through `--endpoint`. RustFS is the
backend exercised by default local tests and CI. Compatibility with other
S3-compatible services depends on the operations they implement.

Additional backend implementations include Google Cloud Storage, Azure Blob
Storage, and Azure Data Lake Storage Gen2. Configuration examples are in
[README-gcs.md](README-gcs.md) and [README-azure.md](README-azure.md). The tree
also contains legacy Azure Data Lake Storage Gen1 code, but
[that service has retired](https://learn.microsoft.com/en-us/power-query/connectors/azure-data-lake-storage-gen1).

# Library and CSI integration

The public [`api.Mount`](api/api.go) function returns a `*Goofys` and a
`*fuse.Server`. Call `Wait()` on the server to wait for unmounting; canceling the
supplied context requests an unmount. `NewGoofys` initializes the filesystem,
and `MountServer` mounts it and starts inode invalidation when configured.
Unmounting or calling `Destroy` stops that worker.

[`meta-fuse-csi-plugin/`](meta-fuse-csi-plugin/) contains CSI integration
components and a `fusermount3-proxy` in a separate Go module, adapted from
[meta-fuse-csi-plugin](https://github.com/pfnet-research/meta-fuse-csi-plugin).

# License

Copyright (C) 2015 - 2019 Ka-Hing Cheung.

Licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE).

# References

- [go-fuse/v2](https://github.com/hanwen/go-fuse), using its higher-level `fs` API.
- [RustFS](https://rustfs.com/), the backend for local benchmarks and CI tests.
- [AWS SDK for Go v1](https://github.com/aws/aws-sdk-go), used by the S3 backend.
- [catfs](https://github.com/kahing/catfs), the optional disk data cache.
- [s3fs](https://github.com/s3fs-fuse/s3fs-fuse), the default benchmark comparison.
