## Benchmark with caching enabled

The test was run on an EC2 m5.4xlarge in us-west-2a connected to a
bucket in us-west-2. Units are seconds.

Enabling --cache has little impact on write speed (since catfs implements a write-through cache). Read and time to first byte measures cached read. catfs does not cache metadata operations.

![Cached Benchmark result](/bench/cache/bench.png?raw=true "Cached Benchmark")

To run the cached benchmark locally against RustFS, from the repository root:

```sh
CACHE=true ./bench/run_bench.local.sh
# A shorter run:
CACHE=true FAST=true ./bench/run_bench.local.sh
```

The runner builds the Debian 13 benchmark image, starts RustFS, creates the
bucket, and removes the containers on exit. Results are saved under
`bench/results/`, including `bench-cached.png` for the full suite. The figure
above is a historical AWS result; new local runs measure RustFS. See the
[benchmark instructions](../../README.md#benchmark) for configuration options.
