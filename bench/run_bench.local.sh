#!/bin/bash
set -euo pipefail

dir=$(cd "$(dirname "$0")" && pwd)
project="goofys-bench-$$"
compose=(docker compose -p "$project" -f "$dir/compose.yml")

cleanup() {
    "${compose[@]}" down --volumes
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

"${compose[@]}" build benchmarks
"${compose[@]}" up -d --wait rustfs
"${compose[@]}" run --rm benchmarks "$@"
