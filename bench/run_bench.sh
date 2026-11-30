#!/bin/bash
set -euo pipefail

: "${BUCKET:=goofys-bench}"
: "${GOOFYS_BUCKET:=$BUCKET}"
: "${FAST:=false}"
: "${CACHE:=false}"
: "${ENDPOINT:=http://rustfs:9000}"
: "${AWS_ACCESS_KEY_ID:=${RUSTFS_ACCESS_KEY:-rustfsadmin}}"
: "${AWS_SECRET_ACCESS_KEY:=${RUSTFS_SECRET_KEY:-rustfsadmin}}"
: "${AWS_DEFAULT_REGION:=us-east-1}"
: "${PROG:=s3fs}"

if [ $# -gt 1 ]; then
    echo "Usage: $0 [create|create_parallel|io|ls|find|cleanup]" >&2
    exit 1
fi
t=${1:-}

dir=$(cd "$(dirname "$0")" && pwd)
RESULTS_DIR=${RESULTS_DIR:-"$dir/results"}
mkdir -p "$RESULTS_DIR" /tmp/cache
RESULTS_DIR=$(cd "$RESULTS_DIR" && pwd)
export MOUNT_LOG="$RESULTS_DIR/mount.log"
export AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_DEFAULT_REGION
export AWS_EC2_METADATA_DISABLED=true
export BUCKET ENDPOINT

workdir=$(mktemp -d)
mnt="$workdir/bench-mnt"
mkdir "$mnt"
cleanup() {
    if mountpoint -q "$mnt"; then
        fusermount -u "$mnt" || true
    fi
    rm -f "$workdir/passwd-s3fs"
    rmdir "$mnt" "$workdir" || true
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

S3FS_CACHE=""
GCSFUSE_CACHE=""
GOOFYS_CACHE=""
if [ "$CACHE" = true ]; then
    S3FS_CACHE="-ouse_cache=/tmp/cache"
    GOOFYS_CACHE="--cache /tmp/cache -o allow_other"
fi

printf '%s:%s\n' "$AWS_ACCESS_KEY_ID" "$AWS_SECRET_ACCESS_KEY" > "$workdir/passwd-s3fs"
chmod 0600 "$workdir/passwd-s3fs"
S3FS_ENDPOINT="-ourl=$ENDPOINT -ouse_path_request_style -opasswd_file=$workdir/passwd-s3fs"
GOOFYS_ENDPOINT="--endpoint $ENDPOINT"

# Keep the separate Azure and GCS benchmark images usable.
if command -v blobfuse >/dev/null; then
    export AZURE_STORAGE_ACCESS_KEY=${AZURE_STORAGE_KEY}
    PROG=blobfuse
    GOOFYS_BUCKET="wasb://$BUCKET"
    GOOFYS_ENDPOINT=""
fi
if command -v gcsfuse >/dev/null; then
    PROG=gcsfuse
    GOOFYS_BUCKET="gs://$BUCKET"
    GOOFYS_ENDPOINT=""
fi

if [ "$PROG" = s3fs ] || [ "$PROG" = cat ] || [ "$PROG" = goofys-v0.26.2 ]; then
    ready=false
    for ((attempt=0; attempt<60; attempt++)); do
        if curl --fail --silent --max-time 2 "${ENDPOINT%/}/health/ready" >/dev/null; then
            ready=true
            break
        fi
        sleep 1
    done
    if [ "$ready" != true ]; then
        echo "RustFS did not become ready at $ENDPOINT" >&2
        exit 1
    fi
    if ! aws --endpoint-url "$ENDPOINT" s3api head-bucket --bucket "$BUCKET" 2>/dev/null; then
        aws --endpoint-url "$ENDPOINT" s3api create-bucket --bucket "$BUCKET"
    fi
fi

rm -f "$RESULTS_DIR/bench.goofys" "$RESULTS_DIR/bench.$PROG" \
    "$RESULTS_DIR/bench.data" "$RESULTS_DIR/bench.png" "$RESULTS_DIR/bench-cached.png"

iter=10
if [ "$FAST" != false ]; then
    iter=1
fi

for fs in "$PROG" goofys; do
    if mountpoint -q "$mnt"; then
        echo "$mnt is still mounted" >&2
        exit 1
    fi
    case "$fs" in
        s3fs) FS="s3fs -f -ostat_cache_expire=1 $S3FS_CACHE $S3FS_ENDPOINT $BUCKET $mnt" ;;
        goofys) FS="goofys -f --attr-cache-ttl 1s $GOOFYS_CACHE $GOOFYS_ENDPOINT $GOOFYS_BUCKET $mnt" ;;
        goofys-v0.26.2) FS="goofys-v0.26.2 -f --stat-cache-ttl 1s --type-cache-ttl 1s --readdirplus $GOOFYS_CACHE $GOOFYS_ENDPOINT $GOOFYS_BUCKET $mnt" ;;
        blobfuse) FS="blobfuse $mnt --container-name=$BUCKET --tmp-path=/tmp/cache" ;;
        gcsfuse) FS="gcsfuse --temp-dir /tmp/cache --foreground $GCSFUSE_CACHE $BUCKET $mnt" ;;
        cat) FS=cat ;;
        *) echo "Unknown benchmark program: $fs" >&2; exit 1 ;;
    esac

    run() {
        "$dir/bench.sh" "$FS" "$mnt" "$1" 2>&1 | tee -a "$RESULTS_DIR/bench.$fs"
    }
    if [ -z "$t" ]; then
        for tt in create create_parallel io; do
            run "$tt"
            run cleanup
        done
        run ls_create
        for ((i=0; i<iter; i++)); do
            run ls_ls
        done
        run ls_rm
        run find_create
        run find_find
        run cleanup
    elif [ "$t" = find ]; then
        run find_create
        run find_find
        run cleanup
    else
        run "$t"
    fi
done

if [ "$t" != cleanup ]; then
    python3 "$dir/bench_format.py" "$RESULTS_DIR/bench.goofys" "$RESULTS_DIR/bench.$PROG" \
        > "$RESULTS_DIR/bench.data"
fi
# The historical graph groups all nine operations and needs the full suite.
if [ -z "$t" ]; then
    label=goofys
    graph="$RESULTS_DIR/bench.png"
    if [ "$CACHE" = true ]; then
        label=goofys+catfs
        graph="$RESULTS_DIR/bench-cached.png"
    fi
    gnuplot -c "$dir/bench_graph.gnuplot" "$RESULTS_DIR/bench.data" "$graph" "$label" "$PROG"
    convert -rotate 90 "$graph" "$graph"
fi
printf 'Benchmark results: %s\n' "$RESULTS_DIR"
