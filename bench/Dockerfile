ARG GO_VERSION=1.27.3
FROM golang:${GO_VERSION}-trixie AS goofys-builder

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY main.go ./
COPY api/ api/
COPY internal/ internal/
RUN CGO_ENABLED=0 go build -trimpath -o /out/goofys .

FROM debian:13-slim

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        awscli ca-certificates curl fuse3 gnuplot-nox imagemagick \
        openssl python3 s3fs util-linux && \
    rm -rf /var/lib/apt/lists/*

# catfs is only used when CACHE=true, matching the existing cached benchmark.
ARG CATFS_VERSION=0.8.0
RUN curl --fail --location --retry 3 \
        "https://github.com/kahing/catfs/releases/download/v${CATFS_VERSION}/catfs" \
        --output /usr/local/bin/catfs && \
    chmod 0755 /usr/local/bin/catfs

# Use the published release binary so the comparison includes its original build.
RUN curl --fail --location --retry 3 \
        https://github.com/voyvodov/goofys/releases/download/v0.26.2/goofys_0.26.2_linux-amd64.tar.gz \
        --output /tmp/goofys-release.tar.gz && \
    printf '%s  %s\n' \
        ef8be2f518211e6cdef3b7201716fd214874d0da51a00b583e411ec311cdb7e3 \
        /tmp/goofys-release.tar.gz | sha256sum --check && \
    mkdir /tmp/goofys-release && \
    tar -xzf /tmp/goofys-release.tar.gz -C /tmp/goofys-release goofys && \
    install -m 0755 /tmp/goofys-release/goofys /usr/local/bin/goofys-v0.26.2 && \
    rm -rf /tmp/goofys-release /tmp/goofys-release.tar.gz

COPY --from=goofys-builder /out/goofys /usr/local/bin/goofys
WORKDIR /bench
COPY bench/ ./

ENV RESULTS_DIR=/results
ENTRYPOINT ["/bench/run_bench.sh"]
