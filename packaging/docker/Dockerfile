# Multi-stage Compute Build image for DuckSkein Worker and CLI nodes.
FROM ubuntu:24.04 AS builder

ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    ca-certificates \
    clang \
    cmake \
    git \
    libssl-dev \
    lld \
    ninja-build \
    pkg-config \
    python3 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src
COPY . .

RUN CC=clang CXX=clang++ \
    EXT_RELEASE_FLAGS="-DCMAKE_EXE_LINKER_FLAGS=-fuse-ld=lld -DCMAKE_SHARED_LINKER_FLAGS=-fuse-ld=lld" \
    make release

FROM ubuntu:24.04 AS runtime

ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends \
    bash \
    ca-certificates \
    libssl3 \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system duckskein \
    && useradd --system --gid duckskein --create-home duckskein

COPY --from=builder /src/build/release/duckdb /usr/local/bin/duckdb
COPY --from=builder /src/build/release/extension/duckskein/duckskein.duckdb_extension /usr/local/lib/duckskein/duckskein.duckdb_extension
COPY packaging/docker/duckskein-worker.sh /usr/local/bin/duckskein-worker.sh
RUN chmod 0755 /usr/local/bin/duckskein-worker.sh

ENV DUCKSKEIN_EXTENSION_PATH=/usr/local/lib/duckskein/duckskein.duckdb_extension \
    DUCKSKEIN_STOP_WAIT_MS=5000

EXPOSE 7400

HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
    CMD bash -c 'ep="${DUCKSKEIN_ENDPOINT:-}"; if [ -z "$ep" ] && [ -n "${DUCKSKEIN_CLUSTER_CONFIG:-}" ] && [ -r "$DUCKSKEIN_CLUSTER_CONFIG" ]; then ep="$(tr -d "\r\n" < "$DUCKSKEIN_CLUSTER_CONFIG" | sed -nE "s/.*\"worker_endpoint\"[[:space:]]*:[[:space:]]*\"([^\"]*)\".*/\1/p")"; fi; ep="${ep:-127.0.0.1:7400}"; host="${ep%:*}"; host="${host#[}"; host="${host%]}"; [ "$host" = "0.0.0.0" ] && host="127.0.0.1"; [ "$host" = "::" ] && host="::1"; port="${ep##*:}"; exec 3<>"/dev/tcp/${host}/${port}"'

USER duckskein
WORKDIR /home/duckskein

ENTRYPOINT ["/usr/local/bin/duckskein-worker.sh"]
