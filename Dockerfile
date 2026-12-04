# Multi-stage air-gapped container build for roc-axum-arrow (data-explorer + flight-server)
FROM rust:1-bookworm AS builder

ARG ROC_VERSION=0.1.0
ARG TARGETARCH

RUN apt-get update && apt-get install -y --no-install-recommends \
      curl ca-certificates xz-utils clang lld pkg-config \
    && rm -rf /var/lib/apt/lists/*

# Install pinned Roc 0.1.0 compiler matching mise.toml
RUN set -eux; \
    case "${TARGETARCH}" in \
      amd64) ROC_ARCH="linux_x86_64" ;; \
      arm64) ROC_ARCH="linux_arm64" ;; \
      *) echo "Unsupported TARGETARCH: ${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    curl -fsSL "https://github.com/roc-lang/roc/releases/download/${ROC_VERSION}/roc-${ROC_ARCH}-${ROC_VERSION}.tar.gz" \
      | tar -xz -C /usr/local/bin --strip-components=1; \
    roc --version

WORKDIR /src
COPY . .

# 1. Build generic Rust host staticlib + Linux glibc CRT/shared-lib inputs into platform/targets/<target>/
RUN set -eux; \
    case "${TARGETARCH}" in \
      amd64) ROC_TARGET="x64glibc" ;; \
      arm64) ROC_TARGET="arm64glibc" ;; \
    esac; \
    cargo build --release -p roc-axum-host; \
    mkdir -p "platform/targets/${ROC_TARGET}"; \
    cp target/release/libhost.a "platform/targets/${ROC_TARGET}/libhost.a"; \
    for f in Scrt1.o crti.o crtbeginS.o crtendS.o crtn.o libc.so libm.so libgcc_s.so.1; do \
      src="$(cc -print-file-name="$f")"; \
      if [ ! -f "$src" ]; then \
        src="$(find /lib /usr/lib -name "$f" -print -quit 2>/dev/null || true)"; \
      fi; \
      test -f "$src"; \
      cp -L "$src" "platform/targets/${ROC_TARGET}/$f"; \
    done

# 2. Link native Roc control plane executable against libhost.a
RUN roc build app/main.roc --output=/src/data-explorer

# 3. Build standalone Apache DataFusion Arrow Flight gRPC server
RUN cargo build --release -p roc-arrow-flight-server

# --- Minimal non-root runtime image (zero external CDN or runtime toolchain deps) ---
FROM debian:bookworm-slim AS runtime

RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd -r -u 10001 -m appuser

WORKDIR /app
COPY --from=builder /src/data-explorer /app/data-explorer
COPY --from=builder /src/target/release/flight-server /app/flight-server
COPY --from=builder /src/static /app/static
COPY --from=builder /src/policies /app/policies
COPY --from=builder /src/equity-000.csv /app/equity-000.csv
COPY --from=builder /src/account-000.csv /app/account-000.csv
COPY --from=builder /src/venues-000.csv /app/venues-000.csv

RUN chown -R appuser:appuser /app
USER appuser

ENV BIND_ADDR=0.0.0.0:3000 \
    DATA_DIR=/app \
    APP_ENV=production

EXPOSE 3000 8815

HEALTHCHECK --interval=15s --timeout=3s --start-period=5s --retries=3 \
  CMD curl -fsS http://127.0.0.1:3000/healthz || exit 1

CMD ["/app/data-explorer"]
