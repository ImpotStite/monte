# Multi-stage build for the local Docker Compose live sandbox
# (public market-data recorders + LiveViewer).
FROM rust:1.95-bookworm AS builder

WORKDIR /workspace

# Copy workspace manifests and crates.
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates ./crates

RUN cargo build --release --locked \
    -p monte-market-data-recorder \
        --bin recorder \
    -p monte-live-viewer --bin live_viewer

FROM debian:bookworm-slim AS runtime

COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt

COPY --from=builder /workspace/target/release/recorder /usr/local/bin/recorder
COPY --from=builder /workspace/target/release/live_viewer /usr/local/bin/live_viewer

RUN mkdir -p /data/market_data
WORKDIR /data
