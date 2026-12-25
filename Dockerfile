# syntax=docker/dockerfile:1

# --- Stage 1: Build stripped release binaries for both origin-node and edge-node ---
FROM rust:1-slim-bookworm AS builder

WORKDIR /src

# Cache dependency compilation separately from workspace source edits
COPY Cargo.toml ./
COPY crates/core-router/Cargo.toml crates/core-router/Cargo.toml
COPY crates/node-kit/Cargo.toml crates/node-kit/Cargo.toml
COPY crates/origin-node/Cargo.toml crates/origin-node/Cargo.toml
COPY crates/edge-node/Cargo.toml crates/edge-node/Cargo.toml

COPY crates ./crates
COPY web ./web

RUN cargo build --release --bin origin-node --bin edge-node \
    && strip /src/target/release/origin-node /src/target/release/edge-node

# --- Stage 2: Minimal distroless runtime image (~25-35 MB) with both binaries ---
FROM gcr.io/distroless/cc-debian12:nonroot

COPY --from=builder /src/target/release/origin-node /usr/local/bin/origin-node
COPY --from=builder /src/target/release/edge-node /usr/local/bin/edge-node

ENV PATH="/usr/local/bin:/usr/bin:/bin"

EXPOSE 8080/tcp 8081/tcp 10000/udp 10001/udp 11000/udp 11001/udp

# Default role is origin-node; pass ["edge-node"] to run as an Edge node.
CMD ["origin-node"]
