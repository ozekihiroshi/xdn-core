//! Origin node binary (WHIP ingest -> MTU-fragmented UDP relay -> downstream Edges).
//!
//! Environment variables (all optional):
//! - `XDN_ORIGIN_HTTP` (default: `127.0.0.1:8080`)
//! - `XDN_ORIGIN_INGEST_UDP` (default: `127.0.0.1:10000`)
//! - `XDN_ORIGIN_PUBLIC_UDP` (default: same as `XDN_ORIGIN_INGEST_UDP`)
//! - `XDN_ORIGIN_RELAY_UDP` (default: `127.0.0.1:10001`)
//! - `XDN_EDGE_ADDR` (default: `127.0.0.1:11001`; comma-separated for multiple Edges)
//! - `XDN_BEARER_TOKEN` (optional `Authorization: Bearer <token>`)

use std::env;
use std::net::SocketAddr;

use core_router::EdgeId;
use origin_node::{OriginConfig, OriginRuntime};

fn parse_env_addr(key: &str, default: SocketAddr) -> SocketAddr {
    env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn parse_edges() -> Vec<(EdgeId, SocketAddr)> {
    match env::var("XDN_EDGE_ADDR") {
        Ok(raw) if !raw.trim().is_empty() => raw
            .split(',')
            .enumerate()
            .filter_map(|(idx, part)| {
                part.trim()
                    .parse::<SocketAddr>()
                    .ok()
                    .map(|addr| (EdgeId((idx + 1) as u32), addr))
            })
            .collect(),
        _ => vec![(EdgeId(1), "127.0.0.1:11001".parse().unwrap())],
    }
}

fn main() {
    let mut cfg = OriginConfig::default();
    cfg.http_bind = parse_env_addr("XDN_ORIGIN_HTTP", cfg.http_bind);
    cfg.ingest_udp_bind = parse_env_addr("XDN_ORIGIN_INGEST_UDP", cfg.ingest_udp_bind);
    cfg.public_udp_addr = env::var("XDN_ORIGIN_PUBLIC_UDP")
        .ok()
        .and_then(|v| v.parse().ok());
    cfg.relay_udp_bind = parse_env_addr("XDN_ORIGIN_RELAY_UDP", cfg.relay_udp_bind);
    cfg.edges = parse_edges();
    cfg.bearer_token = env::var("XDN_BEARER_TOKEN")
        .ok()
        .filter(|s| !s.trim().is_empty());

    let mut runtime = OriginRuntime::bind(cfg.clone()).expect("failed to bind origin-node");

    println!(
        "[origin-node] WHIP HTTP: http://{}/whip/{{stream_id}} | ingest UDP: {} (ICE candidate: {}) | relay UDP: {} | edges: {:?}",
        runtime.http_addr().unwrap(),
        runtime.ingest_udp_addr().unwrap(),
        runtime.public_udp_addr(),
        runtime.relay_udp_addr().unwrap(),
        cfg.edges
    );

    runtime.run();
}
