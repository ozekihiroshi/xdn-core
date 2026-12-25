//! Origin node binary (WHIP ingest -> MTU-fragmented UDP relay -> downstream Edges
//! + minimal Stream Manager control plane).
//!
//! Environment variables (all optional):
//! - `XDN_ORIGIN_HTTP` (default: `127.0.0.1:8080`)
//! - `XDN_ORIGIN_INGEST_UDP` (default: `0.0.0.0:10000`)
//! - `XDN_ORIGIN_PUBLIC_UDP` (default: auto-detected LAN IPv4 when bound to `0.0.0.0`)
//! - `XDN_ORIGIN_RELAY_UDP` (default: `127.0.0.1:10001`)
//! - `XDN_EDGE_ADDR` (default: `127.0.0.1:11001`; comma-separated for multiple static Edges, or `none` for purely dynamic registration)
//! - `XDN_EDGE_HEARTBEAT_TIMEOUT_MS` (default: `10000`)
//! - `XDN_SCALE_OUT_THRESHOLD` (default: `60`, percentage 0..=100)
//! - `XDN_BEARER_TOKEN` (optional `Authorization: Bearer <token>`)

use std::env;
use std::net::SocketAddr;
use std::time::Duration;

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
        Ok(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("none") {
                return Vec::new();
            }
            trimmed
                .split(',')
                .enumerate()
                .filter_map(|(idx, part)| {
                    part.trim()
                        .parse::<SocketAddr>()
                        .ok()
                        .map(|addr| (EdgeId((idx + 1) as u32), addr))
                })
                .collect()
        }
        Err(_) => vec![(EdgeId(1), "127.0.0.1:11001".parse().unwrap())],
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
    if let Some(ms) = env::var("XDN_EDGE_HEARTBEAT_TIMEOUT_MS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
    {
        cfg.edge_heartbeat_timeout = Duration::from_millis(ms);
    }
    if let Some(pct) = env::var("XDN_SCALE_OUT_THRESHOLD")
        .ok()
        .and_then(|v| v.parse::<u8>().ok())
    {
        cfg.scale_out_threshold_percent = pct.min(100);
    }
    cfg.bearer_token = env::var("XDN_BEARER_TOKEN")
        .ok()
        .filter(|s| !s.trim().is_empty());

    let mut runtime = OriginRuntime::bind(cfg.clone()).expect("failed to bind origin-node");

    println!(
        "[origin-node] WHIP HTTP: http://{}/whip/{{stream_id}} | Control: /control/edges | ingest UDP: {} (ICE candidate: {}) | relay UDP: {} | static_edges: {:?}",
        runtime.http_addr().unwrap(),
        runtime.ingest_udp_addr().unwrap(),
        runtime.public_udp_addr(),
        runtime.relay_udp_addr().unwrap(),
        cfg.edges
    );

    runtime.run();
}
