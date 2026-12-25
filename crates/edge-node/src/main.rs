//! Edge node binary (Origin UDP relay -> FrameReassembler -> str0m WHEP viewers).
//!
//! Environment variables (all optional):
//! - `XDN_EDGE_HTTP` (default: `127.0.0.1:8081`)
//! - `XDN_EDGE_VIEWER_UDP` (default: `127.0.0.1:11000`)
//! - `XDN_EDGE_PUBLIC_UDP` (default: same as `XDN_EDGE_VIEWER_UDP`)
//! - `XDN_EDGE_RELAY_UDP` (default: `127.0.0.1:11001`)
//! - `XDN_ORIGIN_RELAY_ADDR` (default: `127.0.0.1:10001`)
//! - `XDN_BEARER_TOKEN` (optional `Authorization: Bearer <token>`)

use std::env;
use std::net::SocketAddr;

use edge_node::{EdgeConfig, EdgeRuntime};

fn parse_env_addr(key: &str, default: SocketAddr) -> SocketAddr {
    env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn main() {
    let mut cfg = EdgeConfig::default();
    cfg.http_bind = parse_env_addr("XDN_EDGE_HTTP", cfg.http_bind);
    cfg.viewer_udp_bind = parse_env_addr("XDN_EDGE_VIEWER_UDP", cfg.viewer_udp_bind);
    cfg.public_udp_addr = env::var("XDN_EDGE_PUBLIC_UDP")
        .ok()
        .and_then(|v| v.parse().ok());
    cfg.relay_udp_bind = parse_env_addr("XDN_EDGE_RELAY_UDP", cfg.relay_udp_bind);
    cfg.origin_relay_addr = parse_env_addr("XDN_ORIGIN_RELAY_ADDR", cfg.origin_relay_addr);
    cfg.bearer_token = env::var("XDN_BEARER_TOKEN")
        .ok()
        .filter(|s| !s.trim().is_empty());

    let mut runtime = EdgeRuntime::bind(cfg.clone()).expect("failed to bind edge-node");

    println!(
        "[edge-node] WHEP HTTP: http://{}/whep/{{stream_id}} | viewer UDP: {} (ICE candidate: {}) | relay UDP: {} | origin: {}",
        runtime.http_addr().unwrap(),
        runtime.viewer_udp_addr().unwrap(),
        runtime.public_udp_addr(),
        runtime.relay_udp_addr().unwrap(),
        cfg.origin_relay_addr
    );

    runtime.run();
}
