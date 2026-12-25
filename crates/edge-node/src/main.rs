//! Edge node binary (Origin UDP relay -> FrameReassembler -> str0m WHEP viewers
//! + optional dynamic registration & periodic UDP heartbeats to Origin).
//!
//! Environment variables (all optional):
//! - `XDN_EDGE_ID` (default: `1`)
//! - `XDN_EDGE_HTTP` (default: `127.0.0.1:8081`)
//! - `XDN_EDGE_VIEWER_UDP` (default: `0.0.0.0:11000`)
//! - `XDN_EDGE_PUBLIC_UDP` (default: auto-detected LAN IPv4 when bound to `0.0.0.0`)
//! - `XDN_EDGE_RELAY_UDP` (default: `127.0.0.1:11001`)
//! - `XDN_ORIGIN_RELAY_ADDR` (default: `127.0.0.1:10001`)
//! - `XDN_ORIGIN_CONTROL_HTTP` (optional, e.g. `127.0.0.1:8080` to auto-register on startup)
//! - `XDN_EDGE_PUBLIC_WHEP_URL` (optional, e.g. `http://127.0.0.1:8081`)
//! - `XDN_EDGE_MAX_VIEWERS` (default: `500`)
//! - `XDN_HEARTBEAT_INTERVAL_MS` (default: `2000`)
//! - `XDN_BEARER_TOKEN` (optional `Authorization: Bearer <token>`)

use std::env;
use std::net::SocketAddr;
use std::time::Duration;

use core_router::EdgeId;
use edge_node::{EdgeConfig, EdgeRuntime};
use node_kit::resolve_socket_addr;

fn parse_env_addr(key: &str, default: SocketAddr) -> SocketAddr {
    env::var(key)
        .ok()
        .and_then(|v| resolve_socket_addr(&v))
        .unwrap_or(default)
}

fn main() {
    let mut cfg = EdgeConfig::default();
    if let Some(id) = env::var("XDN_EDGE_ID")
        .ok()
        .and_then(|v| v.parse::<u32>().ok())
    {
        cfg.edge_id = EdgeId(id);
    }
    cfg.http_bind = parse_env_addr("XDN_EDGE_HTTP", cfg.http_bind);
    cfg.viewer_udp_bind = parse_env_addr("XDN_EDGE_VIEWER_UDP", cfg.viewer_udp_bind);
    cfg.public_udp_addr = env::var("XDN_EDGE_PUBLIC_UDP")
        .ok()
        .and_then(|v| resolve_socket_addr(&v));
    cfg.relay_udp_bind = parse_env_addr("XDN_EDGE_RELAY_UDP", cfg.relay_udp_bind);
    cfg.public_relay_addr = env::var("XDN_EDGE_PUBLIC_RELAY_UDP")
        .ok()
        .and_then(|v| resolve_socket_addr(&v));
    cfg.origin_relay_addr = parse_env_addr("XDN_ORIGIN_RELAY_ADDR", cfg.origin_relay_addr);
    cfg.origin_control_http = env::var("XDN_ORIGIN_CONTROL_HTTP")
        .ok()
        .and_then(|v| resolve_socket_addr(&v));
    cfg.public_whep_base = env::var("XDN_EDGE_PUBLIC_WHEP_URL")
        .ok()
        .filter(|s| !s.trim().is_empty());
    if let Some(max) = env::var("XDN_EDGE_MAX_VIEWERS")
        .ok()
        .and_then(|v| v.parse::<u32>().ok())
    {
        cfg.max_viewers = max;
    }
    if let Some(ms) = env::var("XDN_HEARTBEAT_INTERVAL_MS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
    {
        cfg.heartbeat_interval = Duration::from_millis(ms);
    }
    cfg.bearer_token = env::var("XDN_BEARER_TOKEN")
        .ok()
        .filter(|s| !s.trim().is_empty());

    let mut runtime = EdgeRuntime::bind(cfg.clone()).expect("failed to bind edge-node");

    if let Some(ctrl_addr) = cfg.origin_control_http {
        let mut registered = false;
        for attempt in 1..=25u32 {
            match runtime.register_with_origin() {
                Ok(true) => {
                    eprintln!(
                        "[edge-node] dynamically registered edge {} with origin {ctrl_addr} (attempt {attempt})",
                        runtime.edge_id().0
                    );
                    registered = true;
                    break;
                }
                Ok(false) => {
                    eprintln!(
                        "[edge-node] warning: origin rejected edge registration (attempt {attempt})"
                    );
                }
                Err(err) if attempt == 25 => {
                    eprintln!(
                        "[edge-node] warning: failed to register with origin after {attempt} attempts: {err}"
                    );
                }
                Err(_) => {}
            }
            std::thread::sleep(Duration::from_millis(200));
        }
        if !registered {
            eprintln!("[edge-node] continuing without confirmed dynamic registration");
        }
    }

    println!(
        "[edge-node] id={} | WHEP HTTP: http://{}/whep/{{stream_id}} | viewer UDP: {} (ICE candidate: {}) | relay UDP: {} | origin: {}",
        runtime.edge_id().0,
        runtime.http_addr().unwrap(),
        runtime.viewer_udp_addr().unwrap(),
        runtime.public_udp_addr(),
        runtime.relay_udp_addr().unwrap(),
        cfg.origin_relay_addr
    );

    runtime.run();
}
