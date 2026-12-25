//! Shared I/O and WebRTC (`str0m`) helpers for Origin and Edge nodes.
//!
//! Keeps `core-router` strictly pure Sans I/O by isolating HTTP WHIP/WHEP
//! signaling (`std::net::TcpListener`), codec pinning (`str0m`), and Annex-B
//! H.264 keyframe inspection here.

pub mod codec;
pub mod control;
pub mod h264;
pub mod signaling;

pub use codec::{
    H264_PROFILE_LEVEL_ID, H264_PT, H264_RTX_PT, build_fixed_rtc, build_server_rtc,
    detect_local_ipv4, resolve_socket_addr,
};
pub use control::{
    ControlHttpResponse, json_escape, json_get_str, json_get_u64, send_control_request,
};
pub use h264::is_h264_keyframe;
pub use signaling::{SignalingConfig, SignalingHandler, SignalingServer};
