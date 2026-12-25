//! Deterministic `str0m` codec pinning and local network helpers shared by Origin and Edge nodes.

use std::net::{IpAddr, Ipv4Addr, SocketAddr, ToSocketAddrs, UdpSocket};
use std::time::Instant;

use str0m::{Rtc, RtcConfig};

/// Payload Type pinned for H.264 Constrained Baseline (`42e01f`, `packetization-mode=1`).
pub const H264_PT: u8 = 108;
/// Retransmission (RTX) Payload Type paired with `H264_PT`.
pub const H264_RTX_PT: u8 = 109;
/// Constrained Baseline Level 3.1 (`42e01f`) for zero-B-frame ultra-low latency
/// and universal compatibility across OBS WHIP, Chrome, Firefox, and Safari.
pub const H264_PROFILE_LEVEL_ID: u32 = 0x42e01f;

fn fixed_codec_config() -> RtcConfig {
    let mut config = Rtc::builder()
        .clear_codecs()
        .enable_opus(true, false)
        .set_rtp_mode(false);

    config.codec_config().add_h264(
        H264_PT.into(),
        Some(H264_RTX_PT.into()),
        true,
        H264_PROFILE_LEVEL_ID,
    );

    config
}

/// Build a full-ICE `str0m::Rtc` instance (used by client peers / tests) pinned exclusively to:
/// - Video: H.264 Constrained Baseline (`42e01f`), `packetization-mode=1`
/// - Audio: Opus 48 kHz (without RED)
/// - Frame mode (`set_rtp_mode(false)`)
pub fn build_fixed_rtc(now: Instant) -> Rtc {
    fixed_codec_config().build(now)
}

/// Build an ICE-Lite server `str0m::Rtc` instance (used by Origin and Edge nodes).
///
/// ICE-Lite lets browsers with mDNS-obfuscated local candidates (e.g. `recvonly`
/// WHEP tabs without camera/mic permission) complete ICE cleanly by probing the
/// server's concrete host candidate directly.
pub fn build_server_rtc(now: Instant) -> Rtc {
    fixed_codec_config().set_ice_lite(true).build(now)
}

/// Detect the primary non-loopback IPv4 address using a route-table UDP probe
/// (no packets are actually transmitted on the wire).
pub fn detect_local_ipv4() -> Ipv4Addr {
    if let Ok(sock) = UdpSocket::bind("0.0.0.0:0")
        && sock.connect("1.1.1.1:80").is_ok()
        && let Ok(addr) = sock.local_addr()
        && let IpAddr::V4(v4) = addr.ip()
        && !v4.is_loopback()
        && !v4.is_unspecified()
    {
        return v4;
    }
    Ipv4Addr::LOCALHOST
}

/// Resolve an `IP:PORT` literal or `hostname:PORT` (such as Docker Compose service
/// names like `origin:10001`), preferring IPv4 addresses when multiple records exist.
pub fn resolve_socket_addr(spec: &str) -> Option<SocketAddr> {
    let trimmed = spec.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(addr) = trimmed.parse::<SocketAddr>() {
        return Some(addr);
    }
    let mut addrs = trimmed.to_socket_addrs().ok()?;
    let first = addrs.next()?;
    if first.is_ipv4() {
        return Some(first);
    }
    addrs.find(SocketAddr::is_ipv4).or(Some(first))
}

#[cfg(test)]
mod tests {
    use str0m::format::Codec;

    use super::*;

    #[test]
    fn fixed_rtc_pins_only_constrained_baseline_h264_and_opus() {
        let rtc = build_fixed_rtc(Instant::now());
        let params: Vec<_> = rtc.codec_config().params().to_vec();

        let h264: Vec<_> = params
            .iter()
            .filter(|p| p.spec().codec == Codec::H264)
            .collect();
        let opus: Vec<_> = params
            .iter()
            .filter(|p| p.spec().codec == Codec::Opus)
            .collect();

        assert_eq!(h264.len(), 1, "must pin exactly one H.264 profile");
        assert_eq!(h264[0].pt(), H264_PT.into());
        assert_eq!(
            h264[0].spec().format.profile_level_id,
            Some(H264_PROFILE_LEVEL_ID)
        );
        assert_eq!(h264[0].spec().format.packetization_mode, Some(1));

        assert_eq!(opus.len(), 1, "must pin Opus audio");
        assert_eq!(params.len(), 2, "no extra codecs (VP8/VP9/AV1) should remain");
    }

    #[test]
    fn resolve_socket_addr_handles_ip_and_localhost_hostname() {
        assert_eq!(
            resolve_socket_addr("127.0.0.1:8080"),
            Some("127.0.0.1:8080".parse().unwrap())
        );
        let resolved = resolve_socket_addr("localhost:10001").expect("resolve localhost");
        assert_eq!(resolved.port(), 10001);
        assert_eq!(resolve_socket_addr(""), None);
    }
}
