//! MTU-safe Origin <-> Edge UDP relay wire format, fragmentation, and reassembly
//! (pure Sans I/O).
//!
//! Wire format:
//! - PLI (Edge -> Origin, 9 bytes):
//!   `[type=0x01 (1B)][stream_id (8B BE)]`
//! - Media fragment (Origin -> Edge, 28B header + <= 1172B chunk = <= 1200B):
//!   `[type=0x02 (1B)][flags (1B)][stream_id (8B BE)][rtp_ts (8B BE)]`
//!   `[clock_rate (4B BE)][frame_seq (4B BE)][frag_idx (1B)][frag_cnt (1B)][chunk...]`
//! - Edge Heartbeat (Edge -> Origin, 13 bytes):
//!   `[type=0x03 (1B)][edge_id (4B BE)][active_viewers (4B BE)][max_viewers (4B BE)]`

use std::collections::HashMap;
use std::fmt;
use std::time::{Duration, Instant};

use bytes::{BufMut, Bytes, BytesMut};

use crate::pli::{EdgeId, StreamId};

pub const RELAY_TYPE_PLI: u8 = 0x01;
pub const RELAY_TYPE_MEDIA: u8 = 0x02;
pub const RELAY_TYPE_HEARTBEAT: u8 = 0x03;

pub const FLAG_KEYFRAME: u8 = 0x01;
pub const FLAG_VIDEO: u8 = 0x02;

pub const PLI_PACKET_LEN: usize = 9;
pub const HEARTBEAT_PACKET_LEN: usize = 13;
pub const MEDIA_HEADER_LEN: usize = 28;

/// Safe UDP payload ceiling accounting for IPv4/IPv6 + UDP + tunnel headers.
pub const MAX_UDP_PAYLOAD: usize = 1200;
pub const MAX_CHUNK_LEN: usize = MAX_UDP_PAYLOAD - MEDIA_HEADER_LEN;
pub const MAX_FRAGMENTS: usize = u8::MAX as usize;
pub const MAX_FRAME_PAYLOAD_LEN: usize = MAX_FRAGMENTS * MAX_CHUNK_LEN;

/// Default cap on concurrent incomplete frames tracked per stream.
pub const DEFAULT_MAX_INFLIGHT_PER_STREAM: usize = 64;

/// Encode an Edge -> Origin PLI relay packet (fixed 9 bytes).
pub fn encode_pli(stream: StreamId) -> [u8; PLI_PACKET_LEN] {
    let mut pkt = [0u8; PLI_PACKET_LEN];
    pkt[0] = RELAY_TYPE_PLI;
    pkt[1..9].copy_from_slice(&stream.0.to_be_bytes());
    pkt
}

/// Decode an Edge -> Origin PLI relay packet.
pub fn decode_pli(raw: &[u8]) -> Option<StreamId> {
    if raw.len() != PLI_PACKET_LEN || raw[0] != RELAY_TYPE_PLI {
        return None;
    }
    let id = u64::from_be_bytes(raw[1..9].try_into().ok()?);
    Some(StreamId(id))
}

/// Decoded Edge -> Origin UDP heartbeat payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EdgeHeartbeat {
    pub edge_id: EdgeId,
    pub active_viewers: u32,
    pub max_viewers: u32,
}

/// Encode an Edge -> Origin UDP heartbeat packet (fixed 13 bytes).
pub fn encode_heartbeat(
    edge_id: EdgeId,
    active_viewers: u32,
    max_viewers: u32,
) -> [u8; HEARTBEAT_PACKET_LEN] {
    let mut pkt = [0u8; HEARTBEAT_PACKET_LEN];
    pkt[0] = RELAY_TYPE_HEARTBEAT;
    pkt[1..5].copy_from_slice(&edge_id.0.to_be_bytes());
    pkt[5..9].copy_from_slice(&active_viewers.to_be_bytes());
    pkt[9..13].copy_from_slice(&max_viewers.to_be_bytes());
    pkt
}

/// Decode an Edge -> Origin UDP heartbeat packet.
pub fn decode_heartbeat(raw: &[u8]) -> Option<EdgeHeartbeat> {
    if raw.len() != HEARTBEAT_PACKET_LEN || raw[0] != RELAY_TYPE_HEARTBEAT {
        return None;
    }
    let edge_id = EdgeId(u32::from_be_bytes(raw[1..5].try_into().ok()?));
    let active_viewers = u32::from_be_bytes(raw[5..9].try_into().ok()?);
    let max_viewers = u32::from_be_bytes(raw[9..13].try_into().ok()?);
    Some(EdgeHeartbeat {
        edge_id,
        active_viewers,
        max_viewers,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FragmentError {
    FrameTooLarge { len: usize, max: usize },
}

impl fmt::Display for FragmentError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::FrameTooLarge { len, max } => {
                write!(f, "frame payload too large ({len} bytes > max {max} bytes)")
            }
        }
    }
}

impl std::error::Error for FragmentError {}

/// Complete frame produced on the Edge side after single-packet fast path
/// or multi-fragment reassembly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReassembledFrame {
    pub stream: StreamId,
    pub is_keyframe: bool,
    pub is_video: bool,
    pub rtp_ts: u64,
    pub clock_rate: u32,
    pub frame_seq: u32,
    pub payload: Bytes,
}

/// Incomplete frame dropped due to expiration (`max_age`) or inflight cap.
/// Callers should feed evicted video frames into `PliAggregator::on_pli_request`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EvictedFrame {
    pub stream: StreamId,
    pub frame_seq: u32,
    pub is_video: bool,
    pub is_keyframe: bool,
}

/// Observable counters for `FrameReassembler`.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RelayMetrics {
    pub frames_reassembled: u64,
    pub single_packet_fast_path: u64,
    pub multi_packet_reassembled: u64,
    pub frames_evicted_incomplete: u64,
    pub datagrams_invalid: u64,
    pub datagrams_duplicate: u64,
    pub inflight_frames: usize,
}

/// Origin side: split one media frame into UDP datagrams each <= `MAX_UDP_PAYLOAD`.
pub fn fragment_media_frame(
    stream: StreamId,
    is_keyframe: bool,
    is_video: bool,
    rtp_ts: u64,
    clock_rate: u32,
    frame_seq: u32,
    payload: &[u8],
) -> Result<Vec<Bytes>, FragmentError> {
    if payload.len() > MAX_FRAME_PAYLOAD_LEN {
        return Err(FragmentError::FrameTooLarge {
            len: payload.len(),
            max: MAX_FRAME_PAYLOAD_LEN,
        });
    }

    let chunk_count = payload.len().max(1).div_ceil(MAX_CHUNK_LEN);
    let frag_cnt = chunk_count as u8;

    let mut flags = 0u8;
    if is_keyframe {
        flags |= FLAG_KEYFRAME;
    }
    if is_video {
        flags |= FLAG_VIDEO;
    }

    let mut out = Vec::with_capacity(chunk_count);
    for idx in 0..frag_cnt {
        let start = idx as usize * MAX_CHUNK_LEN;
        let end = (start + MAX_CHUNK_LEN).min(payload.len());
        let chunk = if start < payload.len() {
            &payload[start..end]
        } else {
            &[]
        };

        let mut buf = BytesMut::with_capacity(MEDIA_HEADER_LEN + chunk.len());
        buf.put_u8(RELAY_TYPE_MEDIA);
        buf.put_u8(flags);
        buf.put_u64(stream.0);
        buf.put_u64(rtp_ts);
        buf.put_u32(clock_rate);
        buf.put_u32(frame_seq);
        buf.put_u8(idx);
        buf.put_u8(frag_cnt);
        buf.put_slice(chunk);
        out.push(buf.freeze());
    }

    Ok(out)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct FrameKey {
    stream: StreamId,
    frame_seq: u32,
}

struct PartialFrame {
    created_at: Instant,
    is_keyframe: bool,
    is_video: bool,
    rtp_ts: u64,
    clock_rate: u32,
    received: usize,
    parts: Vec<Option<Bytes>>,
}

/// Edge side: out-of-order, duplicate-tolerant, bounded-latency frame reassembler.
pub struct FrameReassembler {
    max_age: Duration,
    max_inflight_per_stream: usize,
    inflight: HashMap<FrameKey, PartialFrame>,
    metrics: RelayMetrics,
}

impl FrameReassembler {
    pub fn new(max_age: Duration) -> Self {
        Self::with_limits(max_age, DEFAULT_MAX_INFLIGHT_PER_STREAM)
    }

    pub fn with_limits(max_age: Duration, max_inflight_per_stream: usize) -> Self {
        Self {
            max_age,
            max_inflight_per_stream: max_inflight_per_stream.max(1),
            inflight: HashMap::new(),
            metrics: RelayMetrics::default(),
        }
    }

    /// Feed one raw UDP relay datagram. Returns `Some(ReassembledFrame)` once all
    /// fragments of a frame have arrived.
    pub fn push_datagram(&mut self, raw: &[u8], now: Instant) -> Option<ReassembledFrame> {
        if raw.len() < MEDIA_HEADER_LEN || raw[0] != RELAY_TYPE_MEDIA {
            self.metrics.datagrams_invalid += 1;
            return None;
        }

        let flags = raw[1];
        let is_keyframe = (flags & FLAG_KEYFRAME) != 0;
        let is_video = (flags & FLAG_VIDEO) != 0;
        let stream = StreamId(u64::from_be_bytes(raw[2..10].try_into().ok()?));
        let rtp_ts = u64::from_be_bytes(raw[10..18].try_into().ok()?);
        let clock_rate = u32::from_be_bytes(raw[18..22].try_into().ok()?);
        let frame_seq = u32::from_be_bytes(raw[22..26].try_into().ok()?);
        let frag_idx = raw[26] as usize;
        let frag_cnt = raw[27] as usize;

        if frag_cnt == 0 || frag_idx >= frag_cnt {
            self.metrics.datagrams_invalid += 1;
            return None;
        }

        // Fast path: 1-packet frames (audio / small P-frames) skip the inflight map.
        if frag_cnt == 1 {
            self.metrics.frames_reassembled += 1;
            self.metrics.single_packet_fast_path += 1;
            return Some(ReassembledFrame {
                stream,
                is_keyframe,
                is_video,
                rtp_ts,
                clock_rate,
                frame_seq,
                payload: Bytes::copy_from_slice(&raw[MEDIA_HEADER_LEN..]),
            });
        }

        let key = FrameKey { stream, frame_seq };

        if !self.inflight.contains_key(&key) {
            self.enforce_stream_limit(stream);
        }

        let entry = self.inflight.entry(key).or_insert_with(|| PartialFrame {
            created_at: now,
            is_keyframe,
            is_video,
            rtp_ts,
            clock_rate,
            received: 0,
            parts: vec![None; frag_cnt],
        });

        // Reject inconsistent headers claiming the same (stream, frame_seq).
        if entry.parts.len() != frag_cnt
            || entry.is_keyframe != is_keyframe
            || entry.is_video != is_video
            || entry.rtp_ts != rtp_ts
            || entry.clock_rate != clock_rate
        {
            self.metrics.datagrams_invalid += 1;
            return None;
        }

        if entry.parts[frag_idx].is_some() {
            self.metrics.datagrams_duplicate += 1;
            return None;
        }

        entry.parts[frag_idx] = Some(Bytes::copy_from_slice(&raw[MEDIA_HEADER_LEN..]));
        entry.received += 1;

        if entry.received < frag_cnt {
            return None;
        }

        let done = self.inflight.remove(&key)?;
        let total_len: usize = done.parts.iter().flatten().map(Bytes::len).sum();
        let mut merged = BytesMut::with_capacity(total_len);
        for part in done.parts.into_iter().flatten() {
            merged.put_slice(&part);
        }

        self.metrics.frames_reassembled += 1;
        self.metrics.multi_packet_reassembled += 1;

        Some(ReassembledFrame {
            stream,
            is_keyframe: done.is_keyframe,
            is_video: done.is_video,
            rtp_ts: done.rtp_ts,
            clock_rate: done.clock_rate,
            frame_seq,
            payload: merged.freeze(),
        })
    }

    fn enforce_stream_limit(&mut self, stream: StreamId) {
        let mut count = 0usize;
        let mut oldest: Option<(FrameKey, Instant)> = None;
        for (&key, frame) in &self.inflight {
            if key.stream != stream {
                continue;
            }
            count += 1;
            match oldest {
                None => oldest = Some((key, frame.created_at)),
                Some((old_key, old_time))
                    if (frame.created_at, key.frame_seq) < (old_time, old_key.frame_seq) =>
                {
                    oldest = Some((key, frame.created_at));
                }
                _ => {}
            }
        }
        if count >= self.max_inflight_per_stream
            && let Some((evict_key, _)) = oldest
        {
            self.inflight.remove(&evict_key);
            self.metrics.frames_evicted_incomplete += 1;
        }
    }

    /// Evict incomplete frames older than `max_age` and return details so the Edge
    /// runtime can trigger PLI recovery for affected video streams.
    pub fn evict_expired(&mut self, now: Instant) -> Vec<EvictedFrame> {
        let max_age = self.max_age;
        let mut expired_keys = Vec::new();
        for (&key, frame) in &self.inflight {
            if now.saturating_duration_since(frame.created_at) >= max_age {
                expired_keys.push(key);
            }
        }
        expired_keys.sort_unstable();

        let mut evicted = Vec::with_capacity(expired_keys.len());
        for key in expired_keys {
            if let Some(frame) = self.inflight.remove(&key) {
                self.metrics.frames_evicted_incomplete += 1;
                evicted.push(EvictedFrame {
                    stream: key.stream,
                    frame_seq: key.frame_seq,
                    is_video: frame.is_video,
                    is_keyframe: frame.is_keyframe,
                });
            }
        }
        evicted
    }

    /// Earliest deadline when an inflight incomplete frame will expire.
    pub fn next_timeout(&self) -> Option<Instant> {
        self.inflight
            .values()
            .map(|frame| frame.created_at + self.max_age)
            .min()
    }

    /// Drop all inflight fragments for an ended stream.
    pub fn remove_stream(&mut self, stream: StreamId) -> usize {
        let before = self.inflight.len();
        self.inflight.retain(|key, _| key.stream != stream);
        before - self.inflight.len()
    }

    pub fn inflight_len(&self) -> usize {
        self.inflight.len()
    }

    pub fn metrics(&self) -> RelayMetrics {
        let mut m = self.metrics.clone();
        m.inflight_frames = self.inflight.len();
        m
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pli_encode_decode_roundtrip_and_invalid_inputs() {
        let s = StreamId(0x0123_4567_89AB_CDEF);
        let pkt = encode_pli(s);
        assert_eq!(pkt.len(), PLI_PACKET_LEN);
        assert_eq!(decode_pli(&pkt), Some(s));

        // Wrong type, truncated, or oversized packets are rejected.
        let mut wrong_type = pkt;
        wrong_type[0] = RELAY_TYPE_MEDIA;
        assert_eq!(decode_pli(&wrong_type), None);
        assert_eq!(decode_pli(&pkt[..8]), None);
        let mut too_long = pkt.to_vec();
        too_long.push(0);
        assert_eq!(decode_pli(&too_long), None);
    }

    #[test]
    fn single_packet_fast_path_skips_inflight_map() {
        let mut reassembler = FrameReassembler::new(Duration::from_millis(150));
        let now = Instant::now();
        let s = StreamId(1);
        let audio = vec![0x55u8; 160];

        let pkts = fragment_media_frame(s, false, false, 48_000, 48_000, 7, &audio)
            .expect("fits in 1 packet");
        assert_eq!(pkts.len(), 1);
        assert!(pkts[0].len() <= MAX_UDP_PAYLOAD);

        let frame = reassembler
            .push_datagram(&pkts[0], now)
            .expect("immediate fast path");
        assert_eq!(frame.stream, s);
        assert!(!frame.is_keyframe);
        assert!(!frame.is_video);
        assert_eq!(frame.rtp_ts, 48_000);
        assert_eq!(frame.clock_rate, 48_000);
        assert_eq!(frame.frame_seq, 7);
        assert_eq!(frame.payload.as_ref(), audio.as_slice());
        assert_eq!(reassembler.inflight_len(), 0);
        assert_eq!(reassembler.metrics().single_packet_fast_path, 1);
        assert_eq!(reassembler.metrics().multi_packet_reassembled, 0);
    }

    #[test]
    fn large_keyframe_fragments_stay_within_mtu_and_reassemble_exact() {
        let mut reassembler = FrameReassembler::new(Duration::from_millis(150));
        let now = Instant::now();
        let s = StreamId(42);
        // 45 KB simulated H.264 IDR keyframe
        let payload: Vec<u8> = (0..45_000usize).map(|i| (i % 251) as u8).collect();

        let pkts = fragment_media_frame(s, true, true, 900_000, 90_000, 100, &payload)
            .expect("fragmentation succeeds");
        assert!(pkts.len() > 1);
        for pkt in &pkts {
            assert!(
                pkt.len() <= MAX_UDP_PAYLOAD,
                "datagram {} exceeded MAX_UDP_PAYLOAD",
                pkt.len()
            );
        }

        let mut output = None;
        for pkt in &pkts {
            output = reassembler.push_datagram(pkt, now);
        }
        let frame = output.expect("final fragment completes frame");
        assert!(frame.is_keyframe);
        assert!(frame.is_video);
        assert_eq!(frame.rtp_ts, 900_000);
        assert_eq!(frame.clock_rate, 90_000);
        assert_eq!(frame.frame_seq, 100);
        assert_eq!(frame.payload.as_ref(), payload.as_slice());
        assert_eq!(reassembler.inflight_len(), 0);
        assert_eq!(reassembler.metrics().multi_packet_reassembled, 1);
    }

    #[test]
    fn out_of_order_and_duplicate_fragments_reassemble_cleanly() {
        let mut reassembler = FrameReassembler::new(Duration::from_millis(150));
        let now = Instant::now();
        let s = StreamId(3);
        let payload: Vec<u8> = (0..(MAX_CHUNK_LEN * 3 + 17)).map(|i| (i & 0xFF) as u8).collect();

        let pkts = fragment_media_frame(s, true, true, 180_000, 90_000, 5, &payload).unwrap();
        assert_eq!(pkts.len(), 4);

        // Deliver out of order: 3, 1, duplicate 1, 0, then 2.
        assert!(reassembler.push_datagram(&pkts[3], now).is_none());
        assert!(reassembler.push_datagram(&pkts[1], now).is_none());
        assert!(reassembler.push_datagram(&pkts[1], now).is_none());
        assert!(reassembler.push_datagram(&pkts[0], now).is_none());

        let frame = reassembler
            .push_datagram(&pkts[2], now)
            .expect("completes on last missing chunk");
        assert_eq!(frame.payload.as_ref(), payload.as_slice());
        assert_eq!(reassembler.metrics().datagrams_duplicate, 1);
    }

    #[test]
    fn missing_fragment_evicts_after_max_age_and_reports_stream_for_pli() {
        let max_age = Duration::from_millis(150);
        let mut reassembler = FrameReassembler::new(max_age);
        let t0 = Instant::now();
        let s = StreamId(8);
        let payload = vec![0xCDu8; MAX_CHUNK_LEN * 2 + 10];

        let pkts = fragment_media_frame(s, false, true, 270_000, 90_000, 12, &payload).unwrap();
        assert_eq!(pkts.len(), 3);

        // Drop fragment 1 permanently.
        assert!(reassembler.push_datagram(&pkts[0], t0).is_none());
        assert!(reassembler.push_datagram(&pkts[2], t0 + Duration::from_millis(5)).is_none());
        assert_eq!(reassembler.next_timeout(), Some(t0 + max_age));

        // 1ms before max_age: still inflight.
        assert!(
            reassembler
                .evict_expired(t0 + Duration::from_millis(149))
                .is_empty()
        );
        assert_eq!(reassembler.inflight_len(), 1);

        // At max_age: evicted and reports StreamId + is_video so Edge triggers PLI.
        let evicted = reassembler.evict_expired(t0 + max_age);
        assert_eq!(
            evicted,
            vec![EvictedFrame {
                stream: s,
                frame_seq: 12,
                is_video: true,
                is_keyframe: false,
            }]
        );
        assert_eq!(reassembler.inflight_len(), 0);
        assert_eq!(reassembler.metrics().frames_evicted_incomplete, 1);
    }

    #[test]
    fn mismatched_frag_cnt_and_corrupted_headers_are_rejected() {
        let mut reassembler = FrameReassembler::new(Duration::from_millis(150));
        let now = Instant::now();

        // Short / wrong-type headers.
        assert!(reassembler.push_datagram(&[0x02, 0x00], now).is_none());
        assert!(reassembler.push_datagram(&encode_pli(StreamId(1)), now).is_none());

        // frag_cnt == 0 and frag_idx >= frag_cnt.
        let mut bad_cnt = vec![0u8; MEDIA_HEADER_LEN + 4];
        bad_cnt[0] = RELAY_TYPE_MEDIA;
        bad_cnt[26] = 0;
        bad_cnt[27] = 0;
        assert!(reassembler.push_datagram(&bad_cnt, now).is_none());

        bad_cnt[26] = 2;
        bad_cnt[27] = 2;
        assert!(reassembler.push_datagram(&bad_cnt, now).is_none());

        // Header mismatch for an already inflight (stream, frame_seq).
        let pkts = fragment_media_frame(
            StreamId(1),
            true,
            true,
            90_000,
            90_000,
            55,
            &vec![1u8; MAX_CHUNK_LEN * 2],
        )
        .unwrap();
        assert!(reassembler.push_datagram(&pkts[0], now).is_none());

        let mut spoofed = pkts[1].to_vec();
        spoofed[27] = 3; // claims different frag_cnt
        assert!(reassembler.push_datagram(&spoofed, now).is_none());

        assert_eq!(reassembler.metrics().datagrams_invalid, 5);
    }

    #[test]
    fn frame_exceeding_max_fragments_returns_error() {
        let huge = vec![0u8; MAX_FRAME_PAYLOAD_LEN + 1];
        let err = fragment_media_frame(StreamId(1), true, true, 0, 90_000, 1, &huge).unwrap_err();
        assert_eq!(
            err,
            FragmentError::FrameTooLarge {
                len: MAX_FRAME_PAYLOAD_LEN + 1,
                max: MAX_FRAME_PAYLOAD_LEN,
            }
        );
    }

    #[test]
    fn interleaved_streams_and_frames_reassemble_independently() {
        let mut reassembler = FrameReassembler::new(Duration::from_millis(150));
        let now = Instant::now();
        let p1 = vec![0x11u8; MAX_CHUNK_LEN + 50];
        let p2 = vec![0x22u8; MAX_CHUNK_LEN + 75];

        let s1_pkts = fragment_media_frame(StreamId(1), true, true, 90_000, 90_000, 1, &p1).unwrap();
        let s2_pkts = fragment_media_frame(StreamId(2), false, true, 93_000, 90_000, 1, &p2).unwrap();

        assert!(reassembler.push_datagram(&s1_pkts[0], now).is_none());
        assert!(reassembler.push_datagram(&s2_pkts[1], now).is_none());

        let f2 = reassembler.push_datagram(&s2_pkts[0], now).expect("stream 2 done");
        assert_eq!(f2.stream, StreamId(2));
        assert_eq!(f2.payload.as_ref(), p2.as_slice());

        let f1 = reassembler.push_datagram(&s1_pkts[1], now).expect("stream 1 done");
        assert_eq!(f1.stream, StreamId(1));
        assert_eq!(f1.payload.as_ref(), p1.as_slice());
        assert_eq!(reassembler.inflight_len(), 0);
    }

    #[test]
    fn inflight_limit_evicts_oldest_frame_for_stream() {
        let mut reassembler = FrameReassembler::with_limits(Duration::from_secs(5), 2);
        let t0 = Instant::now();
        let s = StreamId(1);
        let payload = vec![0xAAu8; MAX_CHUNK_LEN + 10];

        let f1 = fragment_media_frame(s, false, true, 1, 90_000, 1, &payload).unwrap();
        let f2 = fragment_media_frame(s, false, true, 2, 90_000, 2, &payload).unwrap();
        let f3 = fragment_media_frame(s, false, true, 3, 90_000, 3, &payload).unwrap();

        reassembler.push_datagram(&f1[0], t0);
        reassembler.push_datagram(&f2[0], t0 + Duration::from_millis(10));
        assert_eq!(reassembler.inflight_len(), 2);

        // Inserting frame 3 evicts oldest frame 1 to respect cap=2.
        reassembler.push_datagram(&f3[0], t0 + Duration::from_millis(20));
        assert_eq!(reassembler.inflight_len(), 2);
        assert_eq!(reassembler.metrics().frames_evicted_incomplete, 1);
    }

    #[test]
    fn empty_payload_fragments_and_reassembles_safely() {
        let mut reassembler = FrameReassembler::new(Duration::from_millis(150));
        let now = Instant::now();
        let pkts = fragment_media_frame(StreamId(1), false, false, 0, 48_000, 1, &[]).unwrap();
        assert_eq!(pkts.len(), 1);
        let frame = reassembler.push_datagram(&pkts[0], now).expect("empty fast path");
        assert!(frame.payload.is_empty());
    }

    #[test]
    fn heartbeat_encode_decode_roundtrip_and_invalid_inputs() {
        let pkt = encode_heartbeat(EdgeId(42), 123, 500);
        assert_eq!(pkt.len(), HEARTBEAT_PACKET_LEN);
        assert_eq!(
            decode_heartbeat(&pkt),
            Some(EdgeHeartbeat {
                edge_id: EdgeId(42),
                active_viewers: 123,
                max_viewers: 500,
            })
        );

        let mut wrong_type = pkt;
        wrong_type[0] = RELAY_TYPE_PLI;
        assert_eq!(decode_heartbeat(&wrong_type), None);
        assert_eq!(decode_heartbeat(&pkt[..12]), None);
    }
}
