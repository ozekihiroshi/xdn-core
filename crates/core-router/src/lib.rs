//! Pure Sans I/O core for ultra-low-latency Origin -> Edge dynamic fanout
//! and multi-stage PLI/FIR keyframe request aggregation.
//!
//! Design invariants:
//! - No sockets, no HTTP, no async runtime, no WebRTC (`str0m`) dependency.
//! - No application-domain concepts (rooms, seats, auth, billing).
//! - All time-dependent transitions take an explicit `now: std::time::Instant`.

pub mod metrics;
pub mod pli;
pub mod registry;
pub mod relay;
pub mod router;

pub use metrics::CoreMetrics;
pub use pli::{EdgeId, KeyframeKind, PliAggregator, PliMetrics, StreamId, UpstreamAction, ViewerId};
pub use registry::{EdgeInfo, EdgeRegistry, RegistryMetrics};
pub use relay::{
    DATA_HEADER_LEN, DataReassembler, DataRelayMetrics, EdgeHeartbeat, EvictedFrame,
    FLAG_DATA_BINARY, FLAG_KEYFRAME, FLAG_VIDEO, FragmentError, FrameReassembler,
    HEARTBEAT_PACKET_LEN, MAX_CHUNK_LEN, MAX_DATA_CHUNK_LEN, MAX_DATA_MESSAGE_LEN, MAX_FRAGMENTS,
    MAX_FRAME_PAYLOAD_LEN, MAX_UDP_PAYLOAD, MEDIA_HEADER_LEN, PLI_PACKET_LEN, RELAY_TYPE_DATA,
    RELAY_TYPE_HEARTBEAT, RELAY_TYPE_MEDIA, RELAY_TYPE_PLI, ReassembledData, ReassembledFrame,
    RelayMetrics, decode_heartbeat, decode_pli, encode_heartbeat, encode_pli,
    fragment_data_message, fragment_media_frame,
};
pub use router::{ForwardTable, Target};
