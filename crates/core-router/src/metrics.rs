//! Unified observable metrics snapshot across core-router components.

use crate::pli::{PliAggregator, PliMetrics};
use crate::relay::{FrameReassembler, RelayMetrics};
use crate::router::ForwardTable;

/// Point-in-time operational metrics for monitoring fanout health,
/// PLI suppression effectiveness, and UDP relay fragmentation integrity.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct CoreMetrics {
    pub pli: PliMetrics,
    pub relay: RelayMetrics,
    pub active_streams: usize,
    pub active_targets: usize,
}

impl CoreMetrics {
    /// Collect a consistent snapshot from the three Sans I/O core components.
    pub fn snapshot(
        pli: &PliAggregator,
        reassembler: &FrameReassembler,
        table: &ForwardTable,
    ) -> Self {
        Self {
            pli: pli.metrics().clone(),
            relay: reassembler.metrics(),
            active_streams: table.active_streams(),
            active_targets: table.active_targets(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use bytes::Bytes;

    use super::*;
    use crate::pli::{StreamId, UpstreamAction};
    use crate::relay::fragment_media_frame;
    use crate::router::Target;

    #[test]
    fn snapshot_aggregates_pli_relay_and_routing_state() {
        let now = Instant::now();
        let mut pli = PliAggregator::new(Duration::from_millis(200));
        let mut reassembler = FrameReassembler::new(Duration::from_millis(150));
        let mut table = ForwardTable::new();

        let s1 = StreamId(1);
        table.subscribe(s1, Target::local_viewer(10));
        table.subscribe(s1, Target::local_viewer(11));
        table.subscribe(s1, Target::downstream_edge(1));

        assert_eq!(
            pli.on_pli_request(s1, now),
            UpstreamAction::EmitPli { stream: s1 }
        );
        assert_eq!(
            pli.on_pli_request(s1, now + Duration::from_millis(10)),
            UpstreamAction::Suppress
        );

        let datagrams = fragment_media_frame(s1, true, true, 90_000, 90_000, 1, b"idr-data")
            .expect("single packet");
        let frame = reassembler
            .push_datagram(&datagrams[0], now)
            .expect("reassembled");
        let delivered = table.fanout(s1, &frame.payload);
        assert_eq!(delivered.len(), 3);
        assert_eq!(delivered[0].1, Bytes::from_static(b"idr-data"));

        let snap = CoreMetrics::snapshot(&pli, &reassembler, &table);
        assert_eq!(snap.pli.received, 2);
        assert_eq!(snap.pli.emitted, 1);
        assert_eq!(snap.pli.suppressed, 1);
        assert_eq!(snap.relay.frames_reassembled, 1);
        assert_eq!(snap.relay.single_packet_fast_path, 1);
        assert_eq!(snap.active_streams, 1);
        assert_eq!(snap.active_targets, 3);
    }
}
