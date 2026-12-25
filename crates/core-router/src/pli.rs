//! Multi-stage PLI / FIR keyframe request aggregator (pure Sans I/O).
//!
//! Identical `PliAggregator` instances can be stacked at both Edge and Origin
//! nodes so that bursts from thousands of viewers or dozens of Edges collapse
//! into at most one upstream keyframe request per `min_interval`.

use std::collections::HashMap;
use std::time::{Duration, Instant};

/// Opaque stream identifier. Semantic meaning lives outside `core-router`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct StreamId(pub u64);

/// Opaque local viewer identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ViewerId(pub u64);

/// Opaque downstream Edge node identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct EdgeId(pub u32);

/// Keyframe request kind received from a viewer or downstream Edge.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyframeKind {
    Pli,
    Fir,
}

/// Action returned to the caller after feeding a request or polling timeouts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpstreamAction {
    /// Suppressed during cooldown (or satisfied by a recent keyframe).
    Suppress,
    /// Forward a single keyframe request upstream for `stream`.
    EmitPli { stream: StreamId },
}

/// Observable counters for `PliAggregator`.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct PliMetrics {
    pub received: u64,
    pub received_pli: u64,
    pub received_fir: u64,
    pub emitted: u64,
    pub suppressed: u64,
    pub cancelled_by_keyframe: u64,
}

#[derive(Debug)]
struct PliSlot {
    /// Last timestamp when an upstream PLI was emitted or a keyframe arrived.
    last_sent: Option<Instant>,
    /// Whether one or more requests arrived during cooldown and await a trailing emit.
    pending: bool,
    /// Number of suppressed requests in the current cooldown window.
    suppressed_count: u64,
}

/// Cooldown-based PLI/FIR aggregator with trailing flush and keyframe cancellation.
pub struct PliAggregator {
    min_interval: Duration,
    slots: HashMap<StreamId, PliSlot>,
    metrics: PliMetrics,
}

impl PliAggregator {
    pub fn new(min_interval: Duration) -> Self {
        Self {
            min_interval,
            slots: HashMap::new(),
            metrics: PliMetrics::default(),
        }
    }

    /// Convenience wrapper for `KeyframeKind::Pli`.
    pub fn on_pli_request(&mut self, stream: StreamId, now: Instant) -> UpstreamAction {
        self.on_keyframe_request(stream, KeyframeKind::Pli, now)
    }

    /// Feed a viewer or downstream Edge keyframe request (PLI or FIR).
    pub fn on_keyframe_request(
        &mut self,
        stream: StreamId,
        kind: KeyframeKind,
        now: Instant,
    ) -> UpstreamAction {
        self.metrics.received += 1;
        match kind {
            KeyframeKind::Pli => self.metrics.received_pli += 1,
            KeyframeKind::Fir => self.metrics.received_fir += 1,
        }

        let slot = self.slots.entry(stream).or_insert(PliSlot {
            last_sent: None,
            pending: false,
            suppressed_count: 0,
        });

        match slot.last_sent {
            Some(last) if now.saturating_duration_since(last) < self.min_interval => {
                slot.pending = true;
                slot.suppressed_count += 1;
                self.metrics.suppressed += 1;
                UpstreamAction::Suppress
            }
            _ => {
                slot.last_sent = Some(now);
                slot.pending = false;
                slot.suppressed_count = 0;
                self.metrics.emitted += 1;
                UpstreamAction::EmitPli { stream }
            }
        }
    }

    /// Emit at most one trailing PLI per stream whose cooldown has expired
    /// while `pending` is set. Results are sorted by `StreamId` for determinism.
    pub fn poll_timeout(&mut self, now: Instant) -> Vec<UpstreamAction> {
        let mut due_streams = Vec::new();
        for (&stream, slot) in &self.slots {
            if !slot.pending {
                continue;
            }
            if let Some(last) = slot.last_sent
                && now.saturating_duration_since(last) >= self.min_interval
            {
                due_streams.push(stream);
            }
        }
        due_streams.sort_unstable();

        let mut actions = Vec::with_capacity(due_streams.len());
        for stream in due_streams {
            if let Some(slot) = self.slots.get_mut(&stream) {
                slot.last_sent = Some(now);
                slot.pending = false;
                slot.suppressed_count = 0;
                self.metrics.emitted += 1;
                actions.push(UpstreamAction::EmitPli { stream });
            }
        }
        actions
    }

    /// Return the earliest deadline at which `poll_timeout` will have work to do.
    pub fn next_timeout(&self) -> Option<Instant> {
        self.slots
            .values()
            .filter(|slot| slot.pending)
            .filter_map(|slot| slot.last_sent.map(|last| last + self.min_interval))
            .min()
    }

    /// Clear any pending trailing PLI and refresh cooldown when an upstream keyframe arrives.
    pub fn on_keyframe_arrived(&mut self, stream: StreamId, now: Instant) {
        if let Some(slot) = self.slots.get_mut(&stream) {
            if slot.pending {
                self.metrics.cancelled_by_keyframe += 1;
            }
            slot.pending = false;
            slot.last_sent = Some(now);
            slot.suppressed_count = 0;
        }
    }

    /// Drop tracking state for an ended stream to prevent unbounded map growth.
    pub fn remove_stream(&mut self, stream: StreamId) -> bool {
        self.slots.remove(&stream).is_some()
    }

    pub fn active_slots(&self) -> usize {
        self.slots.len()
    }

    pub fn metrics(&self) -> &PliMetrics {
        &self.metrics
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_pli_emits_immediately() {
        let mut agg = PliAggregator::new(Duration::from_millis(200));
        let s = StreamId(1);
        let t0 = Instant::now();

        assert_eq!(
            agg.on_pli_request(s, t0),
            UpstreamAction::EmitPli { stream: s }
        );
        assert_eq!(agg.next_timeout(), None);
        assert!(agg.poll_timeout(t0 + Duration::from_secs(1)).is_empty());
        assert_eq!(agg.metrics().received, 1);
        assert_eq!(agg.metrics().emitted, 1);
        assert_eq!(agg.metrics().suppressed, 0);
    }

    #[test]
    fn burst_of_ten_thousand_viewers_collapses_to_single_trailing_pli() {
        let interval = Duration::from_millis(200);
        let mut agg = PliAggregator::new(interval);
        let s = StreamId(42);
        let t0 = Instant::now();

        // First viewer passes immediately.
        assert_eq!(
            agg.on_pli_request(s, t0),
            UpstreamAction::EmitPli { stream: s }
        );

        // Remaining 9,999 viewers arrive within 100ms and are all suppressed.
        for i in 1..10_000u64 {
            let t = t0 + Duration::from_micros(i * 10);
            assert_eq!(agg.on_pli_request(s, t), UpstreamAction::Suppress);
        }

        assert_eq!(agg.next_timeout(), Some(t0 + interval));

        // 1ms before boundary: not due yet.
        assert!(agg.poll_timeout(t0 + Duration::from_millis(199)).is_empty());

        // Exactly at min_interval: emits exactly 1 trailing PLI.
        assert_eq!(
            agg.poll_timeout(t0 + interval),
            vec![UpstreamAction::EmitPli { stream: s }]
        );
        assert_eq!(agg.next_timeout(), None);

        // Second poll does not double-emit.
        assert!(
            agg.poll_timeout(t0 + interval + Duration::from_millis(1))
                .is_empty()
        );

        assert_eq!(agg.metrics().received, 10_000);
        assert_eq!(agg.metrics().suppressed, 9_999);
        assert_eq!(agg.metrics().emitted, 2);
    }

    #[test]
    fn boundary_at_exact_min_interval_allows_direct_emit() {
        let interval = Duration::from_millis(200);
        let mut agg = PliAggregator::new(interval);
        let s = StreamId(7);
        let t0 = Instant::now();

        assert_eq!(
            agg.on_pli_request(s, t0),
            UpstreamAction::EmitPli { stream: s }
        );
        assert_eq!(
            agg.on_pli_request(s, t0 + Duration::from_millis(199)),
            UpstreamAction::Suppress
        );

        // Direct request at exact interval emits immediately and clears pending.
        assert_eq!(
            agg.on_pli_request(s, t0 + interval),
            UpstreamAction::EmitPli { stream: s }
        );
        assert!(agg.poll_timeout(t0 + interval * 2).is_empty());
    }

    #[test]
    fn keyframe_arrival_cancels_pending_pli_and_resets_cooldown() {
        let interval = Duration::from_millis(200);
        let mut agg = PliAggregator::new(interval);
        let s = StreamId(9);
        let t0 = Instant::now();

        assert_eq!(
            agg.on_pli_request(s, t0),
            UpstreamAction::EmitPli { stream: s }
        );
        assert_eq!(
            agg.on_pli_request(s, t0 + Duration::from_millis(50)),
            UpstreamAction::Suppress
        );

        // Keyframe arrives at t0 + 120ms: pending cancelled & cooldown restarts.
        let t_kf = t0 + Duration::from_millis(120);
        agg.on_keyframe_arrived(s, t_kf);
        assert_eq!(agg.metrics().cancelled_by_keyframe, 1);
        assert_eq!(agg.next_timeout(), None);

        // Original t0 + 200ms no longer fires a redundant PLI.
        assert!(agg.poll_timeout(t0 + interval).is_empty());

        // Request at t_kf + 100ms is still within refreshed cooldown.
        assert_eq!(
            agg.on_pli_request(s, t_kf + Duration::from_millis(100)),
            UpstreamAction::Suppress
        );
        assert_eq!(agg.next_timeout(), Some(t_kf + interval));

        // Fires once at t_kf + 200ms.
        assert_eq!(
            agg.poll_timeout(t_kf + interval),
            vec![UpstreamAction::EmitPli { stream: s }]
        );
    }

    #[test]
    fn different_streams_do_not_throttle_each_other() {
        let interval = Duration::from_millis(200);
        let mut agg = PliAggregator::new(interval);
        let s1 = StreamId(1);
        let s2 = StreamId(2);
        let t0 = Instant::now();

        assert_eq!(
            agg.on_pli_request(s1, t0),
            UpstreamAction::EmitPli { stream: s1 }
        );
        assert_eq!(
            agg.on_pli_request(s2, t0),
            UpstreamAction::EmitPli { stream: s2 }
        );
        assert_eq!(
            agg.on_pli_request(s1, t0 + Duration::from_millis(10)),
            UpstreamAction::Suppress
        );
    }

    #[test]
    fn next_timeout_tracks_earliest_pending_deadline_and_poll_is_sorted() {
        let interval = Duration::from_millis(200);
        let mut agg = PliAggregator::new(interval);
        let s_high = StreamId(20);
        let s_low = StreamId(5);
        let t0 = Instant::now();

        agg.on_pli_request(s_high, t0);
        agg.on_pli_request(s_low, t0 + Duration::from_millis(50));

        agg.on_pli_request(s_high, t0 + Duration::from_millis(10));
        agg.on_pli_request(s_low, t0 + Duration::from_millis(60));

        assert_eq!(agg.next_timeout(), Some(t0 + interval));

        // Once both have expired, poll_timeout emits in ascending StreamId order.
        let actions = agg.poll_timeout(t0 + Duration::from_millis(300));
        assert_eq!(
            actions,
            vec![
                UpstreamAction::EmitPli { stream: s_low },
                UpstreamAction::EmitPli { stream: s_high },
            ]
        );
    }

    #[test]
    fn fir_and_pli_are_counted_separately_and_aggregated_together() {
        let interval = Duration::from_millis(200);
        let mut agg = PliAggregator::new(interval);
        let s = StreamId(3);
        let t0 = Instant::now();

        assert_eq!(
            agg.on_keyframe_request(s, KeyframeKind::Fir, t0),
            UpstreamAction::EmitPli { stream: s }
        );
        assert_eq!(
            agg.on_keyframe_request(s, KeyframeKind::Pli, t0 + Duration::from_millis(20)),
            UpstreamAction::Suppress
        );
        assert_eq!(agg.metrics().received_fir, 1);
        assert_eq!(agg.metrics().received_pli, 1);
        assert_eq!(agg.metrics().suppressed, 1);
    }

    #[test]
    fn remove_stream_clears_state_and_allows_immediate_emit_on_rejoin() {
        let interval = Duration::from_millis(200);
        let mut agg = PliAggregator::new(interval);
        let s = StreamId(99);
        let t0 = Instant::now();

        assert_eq!(
            agg.on_pli_request(s, t0),
            UpstreamAction::EmitPli { stream: s }
        );
        assert!(agg.remove_stream(s));
        assert!(!agg.remove_stream(s));
        assert_eq!(agg.active_slots(), 0);

        // Immediate emit again after stream reset.
        assert_eq!(
            agg.on_pli_request(s, t0 + Duration::from_millis(1)),
            UpstreamAction::EmitPli { stream: s }
        );
    }

    #[test]
    fn two_stage_edge_and_origin_aggregation_caps_publisher_plis() {
        let interval = Duration::from_millis(200);
        let mut edges = [
            PliAggregator::new(interval),
            PliAggregator::new(interval),
            PliAggregator::new(interval),
        ];
        let mut origin = PliAggregator::new(interval);
        let s = StreamId(1);
        let t0 = Instant::now();

        // 3 Edges each receive 500 viewer PLIs within 50ms.
        let mut publisher_plis = 0u64;
        for (edge_idx, edge) in edges.iter_mut().enumerate() {
            for v in 0..500u64 {
                let t = t0 + Duration::from_micros((edge_idx as u64) * 1000 + v * 50);
                if let UpstreamAction::EmitPli { stream } = edge.on_pli_request(s, t)
                    && let UpstreamAction::EmitPli { .. } = origin.on_pli_request(stream, t)
                {
                    publisher_plis += 1;
                }
            }
        }

        // Across 1,500 viewer PLIs on 3 Edges, publisher sees only 1 immediate PLI.
        assert_eq!(publisher_plis, 1);
        assert_eq!(origin.metrics().received, 3);
        assert_eq!(origin.metrics().emitted, 1);
        assert_eq!(origin.metrics().suppressed, 2);
    }
}
