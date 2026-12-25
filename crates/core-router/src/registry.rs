//! Dynamic Edge node registry, heartbeat expiry, least-loaded routing, and
//! scale-out threshold evaluation (pure Sans I/O).
//!
//! Models the core Stream Manager responsibility without coupling to any cloud
//! provider, HTTP stack, or application-specific concept.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use crate::pli::EdgeId;

/// Registered downstream Edge state tracked by Origin / Control Plane.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EdgeInfo {
    pub edge_id: EdgeId,
    /// UDP address where Origin sends MTU-fragmented media datagrams.
    pub relay_addr: SocketAddr,
    /// Optional public WHEP base URL advertised to viewers (e.g. `http://edge1.example:8081`).
    pub public_whep_base: Option<String>,
    pub active_viewers: u32,
    pub max_viewers: u32,
    pub last_seen: Instant,
    /// Static/pinned edges are never evicted by heartbeat timeout.
    pub pinned: bool,
}

impl EdgeInfo {
    /// Returns true if the Edge can accept at least one more viewer.
    pub fn has_capacity(&self) -> bool {
        self.max_viewers == 0 || self.active_viewers < self.max_viewers
    }

    /// Utilization in basis points (0..=10_000, where 10_000 = 100%).
    pub fn load_bps(&self) -> u64 {
        if self.max_viewers == 0 {
            return 0;
        }
        ((self.active_viewers as u64) * 10_000) / (self.max_viewers as u64)
    }
}

/// Observable counters and cluster gauges for `EdgeRegistry`.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RegistryMetrics {
    pub active_edges: usize,
    pub total_viewers: u64,
    pub total_capacity: u64,
    pub registrations: u64,
    pub deregistrations: u64,
    pub heartbeats_received: u64,
    pub edges_expired: u64,
}

/// Sans I/O registry managing dynamic Edge lifecycle and viewer placement.
pub struct EdgeRegistry {
    heartbeat_timeout: Duration,
    edges: HashMap<EdgeId, EdgeInfo>,
    registrations: u64,
    deregistrations: u64,
    heartbeats_received: u64,
    edges_expired: u64,
}

impl EdgeRegistry {
    pub fn new(heartbeat_timeout: Duration) -> Self {
        Self {
            heartbeat_timeout,
            edges: HashMap::new(),
            registrations: 0,
            deregistrations: 0,
            heartbeats_received: 0,
            edges_expired: 0,
        }
    }

    /// Register or refresh a dynamically managed Edge node (subject to heartbeat expiry).
    /// Returns `true` if newly inserted, `false` if an existing entry was updated.
    pub fn register(
        &mut self,
        edge_id: EdgeId,
        relay_addr: SocketAddr,
        public_whep_base: Option<String>,
        max_viewers: u32,
        now: Instant,
    ) -> bool {
        self.upsert(edge_id, relay_addr, public_whep_base, max_viewers, false, now)
    }

    /// Register a statically pinned Edge node (exempt from heartbeat timeout eviction).
    pub fn register_pinned(
        &mut self,
        edge_id: EdgeId,
        relay_addr: SocketAddr,
        public_whep_base: Option<String>,
        max_viewers: u32,
        now: Instant,
    ) -> bool {
        self.upsert(edge_id, relay_addr, public_whep_base, max_viewers, true, now)
    }

    fn upsert(
        &mut self,
        edge_id: EdgeId,
        relay_addr: SocketAddr,
        public_whep_base: Option<String>,
        max_viewers: u32,
        pinned: bool,
        now: Instant,
    ) -> bool {
        self.registrations += 1;
        let is_new = !self.edges.contains_key(&edge_id);
        let prev_viewers = self
            .edges
            .get(&edge_id)
            .map_or(0, |existing| existing.active_viewers);
        self.edges.insert(
            edge_id,
            EdgeInfo {
                edge_id,
                relay_addr,
                public_whep_base,
                active_viewers: prev_viewers,
                max_viewers,
                last_seen: now,
                pinned,
            },
        );
        is_new
    }

    /// Record a heartbeat from a known Edge, refreshing `last_seen` and viewer load.
    /// Returns `false` if `edge_id` is not registered.
    pub fn heartbeat(
        &mut self,
        edge_id: EdgeId,
        active_viewers: u32,
        max_viewers: Option<u32>,
        now: Instant,
    ) -> bool {
        let Some(info) = self.edges.get_mut(&edge_id) else {
            return false;
        };
        info.last_seen = now;
        info.active_viewers = active_viewers;
        if let Some(max) = max_viewers {
            info.max_viewers = max;
        }
        self.heartbeats_received += 1;
        true
    }

    /// Gracefully remove an Edge from the registry.
    pub fn deregister(&mut self, edge_id: EdgeId) -> Option<EdgeInfo> {
        let removed = self.edges.remove(&edge_id);
        if removed.is_some() {
            self.deregistrations += 1;
        }
        removed
    }

    /// Evict all non-pinned Edges whose `last_seen` exceeded `heartbeat_timeout`.
    /// Returned IDs are sorted ascending for deterministic processing.
    pub fn evict_expired(&mut self, now: Instant) -> Vec<EdgeId> {
        let timeout = self.heartbeat_timeout;
        let mut expired = Vec::new();
        for (&edge_id, info) in &self.edges {
            if !info.pinned && now.saturating_duration_since(info.last_seen) >= timeout {
                expired.push(edge_id);
            }
        }
        expired.sort_unstable();
        for &edge_id in &expired {
            self.edges.remove(&edge_id);
            self.edges_expired += 1;
        }
        expired
    }

    /// Earliest deadline at which a non-pinned Edge will expire if no heartbeat arrives.
    pub fn next_timeout(&self) -> Option<Instant> {
        self.edges
            .values()
            .filter(|info| !info.pinned)
            .map(|info| info.last_seen + self.heartbeat_timeout)
            .min()
    }

    /// Select the least-loaded active Edge that still has spare capacity.
    /// Prefers lowest utilization ratio (`active_viewers / max_viewers`), then
    /// lowest `active_viewers`, then lowest `EdgeId`.
    pub fn select_best_edge(&self) -> Option<&EdgeInfo> {
        self.edges
            .values()
            .filter(|info| info.has_capacity())
            .min_by_key(|info| (info.load_bps(), info.active_viewers, info.edge_id))
    }

    /// Evaluate whether the Edge cluster has reached or exceeded `threshold_percent`
    /// (e.g. `60` for Red5 Pro-style 60% autoscale trigger) or has no spare capacity.
    pub fn scale_out_needed(&self, threshold_percent: u8) -> bool {
        let total_cap: u64 = self.edges.values().map(|e| e.max_viewers as u64).sum();
        if total_cap == 0 {
            return self.edges.is_empty();
        }
        let total_viewers: u64 = self.edges.values().map(|e| e.active_viewers as u64).sum();
        let threshold_bps = (threshold_percent.min(100) as u64) * 100;
        let cluster_bps = (total_viewers * 10_000) / total_cap;
        cluster_bps >= threshold_bps || self.select_best_edge().is_none()
    }

    pub fn get(&self, edge_id: EdgeId) -> Option<&EdgeInfo> {
        self.edges.get(&edge_id)
    }

    pub fn edges(&self) -> Vec<&EdgeInfo> {
        let mut list: Vec<&EdgeInfo> = self.edges.values().collect();
        list.sort_unstable_by_key(|info| info.edge_id);
        list
    }

    pub fn len(&self) -> usize {
        self.edges.len()
    }

    pub fn is_empty(&self) -> bool {
        self.edges.is_empty()
    }

    pub fn metrics(&self) -> RegistryMetrics {
        let total_viewers: u64 = self.edges.values().map(|e| e.active_viewers as u64).sum();
        let total_capacity: u64 = self.edges.values().map(|e| e.max_viewers as u64).sum();
        RegistryMetrics {
            active_edges: self.edges.len(),
            total_viewers,
            total_capacity,
            registrations: self.registrations,
            deregistrations: self.deregistrations,
            heartbeats_received: self.heartbeats_received,
            edges_expired: self.edges_expired,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn addr(port: u16) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], port))
    }

    #[test]
    fn register_heartbeat_and_expire_dynamic_edges() {
        let timeout = Duration::from_secs(10);
        let mut reg = EdgeRegistry::new(timeout);
        let t0 = Instant::now();

        assert!(reg.register(EdgeId(1), addr(11001), Some("http://e1:8081".into()), 100, t0));
        assert!(reg.register(EdgeId(2), addr(11002), Some("http://e2:8081".into()), 100, t0));
        assert_eq!(reg.len(), 2);
        assert_eq!(reg.next_timeout(), Some(t0 + timeout));

        // Edge 1 refreshes heartbeat at t0 + 6s; Edge 2 stays silent.
        assert!(reg.heartbeat(EdgeId(1), 25, None, t0 + Duration::from_secs(6)));
        assert!(!reg.heartbeat(EdgeId(99), 0, None, t0 + Duration::from_secs(6)));

        // At t0 + 9s neither has expired.
        assert!(reg.evict_expired(t0 + Duration::from_secs(9)).is_empty());

        // At t0 + 10s Edge 2 expires, Edge 1 stays alive until t0 + 16s.
        assert_eq!(reg.evict_expired(t0 + timeout), vec![EdgeId(2)]);
        assert_eq!(reg.len(), 1);
        assert_eq!(reg.next_timeout(), Some(t0 + Duration::from_secs(16)));
        assert_eq!(reg.metrics().edges_expired, 1);
        assert_eq!(reg.metrics().heartbeats_received, 1);
    }

    #[test]
    fn pinned_edges_are_not_evicted_by_timeout() {
        let timeout = Duration::from_secs(5);
        let mut reg = EdgeRegistry::new(timeout);
        let t0 = Instant::now();

        reg.register_pinned(EdgeId(1), addr(11001), None, 500, t0);
        reg.register(EdgeId(2), addr(11002), None, 500, t0);

        assert_eq!(reg.evict_expired(t0 + Duration::from_secs(60)), vec![EdgeId(2)]);
        assert_eq!(reg.len(), 1);
        assert!(reg.get(EdgeId(1)).is_some());
        assert_eq!(reg.next_timeout(), None);
    }

    #[test]
    fn select_best_edge_picks_lowest_utilization_and_skips_full_edges() {
        let mut reg = EdgeRegistry::new(Duration::from_secs(10));
        let t0 = Instant::now();

        reg.register(EdgeId(1), addr(11001), Some("http://e1:8081".into()), 100, t0);
        reg.register(EdgeId(2), addr(11002), Some("http://e2:8081".into()), 200, t0);
        reg.register(EdgeId(3), addr(11003), Some("http://e3:8081".into()), 100, t0);

        // Edge 1: 100/100 (full), Edge 2: 60/200 (30%), Edge 3: 50/100 (50%)
        reg.heartbeat(EdgeId(1), 100, None, t0);
        reg.heartbeat(EdgeId(2), 60, None, t0);
        reg.heartbeat(EdgeId(3), 50, None, t0);

        let best = reg.select_best_edge().expect("edge 2 has lowest ratio");
        assert_eq!(best.edge_id, EdgeId(2));

        // Fill all edges -> no edge available.
        reg.heartbeat(EdgeId(2), 200, None, t0);
        reg.heartbeat(EdgeId(3), 100, None, t0);
        assert!(reg.select_best_edge().is_none());
    }

    #[test]
    fn scale_out_needed_evaluates_cluster_threshold() {
        let mut reg = EdgeRegistry::new(Duration::from_secs(10));
        let t0 = Instant::now();

        assert!(reg.scale_out_needed(60), "empty cluster needs scale out");

        reg.register(EdgeId(1), addr(11001), None, 100, t0);
        reg.heartbeat(EdgeId(1), 59, None, t0);
        assert!(!reg.scale_out_needed(60));

        reg.heartbeat(EdgeId(1), 60, None, t0);
        assert!(reg.scale_out_needed(60));

        // Adding a second Edge drops utilization from 60% to 30%.
        reg.register(EdgeId(2), addr(11002), None, 100, t0);
        assert!(!reg.scale_out_needed(60));
    }

    #[test]
    fn deregister_removes_edge_and_updates_metrics() {
        let mut reg = EdgeRegistry::new(Duration::from_secs(10));
        let t0 = Instant::now();

        reg.register(EdgeId(7), addr(11007), None, 250, t0);
        assert!(reg.deregister(EdgeId(7)).is_some());
        assert!(reg.deregister(EdgeId(7)).is_none());
        assert!(reg.is_empty());
        assert_eq!(reg.metrics().deregistrations, 1);
    }
}
