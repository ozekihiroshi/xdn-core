//! Zero-copy-friendly stream fanout routing table (pure Sans I/O).

use std::collections::{HashMap, HashSet};

use bytes::Bytes;

use crate::pli::{EdgeId, StreamId, ViewerId};

/// Destination subscribed to a stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Target {
    LocalViewer(ViewerId),
    DownstreamEdge(EdgeId),
}

impl Target {
    pub const fn local_viewer(id: u64) -> Self {
        Self::LocalViewer(ViewerId(id))
    }

    pub const fn downstream_edge(id: u32) -> Self {
        Self::DownstreamEdge(EdgeId(id))
    }
}

/// Maps each active `StreamId` to its subscribed local viewers and downstream Edges.
#[derive(Debug, Default)]
pub struct ForwardTable {
    routes: HashMap<StreamId, HashSet<Target>>,
}

impl ForwardTable {
    pub fn new() -> Self {
        Self::default()
    }

    /// Subscribe `target` to `stream`. Returns `true` if newly inserted.
    pub fn subscribe(&mut self, stream: StreamId, target: Target) -> bool {
        self.routes.entry(stream).or_default().insert(target)
    }

    /// Unsubscribe `target` from `stream`. Removes empty stream buckets automatically.
    pub fn unsubscribe(&mut self, stream: StreamId, target: Target) -> bool {
        let Some(set) = self.routes.get_mut(&stream) else {
            return false;
        };
        let removed = set.remove(&target);
        if set.is_empty() {
            self.routes.remove(&stream);
        }
        removed
    }

    /// Remove `target` from all streams (e.g. on disconnect). Returns count of removed routes.
    pub fn remove_target_from_all(&mut self, target: Target) -> usize {
        let mut removed = 0usize;
        self.routes.retain(|_, set| {
            if set.remove(&target) {
                removed += 1;
            }
            !set.is_empty()
        });
        removed
    }

    /// Remove an entire stream and return how many targets were subscribed.
    pub fn remove_stream(&mut self, stream: StreamId) -> usize {
        self.routes.remove(&stream).map_or(0, |set| set.len())
    }

    /// Fan out `payload` to all subscribed targets by cloning only the `Bytes` refcount.
    pub fn fanout(&self, stream: StreamId, payload: &Bytes) -> Vec<(Target, Bytes)> {
        let Some(targets) = self.routes.get(&stream) else {
            return Vec::new();
        };
        targets
            .iter()
            .map(|&target| (target, payload.clone()))
            .collect()
    }

    /// Allocation-free hot-path fanout invoking `f(target, payload.clone())` per subscriber.
    pub fn fanout_each<F>(&self, stream: StreamId, payload: &Bytes, mut f: F)
    where
        F: FnMut(Target, Bytes),
    {
        let Some(targets) = self.routes.get(&stream) else {
            return;
        };
        for &target in targets {
            f(target, payload.clone());
        }
    }

    pub fn active_streams(&self) -> usize {
        self.routes.len()
    }

    pub fn active_targets(&self) -> usize {
        self.routes.values().map(HashSet::len).sum()
    }

    pub fn target_count(&self, stream: StreamId) -> usize {
        self.routes.get(&stream).map_or(0, HashSet::len)
    }

    pub fn streams(&self) -> impl Iterator<Item = StreamId> + '_ {
        self.routes.keys().copied()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subscribe_and_fanout_shares_underlying_bytes_buffer() {
        let mut table = ForwardTable::new();
        let s = StreamId(1);
        let v1 = Target::local_viewer(101);
        let v2 = Target::local_viewer(102);
        let e1 = Target::downstream_edge(1);

        assert!(table.subscribe(s, v1));
        assert!(!table.subscribe(s, v1)); // duplicate
        assert!(table.subscribe(s, v2));
        assert!(table.subscribe(s, e1));

        let payload = Bytes::from(vec![0xAB; 1024]);
        let ptr = payload.as_ptr();

        let deliveries = table.fanout(s, &payload);
        assert_eq!(deliveries.len(), 3);
        for (_, shared) in &deliveries {
            assert_eq!(shared.as_ptr(), ptr, "Bytes clone must be zero-copy");
            assert_eq!(shared.len(), 1024);
        }
    }

    #[test]
    fn unsubscribe_removes_empty_stream_entry() {
        let mut table = ForwardTable::new();
        let s = StreamId(5);
        let v = Target::local_viewer(1);

        table.subscribe(s, v);
        assert_eq!(table.active_streams(), 1);
        assert_eq!(table.active_targets(), 1);

        assert!(table.unsubscribe(s, v));
        assert!(!table.unsubscribe(s, v));
        assert_eq!(table.active_streams(), 0);
        assert_eq!(table.active_targets(), 0);
    }

    #[test]
    fn remove_target_from_all_cleans_up_multiple_streams() {
        let mut table = ForwardTable::new();
        let e = Target::downstream_edge(7);
        let v = Target::local_viewer(9);

        table.subscribe(StreamId(1), e);
        table.subscribe(StreamId(2), e);
        table.subscribe(StreamId(2), v);

        assert_eq!(table.remove_target_from_all(e), 2);
        assert_eq!(table.active_streams(), 1);
        assert_eq!(table.target_count(StreamId(1)), 0);
        assert_eq!(table.target_count(StreamId(2)), 1);
    }

    #[test]
    fn fanout_unknown_stream_returns_empty() {
        let table = ForwardTable::new();
        let payload = Bytes::from_static(b"hello");
        assert!(table.fanout(StreamId(999), &payload).is_empty());
    }

    #[test]
    fn fanout_each_delivers_to_all_targets_without_vec() {
        let mut table = ForwardTable::new();
        let s = StreamId(10);
        table.subscribe(s, Target::local_viewer(1));
        table.subscribe(s, Target::local_viewer(2));

        let payload = Bytes::from_static(b"frame");
        let mut seen = HashSet::new();
        table.fanout_each(s, &payload, |target, data| {
            assert_eq!(data, payload);
            seen.insert(target);
        });

        assert_eq!(seen.len(), 2);
        assert!(seen.contains(&Target::local_viewer(1)));
        assert!(seen.contains(&Target::local_viewer(2)));
    }
}
