use std::collections::{BTreeMap, HashSet, VecDeque};

use sparks_proto::{pb, prost::Message};

pub const DEFAULT_SPOOL_CAPACITY: usize = 4096;
pub const DEFAULT_SPOOL_MAX_BYTES: usize = 64 * 1024 * 1024;
pub const MAX_INFLIGHT_BATCHES: usize = 8;

fn item_bytes(item: &pb::TelemetryItem) -> usize {
    item.encoded_len().max(1)
}

pub fn item_event_id(item: &pb::TelemetryItem) -> &str {
    use pb::telemetry_item::Item;
    match &item.item {
        Some(Item::PsdTile(v)) => &v.event_id,
        Some(Item::VoiceClip(v)) => &v.event_id,
        Some(Item::AdsbFrame(v)) => &v.event_id,
        Some(Item::DecodedPacket(v)) => &v.event_id,
        Some(Item::Gap(v)) => &v.event_id,
        Some(Item::RfHit(v)) => &v.event_id,
        None => "",
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct AckSummary {
    pub committed: usize,
    pub rejected: usize,
    pub requeued: usize,
}

/// Telemetry outbox that survives reconnects: items stay queued until Core acks their batch.
#[derive(Debug)]
pub struct Spool {
    capacity: usize,
    max_bytes: usize,
    queue: VecDeque<pb::TelemetryItem>,
    queued_bytes: usize,
    inflight: BTreeMap<u64, Vec<pb::TelemetryItem>>,
    inflight_bytes: usize,
    next_seq: u64,
    evictions: u64,
    gap: Option<pb::GapEvent>,
}

impl Spool {
    pub fn new(capacity: usize) -> Self {
        Self::with_limits(capacity, DEFAULT_SPOOL_MAX_BYTES)
    }

    pub fn with_limits(capacity: usize, max_bytes: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            max_bytes: max_bytes.max(1),
            queue: VecDeque::new(),
            queued_bytes: 0,
            inflight: BTreeMap::new(),
            inflight_bytes: 0,
            next_seq: 1,
            evictions: 0,
            gap: None,
        }
    }

    pub fn evictions(&self) -> u64 {
        self.evictions
    }

    #[cfg(test)]
    pub fn queued(&self) -> usize {
        self.queue.len()
    }

    #[cfg(test)]
    pub fn queued_bytes(&self) -> usize {
        self.queued_bytes
    }

    #[cfg(test)]
    pub fn inflight_batches(&self) -> usize {
        self.inflight.len()
    }

    fn retained(&self) -> usize {
        self.queue.len() + self.inflight.values().map(Vec::len).sum::<usize>()
    }

    fn retained_bytes(&self) -> usize {
        self.queued_bytes + self.inflight_bytes
    }

    fn record_loss(&mut self, item: &pb::TelemetryItem) {
        self.evictions += 1;
        use pb::telemetry_item::Item;
        let (rx, start, end, count) = match &item.item {
            Some(Item::PsdTile(v)) => (&v.receiver_id, v.ts_unix_ms, v.ts_unix_ms, 1),
            Some(Item::VoiceClip(v)) => (&v.receiver_id, v.start_unix_ms, v.end_unix_ms, 1),
            Some(Item::DecodedPacket(v)) => (&v.receiver_id, v.ts_unix_ms, v.ts_unix_ms, 1),
            Some(Item::AdsbFrame(v)) => (&v.receiver_id, v.ts_unix_ms, v.ts_unix_ms, 1),
            Some(Item::Gap(v)) => (
                &v.receiver_id,
                v.start_unix_ms,
                v.end_unix_ms,
                v.dropped_events.max(1),
            ),
            Some(Item::RfHit(v)) => (&v.receiver_id, v.ts_unix_ms, v.ts_unix_ms, 1),
            None => return,
        };
        let start = if start > 0 {
            start
        } else {
            crate::util::now_unix_ms()
        };
        let gap = self.gap.get_or_insert_with(|| pb::GapEvent {
            event_id: crate::util::event_id(),
            reason: "spool_eviction".into(),
            start_unix_ms: start,
            receiver_id: rx.clone(),
            ..Default::default()
        });
        if gap.receiver_id != *rx {
            gap.receiver_id.clear();
        }
        gap.start_unix_ms = gap.start_unix_ms.min(start);
        gap.end_unix_ms = gap.end_unix_ms.max(end.max(start));
        gap.dropped_events = gap.dropped_events.saturating_add(count);
    }

    pub fn push(&mut self, item: pb::TelemetryItem) {
        let bytes = item_bytes(&item);
        if self.inflight_bytes.saturating_add(bytes) > self.max_bytes
            || self.retained() - self.queue.len() >= self.capacity
        {
            self.record_loss(&item);
            return;
        }
        while (self.retained() >= self.capacity
            || self.retained_bytes().saturating_add(bytes) > self.max_bytes)
            && let Some(old) = self.queue.pop_front()
        {
            self.queued_bytes = self.queued_bytes.saturating_sub(item_bytes(&old));
            self.record_loss(&old);
        }
        self.queued_bytes = self.queued_bytes.saturating_add(bytes);
        self.queue.push_back(item);
    }

    pub fn next_batch(&mut self, node_id: &str, max_items: usize) -> Option<pb::TelemetryBatch> {
        if self.inflight.len() >= MAX_INFLIGHT_BATCHES {
            return None;
        }
        if self.retained() < self.capacity
            && let Some(gap) = &self.gap
        {
            let item = pb::TelemetryItem {
                item: Some(pb::telemetry_item::Item::Gap(gap.clone())),
            };
            let bytes = item_bytes(&item);
            if self.retained_bytes().saturating_add(bytes) <= self.max_bytes {
                self.queued_bytes += bytes;
                self.queue.push_back(item);
                self.gap = None;
            }
        }
        if self.queue.is_empty() {
            return None;
        }
        let take = max_items.max(1).min(self.queue.len());
        let items: Vec<_> = self.queue.drain(..take).collect();
        let batch_bytes: usize = items.iter().map(item_bytes).sum();
        self.queued_bytes = self.queued_bytes.saturating_sub(batch_bytes);
        self.inflight_bytes = self.inflight_bytes.saturating_add(batch_bytes);
        let batch_seq = self.next_seq;
        self.next_seq += 1;
        self.inflight.insert(batch_seq, items.clone());
        Some(pb::TelemetryBatch {
            node_id: node_id.to_string(),
            batch_seq,
            items,
        })
    }

    /// Items Core neither committed nor rejected go back to the queue when the ack carries an error.
    pub fn ack(&mut self, ack: &pb::TelemetryAck) -> AckSummary {
        let Some(batch) = self.inflight.remove(&ack.batch_seq) else {
            return AckSummary::default();
        };
        let batch_bytes: usize = batch.iter().map(item_bytes).sum();
        self.inflight_bytes = self.inflight_bytes.saturating_sub(batch_bytes);
        let settled: HashSet<&str> = ack
            .committed_event_ids
            .iter()
            .chain(&ack.rejected_event_ids)
            .map(String::as_str)
            .collect();
        let mut summary = AckSummary {
            committed: ack.committed_event_ids.len(),
            rejected: ack.rejected_event_ids.len(),
            requeued: 0,
        };
        if ack.error.is_empty() {
            return summary;
        }
        let retry: Vec<_> = batch
            .into_iter()
            .filter(|item| !settled.contains(item_event_id(item)))
            .collect();
        summary.requeued = retry.len();
        for item in retry.into_iter().rev() {
            self.queued_bytes = self.queued_bytes.saturating_add(item_bytes(&item));
            self.queue.push_front(item);
        }
        summary
    }

    pub fn requeue_inflight(&mut self) {
        self.inflight_bytes = 0;
        for (_, batch) in std::mem::take(&mut self.inflight).into_iter().rev() {
            for item in batch.into_iter().rev() {
                self.queued_bytes = self.queued_bytes.saturating_add(item_bytes(&item));
                self.queue.push_front(item);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn gap(id: &str) -> pb::TelemetryItem {
        pb::TelemetryItem {
            item: Some(pb::telemetry_item::Item::Gap(pb::GapEvent {
                event_id: id.into(),
                ..Default::default()
            })),
        }
    }

    fn ids(batch: &pb::TelemetryBatch) -> Vec<&str> {
        batch.items.iter().map(item_event_id).collect()
    }

    #[test]
    fn eviction_drops_oldest_and_counts() {
        let mut spool = Spool::new(3);
        for id in ["a", "b", "c", "d", "e"] {
            spool.push(gap(id));
        }
        assert_eq!(spool.evictions(), 2);
        let batch = spool.next_batch("n", 10).unwrap();
        assert_eq!(ids(&batch), ["c", "d", "e"]);
    }

    #[test]
    fn clean_ack_clears_inflight() {
        let mut spool = Spool::new(8);
        spool.push(gap("a"));
        spool.push(gap("b"));
        let batch = spool.next_batch("n", 10).unwrap();
        assert_eq!(batch.batch_seq, 1);
        assert_eq!(spool.inflight_batches(), 1);
        let summary = spool.ack(&pb::TelemetryAck {
            batch_seq: 1,
            committed_event_ids: vec!["a".into(), "b".into()],
            ..Default::default()
        });
        assert_eq!(summary.committed, 2);
        assert_eq!(spool.inflight_batches(), 0);
        assert_eq!(spool.queued(), 0);
    }

    #[test]
    fn errored_ack_requeues_unsettled_items_in_order() {
        let mut spool = Spool::new(8);
        for id in ["a", "b", "c"] {
            spool.push(gap(id));
        }
        spool.next_batch("n", 3).unwrap();
        spool.push(gap("d"));
        let summary = spool.ack(&pb::TelemetryAck {
            batch_seq: 1,
            committed_event_ids: vec!["a".into()],
            rejected_event_ids: vec!["b".into()],
            error: "db down".into(),
        });
        assert_eq!(summary.requeued, 1);
        let batch = spool.next_batch("n", 10).unwrap();
        assert_eq!(ids(&batch), ["c", "d"]);
    }

    #[test]
    fn reconnect_requeues_inflight_before_new_items() {
        let mut spool = Spool::new(8);
        for id in ["a", "b", "c"] {
            spool.push(gap(id));
        }
        spool.next_batch("n", 1).unwrap();
        spool.next_batch("n", 1).unwrap();
        spool.requeue_inflight();
        assert_eq!(spool.inflight_batches(), 0);
        let batch = spool.next_batch("n", 10).unwrap();
        assert_eq!(ids(&batch), ["a", "b", "c"]);
    }

    #[test]
    fn inflight_window_is_bounded() {
        let mut spool = Spool::new(64);
        for i in 0..32 {
            spool.push(gap(&i.to_string()));
        }
        let mut sent = 0;
        while spool.next_batch("n", 1).is_some() {
            sent += 1;
        }
        assert_eq!(sent, MAX_INFLIGHT_BATCHES);
    }

    #[test]
    fn byte_limit_evicts_large_items_and_tracks_bytes() {
        let mut spool = Spool::with_limits(1024, 1_500);
        let clip = |id: &str, bytes: usize| pb::TelemetryItem {
            item: Some(pb::telemetry_item::Item::VoiceClip(pb::VoiceClipEvent {
                event_id: id.into(),
                audio_bytes: vec![0x55; bytes],
                ..Default::default()
            })),
        };
        spool.push(clip("a", 600));
        spool.push(clip("b", 600));
        assert_eq!(spool.queued(), 2);
        assert_eq!(spool.evictions(), 0);
        // Pushing a third 600-byte clip exceeds the 1500-byte budget and evicts "a".
        spool.push(clip("c", 600));
        assert_eq!(spool.evictions(), 1);
        assert_eq!(spool.queued(), 2);
        assert!(spool.queued_bytes() <= 1_500);
        let batch = spool.next_batch("n", 10).unwrap();
        assert_eq!(ids(&batch)[..2], ["b", "c"]);
        assert!(
            matches!(&batch.items[2].item, Some(pb::telemetry_item::Item::Gap(g)) if g.dropped_events == 1)
        );
        spool.push(clip("too-large", 900));
        assert_eq!(spool.evictions(), 2);
        assert!(spool.retained_bytes() <= 1500);
        assert_eq!(spool.queued(), 0);
        spool.ack(&pb::TelemetryAck {
            batch_seq: batch.batch_seq,
            committed_event_ids: ids(&batch).into_iter().map(str::to_owned).collect(),
            ..Default::default()
        });
        let summary = spool.next_batch("n", 10).unwrap();
        assert!(
            matches!(&summary.items[0].item,Some(pb::telemetry_item::Item::Gap(g)) if g.reason == "spool_eviction" && g.dropped_events == 1)
        );
        assert_eq!(spool.queued_bytes(), 0);
    }
}
