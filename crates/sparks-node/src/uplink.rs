use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use sparks_proto::pb;
use tokio::sync::{Notify, mpsc};

use crate::spool::{AckSummary, DEFAULT_SPOOL_CAPACITY, Spool};
use crate::util::lock;

struct Inner {
    spool: Mutex<Spool>,
    wake: Notify,
    events: Mutex<Option<mpsc::Sender<pb::NodeEvent>>>,
    connected: AtomicBool,
}

/// Process-lifetime hand-off between node producers and whichever Core session is currently live.
#[derive(Clone)]
pub struct Uplink {
    inner: Arc<Inner>,
}

impl Uplink {
    pub fn new() -> Self {
        Self::with_capacity(DEFAULT_SPOOL_CAPACITY)
    }

    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            inner: Arc::new(Inner {
                spool: Mutex::new(Spool::new(capacity)),
                wake: Notify::new(),
                events: Mutex::new(None),
                connected: AtomicBool::new(false),
            }),
        }
    }

    pub fn emit(&self, item: pb::telemetry_item::Item) {
        lock(&self.inner.spool).push(pb::TelemetryItem { item: Some(item) });
        self.inner.wake.notify_one();
    }

    pub fn send_event(&self, payload: pb::node_event::Payload) {
        if let Some(tx) = lock(&self.inner.events).as_ref() {
            let _ = tx.try_send(pb::NodeEvent {
                payload: Some(payload),
            });
        }
    }

    pub fn attach(&self, events: mpsc::Sender<pb::NodeEvent>) {
        *lock(&self.inner.events) = Some(events);
        self.inner.connected.store(true, Ordering::Release);
        self.inner.wake.notify_one();
    }

    pub fn detach(&self) {
        self.inner.connected.store(false, Ordering::Release);
        *lock(&self.inner.events) = None;
        lock(&self.inner.spool).requeue_inflight();
    }

    pub fn is_connected(&self) -> bool {
        self.inner.connected.load(Ordering::Acquire)
    }

    pub fn next_batch(&self, node_id: &str, max_items: usize) -> Option<pb::TelemetryBatch> {
        lock(&self.inner.spool).next_batch(node_id, max_items)
    }

    pub fn ack(&self, ack: &pb::TelemetryAck) -> AckSummary {
        let summary = lock(&self.inner.spool).ack(ack);
        self.inner.wake.notify_one();
        summary
    }

    pub fn spool_evictions(&self) -> u64 {
        lock(&self.inner.spool).evictions()
    }

    pub async fn wait_for_work(&self) {
        self.inner.wake.notified().await;
    }
}

impl Default for Uplink {
    fn default() -> Self {
        Self::new()
    }
}
