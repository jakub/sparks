use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::{Value, json};
use sparks_proto::UntrustedRfContent;
use tokio::sync::{broadcast, mpsc, watch};
use uuid::Uuid;

use crate::asr::AsrClient;
use crate::live_audio::LiveAudioHub;
use crate::orbit::{OrbitDetector, TriggerEvent, TriggerKind, WebhookDispatcher, trigger_matches};
use crate::scheduler::{
    CaptureRecord, CoveragePlan, FleetState, Priority, ReceiverInfo, Watch, WatchSpec, WatchStatus,
    band_for_freq,
};
use crate::storage::{
    CaptureRequestRecord, CoverageQuery, CoverageReport, ReceiverIntervalKey, ReceiverTransition,
    SourceClass, Storage, StorageError, TriggerRecord, WatchRecord,
};
use crate::views::UNTRUSTED_NOTICE;

pub const TRIGGER_COOLDOWN: Duration = Duration::from_secs(600);
const SIGHTING_NOTIFY_COALESCE: Duration = Duration::from_millis(1_500);
pub const ASR_QUEUE_DEPTH: usize = 256;
/// Capture grants outlive a Core restart for as long as the in-memory map would have kept them.
pub const CAPTURE_GRANT_TTL: chrono::Duration = chrono::Duration::hours(6);

/// A voice observation whose audio still needs transcription; the worker reloads everything
/// else (audio blob, band, receiver) from Postgres so cold-boot backfill uses the same path.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AsrJob {
    pub observation_id: Uuid,
    pub ts: DateTime<Utc>,
}

pub struct AsrQueue {
    tx: mpsc::Sender<AsrJob>,
    rx: Mutex<Option<mpsc::Receiver<AsrJob>>>,
    in_flight: Mutex<HashSet<Uuid>>,
}

impl AsrQueue {
    fn new(depth: usize) -> Self {
        let (tx, rx) = mpsc::channel(depth);
        Self {
            tx,
            rx: Mutex::new(Some(rx)),
            in_flight: Mutex::new(HashSet::new()),
        }
    }

    /// Queues a job unless it is already queued or running. A full queue leaves the row
    /// `pending` for the periodic backfill instead of blocking ingest.
    pub fn enqueue(&self, job: AsrJob) -> bool {
        {
            let mut set = self.in_flight.lock().unwrap_or_else(|e| e.into_inner());
            if !set.insert(job.observation_id) {
                return false;
            }
        }
        match self.tx.try_send(job) {
            Ok(()) => true,
            Err(err) => {
                tracing::warn!(observation_id = %job.observation_id, error = %err, "asr queue full; leaving clip pending for backfill");
                self.finish(job.observation_id);
                false
            }
        }
    }

    pub fn finish(&self, observation_id: Uuid) {
        self.in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&observation_id);
    }

    pub fn take_receiver(&self) -> Option<mpsc::Receiver<AsrJob>> {
        self.rx.lock().unwrap_or_else(|e| e.into_inner()).take()
    }
}

#[derive(Debug, Clone, Default)]
pub struct FiredTriggers {
    pub triggers: Vec<TriggerRecord>,
    /// Minted before any webhook is built when a matching trigger wants a reflex capture, so the
    /// webhook, the capture and the bundle membership all share one id.
    pub reflex_bundle_id: Option<Uuid>,
}

impl FiredTriggers {
    pub fn wants_reflex_capture(&self) -> bool {
        self.triggers.iter().any(|t| t.reflex_capture)
    }
}

#[derive(Debug, Clone)]
pub struct CoreConfig {
    pub public_url: String,
    pub mcp_token: Option<String>,
    pub node_token: Option<String>,
    pub web_dir: PathBuf,
    pub map_dir: PathBuf,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum StreamEvent {
    FleetChanged {
        reason: String,
        ts: DateTime<Utc>,
    },
    SightingUpdated {
        sighting_id: Uuid,
        kind: String,
        ts: DateTime<Utc>,
    },
    AuditLogged {
        tool: String,
        ok: bool,
        ts: DateTime<Utc>,
    },
}

#[derive(Clone)]
pub struct AppState {
    pub storage: Storage,
    pub fleet: Arc<FleetState>,
    pub orbit: Arc<Mutex<OrbitDetector>>,
    pub webhooks: Arc<WebhookDispatcher>,
    pub asr: Arc<AsrClient>,
    pub config: Arc<CoreConfig>,
    pub watch_lock: Arc<tokio::sync::Mutex<()>>,
    pub asr_queue: Arc<AsrQueue>,
    pub live_audio: Arc<LiveAudioHub>,
    /// Per-receiver interval state & lock; heartbeats that match never reach Postgres, and a slow
    /// Postgres call on one receiver cannot stall control traffic for any other receiver.
    interval_locks: Arc<Mutex<HashMap<String, Arc<tokio::sync::Mutex<IntervalCacheEntry>>>>>,
    cooldowns: Arc<Mutex<HashMap<(Uuid, String), Instant>>>,
    sighting_notify: Arc<Mutex<HashMap<Uuid, Instant>>>,
    events: broadcast::Sender<StreamEvent>,
    shutdown_tx: watch::Sender<bool>,
}

#[derive(Debug, Clone)]
pub struct TriggerContext {
    pub event: &'static str,
    pub source: SourceClass,
    pub observation_id: Option<Uuid>,
    pub reflex_bundle_id: Option<Uuid>,
    pub summary: Value,
    pub untrusted: Vec<UntrustedRfContent>,
    pub dashboard_url: String,
}

pub const INTERVAL_RECONCILE_PERIOD: Duration = Duration::from_secs(30);
const INTERVAL_WRITE_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, Default)]
struct IntervalCacheEntry {
    persisted: Option<ReceiverIntervalKey>,
    /// Postgres may disagree with `persisted`; the next sync writes even when the key matches.
    dirty: bool,
    /// A transition whose write failed, kept with the time it was first seen so a retry after
    /// a Postgres outage closes the old row when the change happened, not when Postgres returned.
    pending: Option<(ReceiverIntervalKey, DateTime<Utc>)>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IntervalReconcileReport {
    pub written: usize,
    pub failed: usize,
    pub orphans_closed: usize,
    pub touched: u64,
}

#[derive(Debug, Clone, Copy, Default)]
struct SyncOutcome {
    written: usize,
    failed: usize,
}

pub fn watch_to_record(watch: &Watch, plan: &CoveragePlan) -> WatchRecord {
    WatchRecord {
        id: watch.id,
        name: watch.name.clone(),
        kind: watch.spec.kind.as_str().to_string(),
        site_tag: watch.spec.site_tag.clone(),
        priority: watch.priority.as_i32(),
        status: watch.status.as_str().to_string(),
        spec: serde_json::to_value(&watch.spec).unwrap_or(Value::Null),
        coverage_plan: serde_json::to_value(plan).unwrap_or(Value::Null),
        created_at: watch.created_at,
        updated_at: Utc::now(),
    }
}

/// The utilization state a receiver snapshot implies. Offline and faulted receivers carry no
/// tuning, so a dongle that drops mid-scan does not split its outage per hop.
pub fn receiver_interval_key(r: &ReceiverInfo) -> ReceiverIntervalKey {
    let untuned = |state| ReceiverIntervalKey {
        state,
        band: None,
        center_freq_hz: None,
        allocation_id: None,
    };
    if !r.connected {
        return untuned("offline");
    }
    if r.status.as_ref().is_some_and(|s| s.hardware_failed) {
        return untuned("usb_down");
    }
    let Some(status) = r.status.as_ref() else {
        return untuned("unsettled");
    };
    let center = (status.center_freq_hz > 0).then_some(status.center_freq_hz);
    ReceiverIntervalKey {
        state: if status.settled {
            "active_settled"
        } else {
            "unsettled"
        },
        band: center.and_then(band_for_freq).map(|nb| nb.tag.to_string()),
        center_freq_hz: center.and_then(|c| i64::try_from(c).ok()),
        allocation_id: Uuid::parse_str(status.active_allocation_id.trim()).ok(),
    }
}

pub fn interval_reason(
    prev: Option<&ReceiverIntervalKey>,
    next: &ReceiverIntervalKey,
) -> &'static str {
    match (prev, next.state) {
        (_, "offline") => "disconnected",
        (_, "usb_down") => "hardware_failed",
        (None, _) => "registered",
        (Some(p), _) if matches!(p.state, "offline" | "usb_down") => "recovered",
        (Some(p), _)
            if p.band != next.band
                || p.center_freq_hz != next.center_freq_hz
                || p.allocation_id != next.allocation_id =>
        {
            "retuned"
        }
        (Some(_), "active_settled") => "settled",
        _ => "unsettled",
    }
}

pub fn record_to_watch(rec: &WatchRecord) -> Option<Watch> {
    Some(Watch {
        id: rec.id,
        name: rec.name.clone(),
        priority: Priority::from_i32(rec.priority)?,
        status: WatchStatus::parse(&rec.status)?,
        spec: serde_json::from_value::<WatchSpec>(rec.spec.clone()).ok()?,
        created_at: rec.created_at,
    })
}

impl AppState {
    pub fn new(
        storage: Storage,
        fleet: Arc<FleetState>,
        orbit: OrbitDetector,
        webhooks: WebhookDispatcher,
        asr: AsrClient,
        config: CoreConfig,
    ) -> Self {
        let (events, _) = broadcast::channel(256);
        let (shutdown_tx, _) = watch::channel(false);
        let live_audio = Arc::new(LiveAudioHub::new(fleet.clone()));
        Self {
            storage,
            fleet,
            orbit: Arc::new(Mutex::new(orbit)),
            webhooks: Arc::new(webhooks),
            asr: Arc::new(asr),
            config: Arc::new(config),
            watch_lock: Arc::new(tokio::sync::Mutex::new(())),
            asr_queue: Arc::new(AsrQueue::new(ASR_QUEUE_DEPTH)),
            live_audio,
            interval_locks: Arc::new(Mutex::new(HashMap::new())),
            cooldowns: Arc::new(Mutex::new(HashMap::new())),
            sighting_notify: Arc::new(Mutex::new(HashMap::new())),
            events,
            shutdown_tx,
        }
    }

    pub fn publish(&self, event: StreamEvent) {
        let _ = self.events.send(event);
    }

    pub fn subscribe(&self) -> broadcast::Receiver<StreamEvent> {
        self.events.subscribe()
    }

    pub fn signal_shutdown(&self) {
        let _ = self.shutdown_tx.send(true);
    }

    pub fn shutdown_rx(&self) -> watch::Receiver<bool> {
        self.shutdown_tx.subscribe()
    }

    pub fn notify_fleet_changed(&self, reason: impl Into<String>) {
        self.publish(StreamEvent::FleetChanged {
            reason: reason.into(),
            ts: Utc::now(),
        });
    }

    pub fn notify_sighting_updated(&self, sighting_id: Uuid, kind: impl Into<String>) {
        let now = Instant::now();
        let mut recent = self
            .sighting_notify
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if recent.len() > 1_024 {
            recent.retain(|_, at| now.duration_since(*at) < SIGHTING_NOTIFY_COALESCE);
        }
        if recent
            .get(&sighting_id)
            .is_some_and(|at| now.duration_since(*at) < SIGHTING_NOTIFY_COALESCE)
        {
            return;
        }
        recent.insert(sighting_id, now);
        drop(recent);
        self.publish(StreamEvent::SightingUpdated {
            sighting_id,
            kind: kind.into(),
            ts: Utc::now(),
        });
    }

    /// Judgments are rare operator writes, so they bypass the ingest coalescing window.
    pub fn notify_sighting_judged(&self, sighting_id: Uuid) {
        self.publish(StreamEvent::SightingUpdated {
            sighting_id,
            kind: "judgment".into(),
            ts: Utc::now(),
        });
    }

    pub async fn record_mcp_audit(
        &self,
        tool_name: &str,
        args_summary: &str,
        ok: bool,
        outcome: &str,
    ) {
        if let Err(err) = self
            .storage
            .insert_mcp_audit(tool_name, args_summary, ok, outcome)
            .await
        {
            tracing::warn!(tool = tool_name, error = %err, "mcp audit insert failed");
        }
        self.publish(StreamEvent::AuditLogged {
            tool: tool_name.to_string(),
            ok,
            ts: Utc::now(),
        });
    }

    fn interval_lock_for(&self, receiver_id: &str) -> Arc<tokio::sync::Mutex<IntervalCacheEntry>> {
        let mut map = self
            .interval_locks
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        map.entry(receiver_id.to_string())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(IntervalCacheEntry::default())))
            .clone()
    }

    /// Persists any receiver state change for `node_id` (every node when `None`). Each receiver
    /// has its own lock so a slow Postgres write on one receiver never blocks control traffic for
    /// the rest of the fleet, and writes are time-bounded so a stalled DB falls back to the
    /// reconciler.
    pub async fn sync_receiver_intervals(&self, node_id: Option<&str>) {
        let (_, receivers) = self.fleet.snapshot();
        let rx_ids: Vec<String> = receivers
            .into_iter()
            .filter(|r| node_id.is_none_or(|n| r.node_id == n))
            .map(|r| r.receiver_id)
            .collect();
        for rx_id in rx_ids {
            let _ = self.sync_single_receiver(&rx_id, false).await;
        }
    }

    async fn sync_single_receiver(&self, receiver_id: &str, force_dirty: bool) -> SyncOutcome {
        let rx_lock = self.interval_lock_for(receiver_id);
        let mut entry = rx_lock.lock().await;
        if force_dirty {
            entry.dirty = true;
        }
        // Read live fleet snapshot INSIDE the per-receiver lock so a disconnect task that lost the
        // race to a reconnect can never write stale `offline` over the newer stream's state.
        let (_, receivers) = self.fleet.snapshot();
        let Some(r) = receivers.into_iter().find(|r| r.receiver_id == receiver_id) else {
            return SyncOutcome::default();
        };
        let now = Utc::now();
        let key = receiver_interval_key(&r);
        if !entry.dirty && entry.pending.is_none() && entry.persisted.as_ref() == Some(&key) {
            return SyncOutcome::default();
        }
        let (at, close_open_at) = match entry.pending.as_ref() {
            Some((pending_key, pending_at)) if *pending_key == key => (*pending_at, None),
            Some((_, pending_at)) => (now, Some(*pending_at)),
            None => (now, None),
        };
        let transition = ReceiverTransition {
            receiver_id: r.receiver_id.clone(),
            node_id: r.node_id.clone(),
            site_tag: r.site_tag.clone(),
            source: crate::ingest::classify_source(&self.fleet, Some(&r.receiver_id)),
            reason: interval_reason(entry.persisted.as_ref(), &key).to_string(),
            usable_bw_hz: (key.state == "active_settled" || key.state == "unsettled")
                .then(|| i32::try_from(r.usable_bw_hz).ok())
                .flatten(),
            key,
        };
        let mut out = SyncOutcome::default();
        match tokio::time::timeout(
            INTERVAL_WRITE_TIMEOUT,
            self.storage
                .record_receiver_transition_with_gap(&transition, at, close_open_at),
        )
        .await
        {
            Ok(Ok(wrote)) => {
                *entry = IntervalCacheEntry {
                    persisted: Some(transition.key),
                    dirty: false,
                    pending: None,
                };
                out.written += usize::from(wrote);
            }
            Ok(Err(err)) => {
                tracing::warn!(receiver_id = %r.receiver_id, error = %err, "receiver interval write failed; reconciler will retry");
                entry.dirty = true;
                if entry.pending.is_none() {
                    entry.pending = Some((transition.key, at));
                }
                out.failed += 1;
            }
            Err(_) => {
                tracing::warn!(receiver_id = %r.receiver_id, "receiver interval write timed out; reconciler will retry");
                entry.dirty = true;
                if entry.pending.is_none() {
                    entry.pending = Some((transition.key, at));
                }
                out.failed += 1;
            }
        }
        out
    }

    /// One reconciler pass: compares every open Postgres row with the live fleet, rewrites the
    /// receivers that disagree (retrying failed writes), moves rows of receivers the fleet no
    /// longer knows to `offline`, then stamps `last_seen_at` on every row that is now confirmed.
    pub async fn reconcile_receiver_intervals(
        &self,
    ) -> Result<IntervalReconcileReport, StorageError> {
        let mut report = IntervalReconcileReport::default();

        let open = self.storage.open_receiver_intervals().await?;
        let open_by_rx: HashMap<&str, &crate::storage::OpenReceiverInterval> =
            open.iter().map(|o| (o.receiver_id.as_str(), o)).collect();
        let (_, receivers) = self.fleet.snapshot();
        for r in &receivers {
            let key = receiver_interval_key(r);
            let disagrees = !open_by_rx
                .get(r.receiver_id.as_str())
                .is_some_and(|o| o.matches(&key));
            let sync = self.sync_single_receiver(&r.receiver_id, disagrees).await;
            report.written += sync.written;
            report.failed += sync.failed;
        }

        let (_, receivers_after) = self.fleet.snapshot();
        let known: HashSet<String> = receivers_after
            .iter()
            .map(|r| r.receiver_id.clone())
            .collect();
        let now = Utc::now();
        for orphan in open
            .iter()
            .filter(|o| !known.contains(&o.receiver_id) && o.state != "offline")
        {
            let rx_lock = self.interval_lock_for(&orphan.receiver_id);
            let _guard = rx_lock.lock().await;
            let (_, live) = self.fleet.snapshot();
            if live.iter().any(|r| r.receiver_id == orphan.receiver_id) {
                continue;
            }
            let transition = ReceiverTransition {
                receiver_id: orphan.receiver_id.clone(),
                node_id: orphan.node_id.clone(),
                site_tag: orphan.site_tag.clone(),
                source: SourceClass::parse(&orphan.source).unwrap_or(SourceClass::Physical),
                key: ReceiverIntervalKey {
                    state: "offline",
                    band: None,
                    center_freq_hz: None,
                    allocation_id: None,
                },
                usable_bw_hz: None,
                reason: "disconnected".into(),
            };
            let at = orphan.last_seen_at.min(now);
            match self
                .storage
                .record_receiver_transition(&transition, at)
                .await
            {
                Ok(wrote) => report.orphans_closed += usize::from(wrote),
                Err(err) => {
                    tracing::warn!(receiver_id = %orphan.receiver_id, error = %err, "orphan receiver interval close failed");
                    report.failed += 1;
                }
            }
        }

        let mut confirmed: Vec<String> = Vec::new();
        for r in &receivers_after {
            let rx_lock = self.interval_lock_for(&r.receiver_id);
            let entry = rx_lock.lock().await;
            if !entry.dirty
                && entry.pending.is_none()
                && entry.persisted.as_ref() == Some(&receiver_interval_key(r))
            {
                confirmed.push(r.receiver_id.clone());
            }
        }
        report.touched = self
            .storage
            .touch_open_receiver_intervals(&confirmed, Utc::now())
            .await?;
        Ok(report)
    }

    /// Runs [`Self::reconcile_receiver_intervals`] every `period` until shutdown.
    pub fn spawn_interval_reconciler(&self, period: Duration) -> tokio::task::JoinHandle<()> {
        let state = self.clone();
        let mut shutdown = self.shutdown_rx();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(period);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = interval.tick() => {}
                    _ = shutdown.wait_for(|&stopped| stopped) => break,
                }
                match state.reconcile_receiver_intervals().await {
                    Ok(r) if r.written > 0 || r.failed > 0 || r.orphans_closed > 0 => {
                        tracing::info!(
                            written = r.written,
                            failed = r.failed,
                            orphans_closed = r.orphans_closed,
                            touched = r.touched,
                            "receiver intervals reconciled"
                        );
                    }
                    Ok(_) => {}
                    Err(err) => tracing::warn!(error = %err, "receiver interval reconcile failed"),
                }
            }
        })
    }

    /// Coverage over stored intervals, listing every fleet receiver even when it has no rows.
    pub async fn coverage(&self, q: &CoverageQuery) -> Result<CoverageReport, StorageError> {
        let (_, receivers) = self.fleet.snapshot();
        let known: Vec<(String, String, String)> = receivers
            .iter()
            .map(|r| {
                (
                    r.receiver_id.clone(),
                    r.site_tag.clone(),
                    crate::ingest::classify_source(&self.fleet, Some(&r.receiver_id))
                        .as_str()
                        .to_string(),
                )
            })
            .collect();
        self.storage.query_coverage(q, &known).await
    }

    pub fn orbit(&self) -> std::sync::MutexGuard<'_, OrbitDetector> {
        self.orbit.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub async fn restore_watches(&self) -> anyhow::Result<usize> {
        let mut n = 0;
        for rec in self.storage.list_watches(false).await? {
            match record_to_watch(&rec) {
                Some(w) => {
                    self.fleet.restore_watch(w);
                    n += 1;
                }
                None => tracing::warn!(watch_id = %rec.id, "skipping watch with unreadable spec"),
            }
        }
        Ok(n)
    }

    /// Loads every persisted birdie mask into the fleet and re-dispatches allocations whose
    /// in-span masks changed. Returns how many receivers were re-dispatched.
    pub async fn reload_birdie_masks(&self) -> Result<usize, StorageError> {
        let mut by_rx: HashMap<String, Vec<sparks_proto::pb::BirdieMask>> = HashMap::new();
        for m in self.storage.list_birdie_masks(None).await? {
            by_rx
                .entry(m.receiver_id)
                .or_default()
                .push(sparks_proto::pb::BirdieMask {
                    freq_hz: m.freq_hz.max(0) as u64,
                    half_bw_hz: m.half_bw_hz.max(0) as u32,
                });
        }
        let outbound = self.fleet.set_birdie_masks(by_rx);
        let dispatched = outbound.len();
        crate::scheduler::dispatch(outbound).await;
        if dispatched > 0 {
            self.notify_fleet_changed("birdie_masks");
        }
        Ok(dispatched)
    }

    /// Persists the in-memory coverage plan of an active watch. The SQL only touches rows still
    /// `active`, so a racing gRPC refresh can never resurrect a paused or stopped watch.
    pub async fn persist_watch_plan(&self, watch_id: Uuid) {
        let Some(ws) = self.fleet.watch(watch_id) else {
            return;
        };
        if ws.watch.status != WatchStatus::Active {
            return;
        }
        let plan = serde_json::to_value(&ws.plan).unwrap_or(Value::Null);
        if let Err(err) = self
            .storage
            .update_watch_plan_if_active(watch_id, &plan)
            .await
        {
            tracing::warn!(%watch_id, error = %err, "failed to persist watch plan");
        }
    }

    /// Mirrors an in-memory capture grant into `capture_requests` so uploads survive a restart
    /// and agents can poll the capture lifecycle.
    /// A grant that cannot be persisted is withdrawn from the fleet, so callers must not
    /// dispatch its command.
    pub async fn persist_capture_grant(
        &self,
        record: &CaptureRecord,
    ) -> Result<(), crate::storage::StorageError> {
        let capture_id = Uuid::parse_str(&record.capture_id).map_err(|_| {
            self.fleet.cancel_capture(&record.capture_id);
            crate::storage::StorageError::Invalid(format!(
                "capture_id '{}' is not a UUID",
                record.capture_id
            ))
        })?;
        let now = Utc::now();
        let row = CaptureRequestRecord {
            capture_id,
            receiver_id: record.receiver_id.clone(),
            site_tag: record.site_tag.clone(),
            source: if record.is_virtual {
                SourceClass::Virtual
            } else {
                SourceClass::Physical
            }
            .as_str()
            .into(),
            band: record.band.clone(),
            freq_hz: i64::try_from(record.freq_hz).unwrap_or(i64::MAX),
            bw_hz: i32::try_from(record.bw_hz).unwrap_or(i32::MAX),
            t0: record.t0,
            t1: record.t1,
            include_spectrogram: record.include_spectrogram,
            include_iq: record.include_iq,
            reflex_bundle_id: record.reflex_bundle_id,
            status: "pending".into(),
            error: None,
            observation_id: None,
            created_at: now,
            updated_at: now,
            expires_at: record.requested_at + CAPTURE_GRANT_TTL,
        };
        self.storage
            .upsert_capture_request(&row)
            .await
            .inspect_err(|_| self.fleet.cancel_capture(&record.capture_id))
    }

    fn cooldown_ok(&self, trigger_id: Uuid, key: &str) -> bool {
        let mut map = self.cooldowns.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        map.retain(|_, at| now.duration_since(*at) < TRIGGER_COOLDOWN);
        let k = (trigger_id, key.to_string());
        if map.contains_key(&k) {
            return false;
        }
        map.insert(k, now);
        true
    }

    /// Fires every enabled trigger that matches `event` and accepts the event's source class.
    pub async fn fire_triggers(
        &self,
        event: &TriggerEvent<'_>,
        ctx: TriggerContext,
    ) -> FiredTriggers {
        let triggers = match self.storage.list_triggers(true).await {
            Ok(t) => t,
            Err(err) => {
                tracing::warn!(error = %err, "could not load triggers");
                return FiredTriggers::default();
            }
        };
        let key = event.dedupe_key();
        let matched: Vec<TriggerRecord> = triggers
            .into_iter()
            .filter(|t| {
                t.accepts_source(ctx.source)
                    && TriggerKind::parse(&t.kind)
                        .is_some_and(|kind| trigger_matches(kind, &t.filter, event))
                    && self.cooldown_ok(t.id, &key)
            })
            .collect();
        let reflex_bundle_id = ctx.reflex_bundle_id.or_else(|| {
            matched
                .iter()
                .any(|t| t.reflex_capture)
                .then(sparks_proto::new_uuid_v7)
        });
        let mut fired = Vec::new();
        for t in matched {
            let payload = json!({
                "event": ctx.event,
                "sent_at": Utc::now(),
                "source": ctx.source,
                "trigger": { "id": t.id, "name": t.name, "kind": t.kind },
                "observation_id": ctx.observation_id,
                "reflex_bundle_id": reflex_bundle_id,
                "dashboard_url": ctx.dashboard_url,
                "summary": ctx.summary,
                "untrusted_rf_content": ctx.untrusted,
                "notice": UNTRUSTED_NOTICE,
            });
            let webhooks = self.webhooks.clone();
            let target = t.webhook_target.clone();
            let event_name = ctx.event;
            tokio::spawn(async move {
                match webhooks.deliver(&target, event_name, &payload).await {
                    Ok(status) => {
                        tracing::info!(target = %target, status, event = event_name, "webhook delivered")
                    }
                    Err(err) => {
                        tracing::warn!(target = %target, error = %err, "webhook delivery failed")
                    }
                }
            });
            fired.push(t);
        }
        FiredTriggers {
            triggers: fired,
            reflex_bundle_id,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scheduler::StatusView;

    fn info(connected: bool, status: Option<StatusView>) -> ReceiverInfo {
        ReceiverInfo {
            receiver_id: "rx1".into(),
            node_id: "node".into(),
            serial: String::new(),
            site_tag: "phx".into(),
            lat: 0.0,
            lon: 0.0,
            tuner_model: String::new(),
            ppm: 0,
            antenna_desc: String::new(),
            antenna_band_gain_db: Default::default(),
            freq_gain_table: vec![],
            freq_merit_table: vec![],
            survey_overload_cells: vec![],
            supported_bands: vec![],
            filters: vec![],
            freq_min_hz: 0,
            freq_max_hz: 0,
            usable_bw_hz: 2_000_000,
            dc_notch_hz: 0,
            bias_t_allowed: false,
            bias_t_enabled: false,
            tuner_bw_hz: 0,
            rtl_agc_enabled: false,
            direct_sampling_mode: 0,
            supported_sample_rates_hz: vec![],
            upconverter_offset_hz: 0,
            is_virtual: false,
            connected,
            state: "dwell",
            status,
            assignment: None,
            cover: None,
            clip_alarm: false,
            last_error: None,
        }
    }

    fn status(center: u64, settled: bool, failed: bool, alloc: &str) -> StatusView {
        StatusView {
            receiver_generation: 1,
            tune_epoch_id: 1,
            active_allocation_id: alloc.into(),
            center_freq_hz: center,
            sample_rate_hz: 2_400_000,
            gain_db: 0.0,
            adc_clip_pct: 0.0,
            noise_floor_dbfs: -40.0,
            settled,
            hold_id: String::new(),
            dropped_samples: 0,
            hardware_failed: failed,
            tuner_freq_hz: None,
            hf_frontend_mode: None,
            epoch_sample_count: 0,
            epoch_adc_rail_count: 0,
            epoch_headroom_p999_db: 0.0,
            quality_epoch_id: 1,
        }
    }

    #[test]
    fn interval_keys_follow_status_and_reasons_explain_changes() {
        let alloc = sparks_proto::new_uuid_v7().to_string();
        let settled =
            receiver_interval_key(&info(true, Some(status(119_200_000, true, false, &alloc))));
        assert_eq!(settled.state, "active_settled");
        assert_eq!(settled.band.as_deref(), Some("airband"));
        assert_eq!(settled.center_freq_hz, Some(119_200_000));
        assert_eq!(
            settled.allocation_id.map(|u| u.to_string()),
            Some(alloc.clone())
        );

        let unsettled =
            receiver_interval_key(&info(true, Some(status(119_200_000, false, false, &alloc))));
        assert_eq!(unsettled.state, "unsettled");
        let no_alloc =
            receiver_interval_key(&info(true, Some(status(119_200_000, true, false, "x"))));
        assert_eq!(
            no_alloc.allocation_id, None,
            "non-UUID allocation ids are dropped"
        );
        let failed =
            receiver_interval_key(&info(true, Some(status(119_200_000, true, true, &alloc))));
        assert_eq!(failed.state, "usb_down");
        assert_eq!(failed.band, None);
        let offline =
            receiver_interval_key(&info(false, Some(status(119_200_000, true, false, &alloc))));
        assert_eq!(offline.state, "offline");
        assert_eq!(receiver_interval_key(&info(true, None)).state, "unsettled");

        let retuned =
            receiver_interval_key(&info(true, Some(status(146_520_000, true, false, &alloc))));
        assert_eq!(retuned.band.as_deref(), Some("2m"));

        assert_eq!(interval_reason(None, &settled), "registered");
        assert_eq!(interval_reason(None, &offline), "disconnected");
        assert_eq!(interval_reason(Some(&settled), &unsettled), "unsettled");
        assert_eq!(interval_reason(Some(&unsettled), &settled), "settled");
        assert_eq!(interval_reason(Some(&settled), &retuned), "retuned");
        assert_eq!(interval_reason(Some(&settled), &failed), "hardware_failed");
        assert_eq!(interval_reason(Some(&failed), &settled), "recovered");
        assert_eq!(interval_reason(Some(&offline), &unsettled), "recovered");
        assert_eq!(interval_reason(Some(&settled), &offline), "disconnected");
    }
}
