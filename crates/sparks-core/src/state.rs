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
use crate::orbit::{OrbitDetector, TriggerEvent, TriggerKind, WebhookDispatcher, trigger_matches};
use crate::scheduler::{
    CaptureRecord, CoveragePlan, FleetState, Priority, Watch, WatchSpec, WatchStatus,
};
use crate::storage::{CaptureRequestRecord, SourceClass, Storage, TriggerRecord, WatchRecord};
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
        Self {
            storage,
            fleet,
            orbit: Arc::new(Mutex::new(orbit)),
            webhooks: Arc::new(webhooks),
            asr: Arc::new(asr),
            config: Arc::new(config),
            watch_lock: Arc::new(tokio::sync::Mutex::new(())),
            asr_queue: Arc::new(AsrQueue::new(ASR_QUEUE_DEPTH)),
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
