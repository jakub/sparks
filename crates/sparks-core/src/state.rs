use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::{Value, json};
use sparks_proto::UntrustedRfContent;
use tokio::sync::{broadcast, watch};
use uuid::Uuid;

use crate::asr::AsrClient;
use crate::orbit::{OrbitDetector, TriggerEvent, TriggerKind, WebhookDispatcher, trigger_matches};
use crate::scheduler::{CoveragePlan, FleetState, Priority, Watch, WatchSpec, WatchStatus};
use crate::storage::{Storage, TriggerRecord, WatchRecord};
use crate::views::UNTRUSTED_NOTICE;

pub const TRIGGER_COOLDOWN: Duration = Duration::from_secs(600);
const SIGHTING_NOTIFY_COALESCE: Duration = Duration::from_millis(1_500);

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
    cooldowns: Arc<Mutex<HashMap<(Uuid, String), Instant>>>,
    sighting_notify: Arc<Mutex<HashMap<Uuid, Instant>>>,
    events: broadcast::Sender<StreamEvent>,
    shutdown_tx: watch::Sender<bool>,
}

#[derive(Debug, Clone)]
pub struct TriggerContext {
    pub event: &'static str,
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

    pub async fn persist_watch_plan(&self, watch_id: Uuid) {
        let Some(ws) = self.fleet.watch(watch_id) else {
            return;
        };
        if let Err(err) = self
            .storage
            .update_watch(&watch_to_record(&ws.watch, &ws.plan))
            .await
        {
            tracing::warn!(%watch_id, error = %err, "failed to persist watch plan");
        }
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

    pub async fn fire_triggers(
        &self,
        event: &TriggerEvent<'_>,
        ctx: TriggerContext,
    ) -> Vec<TriggerRecord> {
        let triggers = match self.storage.list_triggers(true).await {
            Ok(t) => t,
            Err(err) => {
                tracing::warn!(error = %err, "could not load triggers");
                return Vec::new();
            }
        };
        let key = event.dedupe_key();
        let mut fired = Vec::new();
        for t in triggers {
            let Some(kind) = TriggerKind::parse(&t.kind) else {
                continue;
            };
            if !trigger_matches(kind, &t.filter, event) || !self.cooldown_ok(t.id, &key) {
                continue;
            }
            let payload = json!({
                "event": ctx.event,
                "sent_at": Utc::now(),
                "trigger": { "id": t.id, "name": t.name, "kind": t.kind },
                "observation_id": ctx.observation_id,
                "reflex_bundle_id": ctx.reflex_bundle_id,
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
        fired
    }
}
