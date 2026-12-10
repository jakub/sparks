//! Milestone 6E against Postgres: the identification cascade, decoder labels, SigMF snippets for
//! unknown emissions and cueing, each through the ingest path a node's telemetry takes.

use std::sync::Arc;

use chrono::Utc;
use sparks_core::asr::AsrClient;
use sparks_core::emissions::EmissionStatus;
use sparks_core::ingest::Ingestor;
use sparks_core::orbit::{OrbitConfig, OrbitDetector, WebhookDispatcher};
use sparks_core::scheduler::FleetState;
use sparks_core::state::{AppState, CoreConfig};
use sparks_core::storage::{BlobStore, Storage};
use sparks_proto::{BandPolicy, pb};
use sqlx::postgres::{PgPool, PgPoolOptions};
use tokio::sync::mpsc;
use uuid::Uuid;

struct TestDb {
    admin: PgPool,
    name: String,
    blobs: std::path::PathBuf,
    storage: Storage,
}

impl TestDb {
    async fn drop_db(self) {
        self.storage.pool().close().await;
        let _ = sqlx::raw_sql(&format!("DROP DATABASE IF EXISTS {}", self.name))
            .execute(&self.admin)
            .await;
        let _ = std::fs::remove_dir_all(&self.blobs);
    }
}

async fn fresh_db() -> Option<TestDb> {
    let Ok(admin_url) = std::env::var("SPARKS_TEST_DATABASE_URL") else {
        eprintln!("SPARKS_TEST_DATABASE_URL unset; skipping Postgres test");
        return None;
    };
    let admin = PgPool::connect(&admin_url).await.expect("admin connect");
    let name = format!("sparks_cap_{}", Uuid::now_v7().simple());
    sqlx::raw_sql(&format!("CREATE DATABASE {name}"))
        .execute(&admin)
        .await
        .expect("create db");
    let (base, _) = admin_url.rsplit_once('/').expect("url has a database path");
    let pool = PgPoolOptions::new()
        .max_connections(8)
        .connect(&format!("{base}/{name}"))
        .await
        .expect("db connect");
    let blobs = std::env::temp_dir().join(format!("sparks-cap-{name}"));
    let storage = Storage::new(pool, BlobStore::new(&blobs));
    storage.migrate().await.expect("migrate");
    Some(TestDb {
        admin,
        name,
        blobs,
        storage,
    })
}

fn app_state(storage: &Storage) -> AppState {
    AppState::new(
        storage.clone(),
        Arc::new(FleetState::new(BandPolicy::default_rx_only())),
        OrbitDetector::new(OrbitConfig::default()),
        WebhookDispatcher::new(Default::default()).unwrap(),
        AsrClient::new(None),
        CoreConfig {
            public_url: "http://127.0.0.1:8080".into(),
            mcp_token: None,
            node_token: None,
            web_dir: std::env::temp_dir().join("sparks-no-web"),
            map_dir: std::env::temp_dir().join("sparks-no-maps"),
        },
    )
}

fn caps(id: &str) -> pb::ReceiverCapabilities {
    pb::ReceiverCapabilities {
        receiver_id: id.into(),
        node_id: "node-1".into(),
        site_tag: "phx".into(),
        freq_min_hz: 24_000_000,
        freq_max_hz: 1_766_000_000,
        usable_bw_hz: 2_000_000,
        supported_sample_rates_hz: vec![2_400_000],
        ..Default::default()
    }
}

/// Connects one node with `receivers`, each settled on `center_hz`.
fn connect(
    fleet: &FleetState,
    receivers: &[&str],
    center_hz: u64,
) -> mpsc::Receiver<pb::ControlCommand> {
    let (tx, rx) = mpsc::channel(256);
    fleet.connect_node(
        &pb::ReceiverSnapshot {
            node_id: "node-1".into(),
            site_tag: "phx".into(),
            receivers: receivers.iter().map(|id| caps(id)).collect(),
            statuses: receivers
                .iter()
                .map(|id| pb::ReceiverStatus {
                    receiver_id: (*id).into(),
                    receiver_generation: 1,
                    center_freq_hz: center_hz,
                    sample_rate_hz: 2_400_000,
                    settled: true,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        },
        tx,
    );
    rx
}

fn rf_hit(receiver: &str, freq_hz: u64, ts_ms: i64, hint: &str) -> pb::TelemetryItem {
    pb::TelemetryItem {
        item: Some(pb::telemetry_item::Item::RfHit(pb::RfHitEvent {
            event_id: Uuid::now_v7().to_string(),
            ts_unix_ms: ts_ms,
            receiver_id: receiver.into(),
            site_tag: "phx".into(),
            freq_hz,
            bw_hz: 4_688,
            peak_power_dbfs: -38.0,
            snr_db: 21.0,
            duration_ms: 360,
            tune_epoch_id: 7,
            modulation_hint: hint.into(),
            confidence: 0.6,
            is_burst: true,
            ..Default::default()
        })),
    }
}

fn rtl433_packet(receiver: &str, freq_hz: u64, ts_ms: i64) -> pb::TelemetryItem {
    pb::TelemetryItem {
        item: Some(pb::telemetry_item::Item::DecodedPacket(
            pb::DecodedPacketEvent {
                event_id: Uuid::now_v7().to_string(),
                ts_unix_ms: ts_ms,
                receiver_id: receiver.into(),
                site_tag: "phx".into(),
                freq_hz,
                bw_hz: 4_688,
                kind: "ism".into(),
                decoder: "rtl_433".into(),
                untrusted_text: "Generic-Remote id 23100".into(),
                payload_json: r#"{"model":"Generic-Remote","id":23100,"cmd":129}"#.into(),
                ..Default::default()
            },
        )),
    }
}

/// The emission the ledger holds at `freq_hz`.
fn emission_at(state: &AppState, freq_hz: u64) -> sparks_core::emissions::EmissionRecord {
    state
        .fleet
        .emissions(usize::MAX)
        .into_iter()
        .find(|e| e.freq_hz.abs_diff(freq_hz) <= 5_000)
        .unwrap_or_else(|| panic!("an emission at {freq_hz}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_rtl433_decode_names_the_burst_s_emission_and_the_name_survives_a_restart() {
    let Some(db) = fresh_db().await else { return };
    let state = app_state(&db.storage);
    let _commands = connect(&state.fleet, &["rx-ism"], 315_250_000);
    let ingest = Ingestor::new(state.clone());
    let t0 = Utc::now().timestamp_millis() - 10_000;

    ingest
        .process_item(rf_hit("rx-ism", 315_000_000, t0, "OOK/ASK"))
        .await
        .unwrap();
    let before = emission_at(&state, 315_000_000);
    assert_eq!(before.status, EmissionStatus::Unknown);

    ingest
        .process_item(rtl433_packet("rx-ism", 315_000_000, t0 + 400))
        .await
        .unwrap();
    let after = emission_at(&state, 315_000_000);
    assert_eq!(after.id, before.id, "the packet joins the burst's emission");
    assert_eq!(after.status, EmissionStatus::Identified);
    assert_eq!(after.identity_source, "decoder");
    assert_eq!(after.identity_label, "rtl_433 Generic-Remote");
    assert!(
        state
            .fleet
            .unknown_emissions(usize::MAX)
            .iter()
            .all(|c| !c.emission_ids.contains(&after.id))
    );

    let restored = db.storage.load_emissions(100).await.unwrap();
    let row = restored
        .iter()
        .find(|e| e.id == after.id)
        .expect("the emission is saved");
    assert_eq!(row.status, EmissionStatus::Identified);
    assert_eq!(row.identity_label, "rtl_433 Generic-Remote");
    assert_eq!(row.identity_source, "decoder");

    db.drop_db().await;
}
