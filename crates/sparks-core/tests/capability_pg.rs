//! Milestone 6E against Postgres: the identification cascade, decoder labels, SigMF snippets for
//! unknown emissions and cueing, each through the ingest path a node's telemetry takes.

use std::sync::Arc;

use std::time::Duration;

use chrono::Utc;
use serde_json::{Value, json};
use sparks_core::asr::AsrClient;
use sparks_core::emissions::EmissionStatus;
use sparks_core::grpc::NodeControlService;
use sparks_core::ingest::Ingestor;
use sparks_core::mcp::{RpcRequest, handle_rpc};
use sparks_core::orbit::{OrbitConfig, OrbitDetector, WebhookDispatcher};
use sparks_core::scheduler::FleetState;
use sparks_core::state::{AppState, CoreConfig};
use sparks_core::storage::{
    BlobStore, EmitterRef, JudgmentInput, NewObservation, SourceClass, Storage,
};
use sparks_proto::pb::node_control_client::NodeControlClient;
use sparks_proto::{BandPolicy, pb};
use sqlx::postgres::{PgPool, PgPoolOptions};
use tokio::sync::mpsc;
use tokio_stream::wrappers::TcpListenerStream;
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

async fn serve(state: &AppState) -> (String, NodeControlClient<tonic::transport::Channel>) {
    let http = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http.local_addr().unwrap();
    let router = sparks_core::http_api::router(state.clone());
    tokio::spawn(async move { axum::serve(http, router).await.unwrap() });
    let grpc = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_addr = grpc.local_addr().unwrap();
    let svc = NodeControlService::new(state.clone()).into_server();
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(svc)
            .serve_with_incoming(TcpListenerStream::new(grpc))
            .await
            .unwrap()
    });
    let client = NodeControlClient::connect(format!("http://{grpc_addr}"))
        .await
        .unwrap();
    (format!("http://{http_addr}"), client)
}

/// The capture requests the node has been sent so far.
async fn capture_requests(rx: &mut mpsc::Receiver<pb::ControlCommand>) -> Vec<pb::CaptureRequest> {
    let mut out = Vec::new();
    while let Ok(Some(cmd)) = tokio::time::timeout(Duration::from_millis(300), rx.recv()).await {
        if let Some(pb::control_command::Payload::CaptureRequest(req)) = cmd.payload {
            out.push(req);
        }
    }
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unknown_emission_keeps_a_sigmf_snippet_readable_over_http_and_mcp() {
    let Some(db) = fresh_db().await else { return };
    let state = app_state(&db.storage);
    let mut commands = connect(&state.fleet, &["rx-1"], 162_500_000);
    let ingest = Ingestor::new(state.clone());
    let (http, mut grpc) = serve(&state).await;
    let t0 = Utc::now().timestamp_millis() - 8_000;

    ingest
        .process_item(rf_hit("rx-1", 162_719_000, t0, "CW/Carrier"))
        .await
        .unwrap();
    let emission = emission_at(&state, 162_719_000);
    assert_eq!(emission.status, EmissionStatus::Unknown);
    let asked = capture_requests(&mut commands).await;
    assert_eq!(asked.len(), 1, "{asked:?}");
    let req = &asked[0];
    assert!(
        req.snippet && req.include_iq && !req.include_spectrogram,
        "{req:?}"
    );
    assert_eq!(req.receiver_id, "rx-1");
    assert!(req.t0_unix_ms < t0 && req.t1_unix_ms > t0 + 360, "{req:?}");

    ingest
        .process_item(rf_hit("rx-1", 162_719_000, t0 + 1_000, "CW/Carrier"))
        .await
        .unwrap();
    assert!(
        capture_requests(&mut commands).await.is_empty(),
        "one snippet per emission while it is pending"
    );
    let pending: Value = reqwest::get(format!("{http}/api/v1/emissions/{}/snippet", emission.id))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(pending["status"], "pending", "{pending}");
    assert_eq!(
        reqwest::get(format!(
            "{http}/api/v1/emissions/{}/snippet.sigmf-data",
            emission.id
        ))
        .await
        .unwrap()
        .status(),
        404
    );

    let iq: Vec<u8> = (0..9_600u32).map(|i| (i * 7 % 251) as u8).collect();
    let node_meta = json!({
        "partial_coverage": false,
        "sigmf_meta": {
            "global": {"core:datatype": "cu8", "core:sample_rate": 48_000, "core:version": "1.2.0"},
            "captures": [{"core:sample_start": 0, "core:frequency": 162_719_000u64}],
            "annotations": [{"core:sample_start": 0, "core:sample_count": 4_800}],
        },
    });
    let receipt = grpc
        .upload_artifact(tokio_stream::iter(vec![pb::ArtifactChunk {
            capture_id: req.capture_id.clone(),
            receiver_id: "rx-1".into(),
            site_tag: "phx".into(),
            artifact_name: "iq.cu8".into(),
            content_type: "application/octet-stream".into(),
            chunk_index: 0,
            is_last: true,
            data: iq.clone(),
            metadata_json: node_meta.to_string(),
        }]))
        .await
        .unwrap()
        .into_inner();
    assert!(receipt.error.is_empty(), "{receipt:?}");

    let view: Value = reqwest::get(format!("{http}/api/v1/emissions/{}/snippet", emission.id))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(view["status"], "complete", "{view}");
    let annotation = &view["sigmf_meta"]["annotations"][0];
    assert_eq!(annotation["sparks:emission_id"], json!(emission.id));
    assert_eq!(annotation["sparks:status"], "unknown");
    assert_eq!(annotation["core:label"], "CW/Carrier");
    let meta: Value = reqwest::get(format!(
        "{http}/api/v1/emissions/{}/snippet.sigmf-meta",
        emission.id
    ))
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    assert_eq!(meta, view["sigmf_meta"]);
    let data = reqwest::get(format!(
        "{http}/api/v1/emissions/{}/snippet.sigmf-data",
        emission.id
    ))
    .await
    .unwrap()
    .bytes()
    .await
    .unwrap();
    assert_eq!(data.as_ref(), iq.as_slice());

    let read = handle_rpc(
        &state,
        RpcRequest {
            jsonrpc: "2.0".into(),
            id: Some(json!(1)),
            method: "resources/read".into(),
            params: json!({"uri": format!("sparks://emissions/{}/sigmf", emission.id)}),
        },
    )
    .await
    .unwrap();
    let body: Value =
        serde_json::from_str(read["result"]["contents"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(body["sigmf_meta"], view["sigmf_meta"]);
    assert!(
        body["sigmf_data_url"]
            .as_str()
            .unwrap()
            .ends_with(view["sigmf_data_key"].as_str().unwrap())
    );

    let mut replayed = rf_hit("phx-corpus-01", 433_500_000, t0, "OOK/ASK");
    if let Some(pb::telemetry_item::Item::RfHit(h)) = &mut replayed.item {
        h.replay = true;
    }
    ingest.process_item(replayed).await.unwrap();
    assert!(
        capture_requests(&mut commands).await.is_empty(),
        "a replayed recording has no ring to rewind"
    );

    db.drop_db().await;
}

/// The cues the node has been sent so far: each cued receiver and its hold.
async fn cues(rx: &mut mpsc::Receiver<pb::ControlCommand>) -> Vec<(String, String, u64)> {
    let mut out = Vec::new();
    while let Ok(Some(cmd)) = tokio::time::timeout(Duration::from_millis(300), rx.recv()).await {
        if let Some(pb::control_command::Payload::ApplyAllocation(apply)) = cmd.payload
            && let Some(alloc) = apply.allocation
            && alloc.hold_id.starts_with("cue-")
        {
            out.push((alloc.receiver_id, alloc.hold_id, alloc.center_freq_hz));
        }
    }
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recurring_unknown_found_while_searching_cues_a_free_receiver_once() {
    let Some(db) = fresh_db().await else { return };
    let state = app_state(&db.storage);
    let mut commands = connect(&state.fleet, &["rx-search", "rx-free"], 162_500_000);
    let ingest = Ingestor::new(state.clone());
    let t0 = Utc::now().timestamp_millis() - 9_000;

    let mut watched = rf_hit("rx-search", 147_000_000, t0, "CW/Carrier");
    if let Some(pb::telemetry_item::Item::RfHit(h)) = &mut watched.item {
        h.watch_id = Uuid::now_v7().to_string();
    }
    for k in 0..3 {
        let mut hit = watched.clone();
        if let Some(pb::telemetry_item::Item::RfHit(h)) = &mut hit.item {
            h.event_id = Uuid::now_v7().to_string();
            h.ts_unix_ms = t0 + k * 1_000;
        }
        ingest.process_item(hit).await.unwrap();
    }
    assert!(
        cues(&mut commands).await.is_empty(),
        "a receiver already dwelling for a watch needs no cue"
    );

    ingest
        .process_item(rf_hit("rx-search", 162_719_000, t0, "CW/Carrier"))
        .await
        .unwrap();
    assert!(
        cues(&mut commands).await.is_empty(),
        "a one-off detection cues nothing"
    );
    ingest
        .process_item(rf_hit("rx-search", 162_719_000, t0 + 1_000, "CW/Carrier"))
        .await
        .unwrap();
    let cued = cues(&mut commands).await;
    assert_eq!(cued.len(), 1, "{cued:?}");
    let emission = emission_at(&state, 162_719_000);
    assert_eq!(cued[0].2, emission.freq_hz);

    ingest
        .process_item(rf_hit("rx-search", 162_719_000, t0 + 2_000, "CW/Carrier"))
        .await
        .unwrap();
    assert!(
        cues(&mut commands).await.is_empty(),
        "one cue per emission per cooldown"
    );

    db.drop_db().await;
}

fn event_id(item: &pb::TelemetryItem) -> Uuid {
    match &item.item {
        Some(pb::telemetry_item::Item::RfHit(h)) => h.event_id.parse().unwrap(),
        Some(pb::telemetry_item::Item::DecodedPacket(p)) => p.event_id.parse().unwrap(),
        other => panic!("no event id in {other:?}"),
    }
}

fn replayed(mut item: pb::TelemetryItem) -> pb::TelemetryItem {
    match &mut item.item {
        Some(pb::telemetry_item::Item::RfHit(h)) => h.replay = true,
        Some(pb::telemetry_item::Item::DecodedPacket(p)) => {
            let mut payload: Value = serde_json::from_str(&p.payload_json).unwrap();
            payload["source"] = json!("corpus_replay");
            p.payload_json = payload.to_string();
        }
        other => panic!("not replayable: {other:?}"),
    }
    item
}

/// Records an operator judgment naming `observation_ids` as `name`, the way `record_judgment`
/// does: the judgment rows first, then the emissions they are linked to.
async fn judge(state: &AppState, observation_ids: &[Uuid], name: &str) {
    state
        .storage
        .record_judgment(&JudgmentInput {
            observation_ids: observation_ids.to_vec(),
            emitter: EmitterRef::New {
                name: name.into(),
                kind: "device".into(),
                site_tag: None,
                notes: String::new(),
            },
            origin: "human".into(),
            confidence: 0.9,
            rationale: "heard it key up".into(),
            supersedes_judgment_id: None,
        })
        .await
        .unwrap();
    sparks_core::ingest::judge_linked_emissions(state, observation_ids, name)
        .await
        .unwrap();
}

async fn stored(storage: &Storage, id: Uuid) -> sparks_core::emissions::EmissionRecord {
    storage
        .load_emissions(2_048)
        .await
        .unwrap()
        .into_iter()
        .find(|e| e.id == id)
        .expect("the emission is saved")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_corpus_replay_packet_never_names_a_physical_emission() {
    let Some(db) = fresh_db().await else { return };
    let state = app_state(&db.storage);
    let _commands = connect(&state.fleet, &["rx-ism"], 433_920_000);
    let ingest = Ingestor::new(state.clone());
    let t0 = Utc::now().timestamp_millis() - 10_000;

    ingest
        .process_item(replayed(rf_hit("rx-ism", 433_940_000, t0, "OOK/ASK")))
        .await
        .unwrap();
    ingest
        .process_item(replayed(rtl433_packet("rx-ism", 433_940_000, t0 + 300)))
        .await
        .unwrap();

    let rows = db.storage.load_emissions(100).await.unwrap();
    assert!(
        rows.iter().all(|e| e.source != SourceClass::Physical),
        "{rows:?}"
    );
    let replay = rows
        .iter()
        .find(|e| e.source == SourceClass::Replay)
        .unwrap();
    assert_eq!(
        rows.len(),
        1,
        "the packet names the replayed hit's emission"
    );
    assert_eq!(replay.identity_label, "rtl_433 Generic-Remote");

    db.drop_db().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_redelivered_packet_counts_once_after_it_leaves_the_ledger_list() {
    let Some(db) = fresh_db().await else { return };
    let state = app_state(&db.storage);
    let _commands = connect(&state.fleet, &["rx-ism"], 433_920_000);
    let ingest = Ingestor::new(state.clone());
    let t0 = Utc::now().timestamp_millis() - 60_000;

    let packets: Vec<pb::TelemetryItem> = (0..130)
        .map(|k| rtl433_packet("rx-ism", 433_940_000, t0 + k * 100))
        .collect();
    for p in &packets {
        ingest.process_item(p.clone()).await.unwrap();
    }
    ingest.process_item(packets[0].clone()).await.unwrap();

    let live = emission_at(&state, 433_940_000);
    assert_eq!(live.hit_count, 130);
    assert_eq!(stored(&db.storage, live.id).await.hit_count, 130);

    db.drop_db().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_judgment_recorded_before_a_packet_s_link_outranks_its_decoder() {
    let Some(db) = fresh_db().await else { return };
    let state = app_state(&db.storage);
    let _commands = connect(&state.fleet, &["rx-ism"], 433_920_000);
    let ingest = Ingestor::new(state.clone());
    let t0 = Utc::now().timestamp_millis() - 10_000;

    let packet = rtl433_packet("rx-ism", 433_940_000, t0);
    let id = event_id(&packet);
    // The packet's first delivery stored its observation and then failed before linking it.
    let mut obs = NewObservation::new(id, sparks_core::storage::ms_to_datetime(t0), "ism");
    obs.freq_hz = Some(433_940_000);
    obs.receiver_id = Some("rx-ism".into());
    db.storage.insert_observation(&obs).await.unwrap();
    judge(&state, &[id], "Neighbour's doorbell").await;

    ingest.process_item(packet).await.unwrap();
    let live = emission_at(&state, 433_940_000);
    assert_eq!(
        (live.identity_label.as_str(), live.identity_source.as_str()),
        ("Neighbour's doorbell", "judgment")
    );
    let row = stored(&db.storage, live.id).await;
    assert_eq!(row.identity_label, "Neighbour's doorbell");

    db.drop_db().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_judgment_applied_late_never_replaces_a_newer_one() {
    let Some(db) = fresh_db().await else { return };
    let state = app_state(&db.storage);
    let _commands = connect(&state.fleet, &["rx-1"], 147_000_000);
    let ingest = Ingestor::new(state.clone());
    let t0 = Utc::now().timestamp_millis() - 10_000;

    let a = rf_hit("rx-1", 147_300_000, t0, "CW/Carrier");
    let b = rf_hit("rx-1", 147_300_000, t0 + 1_000, "CW/Carrier");
    ingest.process_item(a.clone()).await.unwrap();
    ingest.process_item(b.clone()).await.unwrap();
    judge(&state, &[event_id(&a)], "Alpha").await;
    judge(&state, &[event_id(&b)], "Beta").await;
    // A redelivery of A that read Alpha before Beta committed applies it now.
    sparks_core::ingest::judge_linked_emissions(&state, &[event_id(&a)], "Alpha")
        .await
        .unwrap();

    let live = emission_at(&state, 147_300_000);
    assert_eq!(live.identity_label, "Beta");
    assert_eq!(stored(&db.storage, live.id).await.identity_label, "Beta");

    db.drop_db().await;
}

async fn snippet_status(state: &AppState, emission_id: Uuid) -> String {
    let view = sparks_core::snippets::snippet_view(state, emission_id)
        .await
        .unwrap()
        .expect("a snippet was asked for");
    view["status"].as_str().unwrap().to_string()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snippet_command_the_node_never_got_reads_failed() {
    let Some(db) = fresh_db().await else { return };
    let state = app_state(&db.storage);
    drop(connect(&state.fleet, &["rx-1"], 162_500_000));
    let ingest = Ingestor::new(state.clone());
    let t0 = Utc::now().timestamp_millis() - 8_000;

    ingest
        .process_item(rf_hit("rx-1", 162_719_000, t0, "CW/Carrier"))
        .await
        .unwrap();
    let emission = emission_at(&state, 162_719_000);
    assert_eq!(snippet_status(&state, emission.id).await, "failed");

    db.drop_db().await;
}

/// Moves every capture request `age` into the past.
async fn age_captures(storage: &Storage, age: chrono::Duration) {
    sqlx::query(
        "UPDATE capture_requests SET created_at = created_at - $1, \
         updated_at = updated_at - $1, expires_at = expires_at - $1",
    )
    .bind(age)
    .execute(storage.pool())
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_overdue_snippet_reads_timeout_and_is_asked_for_again() {
    let Some(db) = fresh_db().await else { return };
    let state = app_state(&db.storage);
    let mut commands = connect(&state.fleet, &["rx-1"], 162_500_000);
    let ingest = Ingestor::new(state.clone());
    let t0 = Utc::now().timestamp_millis() - 8_000;

    ingest
        .process_item(rf_hit("rx-1", 162_719_000, t0, "CW/Carrier"))
        .await
        .unwrap();
    let first = capture_requests(&mut commands).await;
    assert_eq!(first.len(), 1);
    let emission = emission_at(&state, 162_719_000);
    assert_eq!(snippet_status(&state, emission.id).await, "pending");

    age_captures(&db.storage, sparks_core::snippets::SNIPPET_RETRY).await;
    assert_eq!(snippet_status(&state, emission.id).await, "timeout");
    let capture = handle_rpc(
        &state,
        RpcRequest {
            jsonrpc: "2.0".into(),
            id: Some(json!(1)),
            method: "tools/call".into(),
            params: json!({"name": "get_capture", "arguments": {"capture_id": first[0].capture_id}}),
        },
    )
    .await
    .unwrap();
    assert!(
        capture.to_string().contains(r#"\"status\":\"timeout\""#),
        "{capture}"
    );

    ingest
        .process_item(rf_hit("rx-1", 162_719_000, t0 + 1_000, "CW/Carrier"))
        .await
        .unwrap();
    let again = capture_requests(&mut commands).await;
    assert_eq!(again.len(), 1, "{again:?}");
    assert_ne!(again[0].capture_id, first[0].capture_id);
    assert_eq!(snippet_status(&state, emission.id).await, "pending");

    db.drop_db().await;
}

async fn deliver_snippet(
    grpc: &mut NodeControlClient<tonic::transport::Channel>,
    req: &pb::CaptureRequest,
) {
    let receipt = upload_snippet(grpc, req).await.unwrap();
    assert!(receipt.error.is_empty(), "{receipt:?}");
}

async fn upload_snippet(
    grpc: &mut NodeControlClient<tonic::transport::Channel>,
    req: &pb::CaptureRequest,
) -> Result<pb::ArtifactReceipt, tonic::Status> {
    let meta = json!({
        "partial_coverage": false,
        "sigmf_meta": {
            "global": {"core:datatype": "cu8", "core:sample_rate": 48_000, "core:version": "1.2.0"},
            "captures": [{"core:sample_start": 0, "core:frequency": req.freq_hz}],
            "annotations": [{"core:sample_start": 0, "core:sample_count": 16}],
        },
    });
    grpc.upload_artifact(tokio_stream::iter(vec![pb::ArtifactChunk {
        capture_id: req.capture_id.clone(),
        receiver_id: req.receiver_id.clone(),
        site_tag: "phx".into(),
        artifact_name: "iq.cu8".into(),
        content_type: "application/octet-stream".into(),
        chunk_index: 0,
        is_last: true,
        data: vec![127; 32],
        metadata_json: meta.to_string(),
    }]))
    .await
    .map(tonic::Response::into_inner)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replaced_snippet_request_never_completes_after_its_replacement() {
    let Some(db) = fresh_db().await else { return };
    let state = app_state(&db.storage);
    let mut commands = connect(&state.fleet, &["rx-1"], 162_500_000);
    let ingest = Ingestor::new(state.clone());
    let (_http, mut grpc) = serve(&state).await;
    let t0 = Utc::now().timestamp_millis() - 8_000;

    ingest
        .process_item(rf_hit("rx-1", 162_719_000, t0, "CW/Carrier"))
        .await
        .unwrap();
    let first = capture_requests(&mut commands).await;
    assert_eq!(first.len(), 1);
    age_captures(
        &db.storage,
        sparks_core::snippets::SNIPPET_RETRY + chrono::Duration::minutes(1),
    )
    .await;
    ingest
        .process_item(rf_hit("rx-1", 162_719_000, t0 + 1_000, "CW/Carrier"))
        .await
        .unwrap();
    let again = capture_requests(&mut commands).await;
    assert_eq!(again.len(), 1, "{again:?}");

    let late = upload_snippet(&mut grpc, &first[0]).await;
    assert!(
        late.as_ref().map_or(true, |r| !r.error.is_empty()),
        "the replaced request still took its IQ: {late:?}"
    );
    let emission = emission_at(&state, 162_719_000);
    let view = sparks_core::snippets::snippet_view(&state, emission.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(view["capture_id"], json!(again[0].capture_id), "{view}");
    assert_eq!(view["status"], "pending", "{view}");

    deliver_snippet(&mut grpc, &again[0]).await;
    assert_eq!(snippet_status(&state, emission.id).await, "complete");

    db.drop_db().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snippet_whose_iq_retention_removed_is_asked_for_again() {
    let Some(db) = fresh_db().await else { return };
    let state = app_state(&db.storage);
    let mut commands = connect(&state.fleet, &["rx-1"], 162_500_000);
    let ingest = Ingestor::new(state.clone());
    let (_http, mut grpc) = serve(&state).await;
    let t0 = Utc::now().timestamp_millis() - 8_000;

    ingest
        .process_item(rf_hit("rx-1", 162_719_000, t0, "CW/Carrier"))
        .await
        .unwrap();
    let first = capture_requests(&mut commands).await;
    deliver_snippet(&mut grpc, &first[0]).await;
    let emission = emission_at(&state, 162_719_000);
    assert_eq!(snippet_status(&state, emission.id).await, "complete");

    sqlx::query("DELETE FROM observations WHERE id = $1")
        .bind(Uuid::parse_str(&first[0].capture_id).unwrap())
        .execute(db.storage.pool())
        .await
        .unwrap();
    assert_eq!(snippet_status(&state, emission.id).await, "expired");

    ingest
        .process_item(rf_hit("rx-1", 162_719_000, t0 + 1_000, "CW/Carrier"))
        .await
        .unwrap();
    let again = capture_requests(&mut commands).await;
    assert_eq!(again.len(), 1, "{again:?}");
    assert_eq!(snippet_status(&state, emission.id).await, "pending");

    db.drop_db().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn simultaneous_hits_ask_for_one_snippet() {
    let Some(db) = fresh_db().await else { return };
    let state = app_state(&db.storage);
    let receivers: Vec<String> = (0..6).map(|k| format!("rx-{k}")).collect();
    let ids: Vec<&str> = receivers.iter().map(String::as_str).collect();
    let mut commands = connect(&state.fleet, &ids, 162_500_000);
    let ingest = Ingestor::new(state.clone());
    let t0 = Utc::now().timestamp_millis() - 8_000;
    // Creates the observations partition, which concurrent first inserts would race to create.
    ingest
        .process_item(rf_hit("rx-0", 161_000_000, t0, "CW/Carrier"))
        .await
        .unwrap();
    capture_requests(&mut commands).await;

    for (round, freq) in [162_300_000u64, 162_700_000, 163_100_000]
        .into_iter()
        .enumerate()
    {
        let tasks: Vec<_> = ids
            .iter()
            .map(|rx| {
                let ingest = ingest.clone();
                let hit = rf_hit(rx, freq, t0 + round as i64 * 1_000, "CW/Carrier");
                tokio::spawn(async move { ingest.process_item(hit).await })
            })
            .collect();
        for t in tasks {
            t.await.unwrap().unwrap();
        }
        let asked = capture_requests(&mut commands).await;
        assert_eq!(asked.len(), 1, "round {round}: {asked:?}");
    }

    db.drop_db().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hit_retried_after_a_snippet_failure_still_asks_for_it() {
    let Some(db) = fresh_db().await else { return };
    let state = app_state(&db.storage);
    let mut commands = connect(&state.fleet, &["rx-1"], 162_500_000);
    let ingest = Ingestor::new(state.clone());
    let t0 = Utc::now().timestamp_millis() - 8_000;
    let pool = db.storage.pool();

    let hit = rf_hit("rx-1", 162_719_000, t0, "CW/Carrier");
    sqlx::query("ALTER TABLE capture_requests RENAME TO capture_requests_away")
        .execute(pool)
        .await
        .unwrap();
    let outage = ingest.process_item(hit.clone()).await;
    sqlx::query("ALTER TABLE capture_requests_away RENAME TO capture_requests")
        .execute(pool)
        .await
        .unwrap();
    assert!(
        outage.as_ref().is_err_and(|e| !e.is_permanent()),
        "{outage:?}"
    );
    assert!(capture_requests(&mut commands).await.is_empty());

    ingest.process_item(hit).await.unwrap();
    let asked = capture_requests(&mut commands).await;
    assert_eq!(asked.len(), 1, "{asked:?}");
    let emission = emission_at(&state, 162_719_000);
    assert_eq!(emission.hit_count, 1);
    assert_eq!(snippet_status(&state, emission.id).await, "pending");

    db.drop_db().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cue_sent_into_a_closed_control_stream_starts_no_cooldown() {
    let Some(db) = fresh_db().await else { return };
    let state = app_state(&db.storage);
    drop(connect(
        &state.fleet,
        &["rx-search", "rx-free"],
        162_500_000,
    ));
    let ingest = Ingestor::new(state.clone());
    let t0 = Utc::now().timestamp_millis() - 9_000;
    for k in 0..2 {
        ingest
            .process_item(rf_hit(
                "rx-search",
                162_719_000,
                t0 + k * 1_000,
                "CW/Carrier",
            ))
            .await
            .unwrap();
    }

    let mut commands = connect(&state.fleet, &["rx-search", "rx-free"], 162_500_000);
    ingest
        .process_item(rf_hit("rx-search", 162_719_000, t0 + 2_000, "CW/Carrier"))
        .await
        .unwrap();
    let cued = cues(&mut commands).await;
    assert_eq!(cued.len(), 1, "the undelivered cue started the cooldown");

    db.drop_db().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cue_no_receiver_could_take_starts_no_cooldown() {
    let Some(db) = fresh_db().await else { return };
    let state = app_state(&db.storage);
    let mut commands = connect(&state.fleet, &["rx-only"], 162_500_000);
    let ingest = Ingestor::new(state.clone());
    let t0 = Utc::now().timestamp_millis() - 9_000;

    for k in 0..2 {
        ingest
            .process_item(rf_hit("rx-only", 162_719_000, t0 + k * 1_000, "CW/Carrier"))
            .await
            .unwrap();
    }
    assert_eq!(cues(&mut commands).await.len(), 1);
    for k in 0..2 {
        ingest
            .process_item(rf_hit("rx-only", 162_300_000, t0 + k * 1_000, "CW/Carrier"))
            .await
            .unwrap();
    }
    assert!(
        cues(&mut commands).await.is_empty(),
        "the only receiver is dwelling elsewhere"
    );

    let ended = state
        .fleet
        .expire_cues(Utc::now() + chrono::Duration::minutes(2));
    assert_eq!(ended.len(), 1);
    ingest
        .process_item(rf_hit("rx-only", 162_300_000, t0 + 2_000, "CW/Carrier"))
        .await
        .unwrap();
    let cued = cues(&mut commands).await;
    assert_eq!(cued.len(), 1, "{cued:?}");
    assert_eq!(cued[0].2, emission_at(&state, 162_300_000).freq_hz);

    db.drop_db().await;
}
