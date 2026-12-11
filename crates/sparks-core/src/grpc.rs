use std::pin::Pin;

use chrono::Utc;
use serde_json::{Value, json};
use sparks_proto::pb;
use sparks_proto::pb::node_control_server::{NodeControl, NodeControlServer};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::{Stream, StreamExt};
use tonic::{Request, Response, Status, Streaming};
use uuid::Uuid;

use crate::ingest::Ingestor;
use crate::scheduler::{CaptureCommandOutcome, CaptureRecord, dispatch};
use crate::state::AppState;
use crate::storage::{
    BlobStore, DEFAULT_EVIDENCE_HOLD_DAYS, NewObservation, SourceClass, sanitize_artifact_name,
};

pub const MAX_MESSAGE_BYTES: usize = 32 * 1024 * 1024;
pub const MAX_ARTIFACT_BYTES: u64 = 2 * 1024 * 1024 * 1024;
const MAX_METADATA_BYTES: usize = 16 * 1024;

type BoxStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;

#[derive(Clone)]
pub struct NodeControlService {
    state: AppState,
    ingestor: Ingestor,
}

impl NodeControlService {
    pub fn new(state: AppState) -> Self {
        Self {
            ingestor: Ingestor::new(state.clone()),
            state,
        }
    }

    pub fn into_server(self) -> NodeControlServer<Self> {
        NodeControlServer::new(self)
            .max_decoding_message_size(MAX_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_MESSAGE_BYTES)
    }

    async fn persist_plans(&self) {
        for ws in self.state.fleet.watches() {
            self.state.persist_watch_plan(ws.watch.id).await;
        }
    }

    fn authorize_node(&self, metadata: &tonic::metadata::MetadataMap) -> Result<(), Status> {
        check_node_token(self.state.config.node_token.as_deref(), metadata)
    }

    /// The in-memory grant map is lost on restart; fall back to the persisted grant so uploads
    /// already in flight still land.
    async fn persisted_grant(&self, capture_id: Uuid) -> Result<Option<CaptureRecord>, Status> {
        let Some(row) = self
            .state
            .storage
            .get_capture_request(capture_id)
            .await
            .map_err(status_from_storage)?
        else {
            return Ok(None);
        };
        if row.status == "failed" || row.expires_at <= Utc::now() {
            return Ok(None);
        }
        Ok(Some(CaptureRecord {
            capture_id: row.capture_id.to_string(),
            receiver_id: row.receiver_id,
            site_tag: row.site_tag,
            is_virtual: row.source == SourceClass::Virtual.as_str(),
            freq_hz: u64::try_from(row.freq_hz).unwrap_or_default(),
            bw_hz: u32::try_from(row.bw_hz).unwrap_or_default(),
            band: row.band,
            t0: row.t0,
            t1: row.t1,
            include_iq: row.include_iq,
            include_spectrogram: row.include_spectrogram,
            reflex_bundle_id: row.reflex_bundle_id,
            requested_at: row.created_at,
        }))
    }

    async fn record_capture_outcome(&self, outcome: CaptureCommandOutcome) {
        let Ok(id) = Uuid::parse_str(&outcome.capture_id) else {
            return;
        };
        let res = if outcome.accepted {
            self.state.storage.mark_capture_request_accepted(id).await
        } else {
            let error = if outcome.error.trim().is_empty() {
                "node rejected capture request"
            } else {
                outcome.error.as_str()
            };
            self.state.storage.fail_capture_request(id, error).await
        };
        if let Err(err) = res {
            tracing::warn!(capture_id = %outcome.capture_id, error = %err, "capture status update failed");
        }
    }
}

/// Capture observations are stamped with the signal window start so time-window queries find
/// the rewind; a `t0` outside retention (judged at grant time, so every artifact of one capture
/// gets the same answer) falls back to the core-minted UUIDv7 time.
fn capture_observation_ts(
    record: &CaptureRecord,
    observation_id: Uuid,
    retention_days: u32,
) -> chrono::DateTime<Utc> {
    let granted = record.requested_at;
    let floor = granted - chrono::Duration::days(i64::from(retention_days));
    if record.t0 > floor && record.t0 <= granted + chrono::Duration::days(1) {
        return record.t0;
    }
    sparks_proto::uuidv7_timestamp(observation_id)
        .filter(|_| observation_id.get_version_num() == 7)
        .unwrap_or(granted)
}

/// Refuses to expose an unauthenticated gRPC NodeControl endpoint beyond loopback unless
/// explicitly allowed.
pub fn check_node_exposure(
    grpc_addr: std::net::SocketAddr,
    node_token: Option<&str>,
    allow_unauthenticated: bool,
) -> anyhow::Result<bool> {
    let has_token = node_token.is_some_and(|t| !t.trim().is_empty());
    if has_token || grpc_addr.ip().is_loopback() {
        return Ok(false);
    }
    if !allow_unauthenticated {
        anyhow::bail!(
            "refusing to serve gRPC NodeControl on {grpc_addr} without authentication: set \
             SPARKS_NODE_TOKEN (edge nodes send `Authorization: Bearer <token>`), bind \
             SPARKS_GRPC_ADDR to loopback, or pass --allow-unauthenticated-nodes / \
             SPARKS_ALLOW_UNAUTHENTICATED_NODES=true on a trusted LAN"
        );
    }
    Ok(true)
}

fn check_node_token(
    expected: Option<&str>,
    metadata: &tonic::metadata::MetadataMap,
) -> Result<(), Status> {
    let Some(expected) = expected.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(());
    };
    let header = metadata
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| Status::unauthenticated("unauthorized"))?;
    let (scheme, provided) = header
        .split_once(' ')
        .ok_or_else(|| Status::unauthenticated("unauthorized"))?;
    if !scheme.eq_ignore_ascii_case("bearer") {
        return Err(Status::unauthenticated("unauthorized"));
    }
    let a = expected.as_bytes();
    let b = provided.as_bytes();
    let mut diff = a.len() ^ b.len();
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= usize::from(x ^ y);
    }
    if diff == 0 {
        Ok(())
    } else {
        Err(Status::unauthenticated("unauthorized"))
    }
}

fn status_from_storage(err: crate::storage::StorageError) -> Status {
    match err {
        crate::storage::StorageError::InvalidKey(m) | crate::storage::StorageError::Invalid(m) => {
            Status::invalid_argument(m)
        }
        crate::storage::StorageError::Conflict(m) => Status::already_exists(m),
        other => Status::unavailable(other.to_string()),
    }
}

#[tonic::async_trait]
impl NodeControl for NodeControlService {
    type ControlStreamStream = BoxStream<pb::ControlCommand>;
    type TelemetryStreamStream = BoxStream<pb::TelemetryAck>;

    async fn control_stream(
        &self,
        request: Request<Streaming<pb::NodeEvent>>,
    ) -> Result<Response<Self::ControlStreamStream>, Status> {
        self.authorize_node(request.metadata())?;
        let mut inbound = request.into_inner();
        let first = inbound.message().await?.ok_or_else(|| {
            Status::invalid_argument("control stream closed before ReceiverSnapshot")
        })?;
        let Some(pb::node_event::Payload::Snapshot(snapshot)) = first.payload else {
            return Err(Status::failed_precondition(
                "first NodeEvent must be a ReceiverSnapshot",
            ));
        };
        if snapshot.node_id.trim().is_empty() {
            return Err(Status::invalid_argument("snapshot.node_id is required"));
        }
        let node_id = snapshot.node_id.clone();
        let (tx, rx) = mpsc::channel::<pb::ControlCommand>(256);
        let (conn_id, outbound) = self.state.fleet.connect_node(&snapshot, tx.clone());
        self.state
            .live_audio
            .close_stale_node_conns(&node_id, conn_id, "node_disconnected");
        tracing::info!(%node_id, receivers = snapshot.receivers.len(), "node connected");
        dispatch(outbound).await;
        self.persist_plans().await;
        self.state.sync_receiver_intervals(Some(&node_id)).await;
        self.state.notify_fleet_changed("node_connected");

        let svc = self.clone();
        tokio::spawn(async move {
            loop {
                let event = match inbound.message().await {
                    Ok(Some(ev)) => ev,
                    Ok(None) => break,
                    Err(status) => {
                        tracing::warn!(%node_id, %status, "control stream error");
                        break;
                    }
                };
                let fleet = &svc.state.fleet;
                let (reason, outbound) = match event.payload {
                    Some(pb::node_event::Payload::Snapshot(s)) if s.node_id == node_id => {
                        let out = fleet.refresh_node(&s, conn_id);
                        (Some("snapshot"), out)
                    }
                    Some(pb::node_event::Payload::Snapshot(_)) => {
                        tracing::warn!(%node_id, "ignoring snapshot for a different node_id");
                        (None, Vec::new())
                    }
                    Some(pb::node_event::Payload::Status(s)) => {
                        let out = fleet.apply_status_for_conn(&node_id, Some(conn_id), s);
                        (Some("status"), out)
                    }
                    Some(pb::node_event::Payload::HoldChange(h)) => (
                        Some("hold_change"),
                        fleet.handle_hold_change_for_conn(&node_id, Some(conn_id), &h),
                    ),
                    Some(pb::node_event::Payload::CommandResult(r)) => {
                        svc.state.live_audio.command_result(&node_id, &r);
                        if let Some(outcome) =
                            fleet.apply_command_result_for_conn(&node_id, Some(conn_id), &r)
                        {
                            svc.record_capture_outcome(outcome).await;
                        }
                        (Some("command_result"), Vec::new())
                    }
                    None => (None, Vec::new()),
                };
                let dispatched = !outbound.is_empty();
                dispatch(outbound).await;
                if dispatched {
                    svc.persist_plans().await;
                }
                if matches!(reason, Some("snapshot" | "status")) {
                    svc.state.sync_receiver_intervals(Some(&node_id)).await;
                }
                if let Some(r) = reason
                    && (dispatched || r != "status")
                {
                    svc.state.notify_fleet_changed(r);
                }
            }
            svc.state
                .live_audio
                .close_node_conn(&node_id, conn_id, "node_disconnected");
            let outbound = svc.state.fleet.disconnect_node(&node_id, conn_id);
            tracing::info!(%node_id, "node disconnected");
            dispatch(outbound).await;
            svc.persist_plans().await;
            svc.state.sync_receiver_intervals(Some(&node_id)).await;
            svc.state.notify_fleet_changed("node_disconnected");
        });

        let stream = ReceiverStream::new(rx).map(Ok::<_, Status>);
        Ok(Response::new(Box::pin(stream)))
    }

    async fn telemetry_stream(
        &self,
        request: Request<Streaming<pb::TelemetryBatch>>,
    ) -> Result<Response<Self::TelemetryStreamStream>, Status> {
        self.authorize_node(request.metadata())?;
        let mut inbound = request.into_inner();
        let (tx, rx) = mpsc::channel::<Result<pb::TelemetryAck, Status>>(64);
        let ingestor = self.ingestor.clone();
        tokio::spawn(async move {
            loop {
                let batch = match inbound.message().await {
                    Ok(Some(b)) => b,
                    Ok(None) => break,
                    Err(status) => {
                        tracing::warn!(%status, "telemetry stream error");
                        break;
                    }
                };
                let ack = ingestor.process_batch(batch).await;
                if tx.send(Ok(ack)).await.is_err() {
                    break;
                }
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn live_audio_uplink(
        &self,
        request: Request<Streaming<pb::LiveAudioFrame>>,
    ) -> Result<Response<pb::LiveAudioAck>, Status> {
        self.authorize_node(request.metadata())?;
        let ack = crate::live_audio::pump_uplink(
            &self.state.live_audio,
            request.into_inner(),
            self.state.shutdown_rx(),
        )
        .await?;
        Ok(Response::new(ack))
    }

    async fn upload_artifact(
        &self,
        request: Request<Streaming<pb::ArtifactChunk>>,
    ) -> Result<Response<pb::ArtifactReceipt>, Status> {
        self.authorize_node(request.metadata())?;
        let mut inbound = request.into_inner();
        let first = inbound
            .message()
            .await?
            .ok_or_else(|| Status::invalid_argument("empty artifact stream"))?;
        let observation_id = Uuid::parse_str(first.capture_id.trim()).map_err(|_| {
            Status::invalid_argument("capture_id must be a UUID (core-minted UUIDv7)")
        })?;
        let artifact = sanitize_artifact_name(&first.artifact_name).map_err(status_from_storage)?;
        if first.metadata_json.len() > MAX_METADATA_BYTES {
            return Err(Status::invalid_argument("metadata_json exceeds 16 KiB"));
        }
        let metadata: Value = if first.metadata_json.trim().is_empty() {
            json!({})
        } else {
            serde_json::from_str(&first.metadata_json)
                .map_err(|e| Status::invalid_argument(format!("metadata_json: {e}")))?
        };
        let record = match self.state.fleet.capture(&first.capture_id) {
            Some(r) => r,
            None => self
                .persisted_grant(observation_id)
                .await?
                .ok_or_else(|| Status::permission_denied("unknown or expired capture_id"))?,
        };
        if !first.receiver_id.is_empty() && first.receiver_id != record.receiver_id {
            return Err(Status::permission_denied(format!(
                "capture_id '{}' belongs to receiver '{}', not '{}'",
                first.capture_id, record.receiver_id, first.receiver_id
            )));
        }
        let allowed_artifact = match artifact.as_str() {
            "iq.cu8" => record.include_iq,
            "spectrogram.png" => record.include_spectrogram || !record.include_iq,
            _ => false,
        };
        if !allowed_artifact {
            return Err(Status::permission_denied(format!(
                "artifact '{artifact}' was not authorized for capture '{}'",
                first.capture_id
            )));
        }
        let ts = match self
            .state
            .storage
            .locate_observation(observation_id)
            .await
            .map_err(status_from_storage)?
        {
            Some(existing) => existing,
            None => capture_observation_ts(
                &record,
                observation_id,
                self.state.storage.retention().observation_days,
            ),
        };
        let key = BlobStore::observation_key(observation_id, ts, &artifact)
            .map_err(status_from_storage)?;
        let mut writer = self
            .state
            .storage
            .blobs()
            .writer(&key)
            .await
            .map_err(status_from_storage)?;

        let mut expected = 0u32;
        let mut chunk = first.clone();
        let finished = loop {
            if chunk.chunk_index != expected || chunk.capture_id != first.capture_id {
                writer.abort().await;
                return Err(Status::invalid_argument(format!(
                    "chunk {} out of order (expected {expected}) or capture_id changed",
                    chunk.chunk_index
                )));
            }
            if writer.written() + chunk.data.len() as u64 > MAX_ARTIFACT_BYTES {
                writer.abort().await;
                return Err(Status::resource_exhausted("artifact exceeds size limit"));
            }
            if let Err(err) = writer.write(&chunk.data).await {
                writer.abort().await;
                return Err(status_from_storage(err));
            }
            if chunk.is_last {
                break true;
            }
            expected += 1;
            match inbound.message().await {
                Ok(Some(next)) => chunk = next,
                Ok(None) => break false,
                Err(status) => {
                    writer.abort().await;
                    return Err(status);
                }
            }
        };
        if !finished {
            writer.abort().await;
            return Err(Status::aborted(
                "artifact stream ended before is_last chunk",
            ));
        }
        let size = writer.written();
        let (key, created_new) = writer.commit_once().await.map_err(status_from_storage)?;

        let bundle = record.reflex_bundle_id;
        let partial = metadata
            .get("partial_coverage")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let source = if record.is_virtual {
            SourceClass::Virtual
        } else {
            SourceClass::Physical
        };
        let mut obs = NewObservation::new(observation_id, ts, "capture");
        obs.freq_hz = Some(record.freq_hz as i64);
        obs.band = crate::ingest::band_or_infer(&record.band, record.freq_hz);
        obs.bw_hz = Some(record.bw_hz as i32);
        obs.receiver_id = Some(record.receiver_id.clone());
        obs.site_tag = if first.site_tag.is_empty() {
            (!record.site_tag.is_empty()).then(|| record.site_tag.clone())
        } else {
            Some(first.site_tag.clone())
        };
        obs.reflex_bundle_id = bundle;
        obs.source = source.as_str().into();
        // Reflex evidence is held for a bounded window; simulated captures never pin partitions.
        if bundle.is_some() && source == SourceClass::Physical {
            obs.policy_class = "evidence_hold".into();
            obs.retain_until =
                Some(Utc::now() + chrono::Duration::days(DEFAULT_EVIDENCE_HOLD_DAYS));
        }
        obs.payload = json!({
            "capture_id": first.capture_id,
            "t0": record.t0,
            "t1": record.t1,
            "partial_coverage": partial,
            "artifacts": { artifact.clone(): { "content_type": first.content_type, "bytes": size } },
            "node_metadata": metadata,
        });
        obs.evidence_keys.insert(artifact, key.clone());
        // Only clean up the newly committed blob if `attach_artifact` itself fails; once the
        // observation row references `key`, deleting the blob would leave a dangling pointer.
        if let Err(err) = self.state.storage.attach_artifact(&obs).await {
            if created_new {
                let _ = self.state.storage.blobs().remove_key(&key).await;
            }
            return Err(status_from_storage(err));
        }
        if let Some(b) = bundle {
            self.state
                .storage
                .add_bundle_members(b, &[(obs.ts, obs.id, "reflex_capture")])
                .await
                .map_err(status_from_storage)?;
        }
        if let Err(err) = self
            .state
            .storage
            .complete_capture_request(observation_id, ts, observation_id, partial)
            .await
        {
            tracing::warn!(capture_id = %first.capture_id, error = %err, "capture status update failed");
        }
        let (triage_id, episode) = self
            .state
            .storage
            .record_triage_sighting_iq(
                &obs.to_row(),
                metadata.get("features").unwrap_or(&Value::Null),
            )
            .await
            .map_err(status_from_storage)?;
        self.state.notify_sighting_updated(triage_id, "triage");
        if let Some(ep) = episode {
            self.state.notify_sighting_updated(ep, "episode");
        }
        Ok(Response::new(pb::ArtifactReceipt {
            capture_id: first.capture_id,
            observation_id: observation_id.to_string(),
            blob_key: key,
            partial_coverage: partial,
            error: String::new(),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tonic::metadata::{MetadataMap, MetadataValue};

    fn record(t0: chrono::DateTime<Utc>, requested_at: chrono::DateTime<Utc>) -> CaptureRecord {
        CaptureRecord {
            capture_id: String::new(),
            receiver_id: "rx".into(),
            site_tag: String::new(),
            is_virtual: false,
            freq_hz: 119_250_000,
            bw_hz: 25_000,
            band: "airband".into(),
            t0,
            t1: t0 + chrono::Duration::seconds(30),
            include_iq: false,
            include_spectrogram: true,
            reflex_bundle_id: None,
            requested_at,
        }
    }

    #[test]
    fn capture_ts_uses_signal_start_within_retention_judged_at_grant_time() {
        let granted = Utc::now() - chrono::Duration::hours(2);
        let id = sparks_proto::new_uuid_v7();
        let rewind = granted - chrono::Duration::seconds(20);
        // One-day retention still stamps an ordinary rewind at its signal start.
        assert_eq!(
            capture_observation_ts(&record(rewind, granted), id, 1),
            rewind
        );
        // The answer depends only on the grant, so later artifacts land on the same row.
        assert_eq!(
            capture_observation_ts(&record(rewind, granted), id, 1),
            capture_observation_ts(&record(rewind, granted), id, 1)
        );
        let ancient = granted - chrono::Duration::days(2);
        assert_eq!(
            capture_observation_ts(&record(ancient, granted), id, 1),
            sparks_proto::uuidv7_timestamp(id).unwrap()
        );
    }

    #[test]
    fn node_token_auth_allows_unset_and_enforces_bearer_when_set() {
        let empty = MetadataMap::new();
        assert!(check_node_token(None, &empty).is_ok());
        assert!(check_node_token(Some(""), &empty).is_ok());
        assert!(check_node_token(Some("roof-pi-secret"), &empty).is_err());

        let mut wrong = MetadataMap::new();
        wrong.insert("authorization", MetadataValue::from_static("Bearer wrong"));
        assert!(check_node_token(Some("roof-pi-secret"), &wrong).is_err());

        let mut good = MetadataMap::new();
        good.insert(
            "authorization",
            MetadataValue::from_static("Bearer roof-pi-secret"),
        );
        assert!(check_node_token(Some("roof-pi-secret"), &good).is_ok());
    }

    #[test]
    fn node_exposure_fails_closed_off_loopback() {
        let lo: std::net::SocketAddr = "127.0.0.1:50051".parse().unwrap();
        let lan: std::net::SocketAddr = "0.0.0.0:50051".parse().unwrap();
        assert!(!check_node_exposure(lo, None, false).unwrap());
        assert!(!check_node_exposure(lan, Some("secret"), false).unwrap());
        assert!(check_node_exposure(lan, None, false).is_err());
        assert!(check_node_exposure(lan, Some("   "), false).is_err());
        assert!(check_node_exposure(lan, None, true).unwrap());
    }

    struct NodeConn {
        events: mpsc::Sender<pb::NodeEvent>,
        commands: Streaming<pb::ControlCommand>,
        conn_id: Uuid,
    }

    async fn connect_node(
        client: &mut sparks_proto::pb::node_control_client::NodeControlClient<
            tonic::transport::Channel,
        >,
        state: &AppState,
    ) -> NodeConn {
        let (events, rx) = mpsc::channel(8);
        let snapshot = pb::ReceiverSnapshot {
            node_id: "node-a".into(),
            site_tag: "phx".into(),
            receivers: vec![pb::ReceiverCapabilities {
                receiver_id: "rx1".into(),
                node_id: "node-a".into(),
                site_tag: "phx".into(),
                freq_min_hz: 24_000_000,
                freq_max_hz: 1_766_000_000,
                usable_bw_hz: 2_000_000,
                ..Default::default()
            }],
            ..Default::default()
        };
        events
            .send(pb::NodeEvent {
                payload: Some(pb::node_event::Payload::Snapshot(snapshot)),
            })
            .await
            .unwrap();
        let commands = client
            .control_stream(ReceiverStream::new(rx))
            .await
            .unwrap()
            .into_inner();
        let conn_id = state.fleet.live_audio_target("rx1").unwrap().conn_id;
        NodeConn {
            events,
            commands,
            conn_id,
        }
    }

    async fn next_command(conn: &mut NodeConn) -> pb::ControlCommand {
        tokio::time::timeout(std::time::Duration::from_secs(5), conn.commands.message())
            .await
            .expect("control command")
            .unwrap()
            .unwrap()
    }

    #[tokio::test]
    async fn control_stream_drives_live_audio_session_lifecycle() {
        use crate::live_audio::LiveAudioParams;
        use crate::state::StreamEvent;
        use pb::control_command::Payload;

        let state = crate::mcp::tests::test_state(None);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let svc = NodeControlService::new(state.clone()).into_server();
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(svc)
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
        );
        let mut client = sparks_proto::pb::node_control_client::NodeControlClient::connect(
            format!("http://{addr}"),
        )
        .await
        .unwrap();
        let hub = &state.live_audio;
        let params = LiveAudioParams {
            receiver_id: Some("rx1".into()),
            freq_hz: Some(162_550_000),
            ..Default::default()
        };

        // A node refusing the start closes the listener at once.
        let mut conn_1 = connect_node(&mut client, &state).await;
        let settings = crate::live_audio::validate(&state.fleet, &params, None)
            .unwrap()
            .0;
        let mut refused = hub.reserve("node-a", conn_1.conn_id, "rx1").unwrap();
        assert!(refused.send_start(&settings));
        let start = next_command(&mut conn_1).await;
        assert!(matches!(start.payload, Some(Payload::LiveAudioStart(_))));
        conn_1
            .events
            .send(pb::NodeEvent {
                payload: Some(pb::node_event::Payload::CommandResult(pb::CommandResult {
                    command_id: start.command_id,
                    accepted: false,
                    error: "unsupported command".into(),
                    ..Default::default()
                })),
            })
            .await
            .unwrap();
        assert_eq!(refused.wait_closed().await, "node_rejected");
        drop(refused);
        assert!(matches!(
            next_command(&mut conn_1).await.payload,
            Some(Payload::LiveAudioStop(_))
        ));

        // A fast reconnect retires the zombie session on the old connection immediately.
        let zombie = hub.reserve("node-a", conn_1.conn_id, "rx1").unwrap();
        let conn_2 = connect_node(&mut client, &state).await;
        assert_ne!(conn_1.conn_id, conn_2.conn_id);
        assert_eq!(zombie.close_reason().as_deref(), Some("node_disconnected"));
        drop(zombie);

        // The old connection's late EOF leaves the session on the new one alone.
        let mut fresh = hub.reserve("node-a", conn_2.conn_id, "rx1").unwrap();
        let mut events = state.subscribe();
        drop(conn_1);
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if let Ok(StreamEvent::FleetChanged { reason, .. }) = events.recv().await
                    && reason == "node_disconnected"
                {
                    break;
                }
            }
        })
        .await
        .expect("old connection torn down");
        assert_eq!(fresh.close_reason(), None);

        drop(conn_2);
        assert_eq!(fresh.wait_closed().await, "node_disconnected");
    }
}
