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
use crate::scheduler::dispatch;
use crate::state::AppState;
use crate::storage::{BlobStore, NewObservation, sanitize_artifact_name};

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
        tracing::info!(%node_id, receivers = snapshot.receivers.len(), "node connected");
        dispatch(outbound).await;
        self.persist_plans().await;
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
                        fleet.apply_command_result_for_conn(&node_id, Some(conn_id), &r);
                        (Some("command_result"), Vec::new())
                    }
                    None => (None, Vec::new()),
                };
                let dispatched = !outbound.is_empty();
                dispatch(outbound).await;
                if dispatched {
                    svc.persist_plans().await;
                }
                if let Some(r) = reason
                    && (dispatched || r != "status")
                {
                    svc.state.notify_fleet_changed(r);
                }
            }
            let outbound = svc.state.fleet.disconnect_node(&node_id, conn_id);
            tracing::info!(%node_id, "node disconnected");
            dispatch(outbound).await;
            svc.persist_plans().await;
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
        let record = self
            .state
            .fleet
            .capture(&first.capture_id)
            .ok_or_else(|| Status::permission_denied("unknown or expired capture_id"))?;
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
        let ts = sparks_proto::uuidv7_timestamp(observation_id)
            .filter(|_| observation_id.get_version_num() == 7)
            .unwrap_or_else(Utc::now);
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
        let mut obs = NewObservation::new(observation_id, ts, "capture");
        obs.freq_hz = Some(record.freq_hz as i64);
        obs.band = crate::ingest::band_or_infer(&record.band, record.freq_hz);
        obs.bw_hz = Some(record.bw_hz as i32);
        obs.receiver_id = Some(record.receiver_id.clone());
        obs.site_tag = (!first.site_tag.is_empty()).then(|| first.site_tag.clone());
        obs.reflex_bundle_id = bundle;
        obs.policy_class = if bundle.is_some() {
            "evidence_hold".into()
        } else {
            "standard".into()
        };
        obs.payload = json!({
            "capture_id": first.capture_id,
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
        let triage_id = self
            .state
            .storage
            .record_triage_sighting_iq(
                &obs.to_row(),
                metadata.get("features").unwrap_or(&Value::Null),
            )
            .await
            .map_err(status_from_storage)?;
        self.state.notify_sighting_updated(triage_id, "triage");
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
}
