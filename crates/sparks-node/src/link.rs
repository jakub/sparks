use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, bail};
use sparks_proto::pb::{self, node_control_client::NodeControlClient};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::{MissedTickBehavior, interval, sleep};
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;
use tracing::{debug, info, warn};

use crate::capture::{build_bundle, chunk_artifact};
use crate::control::{Driver, execute, receiver_generation};
use crate::uplink::Uplink;
use crate::util::{lock, now_unix_ms};

const EVENT_QUEUE: usize = 128;
const BATCH_QUEUE: usize = 8;
const MAX_BATCH_ITEMS: usize = 32;
const FLUSH_INTERVAL: Duration = Duration::from_millis(500);
const RETRY_BACKOFF_START: Duration = Duration::from_millis(250);
const RETRY_BACKOFF_MAX: Duration = Duration::from_secs(5);
const UPLOAD_RETRY_DELAYS: [Duration; 2] = [Duration::from_millis(250), Duration::from_millis(750)];
const STATUS_INTERVAL: Duration = Duration::from_secs(10);
const BACKOFF_START: Duration = Duration::from_secs(1);
const BACKOFF_MAX: Duration = Duration::from_secs(30);

#[derive(Clone)]
pub struct LinkConfig {
    pub core_url: String,
    pub node_token: Option<String>,
}

impl std::fmt::Debug for LinkConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LinkConfig")
            .field("core_url", &self.core_url)
            .field(
                "node_token",
                &self.node_token.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

pub fn attach_auth<T>(body: T, token: Option<&str>) -> anyhow::Result<tonic::Request<T>> {
    let mut req = tonic::Request::new(body);
    if let Some(tok) = token.map(str::trim).filter(|s| !s.is_empty()) {
        let value = tonic::metadata::MetadataValue::try_from(format!("Bearer {tok}"))
            .context("invalid SPARKS_NODE_TOKEN for gRPC authorization metadata")?;
        req.metadata_mut().insert("authorization", value);
    }
    Ok(req)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Backoff {
    current: Duration,
}

impl Backoff {
    pub fn new() -> Self {
        Self {
            current: BACKOFF_START,
        }
    }

    pub fn next_delay(&mut self) -> Duration {
        let delay = self.current;
        self.current = (self.current * 2).min(BACKOFF_MAX);
        delay
    }

    pub fn reset(&mut self) {
        self.current = BACKOFF_START;
    }
}

impl Default for Backoff {
    fn default() -> Self {
        Self::new()
    }
}

/// Dials Core forever, reconnecting with exponential backoff.
pub async fn run<D: Driver>(driver: Arc<D>, uplink: Uplink, config: LinkConfig) {
    let mut backoff = Backoff::new();
    loop {
        match session(&driver, &uplink, &config, &mut backoff).await {
            Ok(()) => info!("core closed the control stream"),
            Err(error) => warn!("core session ended: {error:#}"),
        }
        uplink.detach();
        lock(driver.plane()).set_online(false, now_unix_ms());
        let delay = backoff.next_delay();
        info!("reconnecting to {} in {delay:?}", config.core_url);
        let deadline = tokio::time::Instant::now() + delay;
        loop {
            expire_offline(driver.clone()).await;
            let now = tokio::time::Instant::now();
            if now >= deadline {
                break;
            }
            sleep((deadline - now).min(Duration::from_secs(1))).await;
        }
    }
}

async fn expire_offline<D: Driver>(driver: Arc<D>) {
    let _ = tokio::task::spawn_blocking(move || {
        let expired = lock(driver.plane()).expire_offline_allocations(now_unix_ms());
        for (receiver_id, tuning) in expired {
            info!(
                receiver_id,
                "offline allocation lease expired; reverting to default tuning"
            );
            if let Err(err) = driver.realize_default(&receiver_id, &tuning) {
                warn!(
                    receiver_id,
                    "failed to realize default tuning after lease expiry: {err:#}"
                );
            }
        }
    })
    .await;
}

fn event(payload: pb::node_event::Payload) -> pb::NodeEvent {
    pb::NodeEvent {
        payload: Some(payload),
    }
}

fn snapshot_event<D: Driver>(driver: &D, uplink: &Uplink) -> pb::NodeEvent {
    let snapshot = lock(driver.plane()).snapshot(uplink.spool_evictions());
    event(pb::node_event::Payload::Snapshot(snapshot))
}

async fn session<D: Driver>(
    driver: &Arc<D>,
    uplink: &Uplink,
    config: &LinkConfig,
    backoff: &mut Backoff,
) -> anyhow::Result<()> {
    let channel = tonic::transport::Endpoint::from_shared(config.core_url.clone())
        .with_context(|| format!("invalid core_url {}", config.core_url))?
        .http2_keep_alive_interval(Duration::from_secs(20))
        .keep_alive_timeout(Duration::from_secs(10))
        .keep_alive_while_idle(true)
        .tcp_keepalive(Some(Duration::from_secs(30)))
        .connect()
        .await
        .with_context(|| format!("connect {}", config.core_url))?;
    let mut client = NodeControlClient::new(channel);

    let (event_tx, event_rx) = mpsc::channel(EVENT_QUEUE);
    event_tx
        .send(snapshot_event(driver.as_ref(), uplink))
        .await
        .context("queue initial snapshot")?;
    let inbound = client
        .control_stream(attach_auth(
            ReceiverStream::new(event_rx),
            config.node_token.as_deref(),
        )?)
        .await
        .context("open control stream")?
        .into_inner();

    let (batch_tx, batch_rx) = mpsc::channel(BATCH_QUEUE);
    let acks = client
        .telemetry_stream(attach_auth(
            ReceiverStream::new(batch_rx),
            config.node_token.as_deref(),
        )?)
        .await
        .context("open telemetry stream")?
        .into_inner();

    backoff.reset();
    info!("connected to {}", config.core_url);
    lock(driver.plane()).set_online(true, now_unix_ms());
    uplink.attach(event_tx.clone());
    driver.session_opened();

    serve(
        driver,
        uplink,
        client,
        config.node_token.clone(),
        inbound,
        acks,
        event_tx,
        batch_tx,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn serve<D: Driver>(
    driver: &Arc<D>,
    uplink: &Uplink,
    client: NodeControlClient<Channel>,
    node_token: Option<String>,
    mut inbound: tonic::Streaming<pb::ControlCommand>,
    mut acks: tonic::Streaming<pb::TelemetryAck>,
    event_tx: mpsc::Sender<pb::NodeEvent>,
    batch_tx: mpsc::Sender<pb::TelemetryBatch>,
) -> anyhow::Result<()> {
    let node_id = lock(driver.plane()).node_id().to_string();
    let site_tag = lock(driver.plane()).site_tag().to_string();

    let (retry_tx, retry_rx) = tokio::sync::watch::channel(Duration::ZERO);
    let mut infra: JoinSet<anyhow::Result<()>> = JoinSet::new();
    infra.spawn({
        let uplink = uplink.clone();
        async move { pump_batches(uplink, node_id, batch_tx, retry_rx).await }
    });
    infra.spawn({
        let uplink = uplink.clone();
        async move {
            let mut retry_delay = Duration::ZERO;
            while let Some(ack) = acks.message().await.context("telemetry ack stream")? {
                let summary = uplink.ack(&ack);
                let next_delay =
                    next_retry_delay(retry_delay, summary.requeued, !ack.error.is_empty());
                if next_delay != retry_delay {
                    retry_delay = next_delay;
                    let _ = retry_tx.send(retry_delay);
                }
                if !ack.error.is_empty() {
                    warn!(
                        batch_seq = ack.batch_seq,
                        requeued = summary.requeued,
                        "telemetry ack error: {}",
                        ack.error
                    );
                } else if summary.rejected > 0 {
                    warn!(
                        batch_seq = ack.batch_seq,
                        rejected = summary.rejected,
                        "core rejected events"
                    );
                } else {
                    debug!(
                        batch_seq = ack.batch_seq,
                        committed = summary.committed,
                        "telemetry acked"
                    );
                }
            }
            bail!("telemetry ack stream closed")
        }
    });

    let mut captures: JoinSet<()> = JoinSet::new();
    let mut status_tick = interval(STATUS_INTERVAL);
    status_tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    status_tick.tick().await;

    loop {
        tokio::select! {
            message = inbound.message() => {
                let Some(command) = message.context("control stream")? else {
                    return Ok(());
                };
                dispatch(
                    driver,
                    uplink,
                    &client,
                    node_token.as_deref(),
                    &event_tx,
                    &site_tag,
                    &mut captures,
                    command,
                )
                .await?;
            }
            _ = status_tick.tick() => {
                let statuses = lock(driver.plane()).statuses();
                for status in statuses {
                    event_tx
                        .send(event(pb::node_event::Payload::Status(status)))
                        .await
                        .context("send status")?;
                }
            }
            Some(finished) = infra.join_next() => {
                finished.context("session task panicked")??;
                bail!("session task exited");
            }
            Some(finished) = captures.join_next(), if !captures.is_empty() => {
                if let Err(error) = finished {
                    warn!("capture task failed: {error}");
                }
            }
        }
    }
}

async fn pump_batches(
    uplink: Uplink,
    node_id: String,
    batch_tx: mpsc::Sender<pb::TelemetryBatch>,
    retry_rx: tokio::sync::watch::Receiver<Duration>,
) -> anyhow::Result<()> {
    loop {
        let backoff = *retry_rx.borrow();
        if !backoff.is_zero() {
            sleep(backoff).await;
        }
        while let Some(batch) = uplink.next_batch(&node_id, MAX_BATCH_ITEMS) {
            if batch_tx.send(batch).await.is_err() {
                return Ok(());
            }
            if !retry_rx.borrow().is_zero() {
                break;
            }
        }
        tokio::select! {
            _ = uplink.wait_for_work() => {}
            _ = sleep(FLUSH_INTERVAL) => {}
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn dispatch<D: Driver>(
    driver: &Arc<D>,
    uplink: &Uplink,
    client: &NodeControlClient<Channel>,
    node_token: Option<&str>,
    event_tx: &mpsc::Sender<pb::NodeEvent>,
    site_tag: &str,
    captures: &mut JoinSet<()>,
    command: pb::ControlCommand,
) -> anyhow::Result<()> {
    use pb::control_command::Payload;

    if let Some(Payload::CaptureRequest(request)) = &command.payload {
        let driver = driver.clone();
        let mut client = client.clone();
        let node_token = node_token.map(str::to_string);
        let event_tx = event_tx.clone();
        let command_id = command.command_id.clone();
        let request = request.clone();
        let site_tag = site_tag.to_string();
        captures.spawn(async move {
            let outcome = run_capture(
                driver.as_ref(),
                &mut client,
                node_token.as_deref(),
                &site_tag,
                &request,
            )
            .await;
            if let Err(error) = &outcome {
                warn!(capture_id = %request.capture_id, "capture failed: {error:#}");
            }
            let result = pb::CommandResult {
                command_id,
                accepted: outcome.is_ok(),
                error: outcome.err().map(|e| format!("{e:#}")).unwrap_or_default(),
                receiver_generation: receiver_generation(driver.as_ref(), &request.receiver_id),
            };
            let _ = event_tx
                .send(event(pb::node_event::Payload::CommandResult(result)))
                .await;
        });
        return Ok(());
    }

    let driver_for_exec = driver.clone();
    let command_for_exec = command.clone();
    let executed =
        tokio::task::spawn_blocking(move || execute(driver_for_exec.as_ref(), &command_for_exec))
            .await
            .context("control command worker panicked")?;
    if !executed.result.accepted {
        warn!(command_id = %command.command_id, "rejected command: {}", executed.result.error);
    }
    let accepted = executed.result.accepted;
    event_tx
        .send(event(pb::node_event::Payload::CommandResult(
            executed.result,
        )))
        .await
        .context("send command result")?;
    for change in executed.hold_changes {
        event_tx
            .send(event(pb::node_event::Payload::HoldChange(change)))
            .await
            .context("send hold change")?;
    }
    if accepted {
        event_tx
            .send(snapshot_event(driver.as_ref(), uplink))
            .await
            .context("send snapshot")?;
    }
    Ok(())
}

fn next_retry_delay(current: Duration, requeued: usize, has_error: bool) -> Duration {
    if requeued > 0 {
        if current.is_zero() {
            RETRY_BACKOFF_START
        } else {
            (current * 2).min(RETRY_BACKOFF_MAX)
        }
    } else if !has_error && !current.is_zero() {
        let halved = current / 2;
        if halved < RETRY_BACKOFF_START {
            Duration::ZERO
        } else {
            halved
        }
    } else {
        current
    }
}

fn is_retryable_upload_error(status: &tonic::Status) -> bool {
    matches!(
        status.code(),
        tonic::Code::Unavailable
            | tonic::Code::DeadlineExceeded
            | tonic::Code::Aborted
            | tonic::Code::Unknown
            | tonic::Code::Internal
    )
}

async fn upload_artifact_with_retry(
    client: &mut NodeControlClient<Channel>,
    node_token: Option<&str>,
    request: &pb::CaptureRequest,
    site_tag: &str,
    artifact: &crate::capture::Artifact,
    metadata_json: &str,
) -> anyhow::Result<pb::ArtifactReceipt> {
    let mut delays = UPLOAD_RETRY_DELAYS.iter().copied();
    let mut attempt = 0usize;
    loop {
        attempt += 1;
        let chunks = chunk_artifact(request, site_tag, artifact, metadata_json);
        match client
            .upload_artifact(attach_auth(tokio_stream::iter(chunks), node_token)?)
            .await
        {
            Ok(resp) => return Ok(resp.into_inner()),
            Err(status) if is_retryable_upload_error(&status) => {
                let Some(delay) = delays.next() else {
                    return Err(status).with_context(|| format!("upload {}", artifact.name));
                };
                warn!(
                    capture_id = %request.capture_id,
                    artifact = %artifact.name,
                    attempt,
                    code = ?status.code(),
                    ?delay,
                    "transient artifact upload error; retrying: {}",
                    status.message()
                );
                sleep(delay).await;
            }
            Err(status) => {
                return Err(status).with_context(|| format!("upload {}", artifact.name));
            }
        }
    }
}

async fn run_capture<D: Driver>(
    driver: &D,
    client: &mut NodeControlClient<Channel>,
    node_token: Option<&str>,
    site_tag: &str,
    request: &pb::CaptureRequest,
) -> anyhow::Result<()> {
    let iq = driver.capture(request).await?;
    let request_owned = request.clone();
    let bundle = tokio::task::spawn_blocking(move || build_bundle(&request_owned, &iq))
        .await
        .context("capture worker panicked")??;

    info!(
        capture_id = %request.capture_id,
        modulation = %bundle.features.modulation_hint,
        peak_snr_db = bundle.features.peak_snr_db,
        "features extracted"
    );
    for artifact in &bundle.artifacts {
        let receipt = upload_artifact_with_retry(
            client,
            node_token,
            request,
            site_tag,
            artifact,
            &bundle.metadata_json,
        )
        .await?;
        if !receipt.error.is_empty() {
            bail!("core rejected {}: {}", artifact.name, receipt.error);
        }
        info!(
            capture_id = %request.capture_id,
            artifact = %artifact.name,
            bytes = artifact.data.len(),
            observation_id = %receipt.observation_id,
            "artifact uploaded"
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_doubles_to_cap_and_resets() {
        let mut backoff = Backoff::new();
        let delays: Vec<u64> = (0..8).map(|_| backoff.next_delay().as_secs()).collect();
        assert_eq!(delays, [1, 2, 4, 8, 16, 30, 30, 30]);
        backoff.reset();
        assert_eq!(backoff.next_delay(), BACKOFF_START);
    }

    #[test]
    fn retry_delay_ramps_and_decays_smoothly() {
        let mut delay = Duration::ZERO;
        delay = next_retry_delay(delay, 3, true);
        assert_eq!(delay, Duration::from_millis(250));
        delay = next_retry_delay(delay, 1, true);
        assert_eq!(delay, Duration::from_millis(500));
        delay = next_retry_delay(delay, 1, true);
        assert_eq!(delay, Duration::from_secs(1));
        delay = next_retry_delay(delay, 1, true);
        assert_eq!(delay, Duration::from_secs(2));
        delay = next_retry_delay(delay, 1, true);
        assert_eq!(delay, Duration::from_secs(4));
        delay = next_retry_delay(delay, 1, true);
        assert_eq!(delay, RETRY_BACKOFF_MAX);

        // One interleaved clean ack halves instead of wiping backoff to zero.
        delay = next_retry_delay(delay, 0, false);
        assert_eq!(delay, Duration::from_millis(2_500));
        // An error ack with no requeues does not decay backoff.
        delay = next_retry_delay(delay, 0, true);
        assert_eq!(delay, Duration::from_millis(2_500));
        // Sustained clean acks drain cleanly to zero.
        delay = next_retry_delay(delay, 0, false);
        assert_eq!(delay, Duration::from_millis(1_250));
        delay = next_retry_delay(delay, 0, false);
        assert_eq!(delay, Duration::from_millis(625));
        delay = next_retry_delay(delay, 0, false);
        assert_eq!(
            delay,
            Duration::from_millis(312) + Duration::from_micros(500)
        );
        delay = next_retry_delay(delay, 0, false);
        assert_eq!(delay, Duration::ZERO);
    }
}

#[cfg(test)]
mod session_tests {
    use std::sync::Mutex;

    use sparks_proto::pb::node_control_server::{NodeControl, NodeControlServer};
    use tokio::net::TcpListener;
    use tokio_stream::wrappers::TcpListenerStream;
    use tonic::{Request, Response, Status, Streaming};

    use super::*;
    use crate::virtual_node::{V4, VirtualNode};

    struct MockCore {
        events: mpsc::UnboundedSender<pb::NodeEvent>,
        batches: mpsc::UnboundedSender<pb::TelemetryBatch>,
        uploads: mpsc::UnboundedSender<pb::ArtifactChunk>,
        commands: Mutex<Option<mpsc::Receiver<pb::ControlCommand>>>,
    }

    #[tonic::async_trait]
    impl NodeControl for MockCore {
        type ControlStreamStream = ReceiverStream<Result<pb::ControlCommand, Status>>;
        type TelemetryStreamStream = ReceiverStream<Result<pb::TelemetryAck, Status>>;

        async fn control_stream(
            &self,
            request: Request<Streaming<pb::NodeEvent>>,
        ) -> Result<Response<Self::ControlStreamStream>, Status> {
            let mut inbound = request.into_inner();
            let events = self.events.clone();
            tokio::spawn(async move {
                while let Ok(Some(event)) = inbound.message().await {
                    let _ = events.send(event);
                }
            });
            let mut commands = lock(&self.commands)
                .take()
                .ok_or_else(|| Status::failed_precondition("one session only"))?;
            let (tx, rx) = mpsc::channel(8);
            tokio::spawn(async move {
                while let Some(command) = commands.recv().await {
                    if tx.send(Ok(command)).await.is_err() {
                        break;
                    }
                }
            });
            Ok(Response::new(ReceiverStream::new(rx)))
        }

        async fn telemetry_stream(
            &self,
            request: Request<Streaming<pb::TelemetryBatch>>,
        ) -> Result<Response<Self::TelemetryStreamStream>, Status> {
            let mut inbound = request.into_inner();
            let batches = self.batches.clone();
            let (tx, rx) = mpsc::channel(32);
            tokio::spawn(async move {
                while let Ok(Some(batch)) = inbound.message().await {
                    let ack = pb::TelemetryAck {
                        batch_seq: batch.batch_seq,
                        committed_event_ids: batch
                            .items
                            .iter()
                            .map(|i| crate::spool::item_event_id(i).to_string())
                            .collect(),
                        ..Default::default()
                    };
                    let _ = batches.send(batch);
                    if tx.send(Ok(ack)).await.is_err() {
                        break;
                    }
                }
            });
            Ok(Response::new(ReceiverStream::new(rx)))
        }

        async fn upload_artifact(
            &self,
            request: Request<Streaming<pb::ArtifactChunk>>,
        ) -> Result<Response<pb::ArtifactReceipt>, Status> {
            let mut inbound = request.into_inner();
            let mut capture_id = String::new();
            while let Some(chunk) = inbound.message().await? {
                capture_id.clone_from(&chunk.capture_id);
                let _ = self.uploads.send(chunk);
            }
            Ok(Response::new(pb::ArtifactReceipt {
                capture_id,
                observation_id: "obs-1".into(),
                ..Default::default()
            }))
        }
    }

    async fn next<T>(rx: &mut mpsc::UnboundedReceiver<T>, mut pred: impl FnMut(&T) -> bool) -> T {
        tokio::time::timeout(Duration::from_secs(90), async {
            loop {
                let item = rx.recv().await.expect("channel closed");
                if pred(&item) {
                    return item;
                }
            }
        })
        .await
        .expect("timed out waiting for message")
    }

    fn result_for(command_id: &'static str) -> impl FnMut(&pb::NodeEvent) -> bool {
        move |e| matches!(&e.payload, Some(pb::node_event::Payload::CommandResult(r)) if r.command_id == command_id)
    }

    fn command_result(event: pb::NodeEvent) -> pb::CommandResult {
        match event.payload {
            Some(pb::node_event::Payload::CommandResult(r)) => r,
            other => panic!("not a command result: {other:?}"),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn virtual_node_session_against_mock_core() {
        let (events_tx, mut events) = mpsc::unbounded_channel();
        let (batches_tx, mut batches) = mpsc::unbounded_channel();
        let (uploads_tx, mut uploads) = mpsc::unbounded_channel();
        let (command_tx, command_rx) = mpsc::channel(8);
        let mock = MockCore {
            events: events_tx,
            batches: batches_tx,
            uploads: uploads_tx,
            commands: Mutex::new(Some(command_rx)),
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(NodeControlServer::new(mock))
                .serve_with_incoming(TcpListenerStream::new(listener)),
        );

        let node = VirtualNode::new("node-test", "PHX");
        let uplink = Uplink::new();
        node.start(uplink.clone());
        let config = LinkConfig {
            core_url: format!("http://{addr}"),
            node_token: None,
        };
        tokio::spawn(run(node, uplink, config));

        let snapshot = next(&mut events, |e| {
            matches!(e.payload, Some(pb::node_event::Payload::Snapshot(_)))
        })
        .await;
        let Some(pb::node_event::Payload::Snapshot(snapshot)) = snapshot.payload else {
            unreachable!()
        };
        assert_eq!(snapshot.node_id, "node-test");
        assert_eq!(snapshot.receivers.len(), 3);
        assert!(snapshot.receivers.iter().all(|r| r.is_virtual));

        let mut seen = (0, 0, 0, 0, 0);
        let mut ids = std::collections::HashSet::new();
        while seen.0 == 0 || seen.1 < 5 || seen.2 == 0 || seen.3 == 0 {
            let batch = next(&mut batches, |_| true).await;
            assert_eq!(batch.node_id, "node-test");
            for item in &batch.items {
                use pb::telemetry_item::Item;
                let id = crate::spool::item_event_id(item);
                let uuid = uuid::Uuid::parse_str(id).expect("uuid event id");
                assert_eq!(uuid.get_version_num(), 7);
                assert!(ids.insert(id.to_string()), "duplicate event id {id}");
                match item.item.as_ref().unwrap() {
                    Item::PsdTile(_) => seen.0 += 1,
                    Item::VoiceClip(v) => {
                        assert_eq!(&v.audio_bytes[..4], b"RIFF");
                        assert!(!v.precomputed_transcript.is_empty());
                        seen.1 += 1;
                    }
                    Item::AdsbFrame(_) => seen.2 += 1,
                    Item::DecodedPacket(p) => {
                        assert_eq!(p.band, "ism_433");
                        seen.3 += 1;
                    }
                    Item::Gap(_) => seen.4 += 1,
                }
            }
        }

        let hold = next(
            &mut events,
            |e| matches!(&e.payload, Some(pb::node_event::Payload::HoldChange(h)) if h.active),
        )
        .await;
        assert!(
            matches!(hold.payload, Some(pb::node_event::Payload::HoldChange(h)) if h.hold_id == "hold-w7ara")
        );

        let allocation = |id: &str, center_freq_hz, expected_generation| pb::ControlCommand {
            command_id: id.into(),
            payload: Some(pb::control_command::Payload::ApplyAllocation(
                pb::ApplyAllocation {
                    allocation: Some(pb::AllocationSpec {
                        allocation_id: format!("alloc-{id}"),
                        receiver_id: V4.into(),
                        center_freq_hz,
                        sample_rate_hz: 2_400_000,
                        fixed_gain_db: 29.7,
                        band: "airband".into(),
                        ..Default::default()
                    }),
                    expected_generation,
                },
            )),
        };

        command_tx
            .send(allocation("blocked", 930_000_000, 1))
            .await
            .unwrap();
        let rejected = command_result(next(&mut events, result_for("blocked")).await);
        assert!(!rejected.accepted);
        assert!(
            rejected.error.contains("blocked band"),
            "{}",
            rejected.error
        );

        command_tx
            .send(allocation("good", 119_500_000, 1))
            .await
            .unwrap();
        let accepted = command_result(next(&mut events, result_for("good")).await);
        assert!(accepted.accepted, "{}", accepted.error);
        assert_eq!(accepted.receiver_generation, 2);
        let after = next(&mut events, |e| {
            matches!(&e.payload, Some(pb::node_event::Payload::Snapshot(s))
                if s.statuses.iter().any(|st| st.active_allocation_id == "alloc-good"))
        })
        .await;
        assert!(after.payload.is_some());

        command_tx
            .send(pb::ControlCommand {
                command_id: "cap".into(),
                payload: Some(pb::control_command::Payload::CaptureRequest(
                    pb::CaptureRequest {
                        capture_id: "cap-1".into(),
                        receiver_id: V4.into(),
                        freq_hz: 118_700_000,
                        bw_hz: 25_000,
                        include_spectrogram: true,
                        ..Default::default()
                    },
                )),
            })
            .await
            .unwrap();
        let done = command_result(next(&mut events, result_for("cap")).await);
        assert!(done.accepted, "{}", done.error);

        let mut png = Vec::new();
        let mut last_seen = false;
        while let Ok(chunk) = uploads.try_recv() {
            assert_eq!(chunk.capture_id, "cap-1");
            assert_eq!(chunk.artifact_name, "spectrogram.png");
            let meta: serde_json::Value = serde_json::from_str(&chunk.metadata_json).unwrap();
            assert!(meta["features"]["peak_snr_db"].as_f64().unwrap() > 10.0);
            last_seen |= chunk.is_last;
            png.extend(chunk.data);
        }
        assert!(last_seen);
        assert_eq!(&png[..8], b"\x89PNG\r\n\x1a\n");
    }

    struct FlakyUploadCore {
        responses: Mutex<std::collections::VecDeque<Result<pb::ArtifactReceipt, Status>>>,
        attempts: std::sync::atomic::AtomicUsize,
    }

    #[tonic::async_trait]
    impl NodeControl for FlakyUploadCore {
        type ControlStreamStream = ReceiverStream<Result<pb::ControlCommand, Status>>;
        type TelemetryStreamStream = ReceiverStream<Result<pb::TelemetryAck, Status>>;

        async fn control_stream(
            &self,
            _request: Request<Streaming<pb::NodeEvent>>,
        ) -> Result<Response<Self::ControlStreamStream>, Status> {
            Err(Status::unimplemented("unused"))
        }

        async fn telemetry_stream(
            &self,
            _request: Request<Streaming<pb::TelemetryBatch>>,
        ) -> Result<Response<Self::TelemetryStreamStream>, Status> {
            Err(Status::unimplemented("unused"))
        }

        async fn upload_artifact(
            &self,
            request: Request<Streaming<pb::ArtifactChunk>>,
        ) -> Result<Response<pb::ArtifactReceipt>, Status> {
            let mut inbound = request.into_inner();
            while inbound.message().await?.is_some() {}
            self.attempts
                .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            match lock(&self.responses).pop_front() {
                Some(Ok(r)) => Ok(Response::new(r)),
                Some(Err(status)) => Err(status),
                None => Err(Status::internal("unexpected attempt")),
            }
        }
    }

    #[tokio::test]
    async fn upload_artifact_retries_transient_errors_and_stops_on_permanent() {
        use std::sync::atomic::Ordering;

        let flaky = Arc::new(FlakyUploadCore {
            responses: Mutex::new(std::collections::VecDeque::from([
                Err(Status::unavailable("db pool busy")),
                Err(Status::internal("transient pg hiccup")),
                Ok(pb::ArtifactReceipt {
                    capture_id: "cap-retry".into(),
                    observation_id: "obs-retry".into(),
                    ..Default::default()
                }),
                Err(Status::permission_denied("no grant")),
            ])),
            attempts: std::sync::atomic::AtomicUsize::new(0),
        });
        struct Shared(Arc<FlakyUploadCore>);
        #[tonic::async_trait]
        impl NodeControl for Shared {
            type ControlStreamStream = ReceiverStream<Result<pb::ControlCommand, Status>>;
            type TelemetryStreamStream = ReceiverStream<Result<pb::TelemetryAck, Status>>;
            async fn control_stream(
                &self,
                req: Request<Streaming<pb::NodeEvent>>,
            ) -> Result<Response<Self::ControlStreamStream>, Status> {
                self.0.control_stream(req).await
            }
            async fn telemetry_stream(
                &self,
                req: Request<Streaming<pb::TelemetryBatch>>,
            ) -> Result<Response<Self::TelemetryStreamStream>, Status> {
                self.0.telemetry_stream(req).await
            }
            async fn upload_artifact(
                &self,
                req: Request<Streaming<pb::ArtifactChunk>>,
            ) -> Result<Response<pb::ArtifactReceipt>, Status> {
                self.0.upload_artifact(req).await
            }
        }

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(NodeControlServer::new(Shared(flaky.clone())))
                .serve_with_incoming(TcpListenerStream::new(listener)),
        );
        let mut client = NodeControlClient::connect(format!("http://{addr}"))
            .await
            .unwrap();
        let req = pb::CaptureRequest {
            capture_id: "cap-retry".into(),
            receiver_id: "rx-1".into(),
            ..Default::default()
        };
        let artifact = crate::capture::Artifact {
            name: "spectrogram.png".into(),
            content_type: "image/png",
            data: b"png-bytes".to_vec(),
        };

        let receipt = upload_artifact_with_retry(&mut client, None, &req, "PHX", &artifact, "{}")
            .await
            .expect("should recover on 3rd attempt");
        assert_eq!(receipt.observation_id, "obs-retry");
        assert_eq!(flaky.attempts.load(Ordering::Acquire), 3);

        // Permanent PermissionDenied must not retry.
        let err = upload_artifact_with_retry(&mut client, None, &req, "PHX", &artifact, "{}")
            .await
            .expect_err("permission denied must fail immediately");
        assert!(format!("{err:#}").contains("no grant"), "{err:#}");
        assert_eq!(flaky.attempts.load(Ordering::Acquire), 4);
    }
}
