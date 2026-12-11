use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, bail};
use sparks_proto::pb::{self, node_control_client::NodeControlClient};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::{MissedTickBehavior, interval, sleep};
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint};
use tracing::{debug, info, warn};

use crate::capture::{build_bundle, chunk_artifact};
use crate::control::{Driver, execute, receiver_generation};
use crate::live::{FrameQueue, LiveSessions, forward_frames};
use crate::uplink::Uplink;
use crate::util::{lock, now_unix_ms};

const SESSION_OPEN_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_CAPTURES: usize = 4;

#[derive(Default)]
struct Captures {
    tasks: JoinSet<pb::CommandResult>,
    unsent: Option<pb::CommandResult>,
}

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
const LIVE_UPLINK_QUEUE: usize = 1;
const LIVE_ACK_WAIT: Duration = Duration::from_secs(2);

#[derive(Clone)]
pub struct LinkConfig {
    pub core_url: String,
    pub node_token: Option<String>,
    pub ca_cert: Option<PathBuf>,
}

impl std::fmt::Debug for LinkConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LinkConfig")
            .field("core_url", &self.core_url)
            .field(
                "node_token",
                &self.node_token.as_ref().map(|_| "<redacted>"),
            )
            .field("ca_cert", &self.ca_cert)
            .finish()
    }
}

/// Builds a gRPC endpoint for `sparks-core`, enabling TLS with system/WebPKI roots (plus an
/// optional custom CA PEM) whenever `core_url` uses `https://` or `ca_cert` is provided.
pub fn build_endpoint(core_url: &str, ca_cert: Option<&Path>) -> anyhow::Result<Endpoint> {
    let mut endpoint = Endpoint::from_shared(core_url.to_string())
        .with_context(|| format!("invalid core_url {core_url}"))?
        .connect_timeout(SESSION_OPEN_TIMEOUT)
        .http2_keep_alive_interval(Duration::from_secs(20))
        .keep_alive_timeout(Duration::from_secs(10))
        .keep_alive_while_idle(true)
        .tcp_keepalive(Some(Duration::from_secs(30)));

    let ca_cert = ca_cert
        .filter(|p| !p.as_os_str().is_empty() && p.to_str().is_none_or(|s| !s.trim().is_empty()));
    let wants_tls = core_url
        .trim_start()
        .get(..8)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("https://"));
    if wants_tls || ca_cert.is_some() {
        let mut tls = ClientTlsConfig::new().with_enabled_roots();
        if let Some(path) = ca_cert {
            let pem = std::fs::read(path)
                .with_context(|| format!("reading CA certificate {}", path.display()))?;
            tls = tls.ca_certificate(Certificate::from_pem(pem));
        }
        endpoint = endpoint
            .tls_config(tls)
            .with_context(|| format!("configuring TLS for {core_url}"))?;
    }

    Ok(endpoint)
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
    let mut captures = Captures::default();
    loop {
        match session(&driver, &uplink, &config, &mut backoff, &mut captures).await {
            Ok(()) => info!("core closed the control stream"),
            Err(error) => warn!("core session ended: {error:#}"),
        }
        uplink.detach();
        lock(driver.plane()).set_online(false, now_unix_ms());
        let delay = backoff.next_delay();
        info!("reconnecting to {} in {delay:?}", config.core_url);
        let deadline = tokio::time::Instant::now() + delay;
        loop {
            if let Err(error) = expire_offline(driver.clone()).await {
                warn!(%error,"offline expiry failed");
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                break;
            }
            sleep((deadline - now).min(Duration::from_secs(1))).await;
        }
    }
}

async fn expire_offline<D: Driver>(driver: Arc<D>) -> anyhow::Result<bool> {
    tokio::task::spawn_blocking(move || {
        let expired = lock(driver.plane()).expire_offline_allocations(now_unix_ms());
        let changed = !expired.is_empty();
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
        changed
    })
    .await
    .context("offline expiry worker failed")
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
    captures: &mut Captures,
) -> anyhow::Result<()> {
    let channel = build_endpoint(&config.core_url, config.ca_cert.as_deref())?
        .connect()
        .await
        .with_context(|| format!("connect {}", config.core_url))?;
    let mut client = NodeControlClient::new(channel);

    expire_offline(driver.clone()).await?;
    let (event_tx, event_rx) = mpsc::channel(EVENT_QUEUE);
    event_tx
        .send(snapshot_event(driver.as_ref(), uplink))
        .await
        .context("queue initial snapshot")?;
    let inbound = tokio::time::timeout(
        SESSION_OPEN_TIMEOUT,
        client.control_stream(attach_auth(
            ReceiverStream::new(event_rx),
            config.node_token.as_deref(),
        )?),
    )
    .await
    .context("control_stream handshake timed out")?
    .context("open control stream")?
    .into_inner();

    let (batch_tx, batch_rx) = mpsc::channel(BATCH_QUEUE);
    let acks = tokio::time::timeout(
        SESSION_OPEN_TIMEOUT,
        client.telemetry_stream(attach_auth(
            ReceiverStream::new(batch_rx),
            config.node_token.as_deref(),
        )?),
    )
    .await
    .context("telemetry_stream handshake timed out")?
    .context("open telemetry stream")?
    .into_inner();

    if expire_offline(driver.clone()).await? {
        event_tx
            .send(snapshot_event(driver.as_ref(), uplink))
            .await
            .context("refresh snapshot after handshake")?;
    }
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
        captures,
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
    captures: &mut Captures,
) -> anyhow::Result<()> {
    let node_id = lock(driver.plane()).node_id().to_string();
    let site_tag = lock(driver.plane()).site_tag().to_string();

    let (retry_tx, retry_rx) = tokio::sync::watch::channel(Duration::ZERO);
    let mut infra: JoinSet<anyhow::Result<()>> = JoinSet::new();
    infra.spawn({
        let (uplink, node_id) = (uplink.clone(), node_id.clone());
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

    let mut live = LiveSessions::new(node_id);
    let mut status_tick = interval(STATUS_INTERVAL);
    status_tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    status_tick.tick().await;

    loop {
        if let Some(result) = &captures.unsent {
            event_tx
                .send(event(pb::node_event::Payload::CommandResult(
                    result.clone(),
                )))
                .await
                .context("send capture result")?;
            captures.unsent = None;
        }
        tokio::select! {
            biased;
            Some(finished) = captures.tasks.join_next(), if !captures.tasks.is_empty() => {
                match finished {
                    Ok(result) => captures.unsent = Some(result),
                    Err(error) => warn!(%error, "capture worker panicked"),
                }
            }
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
                    captures,
                    &mut live,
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
    captures: &mut Captures,
    live: &mut LiveSessions,
    command: pb::ControlCommand,
) -> anyhow::Result<()> {
    use pb::control_command::Payload;

    let live_outcome = match &command.payload {
        Some(Payload::LiveAudioStart(spec)) => Some((
            spec.receiver_id.as_str(),
            live.start(
                spec,
                || driver.live_source(&spec.receiver_id),
                |queue, cancel| {
                    live_uplink(
                        client.clone(),
                        node_token.map(str::to_string),
                        queue,
                        cancel,
                    )
                },
            )
            .map(drop),
        )),
        Some(Payload::LiveAudioStop(stop)) => {
            live.stop(stop);
            Some((stop.receiver_id.as_str(), Ok(())))
        }
        _ => None,
    };
    if let Some((receiver_id, outcome)) = live_outcome {
        if let Err(error) = &outcome {
            warn!(command_id = %command.command_id, "rejected live audio: {error}");
        }
        let result = pb::CommandResult {
            command_id: command.command_id.clone(),
            accepted: outcome.is_ok(),
            error: outcome.err().unwrap_or_default(),
            receiver_generation: receiver_generation(driver.as_ref(), receiver_id),
        };
        event_tx
            .send(event(pb::node_event::Payload::CommandResult(result)))
            .await
            .context("send live audio result")?;
        return Ok(());
    }

    if let Some(Payload::CaptureRequest(request)) = &command.payload {
        if captures.tasks.len() >= MAX_CAPTURES {
            let result = pb::CommandResult {
                command_id: command.command_id,
                error: "capture workers busy".into(),
                receiver_generation: receiver_generation(driver.as_ref(), &request.receiver_id),
                accepted: false,
            };
            event_tx
                .send(event(pb::node_event::Payload::CommandResult(result)))
                .await
                .context("report capture limit")?;
            return Ok(());
        }
        let driver = driver.clone();
        let mut client = client.clone();
        let node_token = node_token.map(str::to_string);
        let command_id = command.command_id.clone();
        let request = request.clone();
        let site_tag = site_tag.to_string();
        captures.tasks.spawn(async move {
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
            pb::CommandResult {
                command_id,
                accepted: outcome.is_ok(),
                error: outcome.err().map(|e| format!("{e:#}")).unwrap_or_default(),
                receiver_generation: receiver_generation(driver.as_ref(), &request.receiver_id),
            }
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
    if accepted {
        event_tx
            .send(snapshot_event(driver.as_ref(), uplink))
            .await
            .context("send snapshot")?;
    }
    for change in executed.hold_changes {
        event_tx
            .send(event(pb::node_event::Payload::HoldChange(change)))
            .await
            .context("send hold change")?;
    }
    Ok(())
}

/// Streams one live session's frames to Core until the queue closes, the session is cancelled or
/// Core ends the call.
async fn live_uplink(
    mut client: NodeControlClient<Channel>,
    node_token: Option<String>,
    queue: Arc<FrameQueue>,
    cancel: tokio::sync::watch::Receiver<bool>,
) {
    let (tx, rx) = mpsc::channel(LIVE_UPLINK_QUEUE);
    let request = match attach_auth(ReceiverStream::new(rx), node_token.as_deref()) {
        Ok(request) => request,
        Err(error) => {
            warn!("live audio uplink not opened: {error:#}");
            return;
        }
    };
    let forward = async move { forward_frames(&queue, cancel, tx).await };
    let call = client.live_audio_uplink(request);
    tokio::pin!(call);
    let result = tokio::select! {
        result = &mut call => result,
        () = forward => match tokio::time::timeout(LIVE_ACK_WAIT, call).await {
            Ok(result) => result,
            Err(_) => {
                debug!("live audio ack timed out");
                return;
            }
        },
    };
    match result {
        Ok(ack) => {
            let ack = ack.into_inner();
            debug!(
                session_id = ack.session_id,
                frames = ack.frames_received,
                reason = ack.reason,
                "live audio uplink closed"
            );
        }
        Err(status) => warn!("live audio uplink ended: {status}"),
    }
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
    artifact: Arc<crate::capture::Artifact>,
    metadata_json: &str,
) -> anyhow::Result<pb::ArtifactReceipt> {
    let mut delays = UPLOAD_RETRY_DELAYS.iter().copied();
    let mut attempt = 0usize;
    loop {
        attempt += 1;
        let chunks = chunk_artifact(request, site_tag, artifact.clone(), metadata_json);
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
    let bundle = tokio::task::spawn_blocking(move || build_bundle(&request_owned, iq))
        .await
        .context("capture worker panicked")??;

    info!(
        capture_id = %request.capture_id,
        modulation = %bundle.features.modulation_hint,
        peak_snr_db = bundle.features.peak_snr_db,
        "features extracted"
    );
    for artifact in bundle.artifacts {
        let artifact = Arc::new(artifact);
        let receipt = upload_artifact_with_retry(
            client,
            node_token,
            request,
            site_tag,
            artifact.clone(),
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
        commands: Mutex<std::collections::VecDeque<mpsc::Receiver<pb::ControlCommand>>>,
        upload_gate: Option<Arc<tokio::sync::Semaphore>>,
        /// `(authorization header, frame)`; a frame with `status_reason == STREAM_END` marks the
        /// end of one uplink call.
        live: mpsc::UnboundedSender<(String, pb::LiveAudioFrame)>,
    }

    const STREAM_END: &str = "test:stream_end";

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
                .pop_front()
                .ok_or_else(|| Status::failed_precondition("no test session"))?;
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
            if let Some(gate) = &self.upload_gate {
                gate.acquire().await.unwrap().forget();
            }
            Ok(Response::new(pb::ArtifactReceipt {
                capture_id,
                observation_id: "obs-1".into(),
                ..Default::default()
            }))
        }

        async fn live_audio_uplink(
            &self,
            request: Request<Streaming<pb::LiveAudioFrame>>,
        ) -> Result<Response<pb::LiveAudioAck>, Status> {
            let auth = request
                .metadata()
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .unwrap_or_default()
                .to_string();
            let mut inbound = request.into_inner();
            let (mut frames, mut session_id) = (0, String::new());
            while let Ok(Some(frame)) = inbound.message().await {
                frames += 1;
                session_id.clone_from(&frame.session_id);
                let _ = self.live.send((auth.clone(), frame));
            }
            let end = pb::LiveAudioFrame {
                session_id: session_id.clone(),
                status_reason: STREAM_END.into(),
                ..Default::default()
            };
            let _ = self.live.send((auth, end));
            Ok(Response::new(pb::LiveAudioAck {
                session_id,
                frames_received: frames,
                reason: String::new(),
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
            commands: Mutex::new([command_rx].into()),
            upload_gate: None,
            live: mpsc::unbounded_channel().0,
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
            ca_cert: None,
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
                        assert_eq!(p.band, "ism433");
                        assert_eq!(p.kind, "ism");
                        seen.3 += 1;
                    }
                    Item::Gap(_) => seen.4 += 1,
                    Item::RfHit(_) => {}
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

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn capture_limit_and_results_survive_stream_replacement() {
        let (event_tx, mut events) = mpsc::unbounded_channel();
        let (upload_tx, mut uploads) = mpsc::unbounded_channel();
        let (first, first_rx) = mpsc::channel(8);
        let (_second, second_rx) = mpsc::channel(8);
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let mock = MockCore {
            events: event_tx,
            uploads: upload_tx,
            batches: mpsc::unbounded_channel().0,
            commands: Mutex::new([first_rx, second_rx].into()),
            upload_gate: Some(gate.clone()),
            live: mpsc::unbounded_channel().0,
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(NodeControlServer::new(mock))
                .serve_with_incoming(TcpListenerStream::new(listener)),
        );
        let node = VirtualNode::new("test", "test");
        let stale = pb::AllocationSpec {
            receiver_id: V4.into(),
            allocation_id: "expired".into(),
            center_freq_hz: 119_500_000,
            band: "airband".into(),
            sample_rate_hz: 2_400_000,
            fixed_gain_db: 29.7,
            offline_deadline_unix_ms: now_unix_ms() - 1000,
            ..Default::default()
        };
        lock(node.plane()).set_online(true, now_unix_ms());
        lock(node.plane())
            .apply(&pb::ApplyAllocation {
                allocation: Some(stale),
                expected_generation: 1,
            })
            .unwrap();
        lock(node.plane()).set_online(false, now_unix_ms());
        let worker = tokio::spawn(run(
            node,
            Uplink::new(),
            LinkConfig {
                core_url: format!("http://{addr}"),
                node_token: None,
                ca_cert: None,
            },
        ));
        let snapshot =
            |e: &pb::NodeEvent| matches!(e.payload, Some(pb::node_event::Payload::Snapshot(_)));
        let initial = next(&mut events, snapshot).await;
        assert!(
            matches!(initial.payload,Some(pb::node_event::Payload::Snapshot(s)) if s.statuses.iter().all(|r| r.active_allocation_id.is_empty()))
        );
        for i in 0..=MAX_CAPTURES {
            first
                .send(pb::ControlCommand {
                    command_id: i.to_string(),
                    payload: Some(pb::control_command::Payload::CaptureRequest(
                        pb::CaptureRequest {
                            capture_id: i.to_string(),
                            receiver_id: V4.into(),
                            freq_hz: 118_700_000,
                            t0_unix_ms: 1000,
                            t1_unix_ms: 1020,
                            include_iq: true,
                            ..Default::default()
                        },
                    )),
                })
                .await
                .unwrap();
        }
        let busy = next(
            &mut events,
            |e| matches!(&e.payload,Some(pb::node_event::Payload::CommandResult(r)) if !r.accepted),
        )
        .await;
        assert_eq!(command_result(busy).command_id, MAX_CAPTURES.to_string());
        for _ in 0..MAX_CAPTURES {
            next(&mut uploads, |chunk| chunk.is_last).await;
        }
        drop(first);
        next(&mut events, snapshot).await;
        gate.add_permits(MAX_CAPTURES);
        let mut ids = std::collections::HashSet::new();
        for _ in 0..MAX_CAPTURES {
            let result = command_result(
                next(&mut events, |e| {
                    matches!(e.payload, Some(pb::node_event::Payload::CommandResult(_)))
                })
                .await,
            );
            assert!(result.accepted, "{}", result.error);
            assert!(ids.insert(result.command_id));
        }
        worker.abort();
    }

    fn live_start(
        id: &str,
        session_id: &str,
        freq_hz: u64,
        mode: pb::DemodMode,
    ) -> pb::ControlCommand {
        pb::ControlCommand {
            command_id: id.into(),
            payload: Some(pb::control_command::Payload::LiveAudioStart(
                pb::LiveAudioSpec {
                    session_id: session_id.into(),
                    receiver_id: V4.into(),
                    freq_hz,
                    bw_hz: 10_000,
                    mode: mode as i32,
                    squelch_snr_db: Some(10.0),
                    squelch_open: false,
                    deemphasis: true,
                },
            )),
        }
    }

    async fn next_live(
        rx: &mut mpsc::UnboundedReceiver<(String, pb::LiveAudioFrame)>,
        pred: impl Fn(&pb::LiveAudioFrame) -> bool,
    ) -> (String, pb::LiveAudioFrame) {
        next(rx, |(_, f)| pred(f)).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn live_audio_sessions_against_mock_core() {
        let (events_tx, mut events) = mpsc::unbounded_channel();
        let (live_tx, mut live) = mpsc::unbounded_channel();
        let (command_tx, command_rx) = mpsc::channel(8);
        let mock = MockCore {
            events: events_tx,
            batches: mpsc::unbounded_channel().0,
            uploads: mpsc::unbounded_channel().0,
            commands: Mutex::new([command_rx].into()),
            upload_gate: None,
            live: live_tx,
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
        let worker = tokio::spawn(run(
            node.clone(),
            uplink,
            LinkConfig {
                core_url: format!("http://{addr}"),
                node_token: Some("live-secret".into()),
                ca_cert: None,
            },
        ));
        next(&mut events, |e| {
            matches!(e.payload, Some(pb::node_event::Payload::Snapshot(_)))
        })
        .await;
        let tuning_before = lock(node.plane()).receiver(V4).unwrap().tuning;

        let tower = 119_200_000;
        command_tx
            .send(live_start("l1", "s1", tower, pb::DemodMode::Am))
            .await
            .unwrap();
        let started = command_result(next(&mut events, result_for("l1")).await);
        assert!(started.accepted, "{}", started.error);
        let (auth, audio) = next_live(&mut live, |f| f.session_id == "s1" && f.squelch_open).await;
        assert_eq!(auth, "Bearer live-secret");
        assert!(audio.in_span);
        assert_eq!(audio.pcm_s16le.len(), 1_280);
        assert_eq!(audio.sample_rate_hz, 16_000);
        assert_eq!(audio.freq_hz, tower);
        assert_eq!(audio.node_id, "node-test");
        assert_eq!(audio.receiver_center_hz, tuning_before.center_freq_hz);
        assert!(audio.snr_db > 10.0, "{audio:?}");
        assert_eq!(
            lock(node.plane()).receiver(V4).unwrap().tuning,
            tuning_before,
            "a live tap never retunes"
        );
        assert!(
            lock(node.plane())
                .receiver(V4)
                .unwrap()
                .allocation
                .is_none()
        );

        // Same session id: parameters change in place; no second session appears.
        command_tx
            .send(live_start("l1b", "s1", tower + 100_000, pb::DemodMode::Nfm))
            .await
            .unwrap();
        assert!(command_result(next(&mut events, result_for("l1b")).await).accepted);
        next_live(&mut live, |f| {
            f.session_id == "s1" && f.freq_hz == tower + 100_000 && f.squelch_open
        })
        .await;

        command_tx
            .send(live_start("l2", "s2", tower, pb::DemodMode::Am))
            .await
            .unwrap();
        assert!(command_result(next(&mut events, result_for("l2")).await).accepted);
        command_tx
            .send(live_start("l3", "s3", tower, pb::DemodMode::Am))
            .await
            .unwrap();
        let refused = command_result(next(&mut events, result_for("l3")).await);
        assert!(!refused.accepted);
        assert_eq!(refused.error, crate::live::SESSION_LIMIT_ERROR);

        // An allocation hops the receiver to 2m: the tap pauses with out-of-span status frames.
        let hop =
            |id: &str, center_freq_hz: u64, band: &str, expected_generation| pb::ControlCommand {
                command_id: id.into(),
                payload: Some(pb::control_command::Payload::ApplyAllocation(
                    pb::ApplyAllocation {
                        allocation: Some(pb::AllocationSpec {
                            allocation_id: format!("alloc-{id}"),
                            receiver_id: V4.into(),
                            center_freq_hz,
                            sample_rate_hz: 2_400_000,
                            fixed_gain_db: 29.7,
                            band: band.into(),
                            ..Default::default()
                        }),
                        expected_generation,
                    },
                )),
            };
        command_tx
            .send(hop("away", 146_700_000, "2m", 1))
            .await
            .unwrap();
        assert!(command_result(next(&mut events, result_for("away")).await).accepted);
        let (_, paused) = next_live(&mut live, |f| f.session_id == "s2" && !f.in_span).await;
        assert_eq!(paused.status_reason, crate::live::REASON_OUT_OF_SPAN);
        assert_eq!(paused.receiver_center_hz, 146_700_000);
        assert!(paused.pcm_s16le.is_empty());

        command_tx
            .send(hop("back", 119_800_000, "airband", 2))
            .await
            .unwrap();
        assert!(command_result(next(&mut events, result_for("back")).await).accepted);
        next_live(&mut live, |f| {
            f.session_id == "s2" && f.in_span && f.pcm_s16le.len() == 1_280
        })
        .await;

        command_tx
            .send(pb::ControlCommand {
                command_id: "stop1".into(),
                payload: Some(pb::control_command::Payload::LiveAudioStop(
                    pb::LiveAudioStop {
                        session_id: "s1".into(),
                        receiver_id: V4.into(),
                    },
                )),
            })
            .await
            .unwrap();
        assert!(command_result(next(&mut events, result_for("stop1")).await).accepted);
        next_live(&mut live, |f| {
            f.session_id == "s1" && f.status_reason == STREAM_END
        })
        .await;

        // Losing the control stream tears down the remaining session.
        drop(command_tx);
        next_live(&mut live, |f| {
            f.session_id == "s2" && f.status_reason == STREAM_END
        })
        .await;
        worker.abort();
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

        async fn live_audio_uplink(
            &self,
            _request: Request<Streaming<pb::LiveAudioFrame>>,
        ) -> Result<Response<pb::LiveAudioAck>, Status> {
            Err(Status::unimplemented("unused"))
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
            async fn live_audio_uplink(
                &self,
                req: Request<Streaming<pb::LiveAudioFrame>>,
            ) -> Result<Response<pb::LiveAudioAck>, Status> {
                self.0.live_audio_uplink(req).await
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
        let artifact = Arc::new(crate::capture::Artifact {
            name: "spectrogram.png".into(),
            content_type: "image/png",
            data: b"png-bytes".to_vec(),
        });

        let receipt =
            upload_artifact_with_retry(&mut client, None, &req, "PHX", artifact.clone(), "{}")
                .await
                .expect("should recover on 3rd attempt");
        assert_eq!(receipt.observation_id, "obs-retry");
        assert_eq!(flaky.attempts.load(Ordering::Acquire), 3);

        // Permanent PermissionDenied must not retry.
        let err =
            upload_artifact_with_retry(&mut client, None, &req, "PHX", artifact.clone(), "{}")
                .await
                .expect_err("permission denied must fail immediately");
        assert!(format!("{err:#}").contains("no grant"), "{err:#}");
        assert_eq!(flaky.attempts.load(Ordering::Acquire), 4);
    }

    #[test]
    fn build_endpoint_supports_http_https_and_custom_ca() {
        assert!(build_endpoint("http://127.0.0.1:50051", None).is_ok());
        assert!(build_endpoint("http://127.0.0.1:50051", Some(Path::new(""))).is_ok());
        assert!(build_endpoint("https://sparks-grpc.example.com:50051", None).is_ok());
        assert!(build_endpoint("https://sparks-grpc.example.com:443", None).is_ok());
        let missing = Path::new("/nonexistent/sparks-test-ca.pem");
        assert!(build_endpoint("https://sparks-grpc.example.com", Some(missing)).is_err());

        let tmp = std::env::temp_dir().join(format!(
            "sparks-ca-test-{}.pem",
            uuid::Uuid::now_v7().simple()
        ));
        std::fs::write(
            &tmp,
            "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n",
        )
        .unwrap();
        let res = build_endpoint("https://sparks-grpc.example.com", Some(&tmp));
        let _ = std::fs::remove_file(&tmp);
        assert!(res.is_ok(), "custom CA PEM should parse cleanly: {res:?}");
    }

    #[tokio::test]
    async fn handle_command_sends_snapshot_before_hold_changes() {
        use crate::control::tests::{RX, state};
        use crate::control::{ControlPlane, Driver, Tuning};

        struct PlaneOnly(Mutex<ControlPlane>);
        impl Driver for PlaneOnly {
            fn plane(&self) -> &Mutex<ControlPlane> {
                &self.0
            }
            fn realize(&self, _: &str, _: &Tuning) -> anyhow::Result<()> {
                Ok(())
            }
            async fn capture(
                &self,
                _: &pb::CaptureRequest,
            ) -> anyhow::Result<crate::capture::CapturedIq> {
                anyhow::bail!("unused")
            }
            fn start(self: &Arc<Self>, _: Uplink) {}
        }

        let mut plane = ControlPlane::new("node-order", "PHX", vec![state()]);
        plane
            .apply(&pb::ApplyAllocation {
                allocation: Some(pb::AllocationSpec {
                    allocation_id: "cover-1".into(),
                    receiver_id: RX.into(),
                    center_freq_hz: 120_675_000,
                    sample_rate_hz: 2_400_000,
                    fixed_gain_db: 38.6,
                    band: "airband".into(),
                    hold_id: "hold-1".into(),
                    ..Default::default()
                }),
                expected_generation: 1,
            })
            .unwrap();
        let driver = Arc::new(PlaneOnly(Mutex::new(plane)));
        let uplink = Uplink::new();
        let (event_tx, mut event_rx) = mpsc::channel(16);
        let client = NodeControlClient::new(
            tonic::transport::Endpoint::from_static("http://127.0.0.1:50051").connect_lazy(),
        );
        let mut captures = super::Captures::default();
        let mut live = super::LiveSessions::new("node-order");
        let cmd = pb::ControlCommand {
            command_id: "revoke-1".into(),
            payload: Some(pb::control_command::Payload::RevokeHoldCover(
                pb::RevokeHoldCover {
                    receiver_id: RX.into(),
                    hold_id: "hold-1".into(),
                },
            )),
        };

        super::dispatch(
            &driver,
            &uplink,
            &client,
            None,
            &event_tx,
            "PHX",
            &mut captures,
            &mut live,
            cmd,
        )
        .await
        .unwrap();

        let mut kinds = Vec::new();
        while let Ok(ev) = event_rx.try_recv() {
            match ev.payload {
                Some(pb::node_event::Payload::CommandResult(r)) => {
                    assert!(r.accepted);
                    assert_eq!(r.receiver_generation, 3);
                    kinds.push("result");
                }
                Some(pb::node_event::Payload::Snapshot(s)) => {
                    assert_eq!(s.statuses[0].receiver_generation, 3);
                    kinds.push("snapshot");
                }
                Some(pb::node_event::Payload::HoldChange(h)) => {
                    assert!(!h.active);
                    assert_eq!(h.receiver_generation, 3);
                    kinds.push("hold");
                }
                other => panic!("unexpected event: {other:?}"),
            }
        }
        assert_eq!(kinds, ["result", "snapshot", "hold"]);
    }
}
