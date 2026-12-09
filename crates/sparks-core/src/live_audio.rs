use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Json;
use axum::extract::ws::{CloseFrame, Message, WebSocket, close_code};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sparks_proto::{BandPolicy, BandRange, pb};
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;
use tokio_stream::{Stream, StreamExt};
use tonic::Status;
use uuid::Uuid;

use crate::scheduler::{FleetState, LiveAudioTarget};
use crate::state::AppState;

pub const MAX_SESSIONS: usize = 4;
pub const MAX_SESSIONS_PER_RECEIVER: usize = 2;
pub const MAX_SESSION_LIFETIME: Duration = Duration::from_secs(2 * 60 * 60);
pub const FRAME_QUEUE_DEPTH: usize = 24;
pub const AUDIO_SAMPLE_RATE_HZ: u32 = 16_000;
pub const BW_MIN_HZ: u32 = 200;
pub const BW_MAX_HZ: u32 = 250_000;
/// Floor for the envelope/FM modes (AM, NFM, WFM); only CW and SSB filter narrower.
pub const ANALOG_BW_MIN_HZ: u32 = 4_000;
pub const CW_BW_MAX_HZ: u32 = 1_000;
pub const SSB_BW_MIN_HZ: u32 = 500;
pub const SSB_BW_MAX_HZ: u32 = 3_600;
pub const SQUELCH_MIN_DB: f32 = -10.0;
pub const SQUELCH_MAX_DB: f32 = 40.0;
pub const SQUELCH_DEFAULT_DB: f32 = 6.0;
pub const METER_INTERVAL: Duration = Duration::from_millis(100);
const SEND_TIMEOUT: Duration = Duration::from_secs(5);
const CLOSE_TIMEOUT: Duration = Duration::from_secs(2);
const STOP_FALLBACK_TIMEOUT: Duration = Duration::from_secs(2);
/// A 40 ms frame of 16 kHz s16le PCM is 1,280 bytes.
pub const MAX_UPLINK_PCM_BYTES: usize = 65_536;
const MAX_PENDING_STARTS: usize = 8;
/// The fixed IF stopband of the WFM demodulator, whatever `bw_hz` asks for.
const WFM_POLICY_BW_HZ: u32 = 250_000;
/// Offsets of the SSB/CW passband from the dial frequency in `sparks-dsp`'s demodulator.
const SSB_LOW_CUT_HZ: u32 = 300;
const CW_PITCH_HZ: u32 = 700;
/// Filter transition and channelizer margin beyond the SSB/CW passband edge.
const SSB_CW_MARGIN_HZ: u32 = 600;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LiveMode {
    Am,
    Nfm,
    Wfm,
    WfmMpx,
    Usb,
    Lsb,
    Cw,
}

impl LiveMode {
    pub const NAMES: &'static [&'static str] = &["am", "nfm", "wfm", "wfm_mpx", "usb", "lsb", "cw"];

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "am" => Some(Self::Am),
            "nfm" => Some(Self::Nfm),
            "wfm" => Some(Self::Wfm),
            "wfm_mpx" => Some(Self::WfmMpx),
            "usb" => Some(Self::Usb),
            "lsb" => Some(Self::Lsb),
            "cw" => Some(Self::Cw),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Am => "am",
            Self::Nfm => "nfm",
            Self::Wfm => "wfm",
            Self::WfmMpx => "wfm_mpx",
            Self::Usb => "usb",
            Self::Lsb => "lsb",
            Self::Cw => "cw",
        }
    }

    pub fn to_pb(self) -> pb::DemodMode {
        match self {
            Self::Am => pb::DemodMode::Am,
            Self::Nfm => pb::DemodMode::Nfm,
            Self::Wfm | Self::WfmMpx => pb::DemodMode::WfmMpx,
            Self::Usb => pb::DemodMode::Usb,
            Self::Lsb => pb::DemodMode::Lsb,
            Self::Cw => pb::DemodMode::Cw,
        }
    }

    pub fn default_bw_hz(self) -> u32 {
        match self {
            Self::Am => 10_000,
            Self::Nfm => 12_500,
            Self::Wfm | Self::WfmMpx => 200_000,
            Self::Usb | Self::Lsb => 2_800,
            Self::Cw => 500,
        }
    }

    /// Inclusive `bw_hz` range a request is clamped into.
    pub fn bw_range_hz(self) -> (u32, u32) {
        match self {
            Self::Am | Self::Nfm | Self::Wfm | Self::WfmMpx => (ANALOG_BW_MIN_HZ, BW_MAX_HZ),
            Self::Usb | Self::Lsb => (SSB_BW_MIN_HZ, SSB_BW_MAX_HZ),
            Self::Cw => (BW_MIN_HZ, CW_BW_MAX_HZ),
        }
    }

    pub fn default_deemphasis(self) -> bool {
        matches!(self, Self::Nfm | Self::Wfm)
    }
}

/// Query string of `GET /api/v1/live-audio` and body of a `tune` message; every field is optional
/// so a tune can change one knob and inherit the rest from the running session.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct LiveAudioParams {
    pub receiver_id: Option<String>,
    pub freq_hz: Option<u64>,
    pub mode: Option<String>,
    pub bw_hz: Option<u32>,
    pub squelch_snr_db: Option<f32>,
    pub squelch_open: Option<bool>,
    pub deemphasis: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct LiveAudioSettings {
    pub receiver_id: String,
    pub freq_hz: u64,
    pub mode: LiveMode,
    pub bw_hz: u32,
    pub squelch_snr_db: f32,
    pub squelch_open: bool,
    pub deemphasis: bool,
}

impl LiveAudioSettings {
    pub fn to_spec(&self, session_id: &str) -> pb::LiveAudioSpec {
        pb::LiveAudioSpec {
            session_id: session_id.to_string(),
            receiver_id: self.receiver_id.clone(),
            freq_hz: self.freq_hz,
            bw_hz: self.bw_hz,
            mode: self.mode.to_pb() as i32,
            squelch_snr_db: Some(self.squelch_snr_db),
            squelch_open: self.squelch_open,
            deemphasis: self.deemphasis,
        }
    }

    fn status_json(&self, kind: &str, session_id: &str) -> Value {
        json!({
            "type": kind,
            "session_id": session_id,
            "receiver_id": self.receiver_id,
            "freq_hz": self.freq_hz,
            "mode": self.mode.as_str(),
            "bw_hz": self.bw_hz,
            "sample_rate_hz": AUDIO_SAMPLE_RATE_HZ,
            "squelch_snr_db": self.squelch_snr_db,
            "squelch_open": self.squelch_open,
            "deemphasis": self.deemphasis,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveAudioError {
    pub status: StatusCode,
    pub message: String,
}

impl LiveAudioError {
    fn new(status: StatusCode, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
        }
    }

    fn bad_request(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, message)
    }
}

impl IntoResponse for LiveAudioError {
    fn into_response(self) -> Response {
        (self.status, Json(json!({ "error": self.message }))).into_response()
    }
}

/// Listen Live puts demodulated audio in a person's ears, so on top of the fleet policy it
/// refuses the whole 824-894 MHz ECPA cellular allocation (the fleet policy leaves the 849-869 MHz
/// gap open for spectrum survey) and the 929-932 MHz paging band.
pub fn live_audio_policy(fleet_policy: &BandPolicy) -> BandPolicy {
    let mut policy = fleet_policy.clone();
    for (name, start_hz, end_hz) in [
        ("ecpa_cellular_824_894", 824_000_000, 894_000_000),
        ("ecpa_paging_929_932", 929_000_000, 932_000_000),
    ] {
        policy.blocked_bands.push(BandRange {
            name: name.into(),
            start_hz,
            end_hz,
        });
    }
    policy
}

/// Width of the span centred on the dial that the BandPolicy check covers. SSB and CW demodulate
/// an offset passband, so they check the symmetric envelope of its far edge plus margin.
fn policy_span_hz(mode: LiveMode, bw_hz: u32) -> u32 {
    match mode {
        LiveMode::Wfm | LiveMode::WfmMpx => bw_hz.max(WFM_POLICY_BW_HZ),
        LiveMode::Am | LiveMode::Nfm => bw_hz,
        LiveMode::Usb | LiveMode::Lsb => 2 * (SSB_LOW_CUT_HZ + bw_hz + SSB_CW_MARGIN_HZ),
        LiveMode::Cw => 2 * (CW_PITCH_HZ + bw_hz / 2 + SSB_CW_MARGIN_HZ),
    }
}

/// Resolves a start request (`prev == None`) or a tune against the running settings. The ECPA
/// BandPolicy check runs before any receiver lookup so a blocked frequency is refused
/// regardless of fleet state.
pub fn validate(
    fleet: &FleetState,
    params: &LiveAudioParams,
    prev: Option<&LiveAudioSettings>,
) -> Result<(LiveAudioSettings, LiveAudioTarget), LiveAudioError> {
    let requested_rx = params
        .receiver_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let receiver_id = match (prev, requested_rx) {
        (Some(p), Some(r)) if r != p.receiver_id => {
            return Err(LiveAudioError::bad_request(
                "receiver_id cannot change within a session",
            ));
        }
        (Some(p), _) => p.receiver_id.clone(),
        (None, Some(r)) => r.to_string(),
        (None, None) => return Err(LiveAudioError::bad_request("receiver_id is required")),
    };
    let mode = match params.mode.as_deref() {
        Some(raw) => LiveMode::parse(raw).ok_or_else(|| {
            LiveAudioError::bad_request(format!(
                "mode must be one of {}",
                LiveMode::NAMES.join(", ")
            ))
        })?,
        None => prev.map_or(LiveMode::Nfm, |p| p.mode),
    };
    let same_mode = prev.filter(|p| p.mode == mode);
    let freq_hz = params
        .freq_hz
        .or(prev.map(|p| p.freq_hz))
        .filter(|&f| f > 0)
        .ok_or_else(|| LiveAudioError::bad_request("freq_hz is required and must be > 0"))?;
    let bw_hz = match params.bw_hz {
        Some(bw) => {
            let (lo, hi) = mode.bw_range_hz();
            bw.clamp(lo, hi)
        }
        None => same_mode.map_or(mode.default_bw_hz(), |p| p.bw_hz),
    };
    let squelch_snr_db = match params.squelch_snr_db {
        Some(v) if !v.is_finite() => {
            return Err(LiveAudioError::bad_request(
                "squelch_snr_db must be a finite number",
            ));
        }
        Some(v) => v.clamp(SQUELCH_MIN_DB, SQUELCH_MAX_DB),
        None => prev.map_or(SQUELCH_DEFAULT_DB, |p| p.squelch_snr_db),
    };
    let squelch_open = params
        .squelch_open
        .or(prev.map(|p| p.squelch_open))
        .unwrap_or(false);
    let deemphasis = params
        .deemphasis
        .or(same_mode.map(|p| p.deemphasis))
        .unwrap_or(mode.default_deemphasis());

    let policy_bw_hz = policy_span_hz(mode, bw_hz);
    live_audio_policy(fleet.band_policy())
        .check_span(freq_hz, policy_bw_hz)
        .map_err(|e| LiveAudioError::bad_request(format!("blocked by BandPolicy: {e}")))?;

    let target = fleet.live_audio_target(&receiver_id).ok_or_else(|| {
        LiveAudioError::new(
            StatusCode::NOT_FOUND,
            format!("unknown receiver '{receiver_id}'"),
        )
    })?;
    if !target.available {
        return Err(LiveAudioError::new(
            StatusCode::CONFLICT,
            format!("receiver '{receiver_id}' is offline"),
        ));
    }
    if target.freq_max_hz > 0 && !(target.freq_min_hz..=target.freq_max_hz).contains(&freq_hz) {
        return Err(LiveAudioError::bad_request(format!(
            "freq_hz {freq_hz} is outside receiver '{receiver_id}' range [{}..{}] Hz",
            target.freq_min_hz, target.freq_max_hz
        )));
    }
    Ok((
        LiveAudioSettings {
            receiver_id,
            freq_hz,
            mode,
            bw_hz,
            squelch_snr_db,
            squelch_open,
            deemphasis,
        },
        target,
    ))
}

struct Entry {
    node_id: String,
    conn_id: Uuid,
    receiver_id: String,
    tx: mpsc::Sender<pb::LiveAudioFrame>,
    close: watch::Sender<Option<String>>,
    uplink_attached: bool,
    /// `command_id`s of dispatched `LiveAudioStart`s still waiting on a `CommandResult`.
    pending_starts: VecDeque<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Forward {
    Delivered,
    /// The browser is behind; the frame is discarded so the uplink never waits on it.
    Dropped,
    Closed,
}

/// The first close reason wins; later ones are ignored.
fn signal_close(close: &watch::Sender<Option<String>>, reason: &str) {
    close.send_if_modified(|current| {
        if current.is_some() {
            return false;
        }
        *current = Some(reason.to_string());
        true
    });
}

pub struct LiveAudioHub {
    fleet: Arc<FleetState>,
    sessions: Mutex<HashMap<String, Entry>>,
}

impl LiveAudioHub {
    pub fn new(fleet: Arc<FleetState>) -> Self {
        Self {
            fleet,
            sessions: Mutex::new(HashMap::new()),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, Entry>> {
        self.sessions.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn reserve(
        self: &Arc<Self>,
        node_id: &str,
        conn_id: Uuid,
        receiver_id: &str,
    ) -> Result<LiveAudioSession, LiveAudioError> {
        let mut sessions = self.lock();
        if sessions.len() >= MAX_SESSIONS {
            return Err(LiveAudioError::new(
                StatusCode::TOO_MANY_REQUESTS,
                format!("live audio is limited to {MAX_SESSIONS} concurrent sessions"),
            ));
        }
        if sessions
            .values()
            .filter(|e| e.receiver_id == receiver_id)
            .count()
            >= MAX_SESSIONS_PER_RECEIVER
        {
            return Err(LiveAudioError::new(
                StatusCode::TOO_MANY_REQUESTS,
                format!(
                    "receiver '{receiver_id}' already has {MAX_SESSIONS_PER_RECEIVER} live audio sessions"
                ),
            ));
        }
        let session_id = sparks_proto::new_uuid_v7().to_string();
        let (tx, frames) = mpsc::channel(FRAME_QUEUE_DEPTH);
        let (close, closed) = watch::channel(None);
        sessions.insert(
            session_id.clone(),
            Entry {
                node_id: node_id.to_string(),
                conn_id,
                receiver_id: receiver_id.to_string(),
                tx,
                close,
                uplink_attached: false,
                pending_starts: VecDeque::new(),
            },
        );
        Ok(LiveAudioSession {
            session_id,
            node_id: node_id.to_string(),
            conn_id,
            receiver_id: receiver_id.to_string(),
            frames,
            closed,
            started_at: Instant::now(),
            started: false,
            hub: Arc::clone(self),
        })
    }

    pub fn len(&self) -> usize {
        self.lock().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn forward(&self, frame: pb::LiveAudioFrame) -> Forward {
        let sessions = self.lock();
        let Some(entry) = sessions.get(&frame.session_id) else {
            return Forward::Closed;
        };
        match entry.tx.try_send(frame) {
            Ok(()) => Forward::Delivered,
            Err(mpsc::error::TrySendError::Full(_)) => Forward::Dropped,
            Err(mpsc::error::TrySendError::Closed(_)) => Forward::Closed,
        }
    }

    fn close_where(&self, reason: &str, pred: impl Fn(&Entry) -> bool) -> usize {
        let sessions = self.lock();
        let mut n = 0;
        for entry in sessions.values().filter(|e| pred(e)) {
            signal_close(&entry.close, reason);
            n += 1;
        }
        n
    }

    /// Signals the sessions bound to one ControlStream connection of `node_id` to close; each
    /// WebSocket task then unregisters itself. Sessions on a newer connection are untouched.
    pub fn close_node_conn(&self, node_id: &str, conn_id: Uuid, reason: &str) -> usize {
        self.close_where(reason, |e| e.node_id == node_id && e.conn_id == conn_id)
    }

    /// Closes sessions of `node_id` left over from any connection other than `current_conn_id`,
    /// for a node that reconnected before Core saw its old stream end.
    pub fn close_stale_node_conns(
        &self,
        node_id: &str,
        current_conn_id: Uuid,
        reason: &str,
    ) -> usize {
        self.close_where(reason, |e| {
            e.node_id == node_id && e.conn_id != current_conn_id
        })
    }

    pub fn close_session(&self, session_id: &str, reason: &str) -> bool {
        match self.lock().get(session_id) {
            Some(entry) => {
                signal_close(&entry.close, reason);
                true
            }
            None => false,
        }
    }

    fn record_start(&self, session_id: &str, command_id: &str) {
        if let Some(entry) = self.lock().get_mut(session_id) {
            if entry.pending_starts.len() >= MAX_PENDING_STARTS {
                entry.pending_starts.pop_front();
            }
            entry.pending_starts.push_back(command_id.to_string());
        }
    }

    fn forget_start(&self, session_id: &str, command_id: &str) {
        if let Some(entry) = self.lock().get_mut(session_id) {
            entry.pending_starts.retain(|c| c != command_id);
        }
    }

    /// Settles a `LiveAudioStart` this hub dispatched to `node_id`; a rejection closes the
    /// session at once so the browser is not left waiting for audio. Returns that session's id.
    pub fn command_result(&self, node_id: &str, result: &pb::CommandResult) -> Option<String> {
        let mut sessions = self.lock();
        let (session_id, entry) = sessions.iter_mut().find(|(_, e)| {
            e.node_id == node_id && e.pending_starts.iter().any(|c| *c == result.command_id)
        })?;
        entry.pending_starts.retain(|c| *c != result.command_id);
        if result.accepted {
            return None;
        }
        tracing::warn!(
            %session_id,
            %node_id,
            error = %result.error.trim(),
            "node rejected live audio start"
        );
        signal_close(&entry.close, "node_rejected");
        Some(session_id.clone())
    }

    /// Validates an uplink's first frame and claims the session's single uplink slot.
    fn attach_uplink(&self, first: &pb::LiveAudioFrame) -> Result<UplinkGuard<'_>, Status> {
        let mut sessions = self.lock();
        let session_id = &first.session_id;
        let entry = sessions.get_mut(session_id).ok_or_else(|| {
            Status::not_found(format!("unknown live audio session '{session_id}'"))
        })?;
        check_frame(first, session_id, &entry.node_id, &entry.receiver_id)?;
        if entry.uplink_attached {
            return Err(Status::already_exists(format!(
                "live audio session '{session_id}' already has an uplink"
            )));
        }
        if entry.close.borrow().is_some() {
            return Err(Status::failed_precondition(format!(
                "live audio session '{session_id}' is closing"
            )));
        }
        entry.uplink_attached = true;
        Ok(UplinkGuard {
            hub: self,
            session_id: session_id.clone(),
            node_id: entry.node_id.clone(),
            receiver_id: entry.receiver_id.clone(),
            closed: entry.close.subscribe(),
        })
    }

    fn remove(&self, session_id: &str) {
        self.lock().remove(session_id);
    }
}

/// Releases the session's uplink slot however `pump_uplink` exits.
struct UplinkGuard<'a> {
    hub: &'a LiveAudioHub,
    session_id: String,
    node_id: String,
    receiver_id: String,
    closed: watch::Receiver<Option<String>>,
}

impl UplinkGuard<'_> {
    fn check(&self, frame: &pb::LiveAudioFrame) -> Result<(), Status> {
        check_frame(frame, &self.session_id, &self.node_id, &self.receiver_id)
    }
}

impl Drop for UplinkGuard<'_> {
    fn drop(&mut self) {
        if let Some(entry) = self.hub.lock().get_mut(&self.session_id) {
            entry.uplink_attached = false;
        }
    }
}

fn check_frame(
    frame: &pb::LiveAudioFrame,
    session_id: &str,
    node_id: &str,
    receiver_id: &str,
) -> Result<(), Status> {
    if frame.session_id != session_id {
        return Err(Status::invalid_argument(
            "session_id changed within a live audio uplink",
        ));
    }
    if frame.node_id.is_empty() || frame.node_id != node_id {
        return Err(Status::permission_denied(format!(
            "live audio session '{session_id}' belongs to node '{node_id}', not '{}'",
            frame.node_id
        )));
    }
    if frame.receiver_id != receiver_id {
        return Err(Status::permission_denied(format!(
            "live audio session '{session_id}' belongs to receiver '{receiver_id}', not '{}'",
            frame.receiver_id
        )));
    }
    if frame.pcm_s16le.len() > MAX_UPLINK_PCM_BYTES {
        return Err(Status::invalid_argument(format!(
            "live audio frame carries {} PCM bytes; the limit is {MAX_UPLINK_PCM_BYTES}",
            frame.pcm_s16le.len()
        )));
    }
    Ok(())
}

/// One browser listener. Dropping it unregisters the session and, once a start was dispatched,
/// tells the node to tear its tap down, whatever path ended the WebSocket.
pub struct LiveAudioSession {
    pub session_id: String,
    pub node_id: String,
    pub conn_id: Uuid,
    pub receiver_id: String,
    frames: mpsc::Receiver<pb::LiveAudioFrame>,
    closed: watch::Receiver<Option<String>>,
    started_at: Instant,
    started: bool,
    hub: Arc<LiveAudioHub>,
}

impl LiveAudioSession {
    /// Starts sit on the connection the session was reserved on, so a node that reconnected in
    /// between never receives a start for a session Core is about to close as stale.
    pub fn send_start(&mut self, settings: &LiveAudioSettings) -> bool {
        let command_id = sparks_proto::new_uuid_v7().to_string();
        let command = pb::ControlCommand {
            command_id: command_id.clone(),
            payload: Some(pb::control_command::Payload::LiveAudioStart(
                settings.to_spec(&self.session_id),
            )),
        };
        self.hub.record_start(&self.session_id, &command_id);
        let sent = self
            .hub
            .fleet
            .command_tx(&self.node_id, Some(self.conn_id))
            .is_some_and(|tx| match tx.try_send(command) {
                Ok(()) => true,
                Err(err) => {
                    tracing::warn!(node_id = %self.node_id, error = %err, "live audio start not delivered");
                    false
                }
            });
        if !sent {
            self.hub.forget_start(&self.session_id, &command_id);
        }
        self.started |= sent;
        sent
    }
}

impl Drop for LiveAudioSession {
    fn drop(&mut self) {
        self.hub.remove(&self.session_id);
        if !self.started {
            return;
        }
        let command = pb::ControlCommand {
            command_id: sparks_proto::new_uuid_v7().to_string(),
            payload: Some(pb::control_command::Payload::LiveAudioStop(
                pb::LiveAudioStop {
                    session_id: self.session_id.clone(),
                    receiver_id: self.receiver_id.clone(),
                },
            )),
        };
        let Some(tx) = self.hub.fleet.command_tx(&self.node_id, None) else {
            return;
        };
        let command = match tx.try_send(command) {
            Err(mpsc::error::TrySendError::Full(command)) => command,
            _ => return,
        };
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let node_id = self.node_id.clone();
        runtime.spawn(async move {
            if !matches!(
                tokio::time::timeout(STOP_FALLBACK_TIMEOUT, tx.send(command)).await,
                Ok(Ok(()))
            ) {
                tracing::warn!(%node_id, "live audio stop not delivered");
            }
        });
    }
}

#[derive(Debug, Clone, PartialEq)]
struct MeterKey {
    in_span: bool,
    squelch_open: bool,
    receiver_center_hz: u64,
    status_reason: String,
    ctcss_bits: Option<u32>,
}

/// Meter JSON goes out at most every [`METER_INTERVAL`], except immediately when a state field
/// the UI renders as a badge changes.
#[derive(Debug, Default)]
pub struct MeterThrottle {
    last: Option<(Instant, MeterKey)>,
}

impl MeterThrottle {
    pub fn should_send(&mut self, frame: &pb::LiveAudioFrame, now: Instant) -> bool {
        let key = MeterKey {
            in_span: frame.in_span,
            squelch_open: frame.squelch_open,
            receiver_center_hz: frame.receiver_center_hz,
            status_reason: frame.status_reason.clone(),
            ctcss_bits: finite_f32(frame.ctcss_hz).map(f32::to_bits),
        };
        let send = match &self.last {
            None => true,
            Some((at, prev)) => *prev != key || now.duration_since(*at) >= METER_INTERVAL,
        };
        if send {
            self.last = Some((now, key));
        }
        send
    }
}

/// Finite values only, with `-0.0` folded into `0.0`; NaN and infinities read as absent.
fn finite_f32(v: Option<f32>) -> Option<f32> {
    v.filter(|v| v.is_finite())
        .map(|v| if v == 0.0 { 0.0 } else { v })
}

fn finite_json(v: Option<f32>) -> Value {
    finite_f32(v).map_or(Value::Null, |v| json!(v))
}

pub fn meter_json(
    session_id: &str,
    settings: &LiveAudioSettings,
    frame: &pb::LiveAudioFrame,
) -> Value {
    json!({
        "type": "meter",
        "session_id": session_id,
        "receiver_id": settings.receiver_id,
        "in_span": frame.in_span,
        "receiver_center_hz": frame.receiver_center_hz,
        "receiver_sample_rate_hz": frame.receiver_sample_rate_hz,
        "freq_hz": if frame.freq_hz > 0 { frame.freq_hz } else { settings.freq_hz },
        "mode": settings.mode.as_str(),
        "bw_hz": settings.bw_hz,
        "sample_rate_hz": if frame.sample_rate_hz > 0 { frame.sample_rate_hz } else { AUDIO_SAMPLE_RATE_HZ },
        "level_dbfs": finite_json(Some(frame.level_dbfs)),
        "noise_floor_dbfs": finite_json(Some(frame.noise_floor_dbfs)),
        "snr_db": finite_json(Some(frame.snr_db)),
        "squelch_open": frame.squelch_open,
        "ctcss_hz": finite_json(frame.ctcss_hz),
        "ctcss_confidence": finite_json(frame.ctcss_confidence),
        "status_reason": frame.status_reason,
    })
}

/// Pumps a node's `LiveAudioUplink` into the hub. The first frame must name a live session owned
/// by the sending node and receiver before anything is forwarded, and a session takes one uplink
/// at a time. An uplink that ends or fails while the listener is still there closes the session
/// so the browser hears about it at once.
pub async fn pump_uplink<S>(
    hub: &LiveAudioHub,
    mut inbound: S,
    mut shutdown: watch::Receiver<bool>,
) -> Result<pb::LiveAudioAck, Status>
where
    S: Stream<Item = Result<pb::LiveAudioFrame, Status>> + Unpin,
{
    let first = inbound
        .next()
        .await
        .transpose()?
        .ok_or_else(|| Status::invalid_argument("empty live audio stream"))?;
    let mut uplink = hub.attach_uplink(&first)?;
    let session_id = first.session_id.clone();
    let mut frames_received = 0u64;
    let mut frame = first;
    let outcome = loop {
        frames_received += 1;
        if hub.forward(frame) == Forward::Closed {
            break Ok("listener_closed");
        }
        let next = tokio::select! {
            next = inbound.next() => next,
            _ = uplink.closed.changed() => break Ok("listener_closed"),
            _ = shutdown.wait_for(|down| *down) => break Ok("core_shutdown"),
        };
        match next {
            Some(Ok(next)) => match uplink.check(&next) {
                Ok(()) => frame = next,
                Err(status) => break Err(status),
            },
            Some(Err(status)) => break Err(status),
            None => break Ok("stream_ended"),
        }
    };
    if !matches!(outcome, Ok("listener_closed" | "core_shutdown")) {
        hub.close_session(&session_id, "uplink_closed");
    }
    drop(uplink);
    outcome.map(|reason| pb::LiveAudioAck {
        session_id,
        frames_received,
        reason: reason.into(),
    })
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum ClientMessage {
    Tune(LiveAudioParams),
    Stop,
}

fn text(v: &Value) -> Message {
    Message::Text(v.to_string().into())
}

async fn send_bounded(socket: &mut WebSocket, msg: Message, limit: Duration) -> bool {
    matches!(
        tokio::time::timeout(limit, socket.send(msg)).await,
        Ok(Ok(()))
    )
}

/// Runs an upgraded Listen Live socket until the browser leaves, the node disconnects, the
/// lifetime cap expires or Core shuts down.
pub async fn serve_socket(
    mut socket: WebSocket,
    state: AppState,
    mut session: LiveAudioSession,
    mut settings: LiveAudioSettings,
) {
    let session_id = session.session_id.clone();
    let reason = if !send_bounded(
        &mut socket,
        text(&settings.status_json("started", &session_id)),
        SEND_TIMEOUT,
    )
    .await
    {
        "client_stalled".to_string()
    } else if !session.send_start(&settings) {
        "node_unavailable".to_string()
    } else {
        drive(&mut socket, &state, &mut session, &mut settings).await
    };
    let receiver_id = session.receiver_id.clone();
    drop(session);
    tracing::info!(%session_id, %receiver_id, %reason, "live audio session ended");
    if matches!(
        reason.as_str(),
        "client_closed" | "client_error" | "client_stalled"
    ) {
        return;
    }
    let notice = json!({
        "type": "closed",
        "session_id": session_id,
        "receiver_id": receiver_id,
        "reason": reason,
    });
    if send_bounded(&mut socket, text(&notice), CLOSE_TIMEOUT).await {
        let code = if reason == "core_shutdown" {
            close_code::AWAY
        } else {
            close_code::NORMAL
        };
        let frame = CloseFrame {
            code,
            reason: reason.into(),
        };
        let _ = send_bounded(&mut socket, Message::Close(Some(frame)), CLOSE_TIMEOUT).await;
    }
}

async fn drive(
    socket: &mut WebSocket,
    state: &AppState,
    session: &mut LiveAudioSession,
    settings: &mut LiveAudioSettings,
) -> String {
    let lifetime = tokio::time::sleep_until(session.started_at + MAX_SESSION_LIFETIME);
    tokio::pin!(lifetime);
    let mut shutdown = state.shutdown_rx();
    if *shutdown.borrow_and_update() {
        return "core_shutdown".into();
    }
    let mut throttle = MeterThrottle::default();
    loop {
        tokio::select! {
            () = &mut lifetime => return "max_lifetime".into(),
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return "core_shutdown".into();
                }
            }
            changed = session.closed.changed() => {
                let reason = changed.ok().and_then(|()| session.closed.borrow().clone());
                return reason.unwrap_or_else(|| "closed".into());
            }
            frame = session.frames.recv() => {
                let Some(frame) = frame else {
                    return "closed".into();
                };
                if !frame.pcm_s16le.is_empty()
                    && !send_bounded(socket, Message::Binary(frame.pcm_s16le.clone().into()), SEND_TIMEOUT).await
                {
                    return "client_stalled".into();
                }
                if throttle.should_send(&frame, Instant::now())
                    && !send_bounded(socket, text(&meter_json(&session.session_id, settings, &frame)), SEND_TIMEOUT).await
                {
                    return "client_stalled".into();
                }
            }
            msg = socket.recv() => match msg {
                Some(Ok(Message::Text(body))) => {
                    let reply = match serde_json::from_str::<ClientMessage>(body.as_str()) {
                        Ok(ClientMessage::Stop) => return "client_stop".into(),
                        Ok(ClientMessage::Tune(params)) => {
                            match validate(&state.fleet, &params, Some(settings)) {
                                Err(e) => json!({ "type": "error", "error": e.message }),
                                Ok((next, _)) if session.send_start(&next) => {
                                    *settings = next;
                                    settings.status_json("tuned", &session.session_id)
                                }
                                Ok(_) => json!({ "type": "error", "error": "receiver node is unavailable" }),
                            }
                        }
                        Err(e) => json!({ "type": "error", "error": format!("invalid message: {e}") }),
                    };
                    if !send_bounded(socket, text(&reply), SEND_TIMEOUT).await {
                        return "client_stalled".into();
                    }
                }
                Some(Ok(Message::Close(_))) | None => return "client_closed".into(),
                Some(Err(_)) => return "client_error".into(),
                Some(Ok(_)) => {}
            },
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    impl LiveAudioSession {
        pub(crate) async fn wait_closed(&mut self) -> String {
            let reason = tokio::time::timeout(
                Duration::from_secs(5),
                self.closed.wait_for(Option::is_some),
            )
            .await
            .expect("session closed in time")
            .expect("close sender alive")
            .clone();
            reason.unwrap()
        }

        pub(crate) fn close_reason(&self) -> Option<String> {
            self.closed.borrow().clone()
        }
    }

    /// Connects `node_id` advertising one RTL-SDR-range receiver; returns its conn_id and the
    /// node's ControlStream receiver.
    pub(crate) fn fake_node(
        fleet: &FleetState,
        node_id: &str,
        receiver_id: &str,
    ) -> (uuid::Uuid, mpsc::Receiver<pb::ControlCommand>) {
        fake_node_with_queue(fleet, node_id, receiver_id, 64)
    }

    fn fake_node_with_queue(
        fleet: &FleetState,
        node_id: &str,
        receiver_id: &str,
        depth: usize,
    ) -> (uuid::Uuid, mpsc::Receiver<pb::ControlCommand>) {
        let (tx, rx) = mpsc::channel(depth);
        let snapshot = pb::ReceiverSnapshot {
            node_id: node_id.into(),
            site_tag: "phx".into(),
            receivers: vec![pb::ReceiverCapabilities {
                receiver_id: receiver_id.into(),
                node_id: node_id.into(),
                site_tag: "phx".into(),
                freq_min_hz: 24_000_000,
                freq_max_hz: 1_766_000_000,
                usable_bw_hz: 2_000_000,
                ..Default::default()
            }],
            ..Default::default()
        };
        let (conn, _) = fleet.connect_node(&snapshot, tx);
        (conn, rx)
    }

    type UplinkTx = mpsc::Sender<Result<pb::LiveAudioFrame, Status>>;
    type UplinkResult = Result<pb::LiveAudioAck, Status>;

    struct Rig {
        hub: Arc<LiveAudioHub>,
        conn: Uuid,
        node_rx: mpsc::Receiver<pb::ControlCommand>,
        _shutdown: watch::Sender<bool>,
        shutdown: watch::Receiver<bool>,
    }

    impl Rig {
        fn new() -> Self {
            let fleet = Arc::new(FleetState::new(BandPolicy::default_rx_only()));
            let (conn, node_rx) = fake_node(&fleet, "node-a", "rx1");
            let (shutdown_tx, shutdown) = watch::channel(false);
            Self {
                hub: Arc::new(LiveAudioHub::new(fleet)),
                conn,
                node_rx,
                _shutdown: shutdown_tx,
                shutdown,
            }
        }

        fn reserve(&self) -> LiveAudioSession {
            self.hub.reserve("node-a", self.conn, "rx1").unwrap()
        }

        async fn pump<S>(&self, inbound: S) -> Result<pb::LiveAudioAck, Status>
        where
            S: Stream<Item = Result<pb::LiveAudioFrame, Status>> + Unpin,
        {
            pump_uplink(&self.hub, inbound, self.shutdown.clone()).await
        }

        async fn wait_attached(&self, session_id: &str) {
            tokio::time::timeout(Duration::from_secs(5), async {
                while !self.hub.lock()[session_id].uplink_attached {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("uplink attached");
        }

        /// A live uplink fed through the returned sender.
        fn spawn_pump(&self) -> (UplinkTx, tokio::task::JoinHandle<UplinkResult>) {
            let (tx, rx) = mpsc::channel(4);
            let hub = Arc::clone(&self.hub);
            let shutdown = self.shutdown.clone();
            let pump = tokio::spawn(async move {
                pump_uplink(
                    &hub,
                    tokio_stream::wrappers::ReceiverStream::new(rx),
                    shutdown,
                )
                .await
            });
            (tx, pump)
        }
    }

    fn fleet_with_receiver(
        connected: bool,
    ) -> (Arc<FleetState>, mpsc::Receiver<pb::ControlCommand>) {
        let fleet = Arc::new(FleetState::new(BandPolicy::default_rx_only()));
        let (conn, rx) = fake_node(&fleet, "node-a", "rx1");
        if !connected {
            fleet.disconnect_node("node-a", conn);
        }
        (fleet, rx)
    }

    fn params(freq_hz: u64) -> LiveAudioParams {
        LiveAudioParams {
            receiver_id: Some("rx1".into()),
            freq_hz: Some(freq_hz),
            ..Default::default()
        }
    }

    #[test]
    fn ecpa_cellular_and_pager_bands_are_refused() {
        let (fleet, _rx) = fleet_with_receiver(true);
        for f in [850_000_000, 880_000_000, 930_000_000] {
            let err = validate(&fleet, &params(f), None).unwrap_err();
            assert_eq!(err.status, StatusCode::BAD_REQUEST, "{f}");
            assert!(err.message.contains("BandPolicy"), "{}", err.message);
        }
        // The passband edge counts: 849.01 MHz +/- 100 kHz WFM overlaps cellular_850.
        let mut wide = params(849_050_000);
        wide.mode = Some("wfm".into());
        assert_eq!(
            validate(&fleet, &wide, None).unwrap_err().status,
            StatusCode::BAD_REQUEST
        );
        // Blocked frequencies are refused even for an unknown receiver.
        let mut unknown = params(930_000_000);
        unknown.receiver_id = Some("ghost".into());
        assert_eq!(
            validate(&fleet, &unknown, None).unwrap_err().status,
            StatusCode::BAD_REQUEST
        );
        let ok = validate(&fleet, &params(162_550_000), None).unwrap().0;
        let blocked_tune = LiveAudioParams {
            freq_hz: Some(851_000_000),
            ..Default::default()
        };
        assert_eq!(
            validate(&fleet, &blocked_tune, Some(&ok))
                .unwrap_err()
                .status,
            StatusCode::BAD_REQUEST
        );
    }

    #[test]
    fn sideband_and_cw_modes_validate_with_narrow_defaults_and_clamps() {
        let (fleet, _rx) = fleet_with_receiver(true);
        let with = |mode: &str, bw_hz: Option<u32>| LiveAudioParams {
            mode: Some(mode.into()),
            bw_hz,
            ..params(144_200_000)
        };
        for (mode, want, pb_mode) in [
            ("usb", LiveMode::Usb, pb::DemodMode::Usb),
            ("LSB", LiveMode::Lsb, pb::DemodMode::Lsb),
            (" cw ", LiveMode::Cw, pb::DemodMode::Cw),
        ] {
            let (s, _) = validate(&fleet, &with(mode, None), None).unwrap();
            assert_eq!(s.mode, want, "{mode}");
            assert_eq!(s.to_spec("x").mode, pb_mode as i32, "{mode}");
            assert!(!s.deemphasis, "{mode}");
            let want_bw = if want == LiveMode::Cw { 500 } else { 2_800 };
            assert_eq!(s.bw_hz, want_bw, "{mode}");
            assert_eq!(LiveMode::parse(want.as_str()), Some(want));
            assert!(LiveMode::NAMES.contains(&want.as_str()));
        }
        for (mode, asked, want) in [
            ("cw", 1, 200),
            ("cw", 200, 200),
            ("cw", 800, 800),
            ("cw", 1_000, 1_000),
            ("cw", 5_000, 1_000),
            ("usb", 1, 500),
            ("usb", 2_400, 2_400),
            ("usb", 4_000, 3_600),
            ("lsb", 100_000, 3_600),
            ("am", 200, 4_000),
            ("nfm", 1, 4_000),
        ] {
            let (s, _) = validate(&fleet, &with(mode, Some(asked)), None).unwrap();
            assert_eq!(s.bw_hz, want, "{mode} {asked}");
        }
        assert_eq!(BW_MIN_HZ, 200);

        // Switching AM -> USB on a tune picks the SSB default; staying in USB keeps the width.
        let (am, _) = validate(&fleet, &with("am", None), None).unwrap();
        let tune = LiveAudioParams {
            mode: Some("usb".into()),
            ..Default::default()
        };
        let (usb, _) = validate(&fleet, &tune, Some(&am)).unwrap();
        assert_eq!((usb.mode, usb.bw_hz), (LiveMode::Usb, 2_800));
        let narrow = LiveAudioParams {
            bw_hz: Some(1_800),
            ..Default::default()
        };
        let (usb, _) = validate(&fleet, &narrow, Some(&usb)).unwrap();
        let keep = LiveAudioParams {
            squelch_open: Some(true),
            ..Default::default()
        };
        assert_eq!(validate(&fleet, &keep, Some(&usb)).unwrap().0.bw_hz, 1_800);

        // ECPA refusal holds for every sideband/CW mode, even with a 200 Hz CW filter.
        for mode in ["usb", "lsb", "cw"] {
            for f in [850_000_000, 880_000_000, 930_000_000] {
                let p = LiveAudioParams {
                    mode: Some(mode.into()),
                    bw_hz: Some(200),
                    ..params(f)
                };
                let err = validate(&fleet, &p, None).unwrap_err();
                assert_eq!(err.status, StatusCode::BAD_REQUEST, "{mode} {f}");
                assert!(err.message.contains("BandPolicy"), "{}", err.message);
            }
        }
        // The offset passband edge (plus transition margin) counts, not just the dial.
        for (mode, bw_hz, freq_hz) in [
            ("cw", 200, 823_999_500),
            ("usb", 2_800, 823_998_500),
            ("lsb", 2_800, 894_001_500),
        ] {
            let p = LiveAudioParams {
                mode: Some(mode.into()),
                bw_hz: Some(bw_hz),
                ..params(freq_hz)
            };
            let err = validate(&fleet, &p, None).unwrap_err();
            assert_eq!(
                err.status,
                StatusCode::BAD_REQUEST,
                "{mode} {bw_hz} {freq_hz}"
            );
            assert!(err.message.contains("BandPolicy"), "{}", err.message);
        }
        let err = validate(&fleet, &with("rtty", None), None).unwrap_err();
        assert!(err.message.contains("usb, lsb, cw"), "{}", err.message);
    }

    #[test]
    fn wfm_policy_span_covers_the_fixed_250_khz_stopband() {
        let (fleet, _rx) = fleet_with_receiver(true);
        for (mode, bw_hz, freq_hz) in [
            ("wfm", 4_000, 823_990_000),
            ("wfm", 200_000, 823_890_000),
            ("wfm_mpx", 4_000, 823_990_000),
        ] {
            let p = LiveAudioParams {
                mode: Some(mode.into()),
                bw_hz: Some(bw_hz),
                ..params(freq_hz)
            };
            let err = validate(&fleet, &p, None).unwrap_err();
            assert_eq!(
                err.status,
                StatusCode::BAD_REQUEST,
                "{mode} {bw_hz} {freq_hz}"
            );
            assert!(err.message.contains("BandPolicy"), "{}", err.message);
        }
        // Narrow modes still use their own bandwidth right up to the band edge.
        let nfm = LiveAudioParams {
            bw_hz: Some(4_000),
            ..params(823_990_000)
        };
        assert_eq!(validate(&fleet, &nfm, None).unwrap().0.bw_hz, 4_000);
    }

    #[test]
    fn defaults_clamps_and_receiver_state() {
        let (fleet, _rx) = fleet_with_receiver(true);
        let (s, target) = validate(&fleet, &params(162_550_000), None).unwrap();
        assert_eq!(target.node_id, "node-a");
        assert!(!target.conn_id.is_nil());
        assert_eq!(s.mode, LiveMode::Nfm);
        assert_eq!(s.bw_hz, 12_500);
        assert_eq!(s.squelch_snr_db, 6.0);
        assert!(!s.squelch_open);
        assert!(s.deemphasis);
        assert_eq!(s.to_spec("x").mode, pb::DemodMode::Nfm as i32);

        let mut am = params(119_700_000);
        am.mode = Some("AM".into());
        am.bw_hz = Some(1);
        am.squelch_snr_db = Some(99.0);
        let (am, _) = validate(&fleet, &am, None).unwrap();
        assert_eq!(
            (am.mode, am.bw_hz, am.squelch_snr_db),
            (LiveMode::Am, 4_000, 40.0)
        );
        assert!(!am.deemphasis);

        let mut wfm = params(99_500_000);
        wfm.mode = Some("wfm".into());
        wfm.bw_hz = Some(10_000_000);
        let (wfm, _) = validate(&fleet, &wfm, None).unwrap();
        assert_eq!(wfm.bw_hz, 250_000);
        assert_eq!(wfm.to_spec("x").mode, pb::DemodMode::WfmMpx as i32);
        let mut mpx = params(99_500_000);
        mpx.mode = Some("wfm_mpx".into());
        assert_eq!(validate(&fleet, &mpx, None).unwrap().0.bw_hz, 200_000);

        let mut bad = params(162_550_000);
        bad.mode = Some("dstar".into());
        assert_eq!(
            validate(&fleet, &bad, None).unwrap_err().status,
            StatusCode::BAD_REQUEST
        );
        let mut nan = params(162_550_000);
        nan.squelch_snr_db = Some(f32::NAN);
        assert_eq!(
            validate(&fleet, &nan, None).unwrap_err().status,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            validate(&fleet, &params(10_000_000), None)
                .unwrap_err()
                .status,
            StatusCode::BAD_REQUEST,
            "below receiver range"
        );
        assert_eq!(
            validate(&fleet, &LiveAudioParams::default(), None)
                .unwrap_err()
                .status,
            StatusCode::BAD_REQUEST
        );
        let mut ghost = params(162_550_000);
        ghost.receiver_id = Some("ghost".into());
        assert_eq!(
            validate(&fleet, &ghost, None).unwrap_err().status,
            StatusCode::NOT_FOUND
        );

        // A tune that switches mode picks the new mode's defaults; one that does not keeps them.
        let tune = LiveAudioParams {
            mode: Some("am".into()),
            ..Default::default()
        };
        let (tuned, _) = validate(&fleet, &tune, Some(&s)).unwrap();
        assert_eq!((tuned.bw_hz, tuned.deemphasis), (10_000, false));
        assert_eq!(tuned.freq_hz, s.freq_hz);
        let keep = LiveAudioParams {
            squelch_open: Some(true),
            ..Default::default()
        };
        let (kept, _) = validate(&fleet, &keep, Some(&tuned)).unwrap();
        assert_eq!(
            (kept.bw_hz, kept.mode, kept.squelch_open),
            (10_000, LiveMode::Am, true)
        );
        let moved = LiveAudioParams {
            receiver_id: Some("rx2".into()),
            ..Default::default()
        };
        assert!(validate(&fleet, &moved, Some(&s)).is_err());

        let (offline, _rx) = fleet_with_receiver(false);
        assert_eq!(
            validate(&offline, &params(162_550_000), None)
                .unwrap_err()
                .status,
            StatusCode::CONFLICT
        );
    }

    #[test]
    fn zero_squelch_threshold_is_explicit_on_the_wire() {
        use sparks_proto::prost::Message as _;
        let (fleet, _rx) = fleet_with_receiver(true);
        let p = LiveAudioParams {
            squelch_snr_db: Some(0.0),
            ..params(162_550_000)
        };
        let spec = validate(&fleet, &p, None).unwrap().0.to_spec("s");
        assert_eq!(spec.squelch_snr_db, Some(0.0));
        let decoded = pb::LiveAudioSpec::decode(spec.encode_to_vec().as_slice()).unwrap();
        assert_eq!(decoded.squelch_snr_db, Some(0.0));
    }

    #[test]
    fn hub_enforces_global_and_per_receiver_caps() {
        let (fleet, _rx) = fleet_with_receiver(true);
        let hub = Arc::new(LiveAudioHub::new(fleet));
        let c = Uuid::nil();
        let a = hub.reserve("node-a", c, "rx1").unwrap();
        let _b = hub.reserve("node-a", c, "rx1").unwrap();
        let err = hub.reserve("node-a", c, "rx1").err().unwrap();
        assert_eq!(err.status, StatusCode::TOO_MANY_REQUESTS);
        let _c = hub.reserve("node-b", c, "rx2").unwrap();
        let _d = hub.reserve("node-b", c, "rx3").unwrap();
        assert_eq!(hub.len(), MAX_SESSIONS);
        let err = hub.reserve("node-b", c, "rx4").err().unwrap();
        assert_eq!(err.status, StatusCode::TOO_MANY_REQUESTS);
        assert!(err.message.contains("4 concurrent"));
        drop(a);
        assert_eq!(hub.len(), 3);
        assert!(hub.reserve("node-b", c, "rx4").is_ok());
        assert_eq!(hub.len(), 3, "the probe session dropped immediately");
    }

    fn frame(session_id: &str, seq: u64) -> pb::LiveAudioFrame {
        pb::LiveAudioFrame {
            session_id: session_id.into(),
            node_id: "node-a".into(),
            receiver_id: "rx1".into(),
            seq,
            sample_rate_hz: AUDIO_SAMPLE_RATE_HZ,
            pcm_s16le: vec![0, 1, 2, 3],
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn slow_listener_drops_frames_instead_of_blocking_and_node_loss_closes() {
        let mut rig = Rig::new();
        let mut session = rig.reserve();
        let id = session.session_id.clone();
        let results: Vec<Forward> = (0..40).map(|i| rig.hub.forward(frame(&id, i))).collect();
        assert_eq!(
            results.iter().filter(|r| **r == Forward::Delivered).count(),
            FRAME_QUEUE_DEPTH
        );
        assert_eq!(results.last(), Some(&Forward::Dropped));
        assert_eq!(rig.hub.forward(frame("nope", 0)), Forward::Closed);

        let settings = validate(&rig.hub.fleet, &params(162_550_000), None)
            .unwrap()
            .0;
        assert!(session.send_start(&settings));
        let start = rig.node_rx.recv().await.unwrap();
        assert!(matches!(
            start.payload,
            Some(pb::control_command::Payload::LiveAudioStart(ref s)) if s.session_id == id
        ));

        assert_eq!(
            rig.hub
                .close_node_conn("node-other", rig.conn, "node_disconnected"),
            0
        );
        assert_eq!(
            rig.hub
                .close_node_conn("node-a", rig.conn, "node_disconnected"),
            1
        );
        assert_eq!(session.wait_closed().await, "node_disconnected");
        drop(session);
        assert!(rig.hub.is_empty());
        let stop = rig.node_rx.recv().await.unwrap();
        assert!(matches!(
            stop.payload,
            Some(pb::control_command::Payload::LiveAudioStop(ref s)) if s.session_id == id
        ));
    }

    #[tokio::test]
    async fn reconnect_closes_only_sessions_of_the_stale_connection() {
        let fleet = Arc::new(FleetState::new(BandPolicy::default_rx_only()));
        let hub = Arc::new(LiveAudioHub::new(Arc::clone(&fleet)));
        let (conn_1, _rx_1) = fake_node(&fleet, "node-a", "rx1");
        let old = hub.reserve("node-a", conn_1, "rx1").unwrap();
        let (conn_2, mut rx_2) = fake_node(&fleet, "node-a", "rx1");
        assert_ne!(conn_1, conn_2);
        let mut fresh = hub.reserve("node-a", conn_2, "rx1").unwrap();

        // (b) the new connection immediately retires the zombie bound to conn_1.
        assert_eq!(
            hub.close_stale_node_conns("node-a", conn_2, "node_disconnected"),
            1
        );
        assert_eq!(old.close_reason().as_deref(), Some("node_disconnected"));
        assert_eq!(fresh.close_reason(), None);

        // (a) conn_1's late EOF does not touch the session on conn_2.
        assert_eq!(
            hub.close_node_conn("node-a", conn_1, "node_disconnected"),
            1
        );
        fleet.disconnect_node("node-a", conn_1);
        assert_eq!(fresh.close_reason(), None);

        // A session reserved on a superseded connection cannot start on the new one.
        drop(old);
        let settings = validate(&fleet, &params(162_550_000), None).unwrap().0;
        let mut late = hub.reserve("node-a", conn_1, "rx1").unwrap();
        assert!(!late.send_start(&settings));
        drop(late);
        assert!(rx_2.try_recv().is_err(), "unstarted sessions send no stop");

        assert!(fresh.send_start(&settings));
        assert_eq!(
            hub.close_node_conn("node-a", conn_2, "node_disconnected"),
            1
        );
        assert_eq!(fresh.wait_closed().await, "node_disconnected");
    }

    #[tokio::test]
    async fn rejected_start_closes_the_session_and_accepted_start_settles() {
        let mut rig = Rig::new();
        let settings = validate(&rig.hub.fleet, &params(162_550_000), None)
            .unwrap()
            .0;
        let mut session = rig.reserve();
        assert!(session.send_start(&settings));
        let start = rig.node_rx.recv().await.unwrap();
        let accepted = pb::CommandResult {
            command_id: start.command_id.clone(),
            accepted: true,
            ..Default::default()
        };
        assert_eq!(rig.hub.command_result("node-a", &accepted), None);
        // Settled: a stray rejection for the same command is no longer tracked.
        let late = pb::CommandResult {
            accepted: false,
            ..accepted.clone()
        };
        assert_eq!(rig.hub.command_result("node-a", &late), None);
        assert_eq!(session.close_reason(), None);

        assert!(session.send_start(&settings));
        let retune = rig.node_rx.recv().await.unwrap();
        let rejected = pb::CommandResult {
            command_id: retune.command_id,
            accepted: false,
            error: "  live audio session limit reached\n".into(),
            ..Default::default()
        };
        assert_eq!(
            rig.hub.command_result("node-b", &rejected),
            None,
            "only the node the start went to can settle it"
        );
        assert_eq!(
            rig.hub.command_result("node-a", &rejected).as_deref(),
            Some(session.session_id.as_str())
        );
        assert_eq!(session.wait_closed().await, "node_rejected");
    }

    #[tokio::test]
    async fn stop_is_delivered_even_when_the_control_queue_is_full() {
        let fleet = Arc::new(FleetState::new(BandPolicy::default_rx_only()));
        let hub = Arc::new(LiveAudioHub::new(Arc::clone(&fleet)));
        let (conn, mut node_rx) = fake_node_with_queue(&fleet, "node-a", "rx1", 2);
        let settings = validate(&fleet, &params(162_550_000), None).unwrap().0;
        let mut session = hub.reserve("node-a", conn, "rx1").unwrap();
        let id = session.session_id.clone();
        assert!(session.send_start(&settings));
        assert!(session.send_start(&settings));
        assert!(!session.send_start(&settings), "queue is full");
        drop(session);
        for _ in 0..2 {
            assert!(matches!(
                node_rx.recv().await.unwrap().payload,
                Some(pb::control_command::Payload::LiveAudioStart(_))
            ));
        }
        let stop = tokio::time::timeout(Duration::from_secs(5), node_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            stop.payload,
            Some(pb::control_command::Payload::LiveAudioStop(ref s)) if s.session_id == id
        ));
    }

    #[tokio::test]
    async fn uplink_rejects_unknown_or_mismatched_sessions_and_acks_closed_listener() {
        let rig = Rig::new();
        let unknown = rig
            .pump(tokio_stream::iter(vec![Ok(frame("nope", 0))]))
            .await;
        assert_eq!(unknown.unwrap_err().code(), tonic::Code::NotFound);

        let session = rig.reserve();
        let id = session.session_id.clone();
        let mut wrong = frame(&id, 0);
        wrong.receiver_id = "rx9".into();
        let denied = rig.pump(tokio_stream::iter(vec![Ok(wrong)])).await;
        assert_eq!(denied.unwrap_err().code(), tonic::Code::PermissionDenied);
        assert_eq!(
            session.close_reason(),
            None,
            "a refused uplink leaves the session"
        );

        let (tx, pump) = rig.spawn_pump();
        tx.send(Ok(frame(&id, 2))).await.unwrap();
        rig.wait_attached(&id).await;
        drop(session);
        let ack = pump.await.unwrap().unwrap();
        assert_eq!(ack.reason, "listener_closed");
        assert_eq!(ack.frames_received, 1);
        assert_eq!(ack.session_id, id);
        drop(tx);
    }

    #[tokio::test]
    async fn uplink_validates_every_frame() {
        let rig = Rig::new();
        let session = rig.reserve();
        let id = session.session_id.clone();

        for (label, first) in [
            (
                "empty node_id",
                pb::LiveAudioFrame {
                    node_id: String::new(),
                    ..frame(&id, 0)
                },
            ),
            (
                "other node",
                pb::LiveAudioFrame {
                    node_id: "node-b".into(),
                    ..frame(&id, 0)
                },
            ),
        ] {
            let err = rig
                .pump(tokio_stream::iter(vec![Ok(first)]))
                .await
                .unwrap_err();
            assert_eq!(err.code(), tonic::Code::PermissionDenied, "{label}");
        }
        let oversized = pb::LiveAudioFrame {
            pcm_s16le: vec![0; MAX_UPLINK_PCM_BYTES + 1],
            ..frame(&id, 0)
        };
        let err = rig
            .pump(tokio_stream::iter(vec![Ok(oversized)]))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
        assert_eq!(session.close_reason(), None);

        for (label, bad, code) in [
            (
                "receiver changed",
                pb::LiveAudioFrame {
                    receiver_id: "rx2".into(),
                    ..frame(&id, 1)
                },
                tonic::Code::PermissionDenied,
            ),
            (
                "node_id dropped",
                pb::LiveAudioFrame {
                    node_id: String::new(),
                    ..frame(&id, 1)
                },
                tonic::Code::PermissionDenied,
            ),
            (
                "oversized pcm",
                pb::LiveAudioFrame {
                    pcm_s16le: vec![0; MAX_UPLINK_PCM_BYTES + 1],
                    ..frame(&id, 1)
                },
                tonic::Code::InvalidArgument,
            ),
        ] {
            let mut session = rig.reserve();
            let id = session.session_id.clone();
            let bad = pb::LiveAudioFrame {
                session_id: id.clone(),
                ..bad
            };
            let err = rig
                .pump(tokio_stream::iter(vec![Ok(frame(&id, 0)), Ok(bad)]))
                .await
                .unwrap_err();
            assert_eq!(err.code(), code, "{label}");
            assert_eq!(session.wait_closed().await, "uplink_closed", "{label}");
        }
        let at_cap = pb::LiveAudioFrame {
            pcm_s16le: vec![0; MAX_UPLINK_PCM_BYTES],
            ..frame(&id, 0)
        };
        let (tx, pump) = rig.spawn_pump();
        tx.send(Ok(at_cap)).await.unwrap();
        rig.wait_attached(&id).await;
        drop(session);
        assert_eq!(pump.await.unwrap().unwrap().reason, "listener_closed");
    }

    #[tokio::test]
    async fn one_uplink_per_session_and_the_slot_frees_on_exit() {
        let rig = Rig::new();
        let session = rig.reserve();
        let id = session.session_id.clone();
        let (tx, pump) = rig.spawn_pump();
        tx.send(Ok(frame(&id, 0))).await.unwrap();
        rig.wait_attached(&id).await;
        let dup = rig.pump(tokio_stream::iter(vec![Ok(frame(&id, 0))])).await;
        assert_eq!(dup.unwrap_err().code(), tonic::Code::AlreadyExists);
        assert_eq!(
            session.close_reason(),
            None,
            "a duplicate never closes the owner"
        );

        // The owner errors out; its slot is released and the session closes.
        tx.send(Err(Status::internal("boom"))).await.unwrap();
        assert_eq!(
            pump.await.unwrap().unwrap_err().code(),
            tonic::Code::Internal
        );
        assert!(!rig.hub.lock()[&id].uplink_attached);
        assert_eq!(session.close_reason().as_deref(), Some("uplink_closed"));
    }

    #[tokio::test]
    async fn uplink_eof_closes_the_listener() {
        let rig = Rig::new();
        let mut session = rig.reserve();
        let id = session.session_id.clone();
        let ack = rig
            .pump(tokio_stream::iter(vec![
                Ok(frame(&id, 0)),
                Ok(frame(&id, 1)),
            ]))
            .await
            .unwrap();
        assert_eq!(
            (ack.frames_received, ack.reason.as_str()),
            (2, "stream_ended")
        );
        assert_eq!(session.wait_closed().await, "uplink_closed");
    }

    #[tokio::test]
    async fn idle_uplink_exits_when_listener_leaves_or_core_shuts_down() {
        let rig = Rig::new();
        let session = rig.reserve();
        let id = session.session_id.clone();
        let (tx, pump) = rig.spawn_pump();
        tx.send(Ok(frame(&id, 0))).await.unwrap();
        rig.wait_attached(&id).await;
        drop(session);
        let ack = tokio::time::timeout(Duration::from_secs(5), pump)
            .await
            .expect("idle uplink exits without another frame")
            .unwrap()
            .unwrap();
        assert_eq!(ack.reason, "listener_closed");
        drop(tx);

        let session = rig.reserve();
        let id = session.session_id.clone();
        let (tx, pump) = rig.spawn_pump();
        tx.send(Ok(frame(&id, 0))).await.unwrap();
        rig.wait_attached(&id).await;
        rig._shutdown.send_replace(true);
        let ack = tokio::time::timeout(Duration::from_secs(5), pump)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(ack.reason, "core_shutdown");
        assert_eq!(
            session.close_reason(),
            None,
            "drive() owns the shutdown notice"
        );
        drop(tx);
    }

    #[test]
    fn meter_throttles_to_ten_hz_but_passes_state_changes() {
        let mut t = MeterThrottle::default();
        let t0 = Instant::now();
        let mut f = frame("s", 0);
        f.in_span = true;
        assert!(t.should_send(&f, t0));
        assert!(!t.should_send(&f, t0 + Duration::from_millis(40)));
        f.squelch_open = true;
        assert!(t.should_send(&f, t0 + Duration::from_millis(50)));
        assert!(!t.should_send(&f, t0 + Duration::from_millis(120)));
        assert!(t.should_send(&f, t0 + Duration::from_millis(150)));
        f.ctcss_hz = Some(100.0);
        assert!(t.should_send(&f, t0 + Duration::from_millis(160)));
        f.status_reason = "out_of_span".into();
        assert!(t.should_send(&f, t0 + Duration::from_millis(170)));
        f.receiver_center_hz = 1;
        assert!(t.should_send(&f, t0 + Duration::from_millis(180)));

        let (fleet, _rx) = fleet_with_receiver(true);
        let s = validate(&fleet, &params(162_550_000), None).unwrap().0;
        let m = meter_json("s", &s, &f);
        assert_eq!(m["type"], "meter");
        assert_eq!(m["freq_hz"], 162_550_000);
        assert_eq!(m["mode"], "nfm");
        assert_eq!(m["ctcss_hz"], 100.0);
        assert!(m["ctcss_confidence"].is_null());
    }

    #[test]
    fn non_finite_telemetry_is_null_and_cannot_defeat_the_throttle() {
        let mut t = MeterThrottle::default();
        let t0 = Instant::now();
        let mut f = frame("s", 0);
        f.ctcss_hz = Some(f32::from_bits(0x7fc0_0001));
        assert!(t.should_send(&f, t0));
        f.ctcss_hz = Some(f32::from_bits(0x7fc0_0002));
        assert!(
            !t.should_send(&f, t0 + Duration::from_millis(10)),
            "NaN payloads"
        );
        f.ctcss_hz = None;
        assert!(
            !t.should_send(&f, t0 + Duration::from_millis(20)),
            "NaN reads as absent"
        );
        f.ctcss_hz = Some(0.0);
        assert!(t.should_send(&f, t0 + Duration::from_millis(30)));
        f.ctcss_hz = Some(-0.0);
        assert!(
            !t.should_send(&f, t0 + Duration::from_millis(40)),
            "-0.0 == 0.0"
        );

        let (fleet, _rx) = fleet_with_receiver(true);
        let s = validate(&fleet, &params(162_550_000), None).unwrap().0;
        let f = pb::LiveAudioFrame {
            level_dbfs: f32::NEG_INFINITY,
            noise_floor_dbfs: f32::NAN,
            snr_db: -0.0,
            ctcss_hz: Some(f32::INFINITY),
            ctcss_confidence: Some(f32::NAN),
            ..frame("s", 0)
        };
        let m = meter_json("s", &s, &f);
        assert!(m["level_dbfs"].is_null());
        assert!(m["noise_floor_dbfs"].is_null());
        assert_eq!(m["snr_db"].to_string(), "0.0");
        assert!(m["ctcss_hz"].is_null());
        assert!(m["ctcss_confidence"].is_null());
        // The whole message stays valid JSON.
        assert!(serde_json::from_str::<Value>(&m.to_string()).is_ok());
    }
}
