//! Ephemeral passive "listen live" taps: demodulate one channel out of whatever span a receiver is
//! already tuned to and stream 16 kHz PCM to Core. Never retunes, never touches allocations.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use sparks_dsp::{
    AUDIO_RATE_HZ, AudioSource, LiveDemodConfig, LiveDemodulator, LiveMode, TuneEpochRing,
    VirtualIq, WFM_CHANNEL_HALF_WIDTH_HZ, WFM_MPX_RATE_HZ, live_channel_cutoff_hz,
};
use sparks_proto::pb;
use tokio::sync::{Notify, mpsc, watch};
use tokio::task::JoinHandle;
use tracing::{debug, info};

use crate::control::{ControlPlane, usable_half_span_hz};
use crate::util::{lock, now_unix_ms};

pub const MAX_LIVE_SESSIONS_PER_RECEIVER: usize = 2;
pub const LIVE_FRAME_QUEUE: usize = 16;
pub const SESSION_LIMIT_ERROR: &str = "live audio session limit reached";
const STATUS_EVERY: Duration = Duration::from_millis(500);
const POLL_EVERY: Duration = Duration::from_millis(20);
/// Never demodulate more than this much ring backlog in one pass, so a stalled worker resumes live
/// instead of replaying stale audio.
const MAX_BACKLOG: Duration = Duration::from_millis(250);
/// How long a shut session's uplink may take to finish its call before it is aborted; longer
/// than the uplink's own ack wait so a clean close is never cut short.
const UPLINK_ABORT_GRACE: Duration = Duration::from_secs(3);
const DEFAULT_SQUELCH_SNR_DB: f32 = 10.0;
const SYNTH_RATE_HZ: u32 = 480_000;
const SYNTH_TONE_HZ: f64 = 1_000.0;
const SYNTH_NOISE_DBFS: f32 = -50.0;

pub const REASON_OUT_OF_SPAN: &str = "out_of_span";
pub const REASON_UNSETTLED: &str = "unsettled";
pub const REASON_HARDWARE_FAILED: &str = "hardware_failed";

#[derive(Debug, Clone, PartialEq)]
pub struct LiveParams {
    pub freq_hz: u64,
    pub bw_hz: u32,
    pub mode: LiveMode,
    pub squelch_snr_db: f32,
    pub squelch_open: bool,
    pub deemphasis: bool,
}

impl LiveParams {
    pub fn from_spec(spec: &pb::LiveAudioSpec) -> Result<Self, String> {
        if spec.session_id.trim().is_empty() {
            return Err("live audio session_id is empty".into());
        }
        if spec.freq_hz == 0 {
            return Err("live audio freq_hz is zero".into());
        }
        let mode = match spec.mode() {
            pb::DemodMode::Am => LiveMode::Am,
            pb::DemodMode::Nfm => LiveMode::Nfm,
            pb::DemodMode::WfmMpx => LiveMode::WfmMono,
            pb::DemodMode::Usb => LiveMode::Usb,
            pb::DemodMode::Lsb => LiveMode::Lsb,
            pb::DemodMode::Cw => LiveMode::Cw,
            other => {
                return Err(format!(
                    "unsupported live audio mode {}",
                    other.as_str_name()
                ));
            }
        };
        let squelch_snr_db = match spec.squelch_snr_db {
            Some(0.0) => 0.0,
            Some(v) if v.is_finite() => v,
            _ => DEFAULT_SQUELCH_SNR_DB,
        };
        Ok(Self {
            freq_hz: spec.freq_hz,
            bw_hz: spec.bw_hz,
            mode,
            squelch_snr_db,
            squelch_open: spec.squelch_open,
            deemphasis: spec.deemphasis,
        })
    }
}

/// Whether `params` can be demodulated from a receiver tuned to `center_freq_hz` at
/// `sample_rate_hz` without touching the tuning.
pub fn in_span(params: &LiveParams, center_freq_hz: u64, sample_rate_hz: u32) -> bool {
    if sample_rate_hz == 0 {
        return false;
    }
    let offset = params.freq_hz.abs_diff(center_freq_hz);
    if offset > usable_half_span_hz(sample_rate_hz) {
        return false;
    }
    match params.mode {
        LiveMode::WfmMono => {
            sparks_dsp::supports_decimation_rate(sample_rate_hz, WFM_MPX_RATE_HZ)
                && offset + u64::from(WFM_CHANNEL_HALF_WIDTH_HZ) <= u64::from(sample_rate_hz) / 2
        }
        LiveMode::Am | LiveMode::Nfm | LiveMode::Usb | LiveMode::Lsb | LiveMode::Cw => {
            sparks_dsp::supports_decimation_rate(sample_rate_hz, sparks_dsp::BASEBAND_RATE_HZ)
                && offset as f64 + live_channel_cutoff_hz(params.mode, params.bw_hz)
                    <= f64::from(sample_rate_hz) / 2.0
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReceiverView {
    Up {
        center_freq_hz: u64,
        sample_rate_hz: u32,
    },
    Down {
        reason: &'static str,
        center_freq_hz: u64,
        sample_rate_hz: u32,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub struct LiveIq {
    pub receiver_center_hz: u64,
    pub receiver_rate_hz: u32,
    /// The samples' own center and rate; equal to the receiver's for a physical ring.
    pub iq_center_hz: u64,
    pub iq_rate_hz: u32,
    /// Changes whenever the stream restarts, so the demodulator is rebuilt.
    pub epoch: u64,
    pub cu8: Vec<u8>,
}

/// Read-only view of a receiver's IQ for one live session. Implementations must never block on
/// hardware and never change tuning.
pub trait LiveIqSource: Send {
    fn view(&mut self) -> ReceiverView;
    /// Samples that arrived since the previous read.
    fn read(&mut self, params: &LiveParams) -> Option<LiveIq>;
    /// Forget the read position, so the next read starts at the live edge.
    fn reset(&mut self);
}

#[derive(Debug, Clone, Copy, Default)]
pub struct Health {
    pub failed: bool,
    pub settled: bool,
}

/// Tails a physical receiver's [`TuneEpochRing`] by sample sequence, holding the ring mutex only
/// for the copy so the USB reader never waits on demodulation.
pub struct RingSource {
    ring: Arc<Mutex<TuneEpochRing>>,
    health: Box<dyn Fn() -> Health + Send>,
    cursor: Option<(u64, u64)>,
}

impl RingSource {
    pub fn new(ring: Arc<Mutex<TuneEpochRing>>, health: Box<dyn Fn() -> Health + Send>) -> Self {
        Self {
            ring,
            health,
            cursor: None,
        }
    }
}

impl LiveIqSource for RingSource {
    fn view(&mut self) -> ReceiverView {
        let health = (self.health)();
        let epoch = lock(&self.ring).current_epoch().cloned();
        let (center_freq_hz, sample_rate_hz) = epoch
            .as_ref()
            .map_or((0, 0), |e| (e.center_freq_hz, e.sample_rate_hz));
        let down = |reason| ReceiverView::Down {
            reason,
            center_freq_hz,
            sample_rate_hz,
        };
        if health.failed {
            return down(REASON_HARDWARE_FAILED);
        }
        if !health.settled || epoch.is_none() {
            return down(REASON_UNSETTLED);
        }
        ReceiverView::Up {
            center_freq_hz,
            sample_rate_hz,
        }
    }

    fn read(&mut self, _: &LiveParams) -> Option<LiveIq> {
        let ring = lock(&self.ring);
        let epoch = ring.current_epoch()?.clone();
        let backlog = (MAX_BACKLOG.as_millis() as u64) * u64::from(epoch.sample_rate_hz) / 1000;
        let cursor = match self.cursor {
            Some((id, seq)) if id == epoch.epoch_id => seq,
            _ => epoch.end_seq,
        };
        let start = cursor
            .max(epoch.end_seq.saturating_sub(backlog))
            .max(epoch.start_seq);
        let window = ring
            .drain_from(epoch.epoch_id, Some(start), epoch.center_freq_hz)
            .ok();
        drop(ring);
        let Some(window) = window else {
            self.cursor = None;
            return None;
        };
        self.cursor = Some((epoch.epoch_id, window.next_seq));
        Some(LiveIq {
            receiver_center_hz: epoch.center_freq_hz,
            receiver_rate_hz: epoch.sample_rate_hz,
            iq_center_hz: epoch.center_freq_hz,
            iq_rate_hz: epoch.sample_rate_hz,
            epoch: epoch.epoch_id,
            cu8: window.samples_cu8,
        })
    }

    fn reset(&mut self) {
        self.cursor = None;
    }
}

/// Synthesizes a clean 1 kHz test tone at the session frequency for virtual receivers, paced to
/// wall time, as long as the plane's tuning covers it.
pub struct SynthSource {
    plane: Arc<Mutex<ControlPlane>>,
    receiver_id: String,
    synth: Option<((u64, LiveMode), VirtualIq, Instant)>,
    epoch: u64,
}

impl SynthSource {
    pub fn new(plane: Arc<Mutex<ControlPlane>>, receiver_id: impl Into<String>) -> Self {
        Self {
            plane,
            receiver_id: receiver_id.into(),
            synth: None,
            epoch: 0,
        }
    }

    fn tuning(&self) -> Option<(u64, u32, bool)> {
        lock(&self.plane).receiver(&self.receiver_id).map(|r| {
            (
                r.tuning.center_freq_hz,
                r.tuning.sample_rate_hz,
                r.hardware_failed,
            )
        })
    }
}

impl LiveIqSource for SynthSource {
    fn view(&mut self) -> ReceiverView {
        match self.tuning() {
            Some((center_freq_hz, sample_rate_hz, false)) => ReceiverView::Up {
                center_freq_hz,
                sample_rate_hz,
            },
            Some((center_freq_hz, sample_rate_hz, true)) => ReceiverView::Down {
                reason: REASON_HARDWARE_FAILED,
                center_freq_hz,
                sample_rate_hz,
            },
            None => ReceiverView::Down {
                reason: REASON_HARDWARE_FAILED,
                center_freq_hz: 0,
                sample_rate_hz: 0,
            },
        }
    }

    fn read(&mut self, params: &LiveParams) -> Option<LiveIq> {
        let (center, rate, _) = self.tuning()?;
        let key = (params.freq_hz, params.mode);
        let now = Instant::now();
        if self.synth.as_ref().is_none_or(|(k, _, _)| *k != key) {
            let tone = AudioSource::Tone {
                freq_hz: SYNTH_TONE_HZ,
            };
            let iq = VirtualIq::new(SYNTH_RATE_HZ, params.freq_hz ^ 0x11FE)
                .noise_floor_dbfs(SYNTH_NOISE_DBFS);
            let iq = match params.mode {
                LiveMode::Am => iq.am(0.0, -30.0, 0.7, tone),
                LiveMode::Nfm => iq.nfm(0.0, -30.0, 3_000.0, tone),
                LiveMode::WfmMono => iq.nfm(0.0, -20.0, 45_000.0, tone),
                LiveMode::Usb => iq.tone(SYNTH_TONE_HZ, -30.0),
                LiveMode::Lsb => iq.tone(-SYNTH_TONE_HZ, -30.0),
                LiveMode::Cw => iq.tone(sparks_dsp::CW_PITCH_HZ, -30.0),
            };
            self.epoch += 1;
            self.synth = Some((key, iq, now));
        }
        let (_, iq, last) = self.synth.as_mut()?;
        let elapsed = now.duration_since(*last).min(MAX_BACKLOG);
        let samples = (elapsed.as_secs_f64() * f64::from(SYNTH_RATE_HZ)) as usize;
        *last = now;
        Some(LiveIq {
            receiver_center_hz: center,
            receiver_rate_hz: rate,
            iq_center_hz: params.freq_hz,
            iq_rate_hz: SYNTH_RATE_HZ,
            epoch: self.epoch,
            cu8: iq.next_cu8(samples),
        })
    }

    fn reset(&mut self) {
        self.synth = None;
    }
}

#[derive(Debug, Clone, PartialEq)]
struct DemodKey {
    epoch: u64,
    iq_center_hz: u64,
    iq_rate_hz: u32,
    freq_hz: u64,
    bw_hz: u32,
    mode: LiveMode,
}

/// One session's demodulation loop body, driven by [`LiveWorker::step`].
pub struct LiveWorker {
    session_id: String,
    receiver_id: String,
    node_id: String,
    source: Box<dyn LiveIqSource>,
    demod: Option<(DemodKey, LiveDemodulator)>,
    seq: u64,
    last_status: Option<Instant>,
}

impl LiveWorker {
    pub fn new(
        session_id: impl Into<String>,
        receiver_id: impl Into<String>,
        node_id: impl Into<String>,
        source: Box<dyn LiveIqSource>,
    ) -> Self {
        Self {
            session_id: session_id.into(),
            receiver_id: receiver_id.into(),
            node_id: node_id.into(),
            source,
            demod: None,
            seq: 0,
            last_status: None,
        }
    }

    fn frame(&mut self, params: &LiveParams, center: u64, rate: u32) -> pb::LiveAudioFrame {
        self.seq += 1;
        pb::LiveAudioFrame {
            session_id: self.session_id.clone(),
            receiver_id: self.receiver_id.clone(),
            node_id: self.node_id.clone(),
            seq: self.seq,
            ts_unix_ms: now_unix_ms(),
            sample_rate_hz: AUDIO_RATE_HZ,
            receiver_center_hz: center,
            receiver_sample_rate_hz: rate,
            freq_hz: params.freq_hz,
            ..Default::default()
        }
    }

    fn pause(
        &mut self,
        params: &LiveParams,
        reason: &'static str,
        (center, rate): (u64, u32),
        now: Instant,
    ) -> Vec<pb::LiveAudioFrame> {
        self.demod = None;
        self.source.reset();
        if self
            .last_status
            .is_some_and(|t| now.duration_since(t) < STATUS_EVERY)
        {
            return Vec::new();
        }
        self.last_status = Some(now);
        let mut frame = self.frame(params, center, rate);
        frame.status_reason = reason.into();
        vec![frame]
    }

    pub fn step(&mut self, params: &LiveParams, now: Instant) -> Vec<pb::LiveAudioFrame> {
        let (center, rate) = match self.source.view() {
            ReceiverView::Down {
                reason,
                center_freq_hz,
                sample_rate_hz,
            } => return self.pause(params, reason, (center_freq_hz, sample_rate_hz), now),
            ReceiverView::Up {
                center_freq_hz,
                sample_rate_hz,
            } => (center_freq_hz, sample_rate_hz),
        };
        if !in_span(params, center, rate) {
            return self.pause(params, REASON_OUT_OF_SPAN, (center, rate), now);
        }
        let Some(iq) = self.source.read(params) else {
            return Vec::new();
        };
        let receiver = (iq.receiver_center_hz, iq.receiver_rate_hz);
        if !in_span(params, receiver.0, receiver.1) {
            return self.pause(params, REASON_OUT_OF_SPAN, receiver, now);
        }
        let key = DemodKey {
            epoch: iq.epoch,
            iq_center_hz: iq.iq_center_hz,
            iq_rate_hz: iq.iq_rate_hz,
            freq_hz: params.freq_hz,
            bw_hz: match params.mode {
                LiveMode::WfmMono => 0,
                LiveMode::Am | LiveMode::Nfm | LiveMode::Usb | LiveMode::Lsb | LiveMode::Cw => {
                    params.bw_hz
                }
            },
            mode: params.mode,
        };
        if self.demod.as_ref().is_none_or(|(k, _)| *k != key) {
            let cfg = LiveDemodConfig {
                sample_rate_hz: iq.iq_rate_hz,
                offset_hz: params.freq_hz as f64 - iq.iq_center_hz as f64,
                mode: params.mode,
                bw_hz: params.bw_hz,
                squelch_snr_db: params.squelch_snr_db,
                squelch_open: params.squelch_open,
                deemphasis: params.deemphasis,
            };
            match LiveDemodulator::new(cfg) {
                Ok(demod) => self.demod = Some((key, demod)),
                Err(error) => {
                    debug!(
                        session_id = self.session_id,
                        "live demod unavailable: {error:#}"
                    );
                    return self.pause(params, REASON_OUT_OF_SPAN, receiver, now);
                }
            }
        }
        self.last_status = None;
        let Some((_, demod)) = self.demod.as_mut() else {
            return Vec::new();
        };
        demod.set_squelch(params.squelch_snr_db, params.squelch_open);
        demod.set_deemphasis(params.deemphasis);
        let frames = demod.push_cu8(&iq.cu8);
        frames
            .into_iter()
            .map(|f| {
                let mut out = self.frame(params, receiver.0, receiver.1);
                let t = f.telemetry;
                out.pcm_s16le = f.pcm_s16le();
                out.in_span = true;
                out.level_dbfs = t.level_dbfs;
                out.noise_floor_dbfs = t.noise_floor_dbfs;
                out.snr_db = t.snr_db;
                out.squelch_open = t.squelch_open;
                out.ctcss_hz = t.ctcss.map(|c| c.hz);
                out.ctcss_confidence = t.ctcss.map(|c| c.confidence);
                out
            })
            .collect()
    }
}

/// Bounded hand-off from the blocking worker to the async uplink that drops the oldest frame when
/// full, so a lagging uplink costs audio, never latency or memory.
pub struct FrameQueue {
    inner: Mutex<(VecDeque<pb::LiveAudioFrame>, bool)>,
    capacity: usize,
    wake: Notify,
}

impl FrameQueue {
    pub fn new(capacity: usize) -> Self {
        Self {
            inner: Mutex::new((VecDeque::with_capacity(capacity), false)),
            capacity: capacity.max(1),
            wake: Notify::new(),
        }
    }

    pub fn push(&self, frame: pb::LiveAudioFrame) {
        let mut inner = lock(&self.inner);
        if inner.0.len() >= self.capacity {
            inner.0.pop_front();
        }
        inner.0.push_back(frame);
        drop(inner);
        self.wake.notify_one();
    }

    pub fn close(&self) {
        lock(&self.inner).1 = true;
        self.wake.notify_one();
    }

    /// Closes and discards anything still queued, so a stopped session sends no stale audio.
    pub fn close_and_clear(&self) {
        let mut inner = lock(&self.inner);
        inner.0.clear();
        inner.1 = true;
        drop(inner);
        self.wake.notify_one();
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        lock(&self.inner).0.len()
    }

    /// Next frame, or `None` once closed and drained.
    pub async fn pop(&self) -> Option<pb::LiveAudioFrame> {
        loop {
            {
                let mut inner = lock(&self.inner);
                if let Some(frame) = inner.0.pop_front() {
                    return Some(frame);
                }
                if inner.1 {
                    return None;
                }
            }
            self.wake.notified().await;
        }
    }
}

pub struct SessionShared {
    params: Mutex<LiveParams>,
    stopped: AtomicBool,
}

impl SessionShared {
    pub fn new(params: LiveParams) -> Self {
        Self {
            params: Mutex::new(params),
            stopped: AtomicBool::new(false),
        }
    }

    pub fn params(&self) -> LiveParams {
        lock(&self.params).clone()
    }

    pub fn update(&self, params: LiveParams) {
        *lock(&self.params) = params;
    }

    pub fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
    }

    pub fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }
}

/// Resolves once `cancel` flips to true or its sender (the session) is gone.
async fn cancelled(cancel: &mut watch::Receiver<bool>) {
    let _ = cancel.wait_for(|stop| *stop).await;
}

/// Moves queued frames into an uplink channel until the queue closes, the channel closes or the
/// session is cancelled, abandoning a send that HTTP/2 backpressure has stalled.
pub async fn forward_frames(
    queue: &FrameQueue,
    mut cancel: watch::Receiver<bool>,
    tx: mpsc::Sender<pb::LiveAudioFrame>,
) {
    loop {
        let frame = tokio::select! {
            frame = queue.pop() => frame,
            () = cancelled(&mut cancel) => None,
        };
        let Some(frame) = frame else {
            return;
        };
        tokio::select! {
            sent = tx.send(frame) => if sent.is_err() {
                return;
            },
            () = cancelled(&mut cancel) => return,
        }
    }
}

fn run_worker(mut worker: LiveWorker, shared: Arc<SessionShared>, queue: Arc<FrameQueue>) {
    struct Release(Arc<SessionShared>, Arc<FrameQueue>);
    impl Drop for Release {
        fn drop(&mut self) {
            self.0.stop();
            self.1.close();
        }
    }
    let _release = Release(shared.clone(), queue.clone());
    while !shared.is_stopped() {
        let params = shared.params();
        for frame in worker.step(&params, Instant::now()) {
            queue.push(frame);
        }
        std::thread::sleep(POLL_EVERY);
    }
}

struct Session {
    shared: Arc<SessionShared>,
    queue: Arc<FrameQueue>,
    cancel: watch::Sender<bool>,
    uplink: JoinHandle<()>,
}

impl Session {
    fn finished(&self) -> bool {
        self.shared.is_stopped() || self.uplink.is_finished()
    }

    fn shut(&self) {
        self.shared.stop();
        self.queue.close_and_clear();
        self.cancel.send_replace(true);
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.shut();
        if self.uplink.is_finished() {
            return;
        }
        let abort = self.uplink.abort_handle();
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                runtime.spawn(async move {
                    tokio::time::sleep(UPLINK_ABORT_GRACE).await;
                    abort.abort();
                });
            }
            Err(_) => abort.abort(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Started {
    New,
    Updated,
}

/// Live sessions of one Core control session; dropping it tears every session down and aborts any
/// uplink still running after [`UPLINK_ABORT_GRACE`].
pub struct LiveSessions {
    node_id: String,
    sessions: HashMap<(String, String), Session>,
}

impl LiveSessions {
    pub fn new(node_id: impl Into<String>) -> Self {
        Self {
            node_id: node_id.into(),
            sessions: HashMap::new(),
        }
    }

    fn prune(&mut self) {
        self.sessions.retain(|_, s| !s.finished());
    }

    pub fn active(&mut self, receiver_id: &str) -> usize {
        self.prune();
        self.sessions
            .keys()
            .filter(|(rx, _)| rx == receiver_id)
            .count()
    }

    /// Starts a session, or updates its parameters in place when `session_id` already runs on
    /// that receiver. `uplink` ships the queue's frames, returns once the stream ends, and must
    /// return promptly once its cancel signal flips to true.
    pub fn start<U>(
        &mut self,
        spec: &pb::LiveAudioSpec,
        source: impl FnOnce() -> Option<Box<dyn LiveIqSource>>,
        uplink: impl FnOnce(Arc<FrameQueue>, watch::Receiver<bool>) -> U,
    ) -> Result<Started, String>
    where
        U: Future<Output = ()> + Send + 'static,
    {
        let params = LiveParams::from_spec(spec)?;
        self.prune();
        let key = (spec.receiver_id.clone(), spec.session_id.clone());
        if let Some(session) = self.sessions.get(&key) {
            session.shared.update(params);
            return Ok(Started::Updated);
        }
        if self.active(&spec.receiver_id) >= MAX_LIVE_SESSIONS_PER_RECEIVER {
            return Err(SESSION_LIMIT_ERROR.into());
        }
        let source = source().ok_or_else(|| format!("unknown receiver '{}'", spec.receiver_id))?;
        let shared = Arc::new(SessionShared::new(params));
        let queue = Arc::new(FrameQueue::new(LIVE_FRAME_QUEUE));
        let (cancel, cancel_rx) = watch::channel(false);
        let worker = LiveWorker::new(&spec.session_id, &spec.receiver_id, &self.node_id, source);
        tokio::task::spawn_blocking({
            let (shared, queue) = (shared.clone(), queue.clone());
            move || run_worker(worker, shared, queue)
        });
        let uplink = tokio::spawn({
            let (shared, stream) = (shared.clone(), uplink(queue.clone(), cancel_rx));
            async move {
                stream.await;
                shared.stop();
            }
        });
        info!(
            session_id = spec.session_id,
            receiver_id = spec.receiver_id,
            freq_hz = spec.freq_hz,
            "live audio session started"
        );
        self.sessions.insert(
            key,
            Session {
                shared,
                queue,
                cancel,
                uplink,
            },
        );
        Ok(Started::New)
    }

    /// Stops a session; stopping an unknown session is a no-op.
    pub fn stop(&mut self, stop: &pb::LiveAudioStop) -> bool {
        let key = (stop.receiver_id.clone(), stop.session_id.clone());
        let found = self.sessions.remove(&key).is_some();
        if found {
            info!(
                session_id = stop.session_id,
                receiver_id = stop.receiver_id,
                "live audio session stopped"
            );
        }
        self.prune();
        found
    }
}

#[cfg(test)]
mod tests {
    use sparks_dsp::TuneParams;
    use sparks_proto::BandPolicy;
    use tokio::sync::mpsc;

    use super::*;

    const RATE: u32 = 960_000;
    const CENTER: u64 = 146_700_000;
    const FREQ: u64 = 146_820_000;

    fn params(freq_hz: u64) -> LiveParams {
        LiveParams {
            freq_hz,
            bw_hz: 12_500,
            mode: LiveMode::Nfm,
            squelch_snr_db: 10.0,
            squelch_open: false,
            deemphasis: true,
        }
    }

    fn spec(session_id: &str, freq_hz: u64) -> pb::LiveAudioSpec {
        pb::LiveAudioSpec {
            session_id: session_id.into(),
            receiver_id: "rx".into(),
            freq_hz,
            bw_hz: 12_500,
            mode: pb::DemodMode::Nfm as i32,
            squelch_snr_db: Some(10.0),
            ..Default::default()
        }
    }

    struct Rig {
        ring: Arc<Mutex<TuneEpochRing>>,
        health: Arc<Mutex<Health>>,
        iq: VirtualIq,
        now_ms: i64,
    }

    impl Rig {
        fn new() -> Self {
            Self {
                ring: Arc::new(Mutex::new(TuneEpochRing::new(
                    BandPolicy::default_rx_only(),
                    RATE as usize * 2 * 4,
                ))),
                health: Arc::new(Mutex::new(Health {
                    failed: false,
                    settled: true,
                })),
                iq: Self::keyed(CENTER),
                now_ms: 1_000_000,
            }
        }

        fn keyed(center: u64) -> VirtualIq {
            VirtualIq::new(RATE, center).noise_floor_dbfs(-50.0).nfm(
                FREQ as f64 - center as f64,
                -25.0,
                3_000.0,
                AudioSource::Tone { freq_hz: 1_000.0 },
            )
        }

        fn source(&self) -> Box<dyn LiveIqSource> {
            let health = self.health.clone();
            Box::new(RingSource::new(
                self.ring.clone(),
                Box::new(move || *lock(&health)),
            ))
        }

        fn tune(&mut self, center: u64) {
            self.iq = Self::keyed(center);
            lock(&self.ring)
                .begin_epoch(
                    TuneParams {
                        center_freq_hz: center,
                        sample_rate_hz: RATE,
                        gain_db: 29.7,
                    },
                    self.now_ms,
                    0,
                )
                .unwrap();
        }

        /// The USB reader's side: append `ms` of IQ to the active epoch.
        fn ingest(&mut self, ms: i64) {
            let cu8 = self.iq.next_cu8((i64::from(RATE) * ms / 1000) as usize);
            lock(&self.ring).push_samples(&cu8, self.now_ms).unwrap();
            self.now_ms += ms;
        }
    }

    /// Alternates 40 ms of ingest with one worker step, `steps` times.
    fn pump(
        rig: &mut Rig,
        worker: &mut LiveWorker,
        p: &LiveParams,
        t0: Instant,
        steps: u32,
    ) -> Vec<pb::LiveAudioFrame> {
        (0..steps)
            .flat_map(|i| {
                rig.ingest(40);
                worker.step(p, t0 + Duration::from_millis(40 * u64::from(i)))
            })
            .collect()
    }

    #[test]
    fn spec_maps_modes_and_rejects_bad_requests() {
        let mut s = spec("a", FREQ);
        let p = LiveParams::from_spec(&s).unwrap();
        assert_eq!(p.mode, LiveMode::Nfm);
        s.mode = pb::DemodMode::WfmMpx as i32;
        assert_eq!(LiveParams::from_spec(&s).unwrap().mode, LiveMode::WfmMono);
        for (mode, live) in [
            (pb::DemodMode::Usb, LiveMode::Usb),
            (pb::DemodMode::Lsb, LiveMode::Lsb),
            (pb::DemodMode::Cw, LiveMode::Cw),
        ] {
            s.mode = mode as i32;
            assert_eq!(LiveParams::from_spec(&s).unwrap().mode, live);
        }
        for digital in [
            pb::DemodMode::RawAdsb,
            pb::DemodMode::Ft8,
            pb::DemodMode::Ft4,
            pb::DemodMode::Wspr,
        ] {
            s.mode = digital as i32;
            assert!(LiveParams::from_spec(&s).unwrap_err().contains("mode"));
        }
        s = spec("", FREQ);
        assert!(LiveParams::from_spec(&s).is_err());
    }

    #[test]
    fn squelch_defaults_only_when_unset_or_not_finite() {
        let squelch = |v: Option<f32>| {
            let mut s = spec("a", FREQ);
            s.squelch_snr_db = v;
            LiveParams::from_spec(&s).unwrap().squelch_snr_db
        };
        assert_eq!(squelch(None), DEFAULT_SQUELCH_SNR_DB);
        assert_eq!(squelch(None), 10.0);
        assert_eq!(squelch(Some(0.0)).to_bits(), 0.0f32.to_bits());
        assert_eq!(squelch(Some(-0.0)).to_bits(), 0.0f32.to_bits());
        assert_eq!(squelch(Some(-5.0)), -5.0);
        assert_eq!(squelch(Some(2.5)), 2.5);
        assert_eq!(squelch(Some(f32::NAN)), 10.0);
        assert_eq!(squelch(Some(f32::INFINITY)), 10.0);
    }

    #[test]
    fn span_rules_follow_rate_and_mode() {
        let nfm = params(CENTER + 380_000);
        assert!(in_span(&nfm, CENTER, RATE));
        assert!(!in_span(&params(CENTER + 401_000), CENTER, RATE));
        assert!(in_span(&params(CENTER + 99_000), CENTER, 240_000));
        assert!(!in_span(&params(CENTER + 101_000), CENTER, 240_000));
        let mut wfm = params(CENTER + 300_000);
        wfm.mode = LiveMode::WfmMono;
        assert!(in_span(&wfm, CENTER, RATE));
        assert!(!in_span(&wfm, CENTER, 240_000));
        wfm.freq_hz = CENTER + 360_000;
        assert!(!in_span(&wfm, CENTER, RATE), "no room for ±125 kHz");
    }

    #[test]
    fn every_in_span_channel_builds_a_demodulator() {
        for rate in [48_000u32, 96_000, 240_000, 960_000, 2_400_000] {
            for mode in [
                LiveMode::Am,
                LiveMode::Nfm,
                LiveMode::WfmMono,
                LiveMode::Usb,
                LiveMode::Lsb,
                LiveMode::Cw,
            ] {
                for bw_hz in [0, 200, 2_400, 6_000, 12_500, 200_000] {
                    let half = usable_half_span_hz(rate);
                    for offset in [0, half / 2, half - 1, half] {
                        let mut p = params(CENTER + offset);
                        p.mode = mode;
                        p.bw_hz = bw_hz;
                        if !in_span(&p, CENTER, rate) {
                            continue;
                        }
                        let cfg = LiveDemodConfig {
                            sample_rate_hz: rate,
                            offset_hz: offset as f64,
                            mode,
                            bw_hz,
                            squelch_snr_db: 10.0,
                            squelch_open: false,
                            deemphasis: true,
                        };
                        assert!(
                            LiveDemodulator::new(cfg).is_ok(),
                            "{rate} {mode:?} bw {bw_hz} offset {offset}"
                        );
                    }
                }
            }
        }
        let mut edge = params(CENTER + 100_000);
        edge.bw_hz = 200_000;
        for mode in [LiveMode::Am, LiveMode::Nfm] {
            edge.mode = mode;
            assert!(in_span(&edge, CENTER, 240_000), "{mode:?}");
        }
    }

    #[test]
    fn frames_carry_the_owning_node_id() {
        let mut rig = Rig::new();
        rig.tune(CENTER);
        let mut worker = LiveWorker::new("s1", "rx", "node-7", rig.source());
        let p = params(FREQ);
        let t0 = Instant::now();
        let live = pump(&mut rig, &mut worker, &p, t0, 10);
        assert!(!live.is_empty());
        rig.tune(CENTER + 2_000_000);
        let paused = pump(&mut rig, &mut worker, &p, t0 + Duration::from_secs(2), 2);
        assert!(paused.iter().any(|f| !f.status_reason.is_empty()));
        assert!(live.iter().chain(&paused).all(|f| f.node_id == "node-7"));
    }

    #[test]
    fn listen_live_streams_usb_lsb_and_cw() {
        for (mode, tone_hz) in [
            (LiveMode::Usb, 1_000.0),
            (LiveMode::Lsb, -1_000.0),
            (LiveMode::Cw, sparks_dsp::CW_PITCH_HZ),
        ] {
            let mut rig = Rig::new();
            rig.tune(CENTER);
            rig.iq = VirtualIq::new(RATE, 31)
                .noise_floor_dbfs(-55.0)
                .tone(FREQ as f64 - CENTER as f64 + tone_hz, -30.0);
            let mut worker = LiveWorker::new("s1", "rx", "n", rig.source());
            let mut p = params(FREQ);
            p.mode = mode;
            p.bw_hz = 0;
            let frames = pump(&mut rig, &mut worker, &p, Instant::now(), 30);
            let open: Vec<_> = frames.iter().filter(|f| f.squelch_open).collect();
            assert!(open.len() >= 15, "{mode:?}: {}", open.len());
            assert!(open.iter().all(|f| f.pcm_s16le.len() == 1_280), "{mode:?}");
            assert!(open.iter().all(|f| f.snr_db > 15.0), "{mode:?}");
        }
    }

    #[test]
    fn wfm_bandwidth_changes_keep_the_demodulator() {
        let mut rig = Rig::new();
        rig.tune(CENTER);
        let mut worker = LiveWorker::new("s1", "rx", "n", rig.source());
        let mut p = params(CENTER + 300_000);
        p.mode = LiveMode::WfmMono;
        let t0 = Instant::now();
        pump(&mut rig, &mut worker, &p, t0, 3);
        let before = worker.demod.as_ref().map(|(k, _)| k.clone()).unwrap();
        p.bw_hz = 150_000;
        pump(&mut rig, &mut worker, &p, t0, 3);
        assert_eq!(worker.demod.as_ref().map(|(k, _)| k.clone()), Some(before));
    }

    #[test]
    fn passive_tap_follows_hops_out_of_and_back_into_span() {
        let mut rig = Rig::new();
        rig.tune(CENTER);
        rig.ingest(200);
        let mut worker = LiveWorker::new("s1", "rx", "n", rig.source());
        let p = params(FREQ);
        let t0 = Instant::now();

        let live = pump(&mut rig, &mut worker, &p, t0, 30);
        assert!(live.len() >= 20, "{}", live.len());
        assert!(live.iter().all(|f| f.in_span && f.status_reason.is_empty()));
        assert!(live.iter().all(|f| f.receiver_center_hz == CENTER));
        let open: Vec<_> = live.iter().filter(|f| f.squelch_open).collect();
        assert!(open.len() >= 20);
        assert!(open.iter().all(|f| f.pcm_s16le.len() == 1_280));
        assert!(open.iter().all(|f| f.snr_db > 15.0));
        let seqs: Vec<u64> = live.iter().map(|f| f.seq).collect();
        assert!(seqs.windows(2).all(|w| w[1] == w[0] + 1));
        let epochs_before = lock(&rig.ring).epochs().count();

        // Someone else retunes the receiver 2 MHz away: the tap pauses with ~2 status frames/s.
        let away = CENTER + 2_000_000;
        rig.tune(away);
        let t1 = t0 + Duration::from_secs(2);
        let paused = pump(&mut rig, &mut worker, &p, t1, 25);
        assert!((2..=3).contains(&paused.len()), "{paused:?}");
        for f in &paused {
            assert!(!f.in_span);
            assert!(f.pcm_s16le.is_empty());
            assert_eq!(f.status_reason, REASON_OUT_OF_SPAN);
            assert_eq!(f.receiver_center_hz, away);
            assert_eq!(f.receiver_sample_rate_hz, RATE);
        }

        // A retune in progress reads as unsettled.
        lock(&rig.health).settled = false;
        let t2 = t1 + Duration::from_secs(2);
        let unsettled = worker.step(&p, t2);
        assert_eq!(unsettled[0].status_reason, REASON_UNSETTLED);
        lock(&rig.health).settled = true;

        // Back in span: audio resumes with a demodulator rebuilt for the new epoch.
        rig.tune(CENTER);
        let t3 = t2 + Duration::from_secs(1);
        let resumed = pump(&mut rig, &mut worker, &p, t3, 25);
        assert!(resumed.iter().all(|f| f.in_span));
        assert!(
            resumed
                .iter()
                .filter(|f| f.pcm_s16le.len() == 1_280)
                .count()
                >= 15
        );

        lock(&rig.health).failed = true;
        let failed = worker.step(&p, t3 + Duration::from_secs(5));
        assert_eq!(failed[0].status_reason, REASON_HARDWARE_FAILED);

        // The tap only read: every epoch came from the rig's own retunes.
        assert_eq!(lock(&rig.ring).epochs().count(), epochs_before + 2);
    }

    #[test]
    fn stalled_worker_skips_to_the_live_edge() {
        let mut rig = Rig::new();
        rig.tune(CENTER);
        let mut worker = LiveWorker::new("s1", "rx", "n", rig.source());
        let p = params(FREQ);
        worker.step(&p, Instant::now());
        rig.ingest(2_000);
        let frames = worker.step(&p, Instant::now());
        assert!(frames.len() <= 7, "replayed {} frames", frames.len());
    }

    #[test]
    fn retuning_the_session_rebuilds_the_demodulator() {
        let mut rig = Rig::new();
        rig.tune(CENTER);
        let mut worker = LiveWorker::new("s1", "rx", "n", rig.source());
        let t0 = Instant::now();
        let keyed = pump(&mut rig, &mut worker, &params(FREQ), t0, 15);
        assert!(keyed.iter().any(|f| f.squelch_open));
        let elsewhere = pump(&mut rig, &mut worker, &params(FREQ - 200_000), t0, 15);
        assert!(elsewhere.iter().all(|f| f.freq_hz == FREQ - 200_000));
        assert!(elsewhere[5..].iter().all(|f| f.in_span && !f.squelch_open));
    }

    #[tokio::test]
    async fn frame_queue_drops_oldest_and_drains_after_close() {
        let queue = FrameQueue::new(3);
        for seq in 1..=5 {
            queue.push(pb::LiveAudioFrame {
                seq,
                ..Default::default()
            });
        }
        assert_eq!(queue.len(), 3);
        queue.close();
        let mut seqs = Vec::new();
        while let Some(f) = queue.pop().await {
            seqs.push(f.seq);
        }
        assert_eq!(seqs, [3, 4, 5]);
    }

    fn collecting_uplink(
        tx: mpsc::UnboundedSender<(String, pb::LiveAudioFrame)>,
        id: &'static str,
    ) -> impl FnOnce(
        Arc<FrameQueue>,
        watch::Receiver<bool>,
    ) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send>> {
        move |queue, _cancel| {
            Box::pin(async move {
                while let Some(frame) = queue.pop().await {
                    let _ = tx.send((id.to_string(), frame));
                }
                let _ = tx.send((id.to_string(), pb::LiveAudioFrame::default()));
            })
        }
    }

    async fn next_for(
        rx: &mut mpsc::UnboundedReceiver<(String, pb::LiveAudioFrame)>,
        id: &str,
        pred: impl Fn(&pb::LiveAudioFrame) -> bool,
    ) -> pb::LiveAudioFrame {
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let (who, frame) = rx.recv().await.expect("uplink channel closed");
                if who == id && pred(&frame) {
                    return frame;
                }
            }
        })
        .await
        .expect("timed out waiting for a live frame")
    }

    fn synth_plane() -> Arc<Mutex<ControlPlane>> {
        let mut state = crate::control::tests::state();
        state.caps.receiver_id = "rx".into();
        state.tuning.center_freq_hz = CENTER;
        Arc::new(Mutex::new(ControlPlane::new("n", "PHX", vec![state])))
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn sessions_cap_update_in_place_and_stop() {
        let plane = synth_plane();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut sessions = LiveSessions::new("n");
        let source = || {
            let plane = plane.clone();
            move || Some(Box::new(SynthSource::new(plane, "rx")) as Box<dyn LiveIqSource>)
        };

        let started = sessions.start(
            &spec("a", FREQ),
            source(),
            collecting_uplink(tx.clone(), "a"),
        );
        assert_eq!(started, Ok(Started::New));
        let first = next_for(&mut rx, "a", |f| f.squelch_open).await;
        assert!(first.in_span);
        assert_eq!(first.pcm_s16le.len(), 1_280);
        assert_eq!(first.sample_rate_hz, 16_000);
        assert_eq!(first.receiver_center_hz, CENTER);
        assert_eq!(first.node_id, "n");

        assert_eq!(
            sessions.start(
                &spec("b", FREQ + 25_000),
                source(),
                collecting_uplink(tx.clone(), "b")
            ),
            Ok(Started::New)
        );
        let refused = sessions.start(
            &spec("c", FREQ),
            source(),
            collecting_uplink(tx.clone(), "c"),
        );
        assert_eq!(refused, Err(SESSION_LIMIT_ERROR.into()));
        assert_eq!(sessions.active("rx"), 2);

        let mut moved = spec("a", CENTER + 5_000_000);
        moved.squelch_open = true;
        assert_eq!(
            sessions.start(&moved, source(), collecting_uplink(tx.clone(), "dup")),
            Ok(Started::Updated)
        );
        let status = next_for(&mut rx, "a", |f| f.freq_hz == CENTER + 5_000_000).await;
        assert!(!status.in_span);
        assert_eq!(status.status_reason, REASON_OUT_OF_SPAN);
        assert_eq!(sessions.active("rx"), 2);

        assert!(sessions.stop(&pb::LiveAudioStop {
            session_id: "a".into(),
            receiver_id: "rx".into(),
        }));
        next_for(&mut rx, "a", |f| f.session_id.is_empty()).await;
        assert_eq!(sessions.active("rx"), 1);
        assert!(!sessions.stop(&pb::LiveAudioStop {
            session_id: "a".into(),
            receiver_id: "rx".into(),
        }));
        assert_eq!(
            sessions.start(
                &spec("c", FREQ),
                source(),
                collecting_uplink(tx.clone(), "c")
            ),
            Ok(Started::New)
        );

        drop(sessions);
        next_for(&mut rx, "b", |f| f.session_id.is_empty()).await;
    }

    fn idle_session(uplink: JoinHandle<()>) -> (Session, Arc<FrameQueue>, watch::Receiver<bool>) {
        let queue = Arc::new(FrameQueue::new(LIVE_FRAME_QUEUE));
        let (cancel, cancel_rx) = watch::channel(false);
        let session = Session {
            shared: Arc::new(SessionShared::new(params(FREQ))),
            queue: queue.clone(),
            cancel,
            uplink,
        };
        (session, queue, cancel_rx)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shut_clears_the_queue_and_cancels_a_stalled_uplink() {
        let (session, queue, cancel_rx) = idle_session(tokio::spawn(async {}));
        for seq in 1..=LIVE_FRAME_QUEUE as u64 {
            queue.push(pb::LiveAudioFrame {
                seq,
                ..Default::default()
            });
        }
        // A full channel nobody reads stands in for an HTTP/2 stream stalled by flow control.
        let (tx, _stalled_rx) = mpsc::channel(1);
        tx.send(pb::LiveAudioFrame::default()).await.unwrap();
        let forward = tokio::spawn({
            let queue = queue.clone();
            async move { forward_frames(&queue, cancel_rx, tx).await }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!forward.is_finished(), "forwarder should be stuck on send");
        assert_eq!(queue.len(), LIVE_FRAME_QUEUE - 1);

        session.shut();
        assert_eq!(queue.len(), 0, "shut discards queued audio");
        assert!(queue.pop().await.is_none());
        tokio::time::timeout(Duration::from_millis(500), forward)
            .await
            .expect("stalled uplink exits on cancel")
            .unwrap();
        assert!(session.shared.is_stopped());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dropping_a_session_aborts_an_uplink_that_ignores_cancel() {
        let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
        let uplink = tokio::spawn(async move {
            let _done = done_tx;
            std::future::pending::<()>().await;
        });
        let (session, _queue, _cancel_rx) = idle_session(uplink);
        tokio::time::sleep(Duration::from_millis(50)).await;
        let dropped = Instant::now();
        drop(session);
        let _ = tokio::time::timeout(UPLINK_ABORT_GRACE * 2, done_rx)
            .await
            .expect("uplink aborted after the grace window");
        assert!(dropped.elapsed() >= UPLINK_ABORT_GRACE - Duration::from_millis(100));
    }

    #[test]
    fn worker_releases_the_session_when_it_panics() {
        struct Boom;
        impl LiveIqSource for Boom {
            fn view(&mut self) -> ReceiverView {
                panic!("source exploded");
            }
            fn read(&mut self, _: &LiveParams) -> Option<LiveIq> {
                None
            }
            fn reset(&mut self) {}
        }
        let shared = Arc::new(SessionShared::new(params(FREQ)));
        let queue = Arc::new(FrameQueue::new(4));
        let worker = LiveWorker::new("s1", "rx", "n", Box::new(Boom));
        let result = std::thread::spawn({
            let (shared, queue) = (shared.clone(), queue.clone());
            move || run_worker(worker, shared, queue)
        })
        .join();
        assert!(result.is_err());
        assert!(shared.is_stopped());
        assert!(lock(&queue.inner).1, "queue closed");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn session_ends_when_the_uplink_ends() {
        let plane = synth_plane();
        let mut sessions = LiveSessions::new("n");
        let started = sessions.start(
            &spec("a", FREQ),
            || Some(Box::new(SynthSource::new(plane, "rx")) as Box<dyn LiveIqSource>),
            |_queue, _cancel| async {},
        );
        assert_eq!(started, Ok(Started::New));
        tokio::time::timeout(Duration::from_secs(5), async {
            while sessions.active("rx") > 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("session torn down after its uplink closed");
    }
}
