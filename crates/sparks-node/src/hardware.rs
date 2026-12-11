use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU8, AtomicU32, AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, channel};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, anyhow, bail};
use sparks_dsp::{
    CtcssDetection, DrainWindow, EpochQualityStats, IqChunk, PsdSummary, PsdTileBuilder,
    TuneEpochHeader, TuneEpochRing, TuneParams, compute_adc_quality,
};
use sparks_proto::{BandPolicy, pb};
use tokio::sync::Notify;
use tokio::time::{MissedTickBehavior, interval};
use tracing::{debug, error, info, warn};

use crate::capture::CapturedIq;
use crate::config::{ReceiverConfig, RtlSettings};
use crate::control::{
    ControlPlane, Driver, HF_FRONTEND_DIRECT_SAMPLING_I, HF_FRONTEND_DIRECT_SAMPLING_Q,
    PROFILE_BLOG_V4, PROFILE_GENERIC_R820T2, ReceiverIdentity, ReceiverState,
    SUPPORTED_SAMPLE_RATE_HZ, Tuning, band_for_freq, effective_sample_rate, infer_allocation_band,
    normalize_band, resolve_hf_tuning,
};
use crate::decoders::{
    ADSB_CONTRACT, AdsbPipeline, DIREWOLF_BIN_ENV, DSD_FME_CONTRACT, DSDFME_BIN_ENV,
    DecoderContext, DirewolfAprsPipe, DsdFmePipe, REDSEA_BIN_ENV, REDSEA_CONTRACT, RTL433_BIN_ENV,
    RTL433_CONTRACT, RdsPipe, Rtl433Pipe, TrialDecoder, TrialJob, TrialPrograms,
    aprs_contract_for_region, decoder_program, rtl433_half_channel_hz, trial_decoders,
    trial_window,
};
use crate::live::{Health, LiveIqSource, RingSource, SynthSource};
use crate::rtlsdr::{
    BoardVariant, DeviceDescriptor, DeviceId, PhysicalId, READ_BLOCK_BYTES, RtlSdr, TunerType,
    list_devices,
};
use crate::stub::{Stub, stub_receivers};
use crate::survey::SurveyReport;
use crate::tap::{VoiceTaps, channel_wav, is_voice, ssb_mode};
use crate::uplink::Uplink;
use crate::util::{event_id, lock, now_unix_ms};
use crate::weak_signal::{WeakSignalPipe, weak_signal_targets};

pub const RING_SECONDS: usize = 30;
pub const DEFAULT_CENTER_HZ: u64 = 162_475_000;
#[cfg(test)]
pub const NOAA_CHANNEL_HZ: u64 = 162_550_000;
/// Discard after a retune until this tuner has measured its own settle time.
const MAX_SETTLE_MS: u32 = 300;
const MIN_SETTLE_MS: u32 = 5;
const SETTLE_MARGIN_MS: u32 = 3;
/// Samples examined after each retune, counted from the first byte after the FIFO reset.
const SETTLE_PROBE_MS: usize = 240;
/// A probe cut short by the next retune still measures when it holds this much.
const SETTLE_MIN_PROBE_MS: usize = 90;
const SETTLE_TOLERANCE_DB: f32 = 3.0;
const SETTLE_HISTORY: usize = 16;
const SETTLE_MIN_HISTORY: usize = 3;
const PSD_WINDOW_MS: i64 = 5_000;
/// A sweep cell shorter than this is a survey cell; see [`is_survey_sweep`].
const SURVEY_CELL_MS: u32 = 1_000;
const MIN_CELL_DWELL_MS: u32 = 50;
/// The least IQ a sweep cell's own PSD is built from.
const MIN_CELL_PSD_SAMPLES: usize = sparks_dsp::PSD_FFT_LEN * 4;
const HOLD_RECHECK: Duration = Duration::from_millis(250);
const RETUNE_RETRY: Duration = Duration::from_secs(1);
/// How soon a cell still short of IQ for its PSD looks again.
const IQ_RECHECK: Duration = Duration::from_millis(20);
const PERIODIC_FIRST_DELAY_MS: i64 = 4_000;
const PERIODIC_EVERY_MS: i64 = 60_000;
const PERIODIC_CLIP_MS: i64 = 8_000;
const SQUELCH_MAX_HOLD_MS: i64 = 15_000;
/// First reopen attempt after a USB fault; each failed attempt doubles the wait up to
/// [`REOPEN_EVERY`].
const REOPEN_FIRST: Duration = Duration::from_secs(1);
const REOPEN_EVERY: Duration = Duration::from_secs(10);
/// A stream that delivers no fresh samples for this long is wedged and gets reopened.
const STALL_TIMEOUT: Duration = Duration::from_secs(3);
/// Pause after a read that returned nothing, so a dongle that answers at once with empty reads
/// does not spin the reader thread.
const EMPTY_READ_PAUSE: Duration = Duration::from_millis(10);
const POOL_TICK: Duration = Duration::from_secs(1);
const HOTPLUG_POLL_EVERY: Duration = Duration::from_secs(15);
const READER_STOP_WAIT: Duration = Duration::from_secs(2);

const STUCK_RETUNE_AFTER: Duration = Duration::from_secs(5);

#[derive(Debug, Clone)]
pub struct HardwareOptions {
    pub node_id: String,
    pub site_tag: String,
    pub serial: Option<String>,
    pub gain_db: f32,
    pub virtual_stubs: usize,
    pub no_hardware: bool,
    pub receiver_config: ReceiverConfig,
    pub lat: f64,
    pub lon: f64,
}

#[derive(Debug, Clone)]
struct DeviceInfo {
    serial: String,
    board: BoardVariant,
    tuner: TunerType,
}

const RETUNE_PENDING: u8 = 0;
const RETUNE_COMMITTED: u8 = 1;
const RETUNE_CANCELLED: u8 = 2;

enum ReaderCommand {
    Retune {
        tuning: Tuning,
        ack: std::sync::mpsc::SyncSender<anyhow::Result<()>>,
        state: Arc<AtomicU8>,
    },
    ApplyOrStage {
        tuning: Tuning,
        ack: std::sync::mpsc::SyncSender<anyhow::Result<()>>,
    },
    Shutdown,
}

/// The dongle operations the reader thread and the commissioning survey drive.
pub(crate) trait SdrIo {
    fn nearest_gain(&self, tenths: i32) -> i32;
    fn set_sample_rate(&mut self, rate_hz: u32) -> anyhow::Result<()>;
    fn set_direct_sampling(&mut self, mode: u32) -> anyhow::Result<()>;
    fn set_center_freq(&mut self, freq_hz: u32) -> anyhow::Result<()>;
    fn set_gain_manual(&mut self, gain_tenth_db: i32) -> anyhow::Result<i32>;
    fn set_freq_correction(&mut self, ppm: i32) -> anyhow::Result<()>;
    fn set_tuner_bandwidth(&mut self, bw_hz: u32) -> anyhow::Result<()>;
    fn set_agc_mode(&mut self, enabled: bool) -> anyhow::Result<()>;
    fn set_bias_tee(&mut self, enabled: bool) -> anyhow::Result<()>;
    fn reset_buffer(&mut self) -> anyhow::Result<()>;
    /// Returns within [`crate::rtlsdr::READ_TIMEOUT_MS`], with nothing if no samples came.
    fn read_sync(&mut self, buf: &mut [u8]) -> anyhow::Result<usize>;
}

impl SdrIo for RtlSdr {
    fn nearest_gain(&self, tenths: i32) -> i32 {
        RtlSdr::nearest_gain(self, tenths)
    }
    fn set_sample_rate(&mut self, rate_hz: u32) -> anyhow::Result<()> {
        RtlSdr::set_sample_rate(self, rate_hz)
    }
    fn set_direct_sampling(&mut self, mode: u32) -> anyhow::Result<()> {
        RtlSdr::set_direct_sampling(self, mode)
    }
    fn set_center_freq(&mut self, freq_hz: u32) -> anyhow::Result<()> {
        RtlSdr::set_center_freq(self, freq_hz)
    }

    fn set_gain_manual(&mut self, gain_tenth_db: i32) -> anyhow::Result<i32> {
        RtlSdr::set_gain_manual(self, gain_tenth_db)
    }

    fn set_freq_correction(&mut self, ppm: i32) -> anyhow::Result<()> {
        RtlSdr::set_freq_correction(self, ppm)
    }

    fn set_tuner_bandwidth(&mut self, bw_hz: u32) -> anyhow::Result<()> {
        RtlSdr::set_tuner_bandwidth(self, bw_hz)
    }

    fn set_agc_mode(&mut self, enabled: bool) -> anyhow::Result<()> {
        RtlSdr::set_agc_mode(self, enabled)
    }

    fn set_bias_tee(&mut self, enabled: bool) -> anyhow::Result<()> {
        RtlSdr::set_bias_tee(self, enabled)
    }

    fn reset_buffer(&mut self) -> anyhow::Result<()> {
        RtlSdr::reset_buffer(self)
    }

    fn read_sync(&mut self, buf: &mut [u8]) -> anyhow::Result<usize> {
        RtlSdr::read_sync(self, buf)
    }
}

#[derive(Default)]
struct Live {
    settled: AtomicBool,
    epoch_id: AtomicU64,
    /// The gain, in tenths of a dB, the reader was last asked for and realized: a requested gain
    /// the tuner rounds to its nearest step still names the epoch it produced.
    asked_gain_tenths: AtomicI32,
    dropped_samples: AtomicU64,
    failed: AtomicBool,
    settle_ms: AtomicU32,
    /// Woken by the reader whenever `settled` or `failed` changes.
    edge: Notify,
    /// A survey the reader ran on reopening the dongle, waiting for the pool to publish it.
    survey: Mutex<Option<SurveyReport>>,
}

impl Live {
    fn set_settled(&self, settled: bool) {
        if self.settled.swap(settled, Ordering::AcqRel) != settled {
            self.edge.notify_one();
        }
    }

    fn set_failed(&self, failed: bool) {
        if self.failed.swap(failed, Ordering::AcqRel) != failed {
            self.edge.notify_one();
        }
    }
}

type SharedRing = Arc<Mutex<TuneEpochRing>>;

fn gain_tenth_db(gain_db: f32) -> i32 {
    (gain_db * 10.0).round() as i32
}

fn settle_bytes(sample_rate_hz: u32, settle_ms: u32) -> usize {
    (sample_rate_hz as usize * settle_ms as usize / 1000) * 2
}

/// How long after the last post-retune power excursion the stream holds steady, in ms. `powers_db`
/// holds one mean power per millisecond from the FIFO reset on; the last third is the settled
/// reference. `None` when that reference itself is unsteady, so a burst cannot pass for settle.
fn measure_settle_ms(powers_db: &[f32]) -> Option<u32> {
    let n = powers_db.len();
    if n < SETTLE_MIN_PROBE_MS {
        return None;
    }
    let mut tail: Vec<f32> = powers_db[n * 2 / 3..].to_vec();
    tail.sort_by(f32::total_cmp);
    let reference = tail[tail.len() / 2];
    let (lo, hi) = (tail[tail.len() / 10], tail[tail.len() * 9 / 10]);
    if hi - lo > SETTLE_TOLERANCE_DB {
        return None;
    }
    let last_excursion = powers_db[..n * 2 / 3]
        .iter()
        .rposition(|p| (p - reference).abs() > SETTLE_TOLERANCE_DB);
    Some(last_excursion.map_or(0, |i| i as u32 + 1))
}

/// Per-tuner settle measurement: probes the power envelope after every retune and sets the
/// discard from the recent measurements instead of a fixed guess.
#[derive(Default)]
struct SettleMeter {
    block_samples: usize,
    acc: f64,
    acc_samples: usize,
    powers_db: Vec<f32>,
    probing: bool,
    history: std::collections::VecDeque<u32>,
}

impl SettleMeter {
    /// The discard to apply after the next retune.
    fn estimate_ms(&self) -> u32 {
        if self.history.len() < SETTLE_MIN_HISTORY {
            return MAX_SETTLE_MS;
        }
        let mut sorted: Vec<u32> = self.history.iter().copied().collect();
        sorted.sort_unstable();
        let p75 = sorted[(sorted.len() * 3).div_ceil(4) - 1];
        (p75 + SETTLE_MARGIN_MS).clamp(MIN_SETTLE_MS, MAX_SETTLE_MS)
    }

    /// Starts probing a retune at `sample_rate_hz`, closing any probe the retune cut short.
    fn begin(&mut self, sample_rate_hz: u32) {
        self.finish();
        self.block_samples = (sample_rate_hz as usize / 1000).max(1);
        self.probing = true;
    }

    fn feed(&mut self, cu8: &[u8]) {
        if !self.probing {
            return;
        }
        for iq in cu8.as_chunks::<2>().0 {
            let (i, q) = (f64::from(iq[0]) - 127.5, f64::from(iq[1]) - 127.5);
            self.acc += i * i + q * q;
            self.acc_samples += 1;
            if self.acc_samples == self.block_samples {
                let mean = self.acc / self.acc_samples as f64;
                self.powers_db.push((10.0 * mean.max(1e-9).log10()) as f32);
                (self.acc, self.acc_samples) = (0.0, 0);
                if self.powers_db.len() >= SETTLE_PROBE_MS {
                    self.finish();
                    return;
                }
            }
        }
    }

    fn finish(&mut self) {
        if self.probing
            && let Some(ms) = measure_settle_ms(&self.powers_db)
        {
            if self.history.len() == SETTLE_HISTORY {
                self.history.pop_front();
            }
            self.history.push_back(ms);
        }
        self.probing = false;
        self.powers_db.clear();
        (self.acc, self.acc_samples) = (0.0, 0);
    }
}

fn flavor(board: BoardVariant) -> &'static str {
    match board {
        BoardVariant::RtlSdrBlogV4 => "v4",
        BoardVariant::Generic => "rtl",
    }
}

/// `{site}-{flavor}-{serial}`, with `-usb{port path}` appended to every dongle whose serial is
/// shared (unprogrammed sticks all report `00000001`), or `-{usb index}` when the path is unknown.
fn receiver_ids(site_tag: &str, devices: &[DeviceDescriptor]) -> Vec<String> {
    let site = site_tag.to_lowercase();
    devices
        .iter()
        .map(|d| {
            let serial = if d.serial.is_empty() { "0" } else { &d.serial };
            let base = format!("{site}-{}-{serial}", flavor(d.board_variant));
            let shared = devices.iter().filter(|o| o.serial == d.serial).count() > 1;
            match (shared, d.usb_path.is_empty()) {
                (false, _) => base,
                (true, false) => format!("{base}-usb{}", d.usb_path),
                (true, true) => format!("{base}-{}", d.index),
            }
        })
        .collect()
}

fn capabilities(
    info: &DeviceInfo,
    receiver_id: &str,
    node_id: &str,
    site_tag: &str,
    lat: f64,
    lon: f64,
) -> pb::ReceiverCapabilities {
    let profile = match info.board {
        BoardVariant::RtlSdrBlogV4 => PROFILE_BLOG_V4,
        BoardVariant::Generic => PROFILE_GENERIC_R820T2,
    };
    let mut caps = profile.capabilities(&ReceiverIdentity {
        receiver_id: receiver_id.into(),
        node_id: node_id.into(),
        site_tag: site_tag.into(),
        serial: info.serial.clone(),
        lat,
        lon,
        is_virtual: false,
    });
    caps.steps_locally = true;
    caps
}

struct PeriodicTap {
    spec: pb::TapSpec,
    armed_at_ms: i64,
    last_clip_ms: Option<i64>,
}

/// Everything derived from one (generation, tune epoch): voice taps and decoder children. A new
/// key drops the old set, which kills and reaps any child decoders.
#[derive(Default)]
struct TapSupervisor {
    key: Option<(u64, u64)>,
    cursor_seq: Option<u64>,
    sample_end_ms: i64,
    state: Option<ReceiverState>,
    hold: Option<pb::HoldStateChange>,
    hold_timed_out: bool,
    periodic: Vec<PeriodicTap>,
    /// When each periodic tap last cut a clip, by tap id, kept across epochs so a hop cell's
    /// revisit knows its clip is not yet due.
    clip_times: std::collections::HashMap<String, i64>,
    voice: Option<VoiceTaps>,
    adsb: Option<AdsbPipeline>,
    ism: Option<Rtl433Pipe>,
    rds: Vec<RdsPipe>,
    aprs: Option<DirewolfAprsPipe>,
    digital_voice: Vec<DsdFmePipe>,
    weak_signal: Vec<WeakSignalPipe>,
}

impl TapSupervisor {
    fn streams(&self) -> bool {
        self.voice.as_ref().is_some_and(|v| !v.is_empty())
            || self.adsb.is_some()
            || self.ism.is_some()
            || !self.rds.is_empty()
            || self.aprs.is_some()
            || !self.digital_voice.is_empty()
            || !self.weak_signal.is_empty()
    }
}

/// What woke a dongle's producer.
#[derive(Debug, Clone, Copy)]
enum Job {
    /// The reader signalled a settle or USB-fault edge.
    Edge,
    /// The dwell on the current sweep cell ended.
    Step,
    /// The 1 s supervisor tick: taps, decoders and the periodic PSD.
    Tick,
}

fn rf_hit_emission(hit: pb::RfHitEvent) -> Emission {
    Emission::Telemetry(Box::new(pb::telemetry_item::Item::RfHit(hit)))
}

async fn sleep_until(deadline: Option<Instant>) {
    match deadline {
        Some(at) => tokio::time::sleep_until(at.into()).await,
        None => std::future::pending().await,
    }
}

enum Emission {
    Telemetry(Box<pb::telemetry_item::Item>),
    HoldChange(pb::HoldStateChange),
    Noise {
        epoch_id: u64,
        floor_dbfs: f32,
        clip_pct: f32,
        quality: EpochQualityStats,
    },
    Status(pb::ReceiverStatus),
}

/// Whether `alloc` is a node-local survey sweep: cells too short for per-step status, taps or
/// decoders. Longer cells are hop windows, each a full dwell with its own taps.
fn is_survey_sweep(alloc: &pb::AllocationSpec) -> bool {
    alloc.sweep_cells.len() > 1
        && alloc
            .sweep_cells
            .iter()
            .any(|c| c.dwell_ms < SURVEY_CELL_MS)
}

/// The allocation's `sweep_cells` when the node steps them itself.
fn local_cells(state: &ReceiverState) -> Option<&pb::AllocationSpec> {
    state
        .allocation
        .as_ref()
        .filter(|a| a.sweep_cells.len() > 1 && !state.hardware_failed)
}

/// The dwell clock of one dongle's node-local sweep. A cell's dwell starts when it settles and
/// ends at `deadline`; the 1 s supervisor tick never paces it.
#[derive(Default, Debug, Clone)]
struct LocalSweepState {
    allocation_id: String,
    /// Sample rate of the allocation as applied, for cells that leave it unset.
    base_rate_hz: u32,
    cell_index: usize,
    deadline: Option<Instant>,
    cycle_started: Option<Instant>,
    cycle_cells: u32,
    /// The current cell has had a PSD of its own on this visit.
    cell_psd: bool,
}

impl LocalSweepState {
    /// Follows `state`: restarts on a new allocation at the cell it was applied on, and starts the
    /// dwell from when the current cell settled, `settled_for` ago.
    fn arm(&mut self, state: &ReceiverState, now: Instant, settled_for: Duration) {
        let Some(alloc) = local_cells(state) else {
            *self = Self::default();
            return;
        };
        if self.allocation_id != alloc.allocation_id {
            *self = Self {
                allocation_id: alloc.allocation_id.clone(),
                base_rate_hz: alloc.sample_rate_hz,
                cell_index: alloc
                    .sweep_cells
                    .iter()
                    .position(|c| c.center_freq_hz == alloc.center_freq_hz)
                    .unwrap_or(0),
                deadline: None,
                cycle_started: Some(now),
                cycle_cells: 0,
                cell_psd: false,
            };
        }
        if self.deadline.is_none() && state.settled {
            let dwell_ms = alloc.sweep_cells[self.cell_index]
                .dwell_ms
                .max(MIN_CELL_DWELL_MS);
            let dwell = Duration::from_millis(u64::from(dwell_ms));
            self.deadline = Some(now + dwell.saturating_sub(settled_for));
        }
    }

    /// Counts the current cell as visited; returns the cycle's wall time when it completes one.
    fn complete_cell(&mut self, cells: usize, now: Instant) -> Option<Duration> {
        self.cycle_cells += 1;
        if self.cycle_cells as usize != cells {
            return None;
        }
        self.cycle_cells = 0;
        let started = self.cycle_started.replace(now)?;
        Some(now.duration_since(started))
    }

    /// The tuning and allocation view of the cell after the current one.
    fn next_cell(&self, alloc: &pb::AllocationSpec) -> (usize, Tuning, pb::AllocationSpec) {
        let index = (self.cell_index + 1) % alloc.sweep_cells.len();
        let cell = &alloc.sweep_cells[index];
        let tuning = Tuning {
            center_freq_hz: cell.center_freq_hz,
            sample_rate_hz: if cell.sample_rate_hz == 0 {
                self.base_rate_hz
            } else {
                cell.sample_rate_hz
            },
            gain_db: cell.fixed_gain_db,
        };
        let view = pb::AllocationSpec {
            center_freq_hz: tuning.center_freq_hz,
            sample_rate_hz: tuning.sample_rate_hz,
            fixed_gain_db: tuning.gain_db,
            band: if cell.band.is_empty() {
                band_for_freq(cell.center_freq_hz).unwrap_or("").to_string()
            } else {
                cell.band.clone()
            },
            taps: cell.taps.clone(),
            birdie_masks: cell.birdie_masks.clone(),
            ..alloc.clone()
        };
        (index, tuning, view)
    }
}

/// A dongle's physical identity, shared by its pool entry and its reader thread so hot-plug can
/// revise it while the reader reopens by it.
type SharedIdentity = Arc<Mutex<PhysicalId>>;

fn shared_identity(identity: PhysicalId) -> SharedIdentity {
    Arc::new(Mutex::new(identity))
}

/// One physical RTL-SDR: its reader thread, IQ ring and tap/decoder supervisor.
struct Dongle {
    receiver_id: String,
    identity: SharedIdentity,
    site_tag: String,
    lat: f64,
    lon: f64,
    info: DeviceInfo,
    ring: SharedRing,
    live: Arc<Live>,
    commands: Mutex<Sender<ReaderCommand>>,
    /// Disconnects when the reader thread has dropped its device handle.
    reader_stopped: Mutex<Option<Receiver<()>>>,
    taps: Mutex<TapSupervisor>,
    rds_history: Mutex<std::collections::HashMap<u64, crate::decoders::RdsAssembler>>,
    sweep: Mutex<LocalSweepState>,
    /// `(epoch_id, next sample seq)` the next PSD window starts at, so windows abut.
    psd_cursor: Mutex<Option<(u64, u64)>>,
    bursts: Mutex<BurstJoiner>,
    last_autogain_ms: Mutex<i64>,
    /// Serializes retunes: control and auto-gain both retune the reader, and each must check
    /// the plane's tuning and send its retune without another retune landing in between.
    retune: Mutex<()>,
    /// When the reader settled on IQ that does not match the plane's tuning; see `tick`.
    stuck_since: Mutex<Option<Instant>>,
    /// `rtl_433` tried on each OOK or FSK burst the PSD finds, wherever it is.
    trial: TrialDecoder,
}

pub struct HardwareNode {
    plane: Arc<Mutex<ControlPlane>>,
    dongles: Mutex<Vec<Arc<Dongle>>>,
    stubs: Vec<Arc<Stub>>,
    options: HardwareOptions,
}

/// The value `rtlsdr_set_center_freq` needs for true RF `rf_freq_hz` on this board and front end.
fn hw_set_freq(
    rf_freq_hz: u64,
    board: BoardVariant,
    settings: &RtlSettings,
) -> anyhow::Result<u32> {
    let (hw, _, _) = resolve_hf_tuning(
        rf_freq_hz,
        board,
        settings.direct_sampling_mode,
        settings.upconverter_offset_hz,
    )?;
    Ok(u32::try_from(hw)?)
}

/// The RTL2832 direct-sampling register for RF `rf_freq_hz`: the configured I/Q branch below
/// the HF cutoff, off above it so VHF/UHF goes back through the tuner.
fn direct_sampling_register(rf_freq_hz: u64, board: BoardVariant, settings: &RtlSettings) -> u32 {
    match resolve_hf_tuning(
        rf_freq_hz,
        board,
        settings.direct_sampling_mode,
        settings.upconverter_offset_hz,
    ) {
        Ok((_, _, HF_FRONTEND_DIRECT_SAMPLING_I)) => 1,
        Ok((_, _, HF_FRONTEND_DIRECT_SAMPLING_Q)) => 2,
        _ => 0,
    }
}

/// [`DEFAULT_CENTER_HZ`] when the receiver can tune it, else a frequency just inside its range
/// (a downconverter or HF-only front end).
fn initial_center_hz(caps: &pb::ReceiverCapabilities) -> u64 {
    if (caps.freq_min_hz..=caps.freq_max_hz).contains(&DEFAULT_CENTER_HZ) {
        DEFAULT_CENTER_HZ
    } else {
        caps.freq_min_hz
            .saturating_add(1_000_000)
            .min(caps.freq_max_hz)
    }
}

fn configure<S: SdrIo>(
    sdr: &mut S,
    tuning: &mut Tuning,
    settings: &RtlSettings,
    board: BoardVariant,
) -> anyhow::Result<()> {
    sdr.set_sample_rate(tuning.sample_rate_hz)?;
    if settings.direct_sampling_mode != 0 {
        sdr.set_direct_sampling(direct_sampling_register(
            tuning.center_freq_hz,
            board,
            settings,
        ))?;
    }
    sdr.set_freq_correction(settings.ppm)?;
    sdr.set_center_freq(hw_set_freq(tuning.center_freq_hz, board, settings)?)?;
    if settings.tuner_bw_hz > 0
        && let Err(error) = sdr.set_tuner_bandwidth(settings.tuner_bw_hz)
    {
        warn!("tuner bandwidth unsupported; keeping automatic IF bandwidth: {error:#}");
    }
    tuning.gain_db = sdr.set_gain_manual(gain_tenth_db(tuning.gain_db))? as f32 / 10.0;
    if let Err(error) = sdr.set_agc_mode(settings.rtl_agc) {
        warn!("RTL2832 AGC mode not applied: {error:#}");
    }
    // Always drive the bias-T line explicitly so a crashed previous run cannot leave DC on.
    if settings.bias_t {
        sdr.set_bias_tee(true)?;
    } else if let Err(error) = sdr.set_bias_tee(false) {
        warn!("could not force bias-T OFF: {error:#}");
    }
    sdr.reset_buffer()
}

fn auto_survey_enabled() -> bool {
    !matches!(
        std::env::var("SPARKS_AUTO_SURVEY")
            .ok()
            .as_deref()
            .map(str::trim),
        Some("0" | "false" | "FALSE" | "off" | "OFF")
    )
}

/// Configures a freshly opened dongle, surveys it, keeps the clock correction it measured in
/// `settings` so every later configure and reopen applies it, and restores `tuning`. The survey
/// reads the clock error left after the correction `settings` already holds.
fn commission<S: SdrIo>(
    sdr: &mut S,
    caps: &pb::ReceiverCapabilities,
    settings: &mut RtlSettings,
    board: BoardVariant,
    tuning: &mut Tuning,
) -> anyhow::Result<Option<SurveyReport>> {
    configure(sdr, tuning, settings, board)?;
    if !auto_survey_enabled() {
        return Ok(None);
    }
    let report = crate::survey::run_live_rtl_survey(
        sdr,
        caps,
        settings,
        board,
        &BandPolicy::default_rx_only(),
    );
    if let Some(ppm) = report.ppm_correction {
        settings.ppm = ppm;
    }
    configure(sdr, tuning, settings, board).context("restore tuning after the survey")?;
    Ok(Some(report))
}

fn unique_id(ids: &mut std::collections::HashSet<String>, base: String) -> String {
    if ids.insert(base.clone()) {
        return base;
    }
    (2..)
        .map(|n| format!("{base}-{n}"))
        .find(|id| ids.insert(id.clone()))
        .unwrap()
}

impl HardwareNode {
    pub fn open(options: &HardwareOptions) -> anyhow::Result<Arc<Self>> {
        let mut devices = if options.no_hardware {
            Vec::new()
        } else {
            list_devices()
        };
        if let Some(serial) = options.serial.as_deref() {
            devices.retain(|d| d.serial == serial);
            if devices.is_empty() {
                bail!("no RTL-SDR with serial '{serial}'");
            }
        }
        if devices.is_empty() && options.virtual_stubs == 0 {
            bail!("no RTL-SDR devices found");
        }
        if devices.is_empty() && !options.no_hardware {
            warn!("no RTL-SDR devices found; running virtual stubs only");
        }
        let ids = receiver_ids(&options.site_tag, &devices);

        let mut receivers = Vec::new();
        let mut dongles = Vec::new();
        let mut used_ids = std::collections::HashSet::new();
        for (descriptor, default_id) in devices.iter().zip(ids) {
            let overrides = options
                .receiver_config
                .resolve(&descriptor.serial, &default_id);
            if overrides.disabled == Some(true) {
                info!(
                    serial = %descriptor.serial,
                    index = descriptor.index,
                    "RTL-SDR disabled by receiver config; skipping"
                );
                continue;
            }
            let base_id = overrides
                .receiver_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map_or(default_id, str::to_string);
            let receiver_id = unique_id(&mut used_ids, base_id);
            let identity = PhysicalId::of(descriptor, &devices);
            let mut settings = overrides.rtl_settings(&receiver_id);
            let mut info = DeviceInfo {
                serial: descriptor.serial.clone(),
                board: descriptor.board_variant,
                tuner: TunerType::Unknown,
            };
            let mut caps = capabilities(
                &info,
                &receiver_id,
                &options.node_id,
                &options.site_tag,
                options.lat,
                options.lon,
            );
            overrides.apply(&mut caps);
            caps.bias_t_enabled = settings.bias_t;
            let center_freq_hz = initial_center_hz(&caps);
            let mut initial = Tuning {
                center_freq_hz,
                sample_rate_hz: effective_sample_rate(&caps, 0),
                gain_db: options.gain_db,
            };
            let survey_caps = caps.clone();
            let sdr = RtlSdr::open(DeviceId::Index(descriptor.index)).and_then(|mut sdr| {
                let report = commission(
                    &mut sdr,
                    &survey_caps,
                    &mut settings,
                    descriptor.board_variant,
                    &mut initial,
                )?;
                if let Some(report) = report {
                    report.apply_to_caps(&mut caps);
                }
                Ok(sdr)
            });
            let sdr = match sdr {
                Ok(sdr) => Some(sdr),
                Err(error) => {
                    error!(receiver_id, "open failed; will retry: {error:#}");
                    None
                }
            };
            info.tuner = sdr.as_ref().map_or(TunerType::Unknown, RtlSdr::tuner_type);
            info!(
                receiver_id,
                board = ?info.board,
                tuner = ?info.tuner,
                serial = info.serial,
                index = descriptor.index,
                "RTL-SDR in pool"
            );
            let (lat, lon) = (caps.lat, caps.lon);
            let default_band = band_for_freq(center_freq_hz).unwrap_or("");
            let mut rx_state = ReceiverState::new(caps, initial, default_band);
            rx_state.hardware_failed = sdr.is_none();
            receivers.push(rx_state);
            dongles.push(Dongle::spawn(
                sdr,
                (identity, settings, survey_caps),
                info,
                receiver_id,
                &options.site_tag,
                (lat, lon),
                initial,
            )?);
        }
        if receivers.is_empty() && options.virtual_stubs == 0 {
            bail!("all RTL-SDR devices are disabled by receiver config");
        }
        Ok(Self::assemble(options, receivers, dongles))
    }

    fn assemble(
        options: &HardwareOptions,
        mut receivers: Vec<ReceiverState>,
        dongles: Vec<Arc<Dongle>>,
    ) -> Arc<Self> {
        let mut stub_states = stub_receivers(
            options.virtual_stubs,
            &options.node_id,
            &options.site_tag,
            options.lat,
            options.lon,
        );
        let mut used_ids: std::collections::HashSet<_> = receivers
            .iter()
            .map(|r| r.caps.receiver_id.clone())
            .collect();
        for st in &mut stub_states {
            let default_id = st.caps.receiver_id.clone();
            let overrides = options
                .receiver_config
                .resolve(&st.caps.serial, &default_id);
            if let Some(id) = overrides.receiver_id.as_deref().filter(|s| !s.is_empty()) {
                st.caps.receiver_id = id.to_string();
            }
            overrides.apply(&mut st.caps);
            st.caps.receiver_id = unique_id(&mut used_ids, st.caps.receiver_id.clone());
            st.default_tuning.sample_rate_hz = effective_sample_rate(&st.caps, 0);
            st.tuning = st.default_tuning;
            if st.caps.supported_bands.len() == 1 && st.caps.supported_bands[0] == "adsb" {
                st.default_band = "adsb".into();
                st.band = "adsb".into();
                st.default_tuning.center_freq_hz = 1_090_000_000;
                st.default_tuning.gain_db = *st.caps.fixed_gain_table.get("adsb").unwrap_or(&42.1);
                st.tuning = st.default_tuning;
            }
        }
        let stubs = stub_states
            .iter()
            .map(|s| Stub::new(s.caps.receiver_id.clone()))
            .collect();
        receivers.extend(stub_states);
        Arc::new(Self {
            plane: Arc::new(Mutex::new(ControlPlane::new(
                &options.node_id,
                &options.site_tag,
                receivers,
            ))),
            dongles: Mutex::new(dongles),
            stubs,
            options: options.clone(),
        })
    }

    fn dongle(&self, receiver_id: &str) -> Option<Arc<Dongle>> {
        lock(&self.dongles)
            .iter()
            .find(|d| d.receiver_id == receiver_id)
            .cloned()
    }

    fn stub(&self, receiver_id: &str) -> Option<&Arc<Stub>> {
        self.stubs.iter().find(|s| s.receiver_id() == receiver_id)
    }

    /// Attaches every enumerated dongle no existing receiver claims, without restarting the node.
    /// Its reader thread opens it, surveys it and calibrates its clock, so it joins failed and
    /// recovers once fresh samples flow; the survey reaches Core through [`Self::publish_surveys`].
    pub fn attach_hotplug_devices(&self, devices: Vec<DeviceDescriptor>, uplink: &Uplink) -> usize {
        let claimed: Vec<PhysicalId> = lock(&self.dongles)
            .iter()
            .map(|d| {
                let mut identity = lock(&d.identity);
                if identity.note_attached(&devices) {
                    info!(
                        receiver_id = d.receiver_id,
                        serial = identity.serial,
                        "another stick shares this serial; reopening by USB port only"
                    );
                }
                identity.clone()
            })
            .collect();
        let mut used_ids: std::collections::HashSet<String> = lock(&self.plane)
            .receivers()
            .iter()
            .map(|r| r.caps.receiver_id.clone())
            .collect();
        let default_ids = receiver_ids(&self.options.site_tag, &devices);
        let mut added = 0usize;
        for (descriptor, default_id) in devices.iter().zip(default_ids) {
            if claimed
                .iter()
                .any(|id| id.find(&devices) == Some(descriptor))
            {
                continue;
            }
            if let Some(wanted) = &self.options.serial
                && descriptor.serial != *wanted
            {
                continue;
            }
            let overrides = self
                .options
                .receiver_config
                .resolve(&descriptor.serial, &default_id);
            if overrides.disabled == Some(true) {
                continue;
            }
            let raw_id = overrides
                .receiver_id
                .as_deref()
                .filter(|s| !s.is_empty())
                .unwrap_or(&default_id)
                .to_string();
            let receiver_id = unique_id(&mut used_ids, raw_id);
            let settings = overrides.rtl_settings(&receiver_id);
            let info = DeviceInfo {
                serial: descriptor.serial.clone(),
                board: descriptor.board_variant,
                tuner: TunerType::Unknown,
            };
            let mut caps = capabilities(
                &info,
                &receiver_id,
                &self.options.node_id,
                &self.options.site_tag,
                self.options.lat,
                self.options.lon,
            );
            overrides.apply(&mut caps);
            caps.bias_t_enabled = settings.bias_t;
            let center_freq_hz = initial_center_hz(&caps);
            let initial = Tuning {
                center_freq_hz,
                sample_rate_hz: effective_sample_rate(&caps, 0),
                gain_db: self.options.gain_db,
            };
            let (lat, lon) = (caps.lat, caps.lon);
            let default_band = band_for_freq(center_freq_hz).unwrap_or("");
            let mut rx_state = ReceiverState::new(caps.clone(), initial, default_band);
            rx_state.hardware_failed = true;
            let identity = PhysicalId::of(descriptor, &devices);
            let Ok(dongle) = Dongle::spawn(
                None,
                (identity, settings, caps),
                info,
                receiver_id.clone(),
                &self.options.site_tag,
                (lat, lon),
                initial,
            ) else {
                continue;
            };
            if lock(&self.plane).add_receiver(rx_state) {
                lock(&self.dongles).push(dongle.clone());
                tokio::spawn(dongle.produce(self.plane.clone(), uplink.clone()));
                info!(
                    receiver_id,
                    usb_path = descriptor.usb_path,
                    serial = descriptor.serial,
                    "hot-plugged RTL-SDR attached; commissioning"
                );
                added += 1;
            }
        }
        if added > 0 {
            let snapshot = lock(&self.plane).snapshot(uplink.spool_evictions());
            uplink.send_event(pb::node_event::Payload::Snapshot(snapshot));
        }
        added
    }

    /// Folds every survey a reader ran on (re)opening its dongle into that receiver's
    /// capabilities and sends Core one snapshot carrying them. Returns how many it published.
    fn publish_surveys(&self, uplink: &Uplink) -> usize {
        let reports: Vec<(String, SurveyReport)> = lock(&self.dongles)
            .iter()
            .filter_map(|d| {
                let report = lock(&d.live.survey).take()?;
                Some((d.receiver_id.clone(), report))
            })
            .collect();
        if reports.is_empty() {
            return 0;
        }
        let mut plane = lock(&self.plane);
        for (receiver_id, report) in &reports {
            if let Some(rx) = plane.receiver_mut(receiver_id) {
                report.apply_to_caps(&mut rx.caps);
                info!(
                    receiver_id,
                    revision = report.revision,
                    ppm = rx.caps.ppm,
                    "commissioning survey published"
                );
            }
        }
        let snapshot = plane.snapshot(uplink.spool_evictions());
        drop(plane);
        uplink.send_event(pb::node_event::Payload::Snapshot(snapshot));
        reports.len()
    }
}

impl Dongle {
    /// Starts the reader thread. With no `sdr` the reader opens and commissions the dongle itself
    /// at once, as it does after every fault.
    fn spawn(
        sdr: Option<RtlSdr>,
        (identity, settings, survey_caps): (PhysicalId, RtlSettings, pb::ReceiverCapabilities),
        info: DeviceInfo,
        receiver_id: String,
        site_tag: &str,
        (lat, lon): (f64, f64),
        initial: Tuning,
    ) -> anyhow::Result<Arc<Self>> {
        let identity = shared_identity(identity);
        let ring: SharedRing = Arc::new(Mutex::new(TuneEpochRing::new(
            BandPolicy::default_rx_only(),
            RING_SECONDS * SUPPORTED_SAMPLE_RATE_HZ as usize * 2,
        )));
        let live = Arc::new(Live::default());
        live.failed.store(sdr.is_none(), Ordering::Release);
        live.asked_gain_tenths
            .store(gain_tenth_db(initial.gain_db), Ordering::Release);
        let (commands, command_rx) = channel();
        let (stopped_tx, stopped_rx) = channel::<()>();
        std::thread::Builder::new()
            .name(format!("sparks-iq-{receiver_id}"))
            .spawn({
                let (ring, live, id) = (ring.clone(), live.clone(), receiver_id.clone());
                let board = info.board;
                let reopen = identity.clone();
                move || {
                    let opened = sdr.is_some();
                    let mut reader = Reader {
                        sdr,
                        reopen,
                        survey_caps,
                        watchdog: Watchdog::new(opened),
                        direct_sampling: direct_sampling_register(
                            initial.center_freq_hz,
                            board,
                            &settings,
                        ),
                        settings,
                        board,
                        receiver_id: id,
                        ring,
                        live,
                        tuning: initial,
                        discard_bytes: 0,
                        settle: SettleMeter::default(),
                        disconnected_at_ms: None,
                    };
                    reader.begin_settle(initial.sample_rate_hz);
                    reader.run(&command_rx, |r| {
                        r.reopen_with(|id| RtlSdr::open(DeviceId::Physical(id)));
                    });
                    drop(stopped_tx);
                }
            })
            .context("spawn IQ reader")?;
        Ok(Arc::new(Self {
            receiver_id,
            identity,
            site_tag: site_tag.to_string(),
            lat,
            lon,
            info,
            ring,
            live,
            commands: Mutex::new(commands),
            reader_stopped: Mutex::new(Some(stopped_rx)),
            taps: Mutex::new(TapSupervisor::default()),
            rds_history: Default::default(),
            sweep: Mutex::new(LocalSweepState::default()),
            psd_cursor: Mutex::new(None),
            bursts: Mutex::default(),
            last_autogain_ms: Mutex::new(0),
            retune: Mutex::new(()),
            stuck_since: Mutex::new(None),
            trial: TrialDecoder::spawn(TrialPrograms::from_env()),
        }))
    }

    /// Passive tail of this dongle's ring; holds no reader command channel, so it cannot retune.
    fn live_source(&self) -> RingSource {
        let live = self.live.clone();
        RingSource::new(
            self.ring.clone(),
            Box::new(move || Health {
                failed: live.failed.load(Ordering::Acquire),
                settled: live.settled.load(Ordering::Acquire),
            }),
        )
    }

    /// Copies the reader's state into the plane; returns whether a status must go out now. The
    /// receiver is settled only on IQ of the tuning the plane holds. A survey sweep settles on
    /// every cell, so only its USB-fault edges go out at once.
    fn sync_live(&self, state: &mut ReceiverState) -> bool {
        let failed = self.live.failed.load(Ordering::Acquire);
        let new_epoch = self.live.epoch_id.load(Ordering::Acquire);
        let gain = gain_tenth_db(state.tuning.gain_db);
        let asked_gain = self.live.asked_gain_tenths.load(Ordering::Acquire);
        let on_tuning = lock(&self.ring)
            .epochs()
            .find(|h| h.epoch_id == new_epoch)
            .is_some_and(|h| {
                h.center_freq_hz == state.tuning.center_freq_hz
                    && h.sample_rate_hz == state.tuning.sample_rate_hz
                    && (gain_tenth_db(h.gain_db) == gain || asked_gain == gain)
            });
        let settled = !failed && on_tuning && self.live.settled.load(Ordering::Acquire);
        let failed_edge = state.hardware_failed != failed;
        let settled_edge = state.settled != settled;
        state.hardware_failed = failed;
        state.settled = settled;
        let epoch_changed = state.tune_epoch_id != new_epoch;
        state.tune_epoch_id = new_epoch;
        state.dropped_samples = self.live.dropped_samples.load(Ordering::Acquire);
        state.settle_ms = self.live.settle_ms.load(Ordering::Acquire);
        // Never carry a previous band/gain's noise floor or ADC clip alarm across a retune or USB fault.
        if failed || epoch_changed {
            state.clear_epoch_quality(new_epoch);
        }
        failed_edge || (settled_edge && !state.allocation.as_ref().is_some_and(is_survey_sweep))
    }

    fn run_job(&self, plane: &Mutex<ControlPlane>, job: Job) -> Vec<Emission> {
        let out = match job {
            Job::Edge => self.on_edge(plane),
            Job::Tick => self.tick(plane),
            Job::Step => self.step(plane),
        };
        if let Some(state) = lock(plane).receiver(&self.receiver_id) {
            // The dwell runs from the first settled sample, not from when this job noticed it.
            let settled_for = lock(&self.ring)
                .epochs()
                .find(|h| h.epoch_id == state.tune_epoch_id)
                .map_or(0, |h| (now_unix_ms() - h.start_unix_ms).max(0));
            lock(&self.sweep).arm(
                state,
                Instant::now(),
                Duration::from_millis(settled_for as u64),
            );
        }
        out
    }

    /// Reports a settle or USB-fault edge the reader signalled, without waiting for the next tick.
    fn on_edge(&self, plane: &Mutex<ControlPlane>) -> Vec<Emission> {
        let mut plane = lock(plane);
        let Some(rx) = plane.receiver_mut(&self.receiver_id) else {
            return Vec::new();
        };
        if self.sync_live(rx) {
            vec![Emission::Status(rx.status())]
        } else {
            Vec::new()
        }
    }

    /// The next [`PSD_WINDOW_MS`] of IQ in the current epoch after the last PSD window, so
    /// consecutive windows abut; `None` until a full window has arrived. For a sweep cell, pass
    /// its dwell: the window is the cell's latest dwell of IQ, and needs only the least a PSD
    /// takes. Returns the epoch's gain with it.
    fn take_psd_window(
        &self,
        state: &ReceiverState,
        cell_dwell_ms: Option<u32>,
    ) -> Option<(DrainWindow, f32)> {
        let ring = lock(&self.ring);
        let header = ring.epochs().find(|h| h.epoch_id == state.tune_epoch_id)?;
        if header.center_freq_hz != state.tuning.center_freq_hz
            || header.sample_rate_hz != state.tuning.sample_rate_hz
        {
            return None;
        }
        let window_ms = cell_dwell_ms.map_or(PSD_WINDOW_MS, |d| i64::from(d).min(PSD_WINDOW_MS));
        let window_samples = u64::from(header.sample_rate_hz) * window_ms as u64 / 1000;
        let mut cursor = lock(&self.psd_cursor);
        let mut from = cursor
            .filter(|(epoch, _)| *epoch == header.epoch_id)
            .map_or(header.start_seq, |(_, seq)| seq);
        let needed = if cell_dwell_ms.is_some() {
            from = from.max(header.end_seq.saturating_sub(window_samples));
            MIN_CELL_PSD_SAMPLES as u64
        } else {
            window_samples
        };
        if header.end_seq.saturating_sub(from) < needed {
            return None;
        }
        let mut window = ring
            .drain_from(header.epoch_id, Some(from), header.center_freq_hz)
            .ok()?;
        let drained = window.samples_cu8.len() as u64 / 2;
        if drained > window_samples {
            window.samples_cu8.truncate(window_samples as usize * 2);
            window.next_seq -= drained - window_samples;
            window.end_unix_ms = window.start_unix_ms
                + window_samples as f64 * 1000.0 / f64::from(header.sample_rate_hz);
        }
        *cursor = Some((header.epoch_id, window.next_seq));
        Some((window, header.gain_db))
    }

    /// One PSD over `window` and the telemetry it yields: epoch quality, the tile and RF hits.
    fn psd_emissions(
        &self,
        state: &ReceiverState,
        (window, gain_db): &(DrainWindow, f32),
        now: i64,
    ) -> (PsdSummary, EpochQualityStats, Vec<Emission>) {
        let mut builder =
            PsdTileBuilder::new(window.sample_rate_hz, state.tuning.center_freq_hz, *gain_db)
                .with_tune_epoch(window.epoch_id);
        builder.push_cu8(&window.samples_cu8);
        let summary = builder.finish();
        let mut tile = summary.tile.clone();
        tile.event_id = event_id();
        tile.ts_unix_ms = now;
        tile.receiver_id = self.receiver_id.clone();
        tile.site_tag = self.site_tag.clone();
        tile.band = state.band.clone();
        let quality = compute_adc_quality(&window.samples_cu8);
        let mut out = vec![
            Emission::Noise {
                epoch_id: window.epoch_id,
                floor_dbfs: summary.noise_floor_dbfs,
                clip_pct: summary.adc_clip_pct,
                quality,
            },
            Emission::Telemetry(Box::new(pb::telemetry_item::Item::PsdTile(tile))),
        ];
        let watch_id = state
            .allocation
            .as_ref()
            .and_then(|a| a.taps.first())
            .map(|t| t.watch_id.clone())
            .unwrap_or_default();
        let source = RfHitSource {
            receiver_id: &self.receiver_id,
            site_tag: &self.site_tag,
            watch_id: &watch_id,
            epoch_id: window.epoch_id,
            start_unix_ms: window.start_unix_ms.round() as i64,
            birdies: state
                .allocation
                .as_ref()
                .map_or(&[][..], |a| a.birdie_masks.as_slice()),
        };
        let hits = rf_hit_events(&summary, &window.samples_cu8, &source);
        let hits =
            lock(&self.bursts).push(window.epoch_id, window.end_unix_ms.round() as i64, hits);
        self.try_decoders_on(state, &hits);
        out.extend(hits.into_iter().map(rf_hit_emission));
        (summary, quality, out)
    }

    /// A reader that settled on IQ the plane does not hold (a retune lost to a race) leaves the
    /// receiver unsettled forever, and an unsettled receiver never steps. After
    /// [`STUCK_RETUNE_AFTER`] of that, retune to the plane's tuning.
    fn unstick(&self, state: &ReceiverState) {
        let reader_settled =
            self.live.settled.load(Ordering::Acquire) && !self.live.failed.load(Ordering::Acquire);
        let mut since = lock(&self.stuck_since);
        if !reader_settled {
            *since = None;
            return;
        }
        let started = *since.get_or_insert_with(Instant::now);
        if started.elapsed() < STUCK_RETUNE_AFTER {
            return;
        }
        *since = None;
        drop(since);
        warn!(
            receiver_id = %self.receiver_id,
            center_mhz = format_args!("{:.3}", state.tuning.center_freq_hz as f64 / 1e6),
            gain_db = state.tuning.gain_db,
            "reader settled off the plane's tuning; retuning to it"
        );
        let _ = self.realize(&state.tuning);
    }

    /// Online passive auto-gain: backs off at once on ADC overload, or steps up gently on
    /// persistent >24 dB excess headroom (60 s cooldown).
    fn auto_gain(
        &self,
        plane: &Mutex<ControlPlane>,
        state: &ReceiverState,
        (summary, quality): (&PsdSummary, EpochQualityStats),
        now: i64,
        out: &mut Vec<Emission>,
    ) {
        let min_cooldown_ms = if summary.adc_clip_pct >= 0.5 {
            10_000
        } else {
            60_000
        };
        if !state.hold_id.is_empty()
            || state.allocation.as_ref().is_some_and(is_survey_sweep)
            || quality.sample_count < 500_000
            || now.saturating_sub(*lock(&self.last_autogain_ms)) < min_cooldown_ms
        {
            return;
        }
        let sparks_dsp::GainAction::AdjustTo(new_gain) = sparks_dsp::next_auto_gain(
            state.tuning.gain_db,
            quality,
            crate::device::RTL_R82XX_GAINS_DB,
        ) else {
            return;
        };
        if (new_gain - state.tuning.gain_db).abs() < 0.5 {
            return;
        }
        let next_tuning = Tuning {
            gain_db: new_gain,
            ..state.tuning
        };
        let _retune = lock(&self.retune);
        let current = lock(plane).receiver(&self.receiver_id).map(|rx| rx.tuning);
        if current != Some(state.tuning) || self.realize_locked(&next_tuning).is_err() {
            return;
        }
        *lock(&self.last_autogain_ms) = now;
        info!(
            receiver_id = %self.receiver_id,
            center_mhz = format_args!("{:.3}", state.tuning.center_freq_hz as f64 / 1e6),
            old_gain_db = state.tuning.gain_db,
            new_gain_db = new_gain,
            headroom_db = format_args!("{:.1}", quality.headroom_p999_db),
            clip_pct = format_args!("{:.3}", summary.adc_clip_pct),
            "online auto-gain adjusted"
        );
        let mut plane_guard = lock(plane);
        if let Some(rx) = plane_guard.receiver_mut(&self.receiver_id)
            && rx.tuning == state.tuning
        {
            rx.tuning.gain_db = new_gain;
            rx.settled = false;
            out.push(Emission::Status(rx.status()));
        }
    }

    /// The 1 s supervisor pass: syncs reader state into the plane, then runs taps and decoders and
    /// the periodic PSD over each full window of IQ.
    fn tick(&self, plane: &Mutex<ControlPlane>) -> Vec<Emission> {
        let epoch = lock(&self.ring).current_epoch().cloned();
        let (state, status_event, epoch_mismatch) = {
            let mut plane = lock(plane);
            let Some(rx) = plane.receiver_mut(&self.receiver_id) else {
                return Vec::new();
            };
            let report = self.sync_live(rx);
            let mut epoch_mismatch = false;
            if rx.settled
                && let Some(epoch) = epoch
            {
                epoch_mismatch = epoch.epoch_id != rx.tune_epoch_id
                    || epoch.center_freq_hz != rx.tuning.center_freq_hz
                    || epoch.sample_rate_hz != rx.tuning.sample_rate_hz;
                if !epoch_mismatch {
                    rx.tuning.gain_db = epoch.gain_db;
                }
            }
            let status_event = report.then(|| rx.status());
            (rx.clone(), status_event, epoch_mismatch)
        };
        let mut out = Vec::new();
        if let Some(status) = status_event {
            out.push(Emission::Status(status));
        }
        if epoch_mismatch {
            return out;
        }
        if state.hardware_failed {
            let mut taps = lock(&self.taps);
            self.finish_taps(&mut taps, now_unix_ms(), &mut out);
            *taps = TapSupervisor::default();
            return out;
        }
        if !state.settled {
            Self::release_hold(&mut lock(&self.taps), now_unix_ms(), &mut out);
            self.unstick(&state);
            return out;
        }
        let now = now_unix_ms();
        let mut psd = None;
        if let Some(window) = self.take_psd_window(&state, None) {
            let (summary, quality, emissions) = self.psd_emissions(&state, &window, now);
            self.auto_gain(plane, &state, (&summary, quality), now, &mut out);
            out.extend(emissions);
            psd = Some(summary);
        }
        out.extend(self.run_taps(&state, now, psd.as_ref()));
        out
    }

    /// Ends the dwell on the current sweep cell: the cell's own PSD from the IQ it gathered, then
    /// the retune to the next cell. The receiver stays on its cell while a squelch hold is open,
    /// while a periodic clip it is due is not yet cut, until the cell has a PSD, and when the
    /// retune fails; only a cell it leaves counts.
    fn step(&self, plane: &Mutex<ControlPlane>) -> Vec<Emission> {
        let mut out = Vec::new();
        let now_at = Instant::now();
        let state = {
            let mut plane = lock(plane);
            let Some(rx) = plane.receiver_mut(&self.receiver_id) else {
                return out;
            };
            if self.sync_live(rx) {
                out.push(Emission::Status(rx.status()));
            }
            rx.clone()
        };
        let mut sweep = lock(&self.sweep).clone();
        let Some(alloc) = local_cells(&state).filter(|a| a.allocation_id == sweep.allocation_id)
        else {
            return out;
        };
        if !sweep.deadline.is_some_and(|at| at <= now_at) {
            return out;
        }
        if lock(&self.taps).hold.is_some() || !state.hold_id.is_empty() {
            lock(&self.sweep).deadline = Some(now_at + HOLD_RECHECK);
            return out;
        }
        if !state.settled {
            lock(&self.sweep).deadline = None;
            return out;
        }
        let now = now_unix_ms();
        let dwell_ms = Some(
            alloc.sweep_cells[sweep.cell_index]
                .dwell_ms
                .max(MIN_CELL_DWELL_MS),
        );
        let window = self.take_psd_window(&state, dwell_ms);
        if window.is_none() && !sweep.cell_psd {
            lock(&self.sweep).deadline = Some(now_at + IQ_RECHECK);
            return out;
        }
        sweep.cell_psd = true;
        lock(&self.sweep).cell_psd = true;
        // A cell with taps needs its PSD before they run; a cell without builds it while the next
        // cell settles.
        let mut deferred = None;
        if alloc.taps.is_empty() {
            deferred = window;
        } else {
            let psd = window.map(|window| {
                let (summary, _, emissions) = self.psd_emissions(&state, &window, now);
                out.extend(emissions);
                summary
            });
            out.extend(self.run_taps(&state, now, psd.as_ref()));
            if lock(&self.taps).hold.is_some() || self.periodic_clip_pending(now) {
                lock(&self.sweep).deadline = Some(now_at + HOLD_RECHECK);
                return out;
            }
            self.release_cell_hits(&state, &mut out);
        }
        let (index, tuning, view) = sweep.next_cell(alloc);
        if let Err(error) = self.realize(&tuning) {
            warn!(
                receiver_id = self.receiver_id,
                "sweep step failed: {error:#}"
            );
            lock(&self.sweep).deadline = Some(now_at + RETUNE_RETRY);
            if let Some(window) = deferred {
                self.cell_psd(&state, &window, now, &mut out);
            }
            return out;
        }
        let survey = is_survey_sweep(&view);
        let replaced = {
            let mut plane = lock(plane);
            let rx = plane.receiver_mut(&self.receiver_id);
            match rx {
                Some(rx)
                    if rx
                        .allocation
                        .as_ref()
                        .is_some_and(|a| a.allocation_id == view.allocation_id) =>
                {
                    rx.tuning = tuning;
                    rx.band = view.band.clone();
                    rx.allocation = Some(view);
                    rx.settled = false;
                    if !survey {
                        out.push(Emission::Status(rx.status()));
                    }
                    None
                }
                Some(rx) => Some(rx.tuning),
                None => None,
            }
        };
        // Core replaced the allocation while this step retuned; its tuning wins.
        if let Some(current) = replaced
            && let Err(error) = self.realize(&current)
        {
            warn!(
                receiver_id = self.receiver_id,
                "restoring tuning after a sweep step failed: {error:#}"
            );
        }
        let cycle = sweep.complete_cell(alloc.sweep_cells.len(), now_at);
        sweep.cell_index = index;
        sweep.deadline = None;
        sweep.cell_psd = false;
        *lock(&self.sweep) = sweep;
        if let Some(window) = deferred {
            self.cell_psd(&state, &window, now, &mut out);
        }
        let mut plane = lock(plane);
        if let Some(rx) = plane.receiver_mut(&self.receiver_id).filter(|rx| {
            rx.allocation
                .as_ref()
                .is_some_and(|a| a.allocation_id == alloc.allocation_id)
        }) {
            rx.sweep_cells_completed += 1;
            if let Some(cycle) = cycle {
                rx.sweep_cycle_ms = u32::try_from(cycle.as_millis()).unwrap_or(u32::MAX);
                rx.sweep_cycle_cells = alloc.sweep_cells.len() as u32;
                out.push(Emission::Status(rx.status()));
            }
        }
        out
    }

    /// Whether a periodic clip on the current window is due and not yet cut.
    fn periodic_clip_pending(&self, now: i64) -> bool {
        lock(&self.taps)
            .periodic
            .iter()
            .any(|t| t.last_clip_ms.is_none_or(|c| now - c >= PERIODIC_EVERY_MS))
    }

    /// The PSD of a cell the node is leaving, with any hit it held for the cell released.
    fn cell_psd(
        &self,
        state: &ReceiverState,
        window: &(DrainWindow, f32),
        now: i64,
        out: &mut Vec<Emission>,
    ) {
        let (_, _, emissions) = self.psd_emissions(state, window, now);
        out.extend(emissions);
        self.release_cell_hits(state, out);
    }

    /// Releases the hits held at the edge of a cell the node is leaving; a squelch hold that keeps
    /// it on the cell keeps them open for their continuation.
    fn release_cell_hits(&self, state: &ReceiverState, out: &mut Vec<Emission>) {
        let held = lock(&self.bursts).flush();
        self.try_decoders_on(state, &held);
        out.extend(held.into_iter().map(rf_hit_emission));
    }

    fn run_taps(&self, state: &ReceiverState, now: i64, psd: Option<&PsdSummary>) -> Vec<Emission> {
        let key = (state.generation, state.tune_epoch_id);
        let mut taps = lock(&self.taps);
        let mut out = Vec::new();
        let center = state.tuning.center_freq_hz;
        if taps.key != Some(key) {
            self.finish_taps(&mut taps, now, &mut out);
            let cursor = taps.key.filter(|k| k.1 == key.1).and(taps.cursor_seq);
            let mut clip_times = std::mem::take(&mut taps.clip_times);
            clip_times.retain(|_, at| now - *at < PERIODIC_EVERY_MS);
            *taps = self.plan(state, now);
            for tap in &mut taps.periodic {
                tap.last_clip_ms = clip_times.get(&tap.spec.tap_id).copied();
            }
            taps.clip_times = clip_times;
            taps.key = Some(key);
            taps.state = Some(state.clone());
            taps.cursor_seq = cursor;
            if psd.is_none()
                && let Some(voice) = &mut taps.voice
            {
                voice.seed_floor(state.noise_floor_dbfs);
            }
        }

        if let (Some(voice), Some(psd)) = (taps.voice.as_mut(), psd) {
            let spawned = if voice.wants_spectrum() {
                voice.observe_psd(psd, now)
            } else {
                Vec::new()
            };
            voice.seed_floor_spectrum(&psd.floor_dbfs);
            if !spawned.is_empty() {
                debug!(
                    dynamic = voice.dynamic_specs().count(),
                    spawned = spawned.len(),
                    "dynamic energy taps spawned; rewinding pre-roll from tune epoch"
                );
                let new_ids: Vec<String> = spawned.iter().map(|s| s.tap_id.clone()).collect();
                if let Ok(window) = lock(&self.ring).rewind(now - PSD_WINDOW_MS, now, center)
                    && window.epoch_id == state.tune_epoch_id
                    && !window.samples_cu8.is_empty()
                {
                    let end_ms = window
                        .start_unix_ms
                        .map(|s| {
                            s.round() as i64
                                + ((window.samples_cu8.len() / 2) as i64 * 1000
                                    / i64::from(window.sample_rate_hz.max(1)))
                        })
                        .unwrap_or(now);
                    let clips = voice.feed_preroll_for(&new_ids, &window.samples_cu8, end_ms);
                    self.emit_clips(clips, state, end_ms, &mut out);
                }
            }
        }
        self.drain_samples(&mut taps, state, &mut out);
        self.update_hold(&mut taps, state, now, &mut out);
        let aprs = taps.aprs.as_mut().map(|p| p.drain(now));
        let packets = taps
            .ism
            .as_mut()
            .map(|p| p.drain(now))
            .into_iter()
            .chain(Some(self.trial.drain()))
            .chain(aprs)
            .chain(taps.rds.iter_mut().map(|p| p.drain(now)))
            .flatten();
        out.extend(
            packets
                .map(|p| Emission::Telemetry(Box::new(pb::telemetry_item::Item::DecodedPacket(p)))),
        );
        for pipe in &mut taps.digital_voice {
            Self::emit_digital(pipe.drain(now), state, &mut out);
        }
        out.extend(
            taps.weak_signal
                .iter_mut()
                .flat_map(WeakSignalPipe::drain)
                .map(|p| Emission::Telemetry(Box::new(pb::telemetry_item::Item::DecodedPacket(p)))),
        );

        let mut cut = Vec::new();
        for tap in &mut taps.periodic {
            let due = now - tap.armed_at_ms >= PERIODIC_FIRST_DELAY_MS
                && tap
                    .last_clip_ms
                    .is_none_or(|t| now - t >= PERIODIC_EVERY_MS);
            if !due {
                continue;
            }
            tap.last_clip_ms = Some(now);
            cut.push(tap.spec.tap_id.clone());
            let window = match lock(&self.ring).rewind(now - PERIODIC_CLIP_MS, now, center) {
                Ok(window) if !window.samples_cu8.is_empty() => window,
                _ => continue,
            };
            let offset_hz = tap.spec.freq_hz as f64 - center as f64;
            let (cu8, rate, mode) = (&window.samples_cu8, window.sample_rate_hz, tap.spec.mode());
            let start_ms = window.start_unix_ms.expect("nonempty rewind").round() as i64;
            let snr = periodic_snr_db(cu8, rate, offset_hz);
            match channel_wav(cu8, rate, offset_hz, mode) {
                Ok(audio) => out.push(self.clip_emission(
                    state,
                    &tap.spec,
                    (
                        start_ms,
                        start_ms + ((cu8.len() / 2) as i64 * 1000 / i64::from(rate)),
                    ),
                    snr,
                    audio,
                )),
                Err(error) => warn!("periodic clip failed: {error:#}"),
            }
        }
        for tap_id in cut {
            taps.clip_times.insert(tap_id, now);
        }
        out
    }

    fn drain_samples(
        &self,
        taps: &mut TapSupervisor,
        state: &ReceiverState,
        out: &mut Vec<Emission>,
    ) {
        let Some((_, epoch)) = taps.key else {
            return;
        };
        if !taps.streams() {
            if let Some(h) = lock(&self.ring).epochs().find(|h| h.epoch_id == epoch) {
                taps.cursor_seq = Some(h.end_seq);
            }
            return;
        }
        const MAX_TAP_DRAIN_SECS: u64 = 10;
        let window = {
            let ring = lock(&self.ring);
            if let Some(h) = ring.epochs().find(|h| h.epoch_id == epoch) {
                let max_samples = u64::from(h.sample_rate_hz).saturating_mul(MAX_TAP_DRAIN_SECS);
                let floor = h.end_seq.saturating_sub(max_samples);
                let cursor = taps.cursor_seq.unwrap_or(h.start_seq);
                if cursor < floor && floor > h.start_seq {
                    let skipped_ms =
                        (floor - cursor).saturating_mul(1000) / u64::from(h.sample_rate_hz.max(1));
                    warn!(
                        receiver_id = %self.receiver_id,
                        epoch_id = epoch,
                        skipped_ms,
                        "tap processing fell behind live IQ; skipping stale backlog"
                    );
                    taps.cursor_seq = Some(floor);
                }
            }
            ring.drain_from(epoch, taps.cursor_seq, state.tuning.center_freq_hz)
        };
        if let Ok(window) = window {
            taps.cursor_seq = Some(window.next_seq);
            if window.samples_cu8.is_empty() {
                return;
            }
            let cu8 = &window.samples_cu8;
            let wall_start = window.start_unix_ms.round() as i64;
            taps.sample_end_ms = window.end_unix_ms.round() as i64;
            if let Some(voice) = &mut taps.voice {
                self.emit_clips(
                    voice.feed(cu8, taps.sample_end_ms),
                    state,
                    taps.sample_end_ms,
                    out,
                );
            }
            if let Some(adsb) = taps.adsb.as_mut() {
                for frame in adsb.feed(cu8, window.sample_rate_hz, wall_start) {
                    out.push(Emission::Telemetry(Box::new(
                        pb::telemetry_item::Item::AdsbFrame(frame),
                    )));
                }
            }
            if let Some(ism) = taps.ism.as_mut() {
                ism.feed(cu8);
            }
            for rds in &mut taps.rds {
                rds.feed(cu8);
            }
            if let Some(aprs) = taps.aprs.as_mut() {
                aprs.feed(cu8);
            }
            for dv in &mut taps.digital_voice {
                dv.feed(cu8);
            }
            for ws in &mut taps.weak_signal {
                ws.feed(cu8, wall_start, window.partial_coverage);
            }
        }
    }

    fn emit_digital(
        output: crate::decoders::DsdFmeOutput,
        state: &ReceiverState,
        out: &mut Vec<Emission>,
    ) {
        out.extend(
            output
                .packets
                .into_iter()
                .map(|p| Emission::Telemetry(Box::new(pb::telemetry_item::Item::DecodedPacket(p)))),
        );
        out.extend(output.clips.into_iter().map(|mut clip| {
            clip.adc_clip_pct = state.adc_clip_pct;
            Emission::Telemetry(Box::new(pb::telemetry_item::Item::VoiceClip(clip)))
        }));
    }

    fn emit_clips(
        &self,
        clips: Vec<crate::tap::FinishedClip>,
        state: &ReceiverState,
        newest: i64,
        out: &mut Vec<Emission>,
    ) {
        for finished in clips {
            let (start, end) = finished.wall_span_ms(newest);
            match sparks_dsp::encode_wav_16k(&finished.clip.audio) {
                Ok(wav) => out.push(self.clip_emission(
                    state,
                    &finished.spec,
                    (start, end),
                    finished.clip.peak_snr_db,
                    (wav, finished.clip.ctcss),
                )),
                Err(error) => warn!("clip encode failed: {error:#}"),
            }
        }
    }

    fn finish_taps(&self, taps: &mut TapSupervisor, now: i64, out: &mut Vec<Emission>) {
        let state = taps.state.take();
        if let Some(state) = &state {
            self.drain_samples(taps, state, out);
            if let Some(voice) = &mut taps.voice {
                self.emit_clips(voice.flush(), state, taps.sample_end_ms, out);
            }
        }
        Self::release_hold(taps, now, out);
        let timeout = Duration::from_millis(200);
        let mut packets = taps
            .ism
            .take()
            .map(|ism| ism.finish(timeout, now))
            .unwrap_or_default();
        for pipe in taps.rds.drain(..) {
            let (freq, history, final_packets) = pipe.finish_live(timeout, now);
            lock(&self.rds_history).insert(freq, history);
            packets.extend(final_packets);
        }
        if let Some(aprs) = taps.aprs.take() {
            packets.extend(aprs.finish(timeout, now));
        }
        for pipe in taps.weak_signal.drain(..) {
            packets.extend(pipe.finish());
        }
        for mut pipe in taps.digital_voice.drain(..) {
            let output = pipe.drain(now);
            if let Some(state) = &state {
                Self::emit_digital(output, state, out);
            } else {
                packets.extend(output.packets);
            }
        }
        out.extend(
            packets
                .into_iter()
                .map(|p| Emission::Telemetry(Box::new(pb::telemetry_item::Item::DecodedPacket(p)))),
        );
    }

    fn release_hold(taps: &mut TapSupervisor, now: i64, out: &mut Vec<Emission>) {
        if let Some(mut change) = taps.hold.take() {
            change.active = false;
            change.timestamp_unix_ms = now;
            out.push(Emission::HoldChange(change));
        }
    }

    fn update_hold(
        &self,
        taps: &mut TapSupervisor,
        state: &ReceiverState,
        now: i64,
        out: &mut Vec<Emission>,
    ) {
        let open = taps.voice.as_ref().and_then(VoiceTaps::open_spec);
        if open.is_none() {
            taps.hold_timed_out = false;
            Self::release_hold(taps, now, out);
        } else if taps
            .hold
            .as_ref()
            .is_some_and(|h| now - h.timestamp_unix_ms >= SQUELCH_MAX_HOLD_MS)
        {
            taps.hold_timed_out = true;
            Self::release_hold(taps, now, out);
        } else if let Some(spec) = open
            && !taps.hold_timed_out
            && taps.hold.is_none()
            && state.allocation.is_some()
            && state.hold_id.is_empty()
        {
            let change = pb::HoldStateChange {
                receiver_id: self.receiver_id.clone(),
                receiver_generation: state.generation,
                center_freq_hz: state.tuning.center_freq_hz,
                watch_id: spec.watch_id.clone(),
                timestamp_unix_ms: now,
                active: true,
                hold_id: format!("squelch-{}", self.receiver_id),
            };
            taps.hold = Some(change.clone());
            out.push(Emission::HoldChange(change));
        }
    }

    fn plan(&self, state: &ReceiverState, now: i64) -> TapSupervisor {
        let center = state.tuning.center_freq_hz;
        let rate = state.tuning.sample_rate_hz;
        let periodic = |spec: pb::TapSpec| PeriodicTap {
            spec,
            armed_at_ms: now,
            last_clip_ms: None,
        };
        let Some(allocation) = &state.allocation else {
            let mut plan = TapSupervisor::default();
            self.attach_contract_decoders(&mut plan, state, &[]);
            return plan;
        };
        if is_survey_sweep(allocation) && allocation.taps.is_empty() {
            return TapSupervisor::default();
        }
        let band = normalize_band(&infer_allocation_band(allocation, ""));
        let mut plan = TapSupervisor::default();
        if band == "noaa" {
            plan.periodic = allocation
                .taps
                .iter()
                .filter(|t| is_voice(t.mode()))
                .cloned()
                .map(periodic)
                .collect();
        } else {
            plan.voice = Some(
                VoiceTaps::new(&allocation.taps, center, rate)
                    .with_birdie_masks(&allocation.birdie_masks),
            );
        }
        self.attach_contract_decoders(&mut plan, state, &allocation.taps);
        plan
    }

    /// Attaches all unified `DecoderContract` decoders (ADS-B, rtl_433, redsea, APRS, digital
    /// voice, FT8/FT4/WSPR) whose Hz-keyed or explicit-tap triggers match this receiver's span.
    fn attach_contract_decoders(
        &self,
        plan: &mut TapSupervisor,
        state: &ReceiverState,
        taps: &[pb::TapSpec],
    ) {
        let center = state.tuning.center_freq_hz;
        let rate = state.tuning.sample_rate_hz;
        let ctx = |freq_hz: u64, watch_id: &str| {
            Self::decoder_ctx(&self.receiver_id, &self.site_tag, state, freq_hz, watch_id)
        };
        let offset = |freq_hz: u64| freq_hz as f64 - center as f64;
        if !ADSB_CONTRACT.targets(center, rate, taps).is_empty() {
            plan.adsb = Some(AdsbPipeline::new(
                self.lat,
                self.lon,
                &self.receiver_id,
                &self.site_tag,
            ));
        }
        if let Some(target) = RTL433_CONTRACT
            .targets(center, rate, taps)
            .into_iter()
            .next()
        {
            let watch_id = target.tap.as_ref().map_or("", |t| t.watch_id.as_str());
            plan.ism = Rtl433Pipe::spawn(
                &decoder_program(RTL433_BIN_ENV, "rtl_433"),
                rate,
                center,
                ctx(target.freq_hz, watch_id),
            );
        }
        for target in REDSEA_CONTRACT.targets(center, rate, taps) {
            let watch_id = target.tap.as_ref().map_or("", |t| t.watch_id.as_str());
            if let Some(mut pipe) = RdsPipe::spawn(
                &decoder_program(REDSEA_BIN_ENV, "redsea"),
                rate,
                offset(target.freq_hz),
                ctx(target.freq_hz, watch_id),
            ) {
                if let Some(history) = lock(&self.rds_history).remove(&target.freq_hz) {
                    pipe.restore(history);
                }
                plan.rds.push(pipe);
            }
        }
        let aprs_contract = aprs_contract_for_region(sparks_proto::ItuRegion::from_env());
        if let Some(target) = aprs_contract.targets(center, rate, taps).into_iter().next() {
            let watch_id = target.tap.as_ref().map_or("", |t| t.watch_id.as_str());
            plan.aprs = DirewolfAprsPipe::spawn(
                &decoder_program(DIREWOLF_BIN_ENV, "direwolf"),
                rate,
                offset(target.freq_hz),
                ctx(target.freq_hz, watch_id),
            );
        }
        for target in DSD_FME_CONTRACT.targets(center, rate, taps) {
            let Some(tap) = &target.tap else { continue };
            if let Some(pipe) = DsdFmePipe::spawn(
                &decoder_program(DSDFME_BIN_ENV, "dsd-fme"),
                rate,
                offset(target.freq_hz),
                tap,
                ctx(target.freq_hz, &tap.watch_id),
            ) {
                plan.digital_voice.push(pipe);
            }
        }
        for (mode, target) in weak_signal_targets(center, rate, taps) {
            let watch_id = target.tap.as_ref().map_or("", |t| t.watch_id.as_str());
            if let Some(pipe) = WeakSignalPipe::spawn(
                mode,
                &mode.program(),
                rate,
                center,
                target.freq_hz,
                ctx(target.freq_hz, watch_id),
            ) {
                plan.weak_signal.push(pipe);
            }
        }
    }

    /// The trial-decode cascade on each hit: an OOK or FSK burst anywhere, or any burst on an
    /// ISM range, gets a one-shot `rtl_433` on the IQ rewound around it, and a narrow FSK signal
    /// on a voice band a one-shot `dsd-fme`, unless a streaming decoder already hears its channel.
    fn try_decoders_on(&self, state: &ReceiverState, hits: &[pb::RfHitEvent]) {
        let region = sparks_proto::ItuRegion::from_env();
        let (streamed_ism, streamed_voice) = {
            let taps = lock(&self.taps);
            let voice: Vec<u64> = taps.digital_voice.iter().map(DsdFmePipe::freq_hz).collect();
            (taps.ism.as_ref().map(Rtl433Pipe::freq_hz), voice)
        };
        let half_channel = rtl433_half_channel_hz(state.tuning.sample_rate_hz);
        for hit in hits {
            let decoders: Vec<_> = trial_decoders(hit, region)
                .into_iter()
                .filter(|c| {
                    if c.name == RTL433_CONTRACT.name {
                        !streamed_ism.is_some_and(|f| f.abs_diff(hit.freq_hz) <= half_channel)
                    } else {
                        !streamed_voice
                            .iter()
                            .any(|f| f.abs_diff(hit.freq_hz) <= u64::from(hit.bw_hz.max(1) / 2))
                    }
                })
                .collect();
            if decoders.is_empty() {
                continue;
            }
            let (t0, t1) = trial_window(hit);
            let Ok(window) = lock(&self.ring).rewind_covering(t0, t1, hit.freq_hz) else {
                continue;
            };
            if window.samples_cu8.is_empty() {
                continue;
            }
            for decoder in decoders {
                let job = TrialJob {
                    decoder,
                    ctx: Self::decoder_ctx(
                        &self.receiver_id,
                        &self.site_tag,
                        state,
                        hit.freq_hz,
                        &hit.watch_id,
                    ),
                    hit: hit.clone(),
                    cu8: window.samples_cu8.clone(),
                    start_unix_ms: window.start_unix_ms.map_or(t0, |t| t as i64),
                    sample_rate_hz: window.sample_rate_hz,
                    center_freq_hz: window.center_freq_hz,
                };
                if !self.trial.submit(job) {
                    debug!(
                        receiver_id = self.receiver_id,
                        freq_hz = hit.freq_hz,
                        decoder = decoder.name,
                        "trial decode skipped"
                    );
                }
            }
        }
    }

    /// Provenance for a decoder on `freq_hz`: true RF plus the tuner LO and HF front-end path
    /// behind the receiver's center.
    fn decoder_ctx(
        receiver_id: &str,
        site_tag: &str,
        state: &ReceiverState,
        freq_hz: u64,
        watch_id: &str,
    ) -> DecoderContext {
        let (tuner_freq_hz, hf_frontend_mode) = state
            .hf_frontend()
            .unwrap_or((state.tuning.center_freq_hz, ""));
        DecoderContext {
            receiver_id: receiver_id.to_string(),
            site_tag: site_tag.to_string(),
            watch_id: watch_id.to_string(),
            band: state.band.clone(),
            freq_hz,
            gain_db: state.tuning.gain_db,
            tuner_freq_hz,
            hf_frontend_mode: hf_frontend_mode.to_string(),
        }
    }

    fn clip_emission(
        &self,
        state: &ReceiverState,
        tap: &pb::TapSpec,
        (start_ms, end_ms): (i64, i64),
        snr_db: f32,
        (wav, ctcss): (Vec<u8>, Option<CtcssDetection>),
    ) -> Emission {
        Emission::Telemetry(Box::new(pb::telemetry_item::Item::VoiceClip(
            pb::VoiceClipEvent {
                event_id: event_id(),
                start_unix_ms: start_ms,
                end_unix_ms: end_ms,
                receiver_id: self.receiver_id.clone(),
                site_tag: self.site_tag.clone(),
                watch_id: tap.watch_id.clone(),
                band: state.band.clone(),
                freq_hz: tap.freq_hz,
                bw_hz: clip_bw_hz(tap),
                mode: tap.mode,
                snr_db,
                gain_db: state.tuning.gain_db,
                adc_clip_pct: state.adc_clip_pct,
                audio_format: "wav".into(),
                audio_bytes: wav,
                label: tap.label.clone(),
                precomputed_transcript: String::new(),
                reflex_bundle_id: String::new(),
                ctcss_hz: ctcss.map(|c| c.hz),
                ctcss_confidence: ctcss.map(|c| c.confidence),
                ..Default::default()
            },
        )))
    }

    async fn produce(self: Arc<Self>, plane: Arc<Mutex<ControlPlane>>, uplink: Uplink) {
        struct AbortOnDrop(tokio::task::JoinHandle<()>);
        impl Drop for AbortOnDrop {
            fn drop(&mut self) {
                self.0.abort();
            }
        }
        info!(
            receiver_id = self.receiver_id,
            board = ?self.info.board,
            tuner = ?self.info.tuner,
            "hardware producer started"
        );
        // Settle and USB-fault edges only touch `plane`, `ring` headers, and `sweep`, so report
        // them on a dedicated task instead of queuing behind multi-second PSD/tap DSP ticks.
        let sweep_wake = Arc::new(Notify::new());
        let _edge_guard = AbortOnDrop(tokio::spawn({
            let worker = self.clone();
            let plane = plane.clone();
            let uplink = uplink.clone();
            let wake = sweep_wake.clone();
            async move {
                loop {
                    worker.live.edge.notified().await;
                    let prev_deadline = lock(&worker.sweep).deadline;
                    let emissions = worker.run_job(&plane, Job::Edge);
                    for emission in emissions {
                        if let Emission::Status(status) = emission {
                            uplink.send_event(pb::node_event::Payload::Status(status));
                        }
                    }
                    if lock(&worker.sweep).deadline != prev_deadline {
                        wake.notify_one();
                    }
                }
            }
        }));
        let mut ticker = interval(Duration::from_secs(1));
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            let deadline = lock(&self.sweep).deadline;
            let job = tokio::select! {
                biased;
                () = sweep_wake.notified() => continue,
                () = sleep_until(deadline) => Job::Step,
                _ = ticker.tick() => Job::Tick,
            };
            let (worker, worker_plane) = (self.clone(), plane.clone());
            let emissions =
                match tokio::task::spawn_blocking(move || worker.run_job(&worker_plane, job)).await
                {
                    Ok(emissions) => emissions,
                    Err(error) => {
                        error!(
                            receiver_id = self.receiver_id,
                            "hardware producer panicked: {error}"
                        );
                        continue;
                    }
                };
            for emission in emissions {
                match emission {
                    Emission::Telemetry(item) => uplink.emit(*item),
                    Emission::HoldChange(change) => {
                        let mut p = lock(&plane);
                        if let Some(rx) = p.receiver_mut(&self.receiver_id)
                            && rx.generation == change.receiver_generation
                        {
                            if change.active && rx.hold_id.is_empty() {
                                rx.hold_id.clone_from(&change.hold_id);
                            } else if !change.active && rx.hold_id == change.hold_id {
                                rx.hold_id.clear();
                            } else {
                                continue;
                            }
                        } else if change.active {
                            continue;
                        }
                        uplink.send_event(pb::node_event::Payload::HoldChange(change));
                    }
                    Emission::Status(status) => {
                        uplink.send_event(pb::node_event::Payload::Status(status));
                    }
                    Emission::Noise {
                        epoch_id,
                        floor_dbfs,
                        clip_pct,
                        quality,
                    } => {
                        if let Some(rx) = lock(&plane).receiver_mut(&self.receiver_id)
                            && rx.tune_epoch_id == epoch_id
                        {
                            rx.noise_floor_dbfs = floor_dbfs;
                            rx.adc_clip_pct = clip_pct;
                            rx.epoch_sample_count = quality.sample_count;
                            rx.epoch_adc_rail_count = quality.adc_rail_count;
                            rx.epoch_headroom_p999_db = quality.headroom_p999_db;
                            rx.quality_epoch_id = epoch_id;
                        }
                    }
                }
            }
        }
    }

    fn realize(&self, tuning: &Tuning) -> anyhow::Result<()> {
        let _retune = lock(&self.retune);
        self.realize_locked(tuning)
    }

    fn realize_locked(&self, tuning: &Tuning) -> anyhow::Result<()> {
        if self.live.failed.load(Ordering::Acquire) {
            bail!("IQ stream is down");
        }
        // An allocation update that keeps center, rate and gain (e.g. birdie masks only) is a
        // hardware no-op; clearing `settled` would drop squelch holds for nothing.
        let unchanged = lock(&self.ring).current_epoch().is_some_and(|e| {
            e.center_freq_hz == tuning.center_freq_hz
                && e.sample_rate_hz == tuning.sample_rate_hz
                && gain_tenth_db(e.gain_db) == gain_tenth_db(tuning.gain_db)
        });
        if !unchanged {
            self.live.set_settled(false);
        }
        let (ack_tx, ack_rx) = std::sync::mpsc::sync_channel(1);
        let state = Arc::new(AtomicU8::new(RETUNE_PENDING));
        lock(&self.commands)
            .send(ReaderCommand::Retune {
                tuning: *tuning,
                ack: ack_tx,
                state: state.clone(),
            })
            .map_err(|_| anyhow!("IQ reader has exited"))?;
        match ack_rx.recv_timeout(Duration::from_secs(3)) {
            Ok(res) => res,
            Err(_) => {
                // Atomically cancel if the reader has not yet committed. If the reader won the
                // race right as the timeout fired, collect its ack instead of diverging.
                match state.compare_exchange(
                    RETUNE_PENDING,
                    RETUNE_CANCELLED,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => bail!("hardware retune timed out"),
                    Err(_) => ack_rx
                        .recv_timeout(Duration::from_secs(1))
                        .unwrap_or_else(|_| Err(anyhow!("hardware retune timed out"))),
                }
            }
        }
    }

    fn realize_default(&self, tuning: &Tuning) -> anyhow::Result<()> {
        let _retune = lock(&self.retune);
        self.live.set_settled(false);
        let (ack_tx, ack_rx) = std::sync::mpsc::sync_channel(1);
        lock(&self.commands)
            .send(ReaderCommand::ApplyOrStage {
                tuning: *tuning,
                ack: ack_tx,
            })
            .map_err(|_| anyhow!("IQ reader has exited"))?;
        match ack_rx.recv_timeout(Duration::from_secs(3)) {
            Ok(res) => res,
            Err(_) => bail!("default hardware retune timed out"),
        }
    }

    fn capture(
        &self,
        plane: &Mutex<ControlPlane>,
        request: &pb::CaptureRequest,
    ) -> anyhow::Result<CapturedIq> {
        let tuning = lock(plane)
            .receiver(&self.receiver_id)
            .map(|r| r.tuning)
            .context("receiver state missing")?;
        let t1 = if request.t1_unix_ms > 0 {
            request.t1_unix_ms
        } else {
            now_unix_ms()
        };
        let req_t0 = if request.t0_unix_ms > 0 {
            request.t0_unix_ms
        } else {
            t1 - 2_000
        };
        let max_span_ms = (RING_SECONDS as i64) * 1_000;
        let t0 = req_t0.max(t1 - max_span_ms);
        let clipped = req_t0 < t0;
        let target_freq = if request.freq_hz > 0 {
            request.freq_hz
        } else {
            tuning.center_freq_hz
        };
        let ring = lock(&self.ring);
        let (from, to, epoch_id) = if request.snippet {
            let (from, to, epoch_id) = snippet_window(&ring, (t0, t1), target_freq)?;
            (from, to, Some(epoch_id))
        } else {
            (t0, t1, None)
        };
        let window = ring
            .rewind_covering(from, to, target_freq)
            .context("rewind IQ ring")?;
        if let Some(id) = epoch_id {
            let middle = t0 + (t1 - t0) / 2;
            let hit = ring.rewind_covering(middle, middle + 1, target_freq);
            if !hit.is_ok_and(|hit| hit.epoch_id == id && !hit.samples_cu8.is_empty()) {
                bail!("ring no longer holds the snippet's hit at {middle}");
            }
        }
        drop(ring);
        if epoch_id.is_some_and(|id| id != window.epoch_id) {
            bail!("ring rewound another epoch than the one that heard the snippet");
        }
        if window.samples_cu8.is_empty() {
            bail!("ring holds no IQ for the requested window");
        }
        Ok(CapturedIq {
            sample_rate_hz: window.sample_rate_hz,
            center_freq_hz: window.center_freq_hz,
            gain_db: window.gain_db,
            start_unix_ms: window.start_unix_ms.map_or(from, |t| t as i64),
            partial_coverage: clipped
                || (from, to) != (t0, t1)
                || window.partial_coverage
                || window.epoch_gap
                || window.overrun,
            samples_cu8: window.samples_cu8,
        })
    }
}

/// The part of a snippet window `(t0, t1)` inside the epoch that heard its hit, with that
/// epoch's id. Core pads a snippet around its hit, so the window's middle lies inside the hit: the
/// epoch holding it is the hit's own, and it must cover `freq_hz`.
fn snippet_window(
    ring: &TuneEpochRing,
    (t0, t1): (i64, i64),
    freq_hz: u64,
) -> anyhow::Result<(i64, i64, u64)> {
    let middle = t0 + (t1 - t0) / 2;
    let epochs: Vec<&TuneEpochHeader> = ring.epochs().collect();
    let end_ms = |i: usize| {
        epochs.get(i + 1).map_or_else(
            || {
                let h = epochs[i];
                let samples = h.end_seq - h.start_seq;
                h.start_unix_ms + (samples * 1_000 / u64::from(h.sample_rate_hz.max(1))) as i64
            },
            |next| next.start_unix_ms,
        )
    };
    let (index, epoch) = epochs
        .iter()
        .enumerate()
        .rev()
        .find(|&(i, h)| h.start_unix_ms <= middle && middle < end_ms(i))
        .with_context(|| format!("ring holds no IQ from the snippet's hit at {middle}"))?;
    if epoch.center_freq_hz.abs_diff(freq_hz) > u64::from(epoch.sample_rate_hz / 2) {
        bail!(
            "the epoch that heard the snippet's hit was tuned to {} Hz, away from {freq_hz} Hz",
            epoch.center_freq_hz
        );
    }
    Ok((
        t0.max(epoch.start_unix_ms),
        t1.min(end_ms(index)),
        epoch.epoch_id,
    ))
}

impl Drop for Dongle {
    /// Waits (bounded) for the reader to drop its `RtlSdr`, whose own `Drop` switches bias-T off,
    /// so a clean shutdown never exits with DC still on the SMA.
    fn drop(&mut self) {
        let _ = lock(&self.commands).send(ReaderCommand::Shutdown);
        if let Some(stopped) = lock(&self.reader_stopped).take()
            && let Err(RecvTimeoutError::Timeout) = stopped.recv_timeout(READER_STOP_WAIT)
        {
            warn!(
                receiver_id = self.receiver_id,
                "IQ reader did not stop within {}s",
                READER_STOP_WAIT.as_secs()
            );
        }
    }
}

/// Bandwidth a clip's tap was demodulated with: the SSB/CW product detector's passband, else the
/// tap's own channel width (12.5 kHz when unset).
/// Where one PSD window's RF hits came from.
pub(crate) struct RfHitSource<'a> {
    pub receiver_id: &'a str,
    pub site_tag: &'a str,
    pub watch_id: &'a str,
    pub epoch_id: u64,
    /// Wall time of the first sample the PSD window was built from.
    pub start_unix_ms: i64,
    pub birdies: &'a [pb::BirdieMask],
}

/// Turns a PSD window's detected events into RF hit telemetry, each with the modulation hint of
/// its own channel. `cu8` is the IQ the summary was built from. Confirmed spurs and hits inside a
/// birdie mask are dropped; unconfirmed spur candidates are kept.
pub(crate) fn rf_hit_events(
    summary: &PsdSummary,
    cu8: &[u8],
    source: &RfHitSource<'_>,
) -> Vec<pb::RfHitEvent> {
    sparks_dsp::demod::classified_rf_hits(summary, cu8)
        .into_iter()
        .filter(|(hit, _, _)| {
            !source
                .birdies
                .iter()
                .any(|m| hit.freq_hz.abs_diff(m.freq_hz) <= u64::from(m.half_bw_hz))
        })
        .map(|(hit, hint, confidence)| pb::RfHitEvent {
            event_id: event_id(),
            ts_unix_ms: source.start_unix_ms + i64::from(hit.start_offset_ms),
            receiver_id: source.receiver_id.to_owned(),
            site_tag: source.site_tag.to_owned(),
            watch_id: source.watch_id.to_owned(),
            band: band_for_freq(hit.freq_hz).unwrap_or_default().to_string(),
            freq_hz: hit.freq_hz,
            bw_hz: hit.bw_hz,
            peak_power_dbfs: hit.peak_power_dbfs,
            snr_db: hit.snr_db,
            duration_ms: hit.duration_ms,
            tune_epoch_id: source.epoch_id,
            modulation_hint: hint.as_str().to_owned(),
            confidence,
            is_burst: hit.is_burst,
            replay: false,
        })
        .collect()
}

/// The detector's own rule: bursts separated by less than this much silence are one event.
const BURST_JOIN_GAP_MS: i64 = sparks_dsp::psd::EVENT_MIN_OFF_MS as i64;

fn burst_end_ms(hit: &pb::RfHitEvent) -> i64 {
    hit.ts_unix_ms + i64::from(hit.duration_ms)
}

/// The longest a transmission still on at a window's end is held back to join its continuation;
/// a carrier that stays on goes out once per this span instead of never.
const MAX_HELD_HIT_MS: i64 = 60_000;

/// Holds a hit its PSD window cut off at the window's end until the next window of the same
/// epoch shows whether it carried on, so a transmission across window boundaries is one hit, as
/// replay reports it.
#[derive(Default)]
struct BurstJoiner {
    epoch_id: u64,
    open: Vec<pb::RfHitEvent>,
}

impl BurstJoiner {
    /// The hits of one window ending at `window_end_ms` that are complete, with any held hit
    /// joined to its continuation.
    fn push(
        &mut self,
        epoch_id: u64,
        window_end_ms: i64,
        mut hits: Vec<pb::RfHitEvent>,
    ) -> Vec<pb::RfHitEvent> {
        let mut out = Vec::new();
        if epoch_id != self.epoch_id {
            out.append(&mut self.open);
            self.epoch_id = epoch_id;
        }
        for prev in std::mem::take(&mut self.open) {
            match hits.iter().position(|h| continues_burst(&prev, h)) {
                Some(pos) => {
                    let next = hits.remove(pos);
                    hits.push(join_bursts(prev, next));
                }
                None => out.push(prev),
            }
        }
        for hit in hits {
            if burst_end_ms(&hit) + BURST_JOIN_GAP_MS >= window_end_ms
                && i64::from(hit.duration_ms) < MAX_HELD_HIT_MS
            {
                self.open.push(hit);
            } else {
                out.push(hit);
            }
        }
        out
    }

    /// Releases every held hit; the epoch they belong to has ended.
    fn flush(&mut self) -> Vec<pb::RfHitEvent> {
        std::mem::take(&mut self.open)
    }
}

/// Whether `next`, from the following window, carries on the transmission `prev` cut off at its
/// window's end.
fn continues_burst(prev: &pb::RfHitEvent, next: &pb::RfHitEvent) -> bool {
    let reach = u64::from(prev.bw_hz.max(next.bw_hz) / 2).max(2_500);
    next.ts_unix_ms - burst_end_ms(prev) < BURST_JOIN_GAP_MS
        && prev.freq_hz.abs_diff(next.freq_hz) <= reach
}

/// One transmission from its parts on either side of a window boundary. It stays a burst only if
/// every part was one.
fn join_bursts(prev: pb::RfHitEvent, next: pb::RfHitEvent) -> pb::RfHitEvent {
    let end = burst_end_ms(&prev).max(burst_end_ms(&next));
    let (modulation_hint, confidence) = if next.confidence > prev.confidence {
        (next.modulation_hint, next.confidence)
    } else {
        (prev.modulation_hint.clone(), prev.confidence)
    };
    pb::RfHitEvent {
        duration_ms: u32::try_from(end - prev.ts_unix_ms).unwrap_or(u32::MAX),
        bw_hz: prev.bw_hz.max(next.bw_hz),
        peak_power_dbfs: prev.peak_power_dbfs.max(next.peak_power_dbfs),
        snr_db: prev.snr_db.max(next.snr_db),
        modulation_hint,
        confidence,
        is_burst: prev.is_burst && next.is_burst,
        ..prev
    }
}

fn clip_bw_hz(tap: &pb::TapSpec) -> u32 {
    match ssb_mode(tap.mode()) {
        Some(mode) => sparks_dsp::ssb_bw_hz(mode, tap.bw_hz),
        None if tap.bw_hz > 0 => tap.bw_hz,
        None => 12_500,
    }
}

/// Peak-to-floor of the channel's own spectrum slice; the periodic clip has no squelch SNR.
fn periodic_snr_db(cu8: &[u8], sample_rate_hz: u32, offset_hz: f64) -> f32 {
    let samples: Vec<_> = sparks_dsp::cu8_to_complex(&cu8[..cu8.len().min(1 << 22)]);
    let spectrum = sparks_dsp::welch_psd_dbfs(&samples, 4096);
    let floor = sparks_dsp::noise_floor_dbfs(&spectrum);
    let bin_hz = f64::from(sample_rate_hz) / spectrum.len() as f64;
    let bin = ((offset_hz / bin_hz).round() as i64 + spectrum.len() as i64 / 2)
        .clamp(1, spectrum.len() as i64 - 2) as usize;
    let peak = spectrum[bin - 1..=bin + 1]
        .iter()
        .copied()
        .fold(f32::NEG_INFINITY, f32::max);
    (peak - floor).max(0.0)
}

/// Hardware writes a retune has already made, so a failure can undo exactly those.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Writes {
    rate: bool,
    direct_sampling: bool,
    freq: bool,
    gain: bool,
}

/// Sample-progress watchdog and reopen schedule of one reader thread.
struct Watchdog {
    /// When the stream last delivered samples that were neither empty nor frozen.
    last_progress: Instant,
    /// The handle was reopened and has not yet delivered fresh samples.
    recovering: bool,
    next_reopen: Instant,
    backoff: Duration,
    previous_block: Vec<u8>,
}

impl Watchdog {
    fn new(opened: bool) -> Self {
        let now = Instant::now();
        Self {
            last_progress: now,
            recovering: false,
            next_reopen: if opened { now + REOPEN_FIRST } else { now },
            backoff: REOPEN_FIRST,
            previous_block: Vec::new(),
        }
    }

    /// Whether `block` carries new samples: not empty, not one I/Q pair repeated, and not a
    /// repeat of the previous block.
    fn is_fresh(&mut self, block: &[u8]) -> bool {
        let varied = block.len() >= 4
            && block
                .as_chunks::<2>()
                .0
                .iter()
                .any(|p| p.as_slice() != &block[..2]);
        let repeat = block == self.previous_block.as_slice();
        self.previous_block.clear();
        self.previous_block.extend_from_slice(block);
        varied && !repeat
    }

    fn schedule_reopen(&mut self) {
        self.next_reopen = Instant::now() + self.backoff;
        self.backoff = (self.backoff * 2).min(REOPEN_EVERY);
    }
}

/// Reader thread state for one dongle. A USB failure, or a stream with no fresh samples for
/// [`STALL_TIMEOUT`], drops the handle and marks the dongle failed without touching any other
/// receiver. The reader then reopens it by its physical identity, backing off from
/// [`REOPEN_FIRST`] to [`REOPEN_EVERY`], re-surveys it, and reports it healthy again only once
/// fresh samples arrive.
struct Reader<S: SdrIo = RtlSdr> {
    sdr: Option<S>,
    reopen: SharedIdentity,
    survey_caps: pb::ReceiverCapabilities,
    watchdog: Watchdog,
    settings: RtlSettings,
    board: BoardVariant,
    /// Direct-sampling register last written, tracking [`direct_sampling_register`] of `tuning`.
    direct_sampling: u32,
    receiver_id: String,
    ring: SharedRing,
    live: Arc<Live>,
    tuning: Tuning,
    discard_bytes: usize,
    settle: SettleMeter,
    disconnected_at_ms: Option<i64>,
}

impl<S: SdrIo> Reader<S> {
    /// Discards this tuner's measured settle time from the stream at `sample_rate_hz` and probes
    /// the retune to refine that measurement.
    fn begin_settle(&mut self, sample_rate_hz: u32) {
        self.settle.begin(sample_rate_hz);
        let settle_ms = self.settle.estimate_ms();
        self.live.settle_ms.store(settle_ms, Ordering::Release);
        self.discard_bytes = settle_bytes(sample_rate_hz, settle_ms);
    }

    fn apply_tuning_io(
        &mut self,
        prev: Tuning,
        next: &mut Tuning,
        writes: &mut Writes,
    ) -> anyhow::Result<()> {
        let next_hw_freq = hw_set_freq(next.center_freq_hz, self.board, &self.settings)?;
        let Some(sdr) = self.sdr.as_ref() else {
            bail!("IQ stream is down");
        };
        next.gain_db = sdr.nearest_gain(gain_tenth_db(next.gain_db)) as f32 / 10.0;
        if next.center_freq_hz == prev.center_freq_hz
            && next.sample_rate_hz == prev.sample_rate_hz
            && gain_tenth_db(next.gain_db) == gain_tenth_db(prev.gain_db)
        {
            next.gain_db = prev.gain_db;
            return Ok(());
        }
        lock(&self.ring).end_epoch();
        self.begin_settle(next.sample_rate_hz);
        self.live.set_settled(false);
        let Some(sdr) = self.sdr.as_mut() else {
            bail!("IQ stream is down");
        };
        // Reset RTL2832U USB FIFO before I2C writes to avoid EP0 stall (-9) after bulk reads on Blog V4.
        let _ = sdr.reset_buffer();
        if next.sample_rate_hz != prev.sample_rate_hz {
            sdr.set_sample_rate(next.sample_rate_hz)
                .map_err(|e| anyhow!("sample rate change failed: {e}"))?;
            writes.rate = true;
        }
        if next.center_freq_hz != prev.center_freq_hz {
            let direct_sampling =
                direct_sampling_register(next.center_freq_hz, self.board, &self.settings);
            if direct_sampling != self.direct_sampling {
                sdr.set_direct_sampling(direct_sampling)
                    .map_err(|e| anyhow!("direct sampling change failed: {e}"))?;
                self.direct_sampling = direct_sampling;
                writes.direct_sampling = true;
            }
            sdr.set_center_freq(next_hw_freq)
                .map_err(|e| anyhow!("retune failed: {e}"))?;
            writes.freq = true;
        }
        if gain_tenth_db(next.gain_db) != gain_tenth_db(prev.gain_db) {
            next.gain_db = sdr
                .set_gain_manual(gain_tenth_db(next.gain_db))
                .map_err(|e| anyhow!("gain change failed: {e}"))? as f32
                / 10.0;
            writes.gain = true;
        }
        sdr.reset_buffer()
            .map_err(|e| anyhow!("reset buffer failed: {e}"))?;
        Ok(())
    }

    fn mark_failed(&mut self) {
        self.sdr = None;
        self.disconnected_at_ms.get_or_insert_with(now_unix_ms);
        lock(&self.ring).end_epoch();
        self.live.set_settled(false);
        self.live.set_failed(true);
        self.watchdog.recovering = false;
        self.watchdog.schedule_reopen();
    }

    fn rollback_or_reset(&mut self, prev: Tuning, writes: Writes) {
        if writes == Writes::default() {
            self.begin_settle(prev.sample_rate_hz);
            return;
        }
        lock(&self.ring).end_epoch();
        let prev_hw_freq = hw_set_freq(prev.center_freq_hz, self.board, &self.settings);
        let prev_direct_sampling =
            direct_sampling_register(prev.center_freq_hz, self.board, &self.settings);
        let rolled_back = self.sdr.as_mut().is_some_and(|sdr| {
            let _ = sdr.reset_buffer();
            if writes.rate && sdr.set_sample_rate(prev.sample_rate_hz).is_err() {
                return false;
            }
            if writes.direct_sampling && sdr.set_direct_sampling(prev_direct_sampling).is_err() {
                return false;
            }
            if writes.freq
                && !prev_hw_freq
                    .as_ref()
                    .is_ok_and(|&hw| sdr.set_center_freq(hw).is_ok())
            {
                return false;
            }
            if writes.gain && sdr.set_gain_manual(gain_tenth_db(prev.gain_db)).is_err() {
                return false;
            }
            sdr.reset_buffer().is_ok()
        });
        if writes.direct_sampling {
            self.direct_sampling = prev_direct_sampling;
        }
        if rolled_back {
            self.begin_settle(prev.sample_rate_hz);
            self.live.set_settled(false);
        } else {
            error!(
                receiver_id = self.receiver_id,
                "tuning rollback failed after partial/cancelled retune; resetting USB handle"
            );
            self.mark_failed();
        }
    }

    /// Returns `false` on shutdown.
    fn handle(&mut self, command: ReaderCommand) -> bool {
        let (mut next, ack, state) = match command {
            ReaderCommand::Retune { tuning, ack, state } => (tuning, ack, state),
            ReaderCommand::ApplyOrStage {
                tuning: mut next,
                ack,
            } => {
                let asked = gain_tenth_db(next.gain_db);
                if self.sdr.is_none() {
                    self.tuning = next;
                    self.live.asked_gain_tenths.store(asked, Ordering::Release);
                    self.live.set_settled(false);
                    let _ = ack.send(Ok(()));
                    return true;
                }
                let prev = self.tuning;
                match self.apply_tuning_io(prev, &mut next, &mut Writes::default()) {
                    Ok(()) => {
                        self.tuning = next;
                        self.live.asked_gain_tenths.store(asked, Ordering::Release);
                        self.live.set_settled(self.discard_bytes == 0);
                        let _ = ack.send(Ok(()));
                    }
                    Err(err) => {
                        error!(
                            receiver_id = self.receiver_id,
                            "default retune failed; resetting USB handle to reopen at default tuning: {err:#}"
                        );
                        self.tuning = next;
                        self.mark_failed();
                        let _ = ack.send(Err(err));
                    }
                }
                return true;
            }
            ReaderCommand::Shutdown => return false,
        };
        if state.load(Ordering::Acquire) == RETUNE_CANCELLED {
            debug!(
                receiver_id = self.receiver_id,
                "skipping retune cancelled after timeout"
            );
            return true;
        }
        let prev = self.tuning;
        let asked = gain_tenth_db(next.gain_db);
        let mut writes = Writes::default();
        let result = self.apply_tuning_io(prev, &mut next, &mut writes);
        match result {
            Ok(()) => {
                if state
                    .compare_exchange(
                        RETUNE_PENDING,
                        RETUNE_COMMITTED,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    )
                    .is_err()
                {
                    warn!(
                        receiver_id = self.receiver_id,
                        "retune timed out while USB writes were in flight; rolling hardware back"
                    );
                    self.rollback_or_reset(prev, writes);
                    return true;
                }
                self.tuning = next;
                self.live.asked_gain_tenths.store(asked, Ordering::Release);
                self.live.set_settled(self.discard_bytes == 0);
                let _ = ack.send(Ok(()));
            }
            Err(err) => {
                // Roll back any frequency/gain writes that already took effect; if rollback also
                // fails, drop the USB handle so IQ is never stamped under the wrong tuning.
                self.rollback_or_reset(prev, writes);
                error!(receiver_id = self.receiver_id, "{err:#}");
                let _ = ack.send(Err(err));
            }
        }
        true
    }
}

impl<S: SdrIo> Reader<S> {
    /// Opens the dongle with `open`, surveys it and restores the reader's tuning. The receiver
    /// stays failed until the watchdog sees fresh samples from the new handle.
    fn reopen_with(&mut self, open: impl FnOnce(&PhysicalId) -> anyhow::Result<S>) {
        let identity = lock(&self.reopen).clone();
        let mut sdr = match open(&identity) {
            Ok(sdr) => sdr,
            Err(error) => {
                debug!(receiver_id = self.receiver_id, "reopen failed: {error:#}");
                return;
            }
        };
        let mut tuning = self.tuning;
        let report = match commission(
            &mut sdr,
            &self.survey_caps,
            &mut self.settings,
            self.board,
            &mut tuning,
        ) {
            Ok(report) => report,
            Err(error) => {
                warn!(
                    receiver_id = self.receiver_id,
                    "reopened RTL-SDR did not take its tuning: {error:#}"
                );
                return;
            }
        };
        info!(
            receiver_id = self.receiver_id,
            ppm = self.settings.ppm,
            "RTL-SDR reopened; waiting for fresh samples"
        );
        if let Some(report) = report {
            *lock(&self.live.survey) = Some(report);
        }
        self.tuning = tuning;
        self.sdr = Some(sdr);
        self.direct_sampling =
            direct_sampling_register(self.tuning.center_freq_hz, self.board, &self.settings);
        self.begin_settle(self.tuning.sample_rate_hz);
        self.watchdog.recovering = true;
        self.watchdog.last_progress = Instant::now();
    }

    fn run(mut self, commands: &Receiver<ReaderCommand>, reopen: impl Fn(&mut Self)) {
        let mut buf = vec![0u8; READ_BLOCK_BYTES];
        loop {
            while let Ok(command) = commands.try_recv() {
                if !self.handle(command) {
                    return;
                }
            }
            let Some(sdr) = self.sdr.as_mut() else {
                let wait = self
                    .watchdog
                    .next_reopen
                    .saturating_duration_since(Instant::now());
                match commands.recv_timeout(wait) {
                    Ok(command) => {
                        if !self.handle(command) {
                            return;
                        }
                    }
                    Err(RecvTimeoutError::Timeout) => {
                        reopen(&mut self);
                        if self.sdr.is_none() {
                            self.watchdog.schedule_reopen();
                        }
                    }
                    Err(RecvTimeoutError::Disconnected) => return,
                }
                continue;
            };
            match sdr.read_sync(&mut buf) {
                Ok(n) => self.on_read(&buf[..n]),
                Err(error) => {
                    error!(
                        receiver_id = self.receiver_id,
                        "IQ stream failed; reopening: {error}"
                    );
                    self.mark_failed();
                }
            }
        }
    }

    /// The sample-progress watchdog: fresh samples confirm a reopened handle and go to the ring;
    /// empty or frozen reads past [`STALL_TIMEOUT`] fail the dongle.
    fn on_read(&mut self, block: &[u8]) {
        if self.watchdog.is_fresh(block) {
            self.watchdog.last_progress = Instant::now();
            if self.watchdog.recovering {
                self.watchdog.recovering = false;
                self.watchdog.backoff = REOPEN_FIRST;
                self.live.set_failed(false);
                info!(
                    receiver_id = self.receiver_id,
                    "fresh samples; RTL-SDR recovered"
                );
            }
            self.ingest(block);
            return;
        }
        if block.is_empty() {
            std::thread::sleep(EMPTY_READ_PAUSE);
        }
        let stalled = self.watchdog.last_progress.elapsed();
        if stalled >= STALL_TIMEOUT {
            error!(
                receiver_id = self.receiver_id,
                stalled_ms = stalled.as_millis() as u64,
                "no fresh samples; reopening RTL-SDR"
            );
            self.mark_failed();
        }
    }

    fn ingest(&mut self, mut samples: &[u8]) {
        self.settle.feed(samples);
        if self.discard_bytes > 0 {
            let skip = self.discard_bytes.min(samples.len()) & !1;
            self.discard_bytes -= skip;
            samples = &samples[skip..];
            if samples.is_empty() {
                return;
            }
        }
        let tuning = self.tuning;
        let end_ms = now_unix_ms();
        let span_ms = (samples.len() as u64 / 2 * 1000 / u64::from(tuning.sample_rate_hz)) as i64;
        let dropped = self.disconnected_at_ms.take().map_or(0, |since_ms| {
            let gap_ms = (end_ms - span_ms - since_ms).max(1) as u64;
            let est = (gap_ms.saturating_mul(u64::from(tuning.sample_rate_hz)) / 1000).max(1);
            self.live.dropped_samples.fetch_add(est, Ordering::AcqRel);
            est
        });
        let iq = IqChunk {
            tune: TuneParams {
                center_freq_hz: tuning.center_freq_hz,
                sample_rate_hz: tuning.sample_rate_hz,
                gain_db: tuning.gain_db,
            },
            wall_unix_ms: end_ms - span_ms,
            dropped_samples: dropped,
            samples_cu8: samples.to_vec(),
        };
        let mut ring = lock(&self.ring);
        match ring.ingest(&iq) {
            Ok(_) => {
                if let Some(epoch) = ring.current_epoch() {
                    self.live.epoch_id.store(epoch.epoch_id, Ordering::Release);
                }
                self.live.set_settled(true);
            }
            Err(error) => {
                self.live.set_settled(false);
                error!("ring rejected IQ: {error}");
            }
        }
    }
}

impl Driver for HardwareNode {
    fn plane(&self) -> &Mutex<ControlPlane> {
        &self.plane
    }

    fn realize(&self, receiver_id: &str, tuning: &Tuning) -> anyhow::Result<()> {
        if let Some(dongle) = self.dongle(receiver_id) {
            return dongle.realize(tuning);
        }
        if self.stub(receiver_id).is_some() {
            return Ok(());
        }
        bail!("unknown receiver '{receiver_id}'")
    }

    fn realize_default(&self, receiver_id: &str, tuning: &Tuning) -> anyhow::Result<()> {
        if let Some(dongle) = self.dongle(receiver_id) {
            return dongle.realize_default(tuning);
        }
        if self.stub(receiver_id).is_some() {
            return Ok(());
        }
        bail!("unknown receiver '{receiver_id}'")
    }

    fn capture(
        &self,
        request: &pb::CaptureRequest,
    ) -> impl Future<Output = anyhow::Result<CapturedIq>> + Send {
        let dongle = self.dongle(&request.receiver_id);
        let is_stub = self.stub(&request.receiver_id).is_some();
        let plane = self.plane.clone();
        let request = request.clone();
        async move {
            let job: Box<dyn FnOnce() -> anyhow::Result<CapturedIq> + Send> = match dongle {
                Some(dongle) => Box::new(move || dongle.capture(&plane, &request)),
                None if is_stub => Box::new(move || crate::virtual_node::capture_scene(&request)),
                None => bail!("unknown receiver '{}'", request.receiver_id),
            };
            tokio::task::spawn_blocking(job)
                .await
                .context("capture worker panicked")?
        }
    }

    fn live_source(&self, receiver_id: &str) -> Option<Box<dyn LiveIqSource>> {
        if let Some(dongle) = self.dongle(receiver_id) {
            return Some(Box::new(dongle.live_source()));
        }
        self.stub(receiver_id)?;
        Some(Box::new(SynthSource::new(self.plane.clone(), receiver_id)))
    }

    fn start(self: &Arc<Self>, uplink: Uplink) {
        let initial_dongles: Vec<Arc<Dongle>> = lock(&self.dongles).clone();
        for dongle in &initial_dongles {
            tokio::spawn(dongle.clone().produce(self.plane.clone(), uplink.clone()));
        }
        for stub in &self.stubs {
            tokio::spawn(stub.clone().produce(self.plane.clone(), uplink.clone()));
        }
        if !self.options.no_hardware {
            let node = self.clone();
            let pool_uplink = uplink.clone();
            tokio::spawn(async move {
                let mut ticker = interval(POOL_TICK);
                ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
                let mut last_poll = Instant::now();
                loop {
                    ticker.tick().await;
                    node.publish_surveys(&pool_uplink);
                    if last_poll.elapsed() < HOTPLUG_POLL_EVERY {
                        continue;
                    }
                    last_poll = Instant::now();
                    let found = tokio::task::spawn_blocking(list_devices)
                        .await
                        .unwrap_or_default();
                    if !found.is_empty() {
                        node.attach_hotplug_devices(found, &pool_uplink);
                    }
                }
            });
        }
        info!(
            dongles = initial_dongles.len(),
            stubs = self.stubs.len(),
            "hardware pool started"
        );
    }
}

#[cfg(test)]
mod tests {
    use sparks_dsp::{AudioSource, VirtualIq, adc_clip_pct};

    use crate::control::{execute, tests::command};
    use crate::tap::demodulate;

    use super::*;

    fn info(board: BoardVariant) -> DeviceInfo {
        DeviceInfo {
            serial: "00000001".into(),
            board,
            tuner: TunerType::R828D,
        }
    }

    pub(super) fn descriptor(index: u32, serial: &str, board: BoardVariant) -> DeviceDescriptor {
        DeviceDescriptor {
            index,
            manufacturer: String::new(),
            product: String::new(),
            serial: serial.into(),
            usb_path: format!("1-{}", index + 1),
            board_variant: board,
        }
    }

    fn options(stubs: usize) -> HardwareOptions {
        HardwareOptions {
            node_id: "node-phx-01".into(),
            site_tag: "PHX".into(),
            serial: None,
            gain_db: 29.7,
            virtual_stubs: stubs,
            no_hardware: false,
            receiver_config: ReceiverConfig::default(),
            lat: 33.4484,
            lon: -112.074,
        }
    }

    #[test]
    fn v4_and_generic_boards_advertise_distinct_capabilities() {
        let v4 = capabilities(
            &info(BoardVariant::RtlSdrBlogV4),
            "phx-v4-00000001",
            "n",
            "PHX",
            33.4484,
            -112.074,
        );
        assert_eq!(v4.tuner_model, "r828d_v4");
        assert_eq!(v4.serial, "00000001");
        assert!(!v4.is_virtual && v4.bias_t_allowed);
        for band in [
            "airband", "2m", "ham_2m", "noaa", "fm", "70cm", "ism433", "ism_433", "adsb", "hf",
        ] {
            assert!(v4.supported_bands.contains(&band.to_string()), "{band}");
            assert!(v4.fixed_gain_table.contains_key(band), "{band}");
        }
        assert_eq!(v4.fixed_gain_table["airband"], 29.7);
        assert_eq!(v4.antenna_band_gain_db["2m"], 3.0);
        assert_eq!(v4.antenna_desc, "Indoor vertical dipole (VHF/2m)");
        assert_eq!((v4.lat, v4.lon), (33.4484, -112.074));
        assert!(v4.freq_min_hz <= 1_000_000);

        let generic = capabilities(
            &info(BoardVariant::Generic),
            "phx-rtl-00000001",
            "n",
            "PHX",
            0.0,
            0.0,
        );
        assert_eq!(generic.tuner_model, "r820t2");
        assert!(!generic.bias_t_allowed && generic.freq_min_hz >= 24_000_000);
        for band in ["airband", "2m", "70cm", "ism433", "adsb"] {
            assert!(
                generic.supported_bands.contains(&band.to_string()),
                "{band}"
            );
        }
    }

    #[test]
    fn receiver_ids_disambiguate_duplicate_serials() {
        let ids = receiver_ids(
            "PHX",
            &[
                descriptor(0, "00000001", BoardVariant::Generic),
                descriptor(1, "BLOGV4A", BoardVariant::RtlSdrBlogV4),
                descriptor(2, "00000001", BoardVariant::Generic),
                descriptor(3, "", BoardVariant::Generic),
            ],
        );
        assert_eq!(
            ids,
            [
                "phx-rtl-00000001-usb1-1",
                "phx-v4-BLOGV4A",
                "phx-rtl-00000001-usb1-3",
                "phx-rtl-0"
            ]
        );
    }

    /// A stick alone with the factory serial at startup never follows that serial to another
    /// port. Unplugged, and replaced by a Blog V4 with the same serial in another port before any
    /// poll saw both, the first stick's reopen must not take the newcomer, and the newcomer joins
    /// as its own receiver.
    #[tokio::test]
    async fn a_reopen_never_takes_a_hot_plugged_neighbour_sharing_its_factory_serial() {
        let first = descriptor(0, "00000001", BoardVariant::Generic);
        let mut rx = crate::control::tests::state();
        rx.caps.receiver_id = "phx-rtl-00000001".into();
        rx.caps.serial = "00000001".into();
        let mut existing = test_dongle(&rx);
        existing.identity = shared_identity(PhysicalId::of(&first, std::slice::from_ref(&first)));
        let reopen = existing.identity.clone();
        let mut opts = options(0);
        opts.no_hardware = true;
        let node = HardwareNode::assemble(&opts, vec![rx], vec![Arc::new(existing)]);
        let uplink = Uplink::new();

        let only_second = vec![DeviceDescriptor {
            index: 0,
            ..descriptor(1, "00000001", BoardVariant::RtlSdrBlogV4)
        }];
        assert_eq!(lock(&reopen).find(&only_second), None);
        assert_eq!(node.attach_hotplug_devices(only_second.clone(), &uplink), 1);
        let added = lock(&node.dongles)[1].clone();
        assert_ne!(added.receiver_id, "phx-rtl-00000001");
        assert_eq!(
            lock(&added.identity).find(&only_second),
            Some(&only_second[0])
        );
        assert_eq!(lock(&reopen).find(&only_second), None);
    }

    /// A second stick with the factory serial, plugged into another port of a running node, joins
    /// as its own receiver; the stick already in the pool is not attached twice, and neither is
    /// the new one on the next poll. A survey its reader ran reaches the receiver's capabilities
    /// and Core in one snapshot.
    #[tokio::test]
    async fn a_hot_plugged_stick_sharing_the_factory_serial_joins_once_and_publishes_its_survey() {
        let first = descriptor(0, "00000001", BoardVariant::Generic);
        let mut rx = crate::control::tests::state();
        rx.caps.receiver_id = "phx-rtl-00000001".into();
        rx.caps.serial = "00000001".into();
        let mut existing = test_dongle(&rx);
        existing.identity = shared_identity(PhysicalId::of(&first, std::slice::from_ref(&first)));
        let mut opts = options(0);
        opts.no_hardware = true;
        let node = HardwareNode::assemble(&opts, vec![rx], vec![Arc::new(existing)]);
        let uplink = Uplink::new();
        let (event_tx, mut event_rx) = tokio::sync::mpsc::channel(16);
        uplink.attach(event_tx);

        let second = descriptor(1, "00000001", BoardVariant::Generic);
        let listing = vec![first.clone(), second.clone()];
        assert_eq!(node.attach_hotplug_devices(listing.clone(), &uplink), 1);
        let swapped = vec![
            DeviceDescriptor {
                index: 0,
                ..second.clone()
            },
            DeviceDescriptor {
                index: 1,
                ..first.clone()
            },
        ];
        assert_eq!(node.attach_hotplug_devices(swapped, &uplink), 0);
        assert_eq!(node.attach_hotplug_devices(listing, &uplink), 0);

        let added = lock(&node.dongles)[1].clone();
        assert_eq!(added.receiver_id, "phx-rtl-00000001-usb1-2");
        assert_eq!(lock(&added.identity).usb_path, second.usb_path);
        {
            let plane = lock(&node.plane);
            let joined = plane.receiver(&added.receiver_id).unwrap();
            assert!(joined.hardware_failed, "joins failed until commissioned");
        }
        while event_rx.try_recv().is_ok() {}

        *lock(&added.live.survey) = Some(SurveyReport {
            receiver_id: added.receiver_id.clone(),
            freq_merit_table: vec![pb::FreqRangeValue {
                start_hz: 144_000_000,
                end_hz: 148_000_000,
                value_db: 4.0,
                uncertainty_db: 1.0,
                sample_count: 3,
            }],
            ppm_correction: Some(2),
            revision: 42,
            ..Default::default()
        });
        assert_eq!(node.publish_surveys(&uplink), 1);
        assert_eq!(node.publish_surveys(&uplink), 0, "published once");
        let caps = lock(&node.plane)
            .receiver(&added.receiver_id)
            .unwrap()
            .caps
            .clone();
        assert_eq!((caps.ppm, caps.survey_revision), (2, 42));
        let Some(pb::node_event::Payload::Snapshot(snapshot)) =
            event_rx.try_recv().unwrap().payload
        else {
            panic!("a snapshot carries the survey to Core");
        };
        let sent = snapshot
            .receivers
            .iter()
            .find(|r| r.receiver_id == added.receiver_id)
            .unwrap();
        assert_eq!(sent.survey_revision, 42);
    }

    #[test]
    fn ring_budget_matches_thirty_seconds_of_cu8() {
        assert_eq!(
            RING_SECONDS * SUPPORTED_SAMPLE_RATE_HZ as usize * 2,
            144_000_000
        );
        assert_eq!(settle_bytes(2_400_000, MAX_SETTLE_MS), 1_440_000);
        assert_eq!(gain_tenth_db(29.7), 297);
    }

    #[test]
    fn noaa_periodic_clips_are_long_and_sparse() {
        assert_eq!(PERIODIC_EVERY_MS, 60_000);
        assert_eq!(PERIODIC_CLIP_MS, 8_000);
        assert_eq!(PERIODIC_FIRST_DELAY_MS, 4_000);
    }

    #[test]
    fn periodic_snr_sees_the_channel_above_the_floor() {
        let rate = 2_400_000;
        let cu8 = VirtualIq::new(rate, 4)
            .noise_floor_dbfs(-50.0)
            .nfm(
                75_000.0,
                -30.0,
                3_000.0,
                AudioSource::Tone { freq_hz: 1_000.0 },
            )
            .next_cu8(rate as usize / 4);
        let on = periodic_snr_db(&cu8, rate, 75_000.0);
        let off = periodic_snr_db(&cu8, rate, -600_000.0);
        assert!(on > 15.0, "on-channel snr {on}");
        assert!(off < 8.0, "off-channel snr {off}");
        assert!(adc_clip_pct(&cu8) < 1.0);
        assert!(demodulate(&[], pb::DemodMode::RawIq).is_err());
    }

    fn stub_node() -> Arc<HardwareNode> {
        HardwareNode::assemble(&options(2), Vec::new(), Vec::new())
    }

    #[test]
    fn default_tuning_uses_the_fastest_configured_rate() {
        let mut opts = options(1);
        opts.receiver_config = ReceiverConfig::from_json(
            r#"{"default": {"supported_sample_rates_hz": [240000, 960000]}}"#,
        )
        .unwrap();
        let node = HardwareNode::assemble(&opts, Vec::new(), Vec::new());
        let plane = lock(node.plane());
        let rx = plane.receiver("phx-sim-01").unwrap();
        assert_eq!(rx.default_tuning.sample_rate_hz, 960_000);
        assert_eq!(rx.tuning.sample_rate_hz, 960_000);
        assert_eq!(rx.caps.usable_bw_hz, 800_000);
    }

    #[test]
    fn stubs_join_the_pool_plane() {
        let node = stub_node();
        let snapshot = lock(node.plane()).snapshot(0);
        let ids: Vec<_> = snapshot
            .receivers
            .iter()
            .map(|c| (c.receiver_id.as_str(), c.is_virtual))
            .collect();
        assert_eq!(ids, [("phx-sim-01", true), ("phx-sim-02", true)]);
        assert!(
            node.realize(
                "phx-v4-nope",
                &Tuning {
                    center_freq_hz: 1,
                    sample_rate_hz: 1,
                    gain_db: 0.0
                }
            )
            .is_err()
        );
    }

    #[test]
    fn stub_accepts_apply_allocation_with_hold_and_release() {
        let node = stub_node();
        let spec = pb::AllocationSpec {
            allocation_id: "alloc-2m".into(),
            receiver_id: "phx-sim-01".into(),
            receiver_generation: 1,
            center_freq_hz: 146_700_000,
            sample_rate_hz: SUPPORTED_SAMPLE_RATE_HZ,
            fixed_gain_db: 32.8,
            band: "ham_2m".into(),
            hold_id: "hold-7".into(),
            taps: vec![pb::TapSpec {
                tap_id: "w:0".into(),
                watch_id: "watch-2m".into(),
                freq_hz: 146_940_000,
                mode: pb::DemodMode::Nfm as i32,
                ..Default::default()
            }],
            ..Default::default()
        };
        let applied = execute(
            node.as_ref(),
            &command(pb::control_command::Payload::ApplyAllocation(
                pb::ApplyAllocation {
                    allocation: Some(spec),
                    expected_generation: 1,
                },
            )),
        );
        assert!(applied.result.accepted, "{:?}", applied.result);
        assert_eq!(applied.hold_changes.len(), 1);
        let hold = &applied.hold_changes[0];
        assert!(hold.active && hold.receiver_id == "phx-sim-01" && hold.watch_id == "watch-2m");
        let rx = lock(node.plane()).receiver("phx-sim-01").unwrap().clone();
        assert_eq!(rx.tuning.center_freq_hz, 146_700_000);
        assert_eq!(rx.band, "ham_2m");

        let wrong_band = execute(
            node.as_ref(),
            &command(pb::control_command::Payload::ApplyAllocation(
                pb::ApplyAllocation {
                    allocation: Some(pb::AllocationSpec {
                        allocation_id: "a".into(),
                        receiver_id: "phx-sim-02".into(),
                        center_freq_hz: 119_800_000,
                        sample_rate_hz: SUPPORTED_SAMPLE_RATE_HZ,
                        fixed_gain_db: 29.7,
                        band: "airband".into(),
                        ..Default::default()
                    }),
                    expected_generation: 1,
                },
            )),
        );
        assert!(!wrong_band.result.accepted, "adsb stub refuses airband");

        let revoked = execute(
            node.as_ref(),
            &command(pb::control_command::Payload::RevokeHoldCover(
                pb::RevokeHoldCover {
                    receiver_id: "phx-sim-01".into(),
                    hold_id: "hold-7".into(),
                },
            )),
        );
        assert!(revoked.result.accepted);
        assert!(!revoked.hold_changes[0].active);
        let rx = lock(node.plane()).receiver("phx-sim-01").unwrap().clone();
        assert_eq!(rx.tuning.center_freq_hz, 119_800_000);
    }

    #[tokio::test]
    async fn stub_serves_capture_requests() {
        let node = stub_node();
        let iq = node
            .capture(&pb::CaptureRequest {
                capture_id: "c".into(),
                receiver_id: "phx-sim-01".into(),
                freq_hz: 118_700_000,
                bw_hz: 25_000,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(iq.center_freq_hz, 118_700_000);
        assert!(!iq.samples_cu8.is_empty());

        let unknown = node
            .capture(&pb::CaptureRequest {
                receiver_id: "phx-v4-missing".into(),
                ..Default::default()
            })
            .await;
        assert!(unknown.is_err());
    }

    struct MockSdr {
        rate_hz: u32,
        direct_sampling: u32,
        freq_hz: u32,
        gain_tenth_db: i32,
        rate_outcomes: std::collections::VecDeque<anyhow::Result<()>>,
        reset_outcomes: std::collections::VecDeque<anyhow::Result<()>>,
        freq_outcomes: std::collections::VecDeque<anyhow::Result<()>>,
        gain_outcomes: std::collections::VecDeque<anyhow::Result<()>>,
        on_gain_set: Option<Box<dyn FnMut() + Send>>,
        stream: Option<MockStream>,
        ppm: i32,
        /// After this many reads the dongle wedges in the given way; the shared slot records
        /// when the first faulty read happened.
        fault: Option<(usize, Fault, FaultClock)>,
        reads: usize,
    }

    type FaultClock = Arc<Mutex<Option<Instant>>>;

    /// How a scripted dongle stops delivering samples.
    #[derive(Debug, Clone, Copy)]
    enum Fault {
        /// Reads succeed with zero bytes.
        Empty,
        /// Reads block for the whole USB timeout, then return nothing.
        Blocked,
        /// Full-length reads of one repeated I/Q pair.
        Frozen,
        /// The same full block over and over.
        Repeated,
    }

    /// Real-time synthetic IQ in 5 ms reads: `transient_ms` of a loud front-end excursion after
    /// every retune, then the quiet floor.
    struct MockStream {
        rate: u32,
        quiet: Vec<u8>,
        loud: Vec<u8>,
        pos: usize,
        transient_bytes: usize,
        transient_left: usize,
    }

    impl MockStream {
        fn new(rate: u32, transient_ms: usize) -> Self {
            let second = rate as usize;
            Self {
                rate,
                quiet: VirtualIq::new(rate, 71)
                    .noise_floor_dbfs(-45.0)
                    .next_cu8(second),
                loud: VirtualIq::new(rate, 72)
                    .noise_floor_dbfs(-18.0)
                    .next_cu8(second / 10),
                pos: 0,
                transient_bytes: second / 1000 * transient_ms * 2,
                transient_left: 0,
            }
        }
    }

    impl MockSdr {
        fn new(tuning: Tuning) -> Self {
            Self {
                rate_hz: tuning.sample_rate_hz,
                direct_sampling: 0,
                freq_hz: tuning.center_freq_hz as u32,
                gain_tenth_db: gain_tenth_db(tuning.gain_db),
                rate_outcomes: std::collections::VecDeque::new(),
                reset_outcomes: std::collections::VecDeque::new(),
                freq_outcomes: std::collections::VecDeque::new(),
                gain_outcomes: std::collections::VecDeque::new(),
                on_gain_set: None,
                stream: None,
                ppm: 0,
                fault: None,
                reads: 0,
            }
        }
    }

    impl SdrIo for MockSdr {
        fn nearest_gain(&self, tenths: i32) -> i32 {
            if tenths == 300 { 297 } else { tenths }
        }
        fn set_sample_rate(&mut self, rate_hz: u32) -> anyhow::Result<()> {
            if let Some(res) = self.rate_outcomes.pop_front() {
                res?;
            }
            self.rate_hz = rate_hz;
            Ok(())
        }
        fn set_direct_sampling(&mut self, mode: u32) -> anyhow::Result<()> {
            self.direct_sampling = mode;
            Ok(())
        }
        fn set_center_freq(&mut self, freq_hz: u32) -> anyhow::Result<()> {
            if let Some(res) = self.freq_outcomes.pop_front() {
                res?;
            }
            self.freq_hz = freq_hz;
            if let Some(stream) = self.stream.as_mut() {
                stream.transient_left = stream.transient_bytes;
            }
            Ok(())
        }

        fn read_sync(&mut self, buf: &mut [u8]) -> anyhow::Result<usize> {
            let Some(stream) = self.stream.as_mut() else {
                return Ok(0);
            };
            let n = (stream.rate as usize / 200 * 2).min(buf.len());
            self.reads += 1;
            if let Some((after, fault, at)) = &self.fault
                && self.reads > *after
            {
                lock(at).get_or_insert_with(Instant::now);
                match fault {
                    Fault::Empty => return Ok(0),
                    Fault::Blocked => {
                        std::thread::sleep(Duration::from_millis(u64::from(
                            crate::rtlsdr::READ_TIMEOUT_MS,
                        )));
                        return Ok(0);
                    }
                    Fault::Frozen => {
                        std::thread::sleep(Duration::from_millis(5));
                        for pair in buf[..n].as_chunks_mut::<2>().0 {
                            *pair = [127, 128];
                        }
                        return Ok(n);
                    }
                    Fault::Repeated => {
                        std::thread::sleep(Duration::from_millis(5));
                        buf[..n].copy_from_slice(&stream.quiet[..n]);
                        return Ok(n);
                    }
                }
            }
            std::thread::sleep(Duration::from_millis(5));
            for byte in &mut buf[..n] {
                let source = if stream.transient_left > 0 {
                    stream.transient_left -= 1;
                    &stream.loud
                } else {
                    &stream.quiet
                };
                *byte = source[stream.pos % source.len()];
                stream.pos += 1;
            }
            Ok(n)
        }

        fn set_gain_manual(&mut self, gain_tenth_db: i32) -> anyhow::Result<i32> {
            if let Some(cb) = self.on_gain_set.as_mut() {
                cb();
            }
            if let Some(res) = self.gain_outcomes.pop_front() {
                res?;
            }
            self.gain_tenth_db = self.nearest_gain(gain_tenth_db);
            Ok(self.gain_tenth_db)
        }

        fn set_freq_correction(&mut self, ppm: i32) -> anyhow::Result<()> {
            self.ppm = ppm;
            Ok(())
        }

        fn set_tuner_bandwidth(&mut self, _bw_hz: u32) -> anyhow::Result<()> {
            Ok(())
        }

        fn set_agc_mode(&mut self, _enabled: bool) -> anyhow::Result<()> {
            Ok(())
        }

        fn set_bias_tee(&mut self, _enabled: bool) -> anyhow::Result<()> {
            Ok(())
        }

        fn reset_buffer(&mut self) -> anyhow::Result<()> {
            if let Some(res) = self.reset_outcomes.pop_front() {
                return res;
            }
            Ok(())
        }
    }

    fn mock_reader(sdr: Option<MockSdr>, initial: Tuning) -> Reader<MockSdr> {
        reader_of(sdr, initial)
    }

    fn reader_of<S: SdrIo>(sdr: Option<S>, initial: Tuning) -> Reader<S> {
        let live = Arc::new(Live::default());
        live.failed.store(sdr.is_none(), Ordering::Release);
        live.settled.store(sdr.is_some(), Ordering::Release);
        Reader {
            sdr,
            reopen: shared_identity(PhysicalId::of(
                &descriptor(0, "00000001", BoardVariant::Generic),
                &[],
            )),
            survey_caps: pb::ReceiverCapabilities::default(),
            watchdog: Watchdog::new(true),
            settings: RtlSettings::default(),
            board: BoardVariant::Generic,
            direct_sampling: 0,
            receiver_id: "phx-v4-test".into(),
            ring: Arc::new(Mutex::new(TuneEpochRing::new(
                BandPolicy::default_rx_only(),
                1024 * 1024,
            ))),
            live,
            tuning: initial,
            discard_bytes: 0,
            settle: SettleMeter::default(),
            disconnected_at_ms: None,
        }
    }

    #[test]
    fn identical_tuning_keeps_fifo_and_gain_change_records_actual_epoch() {
        let prev = Tuning {
            gain_db: 19.7,
            ..crate::control::tests::state().tuning
        };
        let mut reader = mock_reader(Some(MockSdr::new(prev)), prev);
        reader.ingest(&[128; 10]);
        let epoch = lock(&reader.ring).current_epoch().unwrap().epoch_id;
        for gain in [prev.gain_db, 30.0] {
            let (ack, rx) = std::sync::mpsc::sync_channel(1);
            reader.handle(ReaderCommand::ApplyOrStage {
                tuning: Tuning {
                    gain_db: gain,
                    ..prev
                },
                ack,
            });
            rx.recv().unwrap().unwrap();
            if gain == prev.gain_db {
                assert_eq!(reader.discard_bytes, 0);
                assert_eq!(lock(&reader.ring).current_epoch().unwrap().epoch_id, epoch);
            } else {
                assert_eq!(
                    reader.discard_bytes,
                    settle_bytes(prev.sample_rate_hz, MAX_SETTLE_MS)
                );
                assert!(lock(&reader.ring).current_epoch().is_none());
                assert_eq!(reader.tuning.gain_db, 29.7);
            }
        }
    }

    #[test]
    fn hf_retunes_set_hardware_but_stamp_true_rf() {
        let vhf = crate::control::tests::state().tuning;
        let hf = Tuning {
            center_freq_hz: 14_100_000,
            ..vhf
        };
        let retune = |reader: &mut Reader<MockSdr>, tuning: Tuning| {
            let (ack, rx) = std::sync::mpsc::sync_channel(1);
            let state = Arc::new(AtomicU8::new(RETUNE_PENDING));
            reader.handle(ReaderCommand::Retune { tuning, ack, state });
            rx.recv().unwrap()
        };

        let mut v4 = mock_reader(Some(MockSdr::new(vhf)), vhf);
        v4.board = BoardVariant::RtlSdrBlogV4;
        retune(&mut v4, hf).unwrap();
        assert_eq!(
            v4.sdr.as_ref().unwrap().freq_hz,
            14_100_000,
            "rtl-sdr-blog librtlsdr adds the 28.8 MHz LO itself"
        );
        v4.discard_bytes = 0;
        v4.ingest(&[128; 10]);
        let epoch = lock(&v4.ring).current_epoch().cloned().unwrap();
        assert_eq!(epoch.center_freq_hz, 14_100_000, "ring epochs carry RF");

        let mut external = mock_reader(Some(MockSdr::new(vhf)), vhf);
        external.settings.upconverter_offset_hz = 125_000_000;
        retune(&mut external, hf).unwrap();
        assert_eq!(external.sdr.as_ref().unwrap().freq_hz, 139_100_000);
        assert_eq!(external.tuning.center_freq_hz, 14_100_000);

        let mut down = mock_reader(Some(MockSdr::new(vhf)), vhf);
        down.settings.upconverter_offset_hz = -20_000_000;
        assert!(retune(&mut down, hf).is_err());
        assert_eq!(
            down.sdr.as_ref().unwrap().freq_hz,
            vhf.center_freq_hz as u32
        );
        assert_eq!(down.tuning, vhf);
    }

    #[test]
    fn direct_sampling_follows_the_hf_cutoff_across_retunes() {
        let vhf = crate::control::tests::state().tuning;
        let at = |center_freq_hz| Tuning {
            center_freq_hz,
            ..vhf
        };
        let retune = |reader: &mut Reader<MockSdr>, tuning: Tuning| {
            let (ack, rx) = std::sync::mpsc::sync_channel(1);
            let state = Arc::new(AtomicU8::new(RETUNE_PENDING));
            reader.handle(ReaderCommand::Retune { tuning, ack, state });
            rx.recv().unwrap()
        };
        for mode in [1, 2] {
            let mut reader = mock_reader(Some(MockSdr::new(vhf)), vhf);
            reader.settings.direct_sampling_mode = mode;
            let register =
                |r: &Reader<MockSdr>| (r.direct_sampling, r.sdr.as_ref().unwrap().direct_sampling);
            for (freq, want) in [
                (14_074_000, mode),
                (7_074_000, mode),
                (28_800_000, 0),
                (146_520_000, 0),
                (28_799_999, mode),
            ] {
                retune(&mut reader, at(freq)).unwrap();
                assert_eq!(register(&reader), (want, want), "mode {mode} at {freq}");
                assert_eq!(reader.sdr.as_ref().unwrap().freq_hz, freq as u32);
            }

            let mut failing = MockSdr::new(vhf);
            failing.freq_outcomes.push_back(Err(anyhow!("ep0 stall")));
            let mut reader = mock_reader(Some(failing), vhf);
            reader.settings.direct_sampling_mode = mode;
            assert!(retune(&mut reader, at(14_074_000)).is_err());
            assert_eq!(
                register(&reader),
                (0, 0),
                "rollback restores the tuner path"
            );
            assert_eq!(reader.tuning, vhf);
        }

        let mut v4 = mock_reader(Some(MockSdr::new(vhf)), vhf);
        v4.board = BoardVariant::RtlSdrBlogV4;
        retune(&mut v4, at(14_074_000)).unwrap();
        assert_eq!(
            v4.sdr.as_ref().unwrap().direct_sampling,
            0,
            "V4 without direct sampling keeps its own upconverter"
        );
    }

    #[test]
    fn initial_center_stays_inside_a_downconverted_range() {
        let identity = ReceiverIdentity {
            receiver_id: "phx-v4-00000001".into(),
            node_id: "n".into(),
            site_tag: "PHX".into(),
            serial: "00000001".into(),
            lat: 0.0,
            lon: 0.0,
            is_virtual: false,
        };
        let down = crate::config::ReceiverOverride {
            upconverter_offset_hz: Some(-200_000_000),
            ..Default::default()
        };
        for (profile, board) in [
            (PROFILE_BLOG_V4, BoardVariant::RtlSdrBlogV4),
            (PROFILE_GENERIC_R820T2, BoardVariant::Generic),
        ] {
            let mut caps = profile.capabilities(&identity);
            assert_eq!(initial_center_hz(&caps), DEFAULT_CENTER_HZ);
            down.apply(&mut caps);
            assert!(!(caps.freq_min_hz..=caps.freq_max_hz).contains(&DEFAULT_CENTER_HZ));
            let center = initial_center_hz(&caps);
            assert_eq!(center, caps.freq_min_hz + 1_000_000, "{board:?}");
            let hw = hw_set_freq(center, board, &down.rtl_settings("rx")).unwrap();
            assert_eq!(u64::from(hw), center - 200_000_000);
        }
        let narrow = pb::ReceiverCapabilities {
            freq_min_hz: 1_000_000,
            freq_max_hz: 1_500_000,
            ..Default::default()
        };
        assert_eq!(initial_center_hz(&narrow), 1_500_000);
    }

    #[test]
    fn clip_bandwidth_follows_the_demodulator() {
        let tap = |mode: pb::DemodMode, bw_hz| pb::TapSpec {
            mode: mode as i32,
            bw_hz,
            ..Default::default()
        };
        assert_eq!(clip_bw_hz(&tap(pb::DemodMode::Usb, 0)), 2_800);
        assert_eq!(clip_bw_hz(&tap(pb::DemodMode::Lsb, 0)), 2_800);
        assert_eq!(clip_bw_hz(&tap(pb::DemodMode::Cw, 0)), 500);
        assert_eq!(clip_bw_hz(&tap(pb::DemodMode::Cw, 200)), 200);
        assert_eq!(clip_bw_hz(&tap(pb::DemodMode::Cw, 12_500)), 1_000);
        assert_eq!(clip_bw_hz(&tap(pb::DemodMode::Nfm, 0)), 12_500);
        assert_eq!(clip_bw_hz(&tap(pb::DemodMode::Am, 8_000)), 8_000);
    }

    #[test]
    fn sample_rate_change_ends_epoch_and_unchanged_tuning_stays_a_no_op() {
        let prev = crate::control::tests::state().tuning;
        let mut reader = mock_reader(Some(MockSdr::new(prev)), prev);
        reader.ingest(&[128; 10]);
        let epoch = lock(&reader.ring).current_epoch().unwrap().epoch_id;

        let (ack, rx) = std::sync::mpsc::sync_channel(1);
        reader.handle(ReaderCommand::ApplyOrStage { tuning: prev, ack });
        rx.recv().unwrap().unwrap();
        assert_eq!(reader.discard_bytes, 0);
        assert_eq!(lock(&reader.ring).current_epoch().unwrap().epoch_id, epoch);

        let slow = Tuning {
            sample_rate_hz: 240_000,
            ..prev
        };
        let (ack, rx) = std::sync::mpsc::sync_channel(1);
        let state = Arc::new(AtomicU8::new(RETUNE_PENDING));
        reader.handle(ReaderCommand::Retune {
            tuning: slow,
            ack,
            state,
        });
        rx.recv().unwrap().unwrap();
        assert_eq!(reader.sdr.as_ref().unwrap().rate_hz, 240_000);
        assert_eq!(reader.tuning, slow);
        assert_eq!(reader.discard_bytes, settle_bytes(240_000, MAX_SETTLE_MS));
        assert!(lock(&reader.ring).current_epoch().is_none());
        reader.discard_bytes = 0;
        reader.ingest(&[128; 10]);
        let next = lock(&reader.ring).current_epoch().cloned().unwrap();
        assert!(next.epoch_id > epoch);
        assert_eq!(next.sample_rate_hz, 240_000);

        let mut failing = MockSdr::new(slow);
        failing
            .reset_outcomes
            .extend([Ok(()), Err(anyhow!("ep0 stall")), Ok(()), Ok(())]);
        let mut reader = mock_reader(Some(failing), slow);
        let (ack, rx) = std::sync::mpsc::sync_channel(1);
        let state = Arc::new(AtomicU8::new(RETUNE_PENDING));
        reader.handle(ReaderCommand::Retune {
            tuning: prev,
            ack,
            state,
        });
        assert!(rx.recv().unwrap().is_err());
        assert_eq!(reader.tuning, slow);
        assert_eq!(
            reader.sdr.as_ref().unwrap().rate_hz,
            240_000,
            "rate rolled back"
        );
    }

    #[test]
    fn failed_first_write_restores_settle_window_at_the_old_rate() {
        let prev = crate::control::tests::state().tuning;
        let mut failing = MockSdr::new(prev);
        failing.rate_outcomes.push_back(Err(anyhow!("ep0 stall")));
        let mut reader = mock_reader(Some(failing), prev);
        let (ack, rx) = std::sync::mpsc::sync_channel(1);
        reader.handle(ReaderCommand::Retune {
            tuning: Tuning {
                sample_rate_hz: 240_000,
                ..prev
            },
            ack,
            state: Arc::new(AtomicU8::new(RETUNE_PENDING)),
        });
        assert!(rx.recv().unwrap().is_err());
        assert!(reader.sdr.is_some(), "no write landed, so no USB reset");
        assert_eq!(reader.tuning, prev);
        assert_eq!(reader.sdr.as_ref().unwrap().rate_hz, prev.sample_rate_hz);
        assert_eq!(
            reader.discard_bytes,
            settle_bytes(prev.sample_rate_hz, MAX_SETTLE_MS)
        );
        assert_ne!(reader.discard_bytes, settle_bytes(240_000, MAX_SETTLE_MS));
    }

    #[test]
    fn sample_rate_epoch_rebuilds_voice_taps_at_the_new_rate() {
        let mut rx = crate::control::tests::state();
        let center = 146_730_000;
        rx.band = "2m".into();
        rx.allocation = Some(pb::AllocationSpec {
            center_freq_hz: center,
            band: rx.band.clone(),
            birdie_masks: vec![pb::BirdieMask {
                freq_hz: center + 50_000,
                half_bw_hz: 10_000,
            }],
            taps: vec![pb::TapSpec {
                tap_id: "w7ara".into(),
                freq_hz: center + 30_000,
                mode: pb::DemodMode::Nfm as i32,
                ..Default::default()
            }],
            ..Default::default()
        });
        let d = test_dongle(&rx);
        for (epoch_id, rate) in [(1, 2_400_000), (2, 960_000), (3, 240_000)] {
            rx.tuning = Tuning {
                center_freq_hz: center,
                sample_rate_hz: rate,
                gain_db: 32.8,
            };
            rx.tune_epoch_id = epoch_id;
            d.run_taps(&rx, 1_000 * epoch_id as i64, None);
            let taps = lock(&d.taps);
            let voice = taps.voice.as_ref().unwrap();
            assert_eq!(voice.sample_rate_hz(), rate);
            assert_eq!(voice.channel_count(), 1);
            assert_eq!(voice.birdie_masks()[0].freq_hz, center + 50_000);
            assert_eq!(rx.status().sample_rate_hz, rate);
        }
    }

    #[test]
    fn ring_epoch_at_a_stale_rate_is_a_mismatch() {
        let mut rx = crate::control::tests::state();
        rx.tuning.sample_rate_hz = 240_000;
        let d = test_dongle(&rx);
        let epoch = lock(&d.ring)
            .begin_epoch(
                TuneParams {
                    center_freq_hz: rx.tuning.center_freq_hz,
                    sample_rate_hz: SUPPORTED_SAMPLE_RATE_HZ,
                    gain_db: rx.tuning.gain_db,
                },
                0,
                0,
            )
            .unwrap();
        d.live.settled.store(true, Ordering::Release);
        d.live.epoch_id.store(epoch.epoch_id, Ordering::Release);
        rx.settled = true;
        rx.tune_epoch_id = epoch.epoch_id;
        let plane = Mutex::new(ControlPlane::new("node", "test", vec![rx]));
        assert!(
            d.tick(&plane)
                .iter()
                .all(|e| matches!(e, Emission::Status(s) if !s.settled))
        );
        assert!(
            lock(&d.taps).key.is_none(),
            "no taps planned on a stale-rate epoch"
        );
    }

    /// A burst heard at 1060-1100 ms in one epoch, then a hop at 1110 ms to another window that
    /// also covers its frequency. The padded snippet 960-1200 ms must come from the burst's own
    /// epoch, not from the later one whose first sample follows the burst.
    #[test]
    fn a_snippet_comes_from_the_epoch_that_heard_its_burst() {
        const RATE: u32 = 240_000;
        const BASE: i64 = 1_800_000_000_000;
        let rx = crate::control::tests::state();
        let d = test_dongle(&rx);
        let plane = Mutex::new(ControlPlane::new("node", "test", vec![rx]));
        let fill = |ring: &mut TuneEpochRing, center_hz: u64, from_ms: i64, to_ms: i64| {
            ring.begin_epoch(
                TuneParams {
                    center_freq_hz: center_hz,
                    sample_rate_hz: RATE,
                    gain_db: 30.0,
                },
                BASE + from_ms,
                0,
            )
            .unwrap();
            for t in (from_ms..to_ms).step_by(10) {
                let chunk = vec![128u8; RATE as usize / 100 * 2];
                ring.push_samples(&chunk, BASE + t).unwrap();
            }
        };
        let snippet = |t0: i64, t1: i64| pb::CaptureRequest {
            capture_id: "snip".into(),
            receiver_id: d.receiver_id.clone(),
            freq_hz: 146_500_000,
            bw_hz: 12_500,
            t0_unix_ms: BASE + t0,
            t1_unix_ms: BASE + t1,
            include_iq: true,
            snippet: true,
            ..Default::default()
        };
        {
            let mut ring = lock(&d.ring);
            fill(&mut ring, 146_400_000, 0, 1_110);
            fill(&mut ring, 146_450_000, 1_110, 1_600);
        }
        let iq = d.capture(&plane, &snippet(960, 1_200)).unwrap();
        assert_eq!(iq.center_freq_hz, 146_400_000, "IQ from after the burst");
        assert_eq!(iq.start_unix_ms, BASE + 960);
        assert!(iq.partial_coverage, "the window runs past its epoch");

        {
            let mut ring = lock(&d.ring);
            fill(&mut ring, 146_400_000, 2_000, 3_070);
            fill(&mut ring, 162_400_000, 3_070, 3_600);
        }
        assert!(
            d.capture(&plane, &snippet(2_960, 3_200)).is_err(),
            "the epoch holding the burst's middle does not cover it"
        );
    }

    /// A burst heard at 1060-1100 ms, then the ring evicts past it while the receiver stays on the
    /// same tuning. A delayed snippet 960-1200 ms finds the epoch that heard the burst, but the
    /// ring holds only post-roll from 1100 ms on, so there is no snippet.
    #[test]
    fn a_snippet_whose_burst_the_ring_evicted_fails_instead_of_shipping_post_roll() {
        const RATE: u32 = 240_000;
        const BASE: i64 = 1_800_000_000_000;
        let rx = crate::control::tests::state();
        let d = test_dongle(&rx);
        let plane = Mutex::new(ControlPlane::new("node", "test", vec![rx]));
        let ten_ms = RATE as usize / 100 * 2;
        let fill = |ring: &mut TuneEpochRing, to_ms: i64| {
            ring.begin_epoch(
                TuneParams {
                    center_freq_hz: 146_400_000,
                    sample_rate_hz: RATE,
                    gain_db: 30.0,
                },
                BASE,
                0,
            )
            .unwrap();
            for t in (0..to_ms).step_by(10) {
                ring.push_samples(&vec![128u8; ten_ms], BASE + t).unwrap();
            }
        };
        let snippet = pb::CaptureRequest {
            capture_id: "snip".into(),
            receiver_id: d.receiver_id.clone(),
            freq_hz: 146_500_000,
            bw_hz: 12_500,
            t0_unix_ms: BASE + 960,
            t1_unix_ms: BASE + 1_200,
            include_iq: true,
            snippet: true,
            ..Default::default()
        };
        let capacity_ms = (lock(&d.ring).capacity_bytes() / ten_ms * 10) as i64;
        {
            let mut ring = lock(&d.ring);
            fill(&mut ring, capacity_ms + 1_140);
        }
        let oldest = lock(&d.ring)
            .rewind(BASE, BASE + 2_000, 146_400_000)
            .unwrap()
            .start_unix_ms
            .unwrap();
        assert!(
            (BASE as f64 + 1_100.0..BASE as f64 + 1_200.0).contains(&oldest),
            "the ring keeps post-roll only: {}",
            oldest - BASE as f64
        );
        let err = d.capture(&plane, &snippet).unwrap_err();
        assert!(err.to_string().contains("hit"), "{err:#}");

        *lock(&d.ring) = TuneEpochRing::new(BandPolicy::default_rx_only(), 4_000_000);
        {
            let mut ring = lock(&d.ring);
            fill(&mut ring, 1_500);
        }
        let iq = d.capture(&plane, &snippet).unwrap();
        assert_eq!(
            iq.start_unix_ms,
            BASE + 960,
            "a retained burst still snippets"
        );
    }

    /// Control commits a gain-only allocation before the reader realizes it. A settle edge from
    /// the old gain's epoch in that interval must not report the new allocation settled.
    #[test]
    fn a_gain_only_allocation_is_not_settled_on_the_old_gain_epoch() {
        let mut rx = crate::control::tests::state();
        rx.tuning.gain_db = 29.7;
        let d = test_dongle(&rx);
        let epoch = lock(&d.ring)
            .begin_epoch(
                TuneParams {
                    center_freq_hz: rx.tuning.center_freq_hz,
                    sample_rate_hz: rx.tuning.sample_rate_hz,
                    gain_db: 29.7,
                },
                now_unix_ms(),
                0,
            )
            .unwrap();
        d.live.epoch_id.store(epoch.epoch_id, Ordering::Release);
        d.live.asked_gain_tenths.store(300, Ordering::Release);
        d.live.settled.store(true, Ordering::Release);
        d.sync_live(&mut rx);
        assert!(rx.settled, "the old gain's own allocation is settled");
        rx.tuning.gain_db = 30.0;
        d.sync_live(&mut rx);
        assert!(rx.settled, "30 dB asked is the 29.7 dB step the tuner took");

        rx.tuning.gain_db = 0.0;
        rx.settled = false;
        d.sync_live(&mut rx);
        assert!(!rx.settled, "settled at 0 dB on IQ taken at 29.7 dB");
    }

    fn test_dongle(state: &ReceiverState) -> Dongle {
        let (tx, _) = channel();
        Dongle {
            receiver_id: state.caps.receiver_id.clone(),
            identity: shared_identity(PhysicalId::of(
                &descriptor(0, "00000001", BoardVariant::Generic),
                &[],
            )),
            site_tag: "test".into(),
            lat: 0.0,
            lon: 0.0,
            info: info(BoardVariant::Generic),
            ring: Arc::new(Mutex::new(TuneEpochRing::new(
                BandPolicy::default_rx_only(),
                4_000_000,
            ))),
            live: Default::default(),
            commands: Mutex::new(tx),
            reader_stopped: Mutex::new(None),
            taps: Default::default(),
            rds_history: Default::default(),
            sweep: Mutex::new(LocalSweepState::default()),
            psd_cursor: Mutex::new(None),
            bursts: Mutex::default(),
            last_autogain_ms: Mutex::new(0),
            retune: Mutex::new(()),
            stuck_since: Mutex::new(None),
            trial: TrialDecoder::spawn(TrialPrograms {
                rtl433: "/nonexistent/sparks-test-rtl_433".into(),
                dsd_fme: "/nonexistent/sparks-test-dsd-fme".into(),
            }),
        }
    }

    impl Dongle {
        fn rx_center(&self, plane: &Mutex<ControlPlane>) -> u64 {
            lock(plane)
                .receiver(&self.receiver_id)
                .unwrap()
                .tuning
                .center_freq_hz
        }
    }

    #[test]
    fn hardware_no_op_retune_keeps_settled() {
        let rx = crate::control::tests::state();
        let (tx, commands) = channel();
        let d = test_dongle(&rx);
        *lock(&d.commands) = tx;
        let acker = std::thread::spawn(move || {
            while let Ok(ReaderCommand::Retune { ack, .. }) = commands.recv() {
                let _ = ack.send(Ok(()));
            }
        });
        let current = TuneParams {
            center_freq_hz: rx.tuning.center_freq_hz,
            sample_rate_hz: rx.tuning.sample_rate_hz,
            gain_db: rx.tuning.gain_db,
        };
        lock(&d.ring).begin_epoch(current, 0, 0).unwrap();
        d.live.settled.store(true, Ordering::Release);

        d.realize(&rx.tuning).unwrap();
        assert!(d.live.settled.load(Ordering::Acquire), "no-op retune");

        d.realize(&Tuning {
            gain_db: rx.tuning.gain_db + 3.0,
            ..rx.tuning
        })
        .unwrap();
        assert!(!d.live.settled.load(Ordering::Acquire), "gain change");
        drop(d);
        acker.join().unwrap();
    }

    #[test]
    fn recovery_status_survives_epoch_mismatch() {
        let mut rx = crate::control::tests::state();
        rx.hardware_failed = true;
        let d = test_dongle(&rx);
        let epoch = lock(&d.ring)
            .begin_epoch(
                TuneParams {
                    center_freq_hz: rx.tuning.center_freq_hz,
                    sample_rate_hz: rx.tuning.sample_rate_hz,
                    gain_db: rx.tuning.gain_db,
                },
                0,
                0,
            )
            .unwrap();
        d.live.settled.store(true, Ordering::Release);
        d.live.epoch_id.store(epoch.epoch_id + 1, Ordering::Release);
        let plane = Mutex::new(ControlPlane::new("node", "test", vec![rx]));
        assert!(matches!(d.tick(&plane).as_slice(),
            [Emission::Status(s)] if !s.hardware_failed && s.tune_epoch_id == epoch.epoch_id + 1));
        assert!(d.tick(&plane).is_empty());
    }

    #[test]
    fn digital_and_aprs_taps_plan_without_voice_side_effects() {
        let mut rx = crate::control::tests::state();
        let rate = 240_000;
        let center = sparks_proto::APRS_NA_FREQ_HZ;
        rx.tuning = Tuning {
            center_freq_hz: center,
            sample_rate_hz: rate,
            gain_db: 29.7,
        };
        rx.band = "2m".into();
        let modes = [
            pb::DemodMode::Aprs,
            pb::DemodMode::DigitalVoice,
            pb::DemodMode::Dmr,
            pb::DemodMode::P25,
            pb::DemodMode::Ysf,
            pb::DemodMode::Nxdn,
        ];
        rx.allocation = Some(pb::AllocationSpec {
            center_freq_hz: center,
            band: rx.band.clone(),
            taps: modes
                .iter()
                .enumerate()
                .map(|(i, mode)| pb::TapSpec {
                    tap_id: format!("t{i}"),
                    watch_id: "w".into(),
                    freq_hz: center + 12_500 * i as u64,
                    mode: *mode as i32,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        });
        let d = test_dongle(&rx);
        let tune = TuneParams {
            center_freq_hz: center,
            sample_rate_hz: rate,
            gain_db: 29.7,
        };
        lock(&d.ring).begin_epoch(tune, 1000, 0).unwrap();
        let chunk = VirtualIq::new(rate, 11)
            .tone(12_500.0, -25.0)
            .next_cu8(rate as usize / 2);
        lock(&d.ring).push_samples(&chunk, 1000).unwrap();
        let out = d.run_taps(&rx, 1600, None);
        assert!(!out.iter().any(|e| matches!(e, Emission::HoldChange(_))));
        assert!(!out.iter().any(|e| matches!(e, Emission::Telemetry(item)
            if matches!(item.as_ref(), pb::telemetry_item::Item::VoiceClip(_)))));
        let taps = lock(&d.taps);
        assert!(taps.voice.as_ref().is_none_or(VoiceTaps::is_empty));
        assert!(taps.digital_voice.len() <= DSD_FME_CONTRACT.max_instances);
    }

    #[test]
    fn unsettled_receiver_releases_physical_hold_once() {
        let rx = crate::control::tests::state();
        let d = test_dongle(&rx);
        lock(&d.taps).hold = Some(pb::HoldStateChange {
            active: true,
            hold_id: "squelch".into(),
            ..Default::default()
        });
        let plane = Mutex::new(ControlPlane::new("node", "test", vec![rx]));
        assert!(matches!(d.tick(&plane).as_slice(),
            [Emission::HoldChange(h)] if !h.active && h.hold_id == "squelch"));
        assert!(d.tick(&plane).is_empty());
    }

    #[test]
    fn physical_voice_drains_late_block_flushes_and_bounds_hold() {
        let mut rx = crate::control::tests::state();
        let rate = 240_000;
        let center = 146_500_000;
        rx.tuning = Tuning {
            center_freq_hz: center,
            sample_rate_hz: rate,
            gain_db: 29.7,
        };
        rx.band = "2m".into();
        rx.allocation = Some(pb::AllocationSpec {
            center_freq_hz: center,
            band: rx.band.clone(),
            taps: vec![pb::TapSpec {
                tap_id: "one".into(),
                watch_id: "old".into(),
                freq_hz: center + 25_000,
                mode: pb::DemodMode::Nfm as i32,
                ..Default::default()
            }],
            ..Default::default()
        });
        let d = test_dongle(&rx);
        let tune = TuneParams {
            center_freq_hz: center,
            sample_rate_hz: rate,
            gain_db: 29.7,
        };
        lock(&d.ring).begin_epoch(tune, 1000, 0).unwrap();
        let chunk = VirtualIq::new(rate, 7)
            .tone(25_000.0, -25.0)
            .next_cu8(rate as usize / 2);
        lock(&d.ring).push_samples(&chunk, 1000).unwrap();
        let first = d.run_taps(&rx, 1600, None);
        assert!(
            first
                .iter()
                .any(|e| matches!(e,Emission::HoldChange(h) if h.active && h.watch_id=="old"))
        );
        lock(&d.ring).push_samples(&chunk, 1500).unwrap();
        let timeout = d.run_taps(&rx, 16600, None);
        assert!(
            timeout
                .iter()
                .any(|e| matches!(e,Emission::HoldChange(h) if !h.active))
        );
        assert!(d.run_taps(&rx, 17000, None).is_empty());
        rx.generation += 1;
        rx.allocation.as_mut().unwrap().taps[0].watch_id = "new".into();
        let hop = d.run_taps(&rx, 18000, None);
        let clips: Vec<_> = hop
            .iter()
            .filter_map(|e| match e {
                Emission::Telemetry(item) => match item.as_ref() {
                    pb::telemetry_item::Item::VoiceClip(clip) => Some(clip),
                    _ => None,
                },
                _ => None,
            })
            .collect();
        assert_eq!(clips.len(), 1);
        assert_eq!(
            (
                clips[0].watch_id.as_str(),
                clips[0].start_unix_ms,
                clips[0].end_unix_ms
            ),
            ("old", 1000, 2000)
        );
        assert_eq!(lock(&d.taps).cursor_seq, Some(rate.into()));
    }

    #[test]
    fn partial_noaa_clip_stamps_retained_samples() {
        let mut rx = crate::control::tests::state();
        rx.tuning.sample_rate_hz = 240_000;
        rx.allocation = Some(pb::AllocationSpec {
            allocation_id: "alloc-noaa".into(),
            receiver_id: rx.caps.receiver_id.clone(),
            receiver_generation: rx.generation,
            center_freq_hz: DEFAULT_CENTER_HZ,
            sample_rate_hz: 240_000,
            fixed_gain_db: 29.7,
            band: "noaa".into(),
            taps: vec![pb::TapSpec {
                tap_id: "noaa-162550".into(),
                freq_hz: NOAA_CHANNEL_HZ,
                bw_hz: 25_000,
                mode: pb::DemodMode::Nfm as i32,
                ..Default::default()
            }],
            ..Default::default()
        });
        let d = test_dongle(&rx);
        lock(&d.ring)
            .begin_epoch(
                TuneParams {
                    center_freq_hz: DEFAULT_CENTER_HZ,
                    sample_rate_hz: 240_000,
                    gain_db: 29.7,
                },
                3500,
                0,
            )
            .unwrap();
        lock(&d.ring)
            .push_samples(&vec![128; 240_000], 3500)
            .unwrap();
        d.run_taps(&rx, 0, None);
        assert!(d.run_taps(&rx,5000,None).iter().any(|e| matches!(e,Emission::Telemetry(item) if matches!(item.as_ref(),pb::telemetry_item::Item::VoiceClip(v) if (v.start_unix_ms,v.end_unix_ms)==(3500,4000)))));
    }

    #[test]
    fn stub_override_cannot_shadow_physical_receiver() {
        let mut rx = crate::control::tests::state();
        rx.caps.receiver_id = "phx-sim-01".into();
        let node = HardwareNode::assemble(&options(1), vec![rx], vec![]);
        assert_eq!(node.stubs[0].receiver_id(), "phx-sim-01-2");
    }

    #[test]
    fn retune_rolls_back_both_freq_and_gain_when_reset_buffer_fails() {
        let prev = Tuning {
            center_freq_hz: 162_475_000,
            sample_rate_hz: SUPPORTED_SAMPLE_RATE_HZ,
            gain_db: 29.7,
        };
        let next = Tuning {
            center_freq_hz: 118_700_000,
            sample_rate_hz: SUPPORTED_SAMPLE_RATE_HZ,
            gain_db: 40.2,
        };
        let mut sdr = MockSdr::new(prev);
        // 1st reset_buffer (pre-write) Ok, 2nd (post-write) Err, 3rd (rollback pre) Ok, 4th (rollback post) Ok.
        sdr.reset_outcomes
            .extend([Ok(()), Err(anyhow!("ep0 stall")), Ok(()), Ok(())]);
        let mut reader = mock_reader(Some(sdr), prev);

        let (ack_tx, ack_rx) = std::sync::mpsc::sync_channel(1);
        let state = Arc::new(AtomicU8::new(RETUNE_PENDING));
        assert!(reader.handle(ReaderCommand::Retune {
            tuning: next,
            ack: ack_tx,
            state,
        }));
        assert!(ack_rx.recv().unwrap().is_err());
        assert_eq!(reader.tuning, prev);
        assert!(!reader.live.failed.load(Ordering::Acquire));
        let sdr = reader
            .sdr
            .as_ref()
            .expect("handle kept after clean rollback");
        assert_eq!(sdr.freq_hz, prev.center_freq_hz as u32);
        assert_eq!(sdr.gain_tenth_db, gain_tenth_db(prev.gain_db));
    }

    #[test]
    fn retune_gain_only_drops_handle_when_gain_rollback_fails() {
        let prev = Tuning {
            center_freq_hz: 162_475_000,
            sample_rate_hz: SUPPORTED_SAMPLE_RATE_HZ,
            gain_db: 29.7,
        };
        let next = Tuning {
            center_freq_hz: 162_475_000,
            sample_rate_hz: SUPPORTED_SAMPLE_RATE_HZ,
            gain_db: 42.1,
        };
        let mut sdr = MockSdr::new(prev);
        // Pre-write reset Ok, post-write reset Err.
        sdr.reset_outcomes
            .extend([Ok(()), Err(anyhow!("reset failed"))]);
        // Forward gain write Ok, rollback gain write Err.
        sdr.gain_outcomes
            .extend([Ok(()), Err(anyhow!("rollback gain failed"))]);
        let mut reader = mock_reader(Some(sdr), prev);

        let (ack_tx, ack_rx) = std::sync::mpsc::sync_channel(1);
        let state = Arc::new(AtomicU8::new(RETUNE_PENDING));
        assert!(reader.handle(ReaderCommand::Retune {
            tuning: next,
            ack: ack_tx,
            state,
        }));
        assert!(ack_rx.recv().unwrap().is_err());
        assert_eq!(reader.tuning, prev);
        assert!(reader.sdr.is_none());
        assert!(reader.live.failed.load(Ordering::Acquire));
        assert!(!reader.live.settled.load(Ordering::Acquire));
        assert!(reader.disconnected_at_ms.is_some());
    }

    #[test]
    fn retune_cancelled_in_flight_rolls_hardware_back() {
        let prev = Tuning {
            center_freq_hz: 162_475_000,
            sample_rate_hz: SUPPORTED_SAMPLE_RATE_HZ,
            gain_db: 29.7,
        };
        let next = Tuning {
            center_freq_hz: 146_520_000,
            sample_rate_hz: SUPPORTED_SAMPLE_RATE_HZ,
            gain_db: 36.4,
        };
        let state = Arc::new(AtomicU8::new(RETUNE_PENDING));
        let mut sdr = MockSdr::new(prev);
        let state_in_cb = state.clone();
        // Simulate Dongle::realize timing out while USB I/O is in flight.
        sdr.on_gain_set = Some(Box::new(move || {
            let _ = state_in_cb.compare_exchange(
                RETUNE_PENDING,
                RETUNE_CANCELLED,
                Ordering::AcqRel,
                Ordering::Acquire,
            );
        }));
        let mut reader = mock_reader(Some(sdr), prev);

        let (ack_tx, ack_rx) = std::sync::mpsc::sync_channel(1);
        assert!(reader.handle(ReaderCommand::Retune {
            tuning: next,
            ack: ack_tx,
            state,
        }));
        // Ack sender dropped without committing Ok(()).
        assert!(ack_rx.try_recv().is_err());
        assert_eq!(reader.tuning, prev);
        let sdr = reader.sdr.as_ref().expect("rolled back cleanly");
        assert_eq!(sdr.freq_hz, prev.center_freq_hz as u32);
        assert_eq!(sdr.gain_tenth_db, gain_tenth_db(prev.gain_db));
    }

    #[test]
    fn apply_or_stage_handles_offline_reopened_and_failing_usb() {
        let alloc = Tuning {
            center_freq_hz: 118_700_000,
            sample_rate_hz: SUPPORTED_SAMPLE_RATE_HZ,
            gain_db: 32.8,
        };
        let default = Tuning {
            center_freq_hz: DEFAULT_CENTER_HZ,
            sample_rate_hz: SUPPORTED_SAMPLE_RATE_HZ,
            gain_db: 29.7,
        };

        // 1. Offline: stages default tuning for reopen.
        let mut offline = mock_reader(None, alloc);
        let (ack_tx, ack_rx) = std::sync::mpsc::sync_channel(1);
        assert!(offline.handle(ReaderCommand::ApplyOrStage {
            tuning: default,
            ack: ack_tx,
        }));
        assert!(ack_rx.recv().unwrap().is_ok());
        assert_eq!(offline.tuning, default);

        // 2. Online (e.g. reopened before command ran): retunes hardware live to default.
        let mut online = mock_reader(Some(MockSdr::new(alloc)), alloc);
        let (ack_tx, ack_rx) = std::sync::mpsc::sync_channel(1);
        assert!(online.handle(ReaderCommand::ApplyOrStage {
            tuning: default,
            ack: ack_tx,
        }));
        assert!(ack_rx.recv().unwrap().is_ok());
        assert_eq!(online.tuning, default);
        let sdr = online.sdr.as_ref().unwrap();
        assert_eq!(sdr.freq_hz, default.center_freq_hz as u32);
        assert_eq!(sdr.gain_tenth_db, gain_tenth_db(default.gain_db));

        // 3. Online but USB retune fails: drops handle and stages default for try_reopen.
        let mut failing_sdr = MockSdr::new(alloc);
        failing_sdr
            .freq_outcomes
            .push_back(Err(anyhow!("usb disconnected")));
        let mut failing = mock_reader(Some(failing_sdr), alloc);
        let (ack_tx, ack_rx) = std::sync::mpsc::sync_channel(1);
        assert!(failing.handle(ReaderCommand::ApplyOrStage {
            tuning: default,
            ack: ack_tx,
        }));
        assert!(ack_rx.recv().unwrap().is_err());
        assert!(failing.sdr.is_none());
        assert!(failing.live.failed.load(Ordering::Acquire));
        assert_eq!(failing.tuning, default);
    }

    #[test]
    fn retune_clears_previous_band_noise_floor_before_seeding_voice_taps() {
        let mut rx = crate::control::tests::state();
        let rate = 240_000;
        rx.tuning = Tuning {
            center_freq_hz: 146_730_000,
            sample_rate_hz: rate,
            gain_db: 32.8,
        };
        rx.band = "2m".into();
        rx.tune_epoch_id = 99;
        rx.noise_floor_dbfs = -61.0; // stale Airband floor from previous epoch
        rx.allocation = Some(pb::AllocationSpec {
            center_freq_hz: 146_730_000,
            band: rx.band.clone(),
            taps: vec![pb::TapSpec {
                tap_id: "w7ara".into(),
                watch_id: "w".into(),
                freq_hz: 146_760_000,
                bw_hz: 25_000,
                mode: pb::DemodMode::Nfm as i32,
                ..Default::default()
            }],
            ..Default::default()
        });
        let d = test_dongle(&rx);
        let start_ms = now_unix_ms() - 1_000;
        let epoch = lock(&d.ring)
            .begin_epoch(
                TuneParams {
                    center_freq_hz: 146_730_000,
                    sample_rate_hz: rate,
                    gain_db: 32.8,
                },
                start_ms,
                0,
            )
            .unwrap();
        let loud_2m_static = VirtualIq::new(rate, 91)
            .noise_floor_dbfs(-45.0)
            .next_cu8(rate as usize);
        lock(&d.ring)
            .push_samples(&loud_2m_static, start_ms)
            .unwrap();
        d.live.settled.store(true, Ordering::Release);
        d.live.epoch_id.store(epoch.epoch_id, Ordering::Release);
        let plane = Mutex::new(ControlPlane::new("node", "test", vec![rx]));

        // Tick 1 (not a PSD tick): epoch changed 1 -> epoch.epoch_id, so the stale -61 dBFS
        // Airband floor must be cleared rather than seeded into the new 2m voice taps.
        let emissions = d.tick(&plane);
        assert!(
            !lock(&plane)
                .receiver(&d.receiver_id)
                .unwrap()
                .noise_floor_dbfs
                .is_finite()
        );
        assert!(
            emissions.iter().all(|e| !matches!(
                e,
                Emission::Telemetry(item)
                    if matches!(item.as_ref(), pb::telemetry_item::Item::VoiceClip(_))
            )),
            "stale cross-band floor must not produce static clips"
        );
        assert!(
            emissions
                .iter()
                .all(|e| !matches!(e, Emission::HoldChange(h) if h.active)),
            "static must not assert a physical squelch hold"
        );
    }

    #[test]
    fn settled_transition_emits_status_immediately() {
        let rx = crate::control::tests::state();
        let d = test_dongle(&rx);
        let epoch = lock(&d.ring)
            .begin_epoch(
                TuneParams {
                    center_freq_hz: rx.tuning.center_freq_hz,
                    sample_rate_hz: rx.tuning.sample_rate_hz,
                    gain_db: rx.tuning.gain_db,
                },
                0,
                0,
            )
            .unwrap();
        d.live.epoch_id.store(epoch.epoch_id, Ordering::Release);
        d.live.settled.store(true, Ordering::Release);
        let plane = Mutex::new(ControlPlane::new("node", "test", vec![rx]));
        // First tick sees false -> true transition and emits ReceiverStatus immediately.
        let out = d.tick(&plane);
        assert!(
            out.iter()
                .any(|e| matches!(e, Emission::Status(s) if s.settled)),
            "false -> true settled transition must emit status immediately"
        );
        // Steady settled tick does NOT spam status.
        let steady = d.tick(&plane);
        assert!(
            steady.iter().all(|e| !matches!(e, Emission::Status(_))),
            "steady settled state emits no redundant status"
        );
        // Dropping settled (retune) emits unsettled status immediately.
        d.live.settled.store(false, Ordering::Release);
        let drop_out = d.tick(&plane);
        assert!(
            drop_out
                .iter()
                .any(|e| matches!(e, Emission::Status(s) if !s.settled)),
            "true -> false settled transition must emit status immediately"
        );
    }

    /// IQ for one retune: `transient_ms` of a loud front-end excursion, then the steady floor.
    fn retune_iq(rate: u32, seed: u64, transient_ms: usize, total_ms: usize) -> Vec<u8> {
        let per_ms = rate as usize / 1000;
        let mut cu8 = VirtualIq::new(rate, seed)
            .noise_floor_dbfs(-18.0)
            .next_cu8(per_ms * transient_ms);
        cu8.extend(
            VirtualIq::new(rate, seed + 1)
                .noise_floor_dbfs(-45.0)
                .next_cu8(per_ms * (total_ms - transient_ms)),
        );
        cu8
    }

    fn retune_to(reader: &mut Reader<MockSdr>, center_freq_hz: u64) {
        let (ack, rx) = std::sync::mpsc::sync_channel(1);
        reader.handle(ReaderCommand::Retune {
            tuning: Tuning {
                center_freq_hz,
                ..reader.tuning
            },
            ack,
            state: Arc::new(AtomicU8::new(RETUNE_PENDING)),
        });
        rx.recv().unwrap().unwrap();
    }

    #[test]
    fn settle_is_where_the_post_retune_excursion_ends() {
        let rate = 960_000;
        let mut meter = SettleMeter::default();
        meter.begin(rate);
        meter.feed(&retune_iq(rate, 3, 27, 250));
        assert_eq!(meter.history.len(), 1);
        assert!(meter.history[0].abs_diff(27) <= 1, "{:?}", meter.history);

        meter.begin(rate);
        meter.feed(&retune_iq(rate, 5, 0, 250));
        assert!(meter.history[1] <= 1, "{:?}", meter.history);

        let mut bursty = retune_iq(rate, 7, 0, 160);
        bursty.extend(retune_iq(rate, 9, 40, 90));
        meter.begin(rate);
        meter.feed(&bursty);
        meter.finish();
        assert_eq!(
            meter.history.len(),
            2,
            "an unsteady tail is not a measurement"
        );

        meter.begin(rate);
        meter.feed(&retune_iq(rate, 11, 10, 60));
        meter.begin(rate);
        assert_eq!(
            meter.history.len(),
            2,
            "too short a probe is not a measurement"
        );
    }

    #[test]
    fn reader_discards_its_measured_settle_and_signals_the_settle_edge() {
        let rate = 960_000;
        let initial = Tuning {
            sample_rate_hz: rate,
            ..crate::control::tests::state().tuning
        };
        let mut reader = mock_reader(Some(MockSdr::new(initial)), initial);
        let mut seed = 20;
        for k in 0..SETTLE_MIN_HISTORY as u64 {
            retune_to(&mut reader, 146_000_000 + k * 2_000_000);
            assert_eq!(
                reader.discard_bytes,
                settle_bytes(rate, MAX_SETTLE_MS),
                "no measurement yet"
            );
            seed += 2;
            reader.ingest(&retune_iq(rate, seed, 12, 400));
        }
        retune_to(&mut reader, 160_000_000);
        let measured = reader.live.settle_ms.load(Ordering::Acquire);
        assert!(
            (12..=12 + SETTLE_MARGIN_MS + 1).contains(&measured),
            "measured {measured} ms"
        );
        assert_eq!(reader.discard_bytes, settle_bytes(rate, measured));

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let live = reader.live.clone();
        let edge = || {
            runtime.block_on(async {
                tokio::time::timeout(Duration::from_millis(20), live.edge.notified())
                    .await
                    .is_ok()
            })
        };
        edge();
        let per_ms = rate as usize / 1000;
        reader.ingest(&retune_iq(rate, 40, 12, measured as usize - 1));
        assert!(!reader.live.settled.load(Ordering::Acquire));
        assert!(!edge(), "still settling");
        reader.ingest(
            &VirtualIq::new(rate, 41)
                .noise_floor_dbfs(-45.0)
                .next_cu8(per_ms * 5),
        );
        assert!(reader.live.settled.load(Ordering::Acquire));
        assert!(edge(), "the settle edge wakes the producer");
    }

    #[test]
    fn settle_edge_reports_status_without_a_tick() {
        let rx = crate::control::tests::state();
        let d = test_dongle(&rx);
        let epoch = lock(&d.ring)
            .begin_epoch(
                TuneParams {
                    center_freq_hz: rx.tuning.center_freq_hz,
                    sample_rate_hz: rx.tuning.sample_rate_hz,
                    gain_db: rx.tuning.gain_db,
                },
                0,
                0,
            )
            .unwrap();
        d.live.epoch_id.store(epoch.epoch_id, Ordering::Release);
        d.live.settle_ms.store(17, Ordering::Release);
        d.live.set_settled(true);
        let plane = Mutex::new(ControlPlane::new("node", "test", vec![rx]));
        assert!(matches!(d.on_edge(&plane).as_slice(),
            [Emission::Status(s)] if s.settled && s.settle_ms == 17));
        assert!(d.on_edge(&plane).is_empty(), "no edge, no status");
    }

    /// A dongle whose reader thread streams [`MockStream`] IQ, producing into a test uplink whose
    /// node events are stamped with their arrival time.
    struct LiveRig {
        dongle: Arc<Dongle>,
        plane: Arc<Mutex<ControlPlane>>,
        uplink: Uplink,
        events: Arc<Mutex<Vec<(Instant, pb::NodeEvent)>>>,
        tasks: Vec<tokio::task::JoinHandle<()>>,
    }

    const RIG_RATE: u32 = 960_000;
    const RIG_TRANSIENT_MS: usize = 8;

    fn cells(centers: &[u64], dwell_ms: u32) -> Vec<pb::SweepCellSpec> {
        centers
            .iter()
            .map(|&center| pb::SweepCellSpec {
                center_freq_hz: center,
                sample_rate_hz: RIG_RATE,
                fixed_gain_db: 29.7,
                dwell_ms,
                band: "airband".into(),
                taps: vec![pb::TapSpec {
                    tap_id: format!("w:{center}"),
                    watch_id: "w".into(),
                    freq_hz: center + 100_000,
                    bw_hz: 25_000,
                    mode: pb::DemodMode::Am as i32,
                    ..Default::default()
                }],
                ..Default::default()
            })
            .collect()
    }

    fn live_rig(sweep_cells: Vec<pb::SweepCellSpec>) -> LiveRig {
        let first = sweep_cells[0].clone();
        let mut rx = crate::control::tests::state();
        rx.tuning = Tuning {
            center_freq_hz: first.center_freq_hz,
            sample_rate_hz: RIG_RATE,
            gain_db: 29.7,
        };
        rx.band = first.band.clone();
        rx.allocation = Some(pb::AllocationSpec {
            allocation_id: "local-1".into(),
            receiver_id: rx.caps.receiver_id.clone(),
            center_freq_hz: first.center_freq_hz,
            sample_rate_hz: RIG_RATE,
            fixed_gain_db: 29.7,
            band: first.band.clone(),
            taps: first.taps.clone(),
            sweep_cells,
            ..Default::default()
        });
        let (tx, commands) = channel();
        let mut dongle = test_dongle(&rx);
        dongle.commands = Mutex::new(tx);
        dongle.ring = Arc::new(Mutex::new(TuneEpochRing::new(
            BandPolicy::default_rx_only(),
            16_000_000,
        )));
        let mut sdr = MockSdr::new(rx.tuning);
        sdr.stream = Some(MockStream::new(RIG_RATE, RIG_TRANSIENT_MS));
        let mut reader = mock_reader(Some(sdr), rx.tuning);
        reader.ring = dongle.ring.clone();
        reader.live = dongle.live.clone();
        reader.begin_settle(RIG_RATE);
        std::thread::spawn(move || reader.run(&commands, |_| {}));
        let dongle = Arc::new(dongle);
        let plane = Arc::new(Mutex::new(ControlPlane::new("node", "test", vec![rx])));
        let uplink = Uplink::new();
        let (event_tx, mut event_rx) = tokio::sync::mpsc::channel(4_096);
        uplink.attach(event_tx);
        let events = Arc::new(Mutex::new(Vec::new()));
        let log = events.clone();
        let tasks = vec![
            tokio::spawn(async move {
                while let Some(event) = event_rx.recv().await {
                    lock(&log).push((Instant::now(), event));
                }
            }),
            tokio::spawn(dongle.clone().produce(plane.clone(), uplink.clone())),
        ];
        LiveRig {
            dongle,
            plane,
            uplink,
            events,
            tasks,
        }
    }

    impl LiveRig {
        async fn run_until(&self, done: impl Fn(&ReceiverState) -> bool) {
            let deadline = Instant::now() + Duration::from_secs(40);
            while !lock(&self.plane)
                .receiver(&self.dongle.receiver_id)
                .is_some_and(&done)
            {
                assert!(Instant::now() < deadline, "rig timed out");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }

        fn statuses(&self) -> Vec<(Instant, pb::ReceiverStatus)> {
            lock(&self.events)
                .iter()
                .filter_map(|(at, e)| match &e.payload {
                    Some(pb::node_event::Payload::Status(s)) => Some((*at, s.clone())),
                    _ => None,
                })
                .collect()
        }

        /// `(center_freq_hz, ts_unix_ms)` of every PSD tile, in emission order.
        fn psd_tiles(&self) -> Vec<(u64, i64)> {
            let mut tiles = Vec::new();
            while let Some(batch) = self.uplink.next_batch("node", 256) {
                tiles.extend(batch.items.iter().filter_map(|i| match &i.item {
                    Some(pb::telemetry_item::Item::PsdTile(t)) => {
                        Some((t.center_freq_hz, t.ts_unix_ms))
                    }
                    _ => None,
                }));
                self.uplink.ack(&pb::TelemetryAck {
                    batch_seq: batch.batch_seq,
                    ..Default::default()
                });
            }
            tiles
        }

        fn stop(&self) {
            for task in &self.tasks {
                task.abort();
            }
        }
    }

    /// A dongle streaming through the production reader and producer, whose reader reopens it
    /// from `replacements` in order (empty: unplugged). Returns the rig and when each reopen ran.
    fn watchdog_rig(
        first: MockSdr,
        replacements: Vec<MockSdr>,
    ) -> (LiveRig, Arc<Mutex<Vec<Instant>>>) {
        let mut rx = crate::control::tests::state();
        rx.tuning.sample_rate_hz = WATCHDOG_RATE;
        let (tx, commands) = channel();
        let mut dongle = test_dongle(&rx);
        dongle.commands = Mutex::new(tx);
        let mut reader = mock_reader(Some(first), rx.tuning);
        reader.ring = dongle.ring.clone();
        reader.live = dongle.live.clone();
        reader.begin_settle(WATCHDOG_RATE);
        let opens = Arc::new(Mutex::new(Vec::new()));
        let script = Arc::new(Mutex::new(std::collections::VecDeque::from(replacements)));
        let log = opens.clone();
        std::thread::spawn(move || {
            reader.run(&commands, |r| {
                lock(&log).push(Instant::now());
                r.reopen_with(|_| lock(&script).pop_front().context("unplugged"));
            });
        });
        let dongle = Arc::new(dongle);
        let plane = Arc::new(Mutex::new(ControlPlane::new("node", "test", vec![rx])));
        let uplink = Uplink::new();
        let (event_tx, mut event_rx) = tokio::sync::mpsc::channel(4_096);
        uplink.attach(event_tx);
        let events = Arc::new(Mutex::new(Vec::new()));
        let log = events.clone();
        let tasks = vec![
            tokio::spawn(async move {
                while let Some(event) = event_rx.recv().await {
                    lock(&log).push((Instant::now(), event));
                }
            }),
            tokio::spawn(dongle.clone().produce(plane.clone(), uplink.clone())),
        ];
        let rig = LiveRig {
            dongle,
            plane,
            uplink,
            events,
            tasks,
        };
        (rig, opens)
    }

    /// The watchdog rigs stream slowly so four of them beside the rest of the suite stay cheap.
    const WATCHDOG_RATE: u32 = 240_000;

    fn streaming_sdr() -> MockSdr {
        let mut sdr = MockSdr::new(Tuning {
            center_freq_hz: 162_475_000,
            sample_rate_hz: WATCHDOG_RATE,
            gain_db: 29.7,
        });
        sdr.stream = Some(MockStream::new(WATCHDOG_RATE, RIG_TRANSIENT_MS));
        sdr
    }

    /// A dongle that wedges after streaming for a while is marked failed within the stall
    /// timeout, reopened, and reported healthy only once a reopened handle delivers fresh
    /// samples: the first replacement is just as wedged, the second one streams.
    async fn a_wedged_dongle_recovers(fault: Fault) {
        let wedged_at = Arc::new(Mutex::new(None));
        let mut first = streaming_sdr();
        first.fault = Some((40, fault, wedged_at.clone()));
        let mut still_wedged = streaming_sdr();
        still_wedged.fault = Some((0, fault, Arc::new(Mutex::new(None))));
        let (rig, opens) = watchdog_rig(first, vec![still_wedged, streaming_sdr()]);
        rig.run_until(|rx| rx.hardware_failed).await;
        rig.run_until(|rx| !rx.hardware_failed && rx.settled).await;
        rig.stop();
        let wedged_at = lock(&wedged_at).expect("the fault fired");
        let opens = lock(&opens).clone();
        let statuses = rig.statuses();
        let failed_at = statuses
            .iter()
            .find(|(_, s)| s.hardware_failed)
            .map(|(at, _)| *at)
            .expect("a failed status went out");
        let recovered_at = statuses
            .iter()
            .find(|(at, s)| *at > failed_at && !s.hardware_failed)
            .map(|(at, _)| *at)
            .expect("a recovered status went out");
        assert!(
            failed_at - wedged_at <= STALL_TIMEOUT + Duration::from_millis(1_500),
            "{fault:?}: failed {:?} after the fault",
            failed_at - wedged_at
        );
        assert!(
            recovered_at - wedged_at <= Duration::from_secs(30),
            "{fault:?}: recovered {:?} after the fault",
            recovered_at - wedged_at
        );
        assert_eq!(opens.len(), 2, "{fault:?}: reopens {opens:?}");
        assert!(
            recovered_at > opens[1],
            "{fault:?}: recovery reported before the working handle was opened"
        );
        assert!(
            !statuses
                .iter()
                .any(|(at, s)| *at > failed_at && *at < opens[1] && !s.hardware_failed),
            "{fault:?}: the still-wedged handle was reported healthy: {statuses:?}"
        );
    }

    /// A dongle on the air: NOAA carriers at 162.400 and 162.550 MHz (those inside the sampled
    /// span), read through one crystal `clock_ppm` fast that drives both the LO and the ADC, less
    /// whatever correction is applied.
    struct MockRadio {
        clock_ppm: f64,
        ppm: i32,
        freq_hz: u32,
        rate_hz: u32,
        samples: u64,
        seed: u64,
    }

    impl MockRadio {
        fn new(clock_ppm: f64) -> Self {
            Self {
                clock_ppm,
                ppm: 0,
                freq_hz: 162_475_000,
                rate_hz: 240_000,
                samples: 0,
                seed: 0x9E37_79B9_7F4A_7C15,
            }
        }
    }

    impl SdrIo for MockRadio {
        fn nearest_gain(&self, tenths: i32) -> i32 {
            tenths
        }
        fn set_sample_rate(&mut self, rate_hz: u32) -> anyhow::Result<()> {
            self.rate_hz = rate_hz;
            Ok(())
        }
        fn set_direct_sampling(&mut self, _mode: u32) -> anyhow::Result<()> {
            Ok(())
        }
        fn set_center_freq(&mut self, freq_hz: u32) -> anyhow::Result<()> {
            self.freq_hz = freq_hz;
            Ok(())
        }
        fn set_gain_manual(&mut self, gain_tenth_db: i32) -> anyhow::Result<i32> {
            Ok(gain_tenth_db)
        }
        fn set_freq_correction(&mut self, ppm: i32) -> anyhow::Result<()> {
            self.ppm = ppm;
            Ok(())
        }
        fn set_tuner_bandwidth(&mut self, _bw_hz: u32) -> anyhow::Result<()> {
            Ok(())
        }
        fn set_agc_mode(&mut self, _enabled: bool) -> anyhow::Result<()> {
            Ok(())
        }
        fn set_bias_tee(&mut self, _enabled: bool) -> anyhow::Result<()> {
            Ok(())
        }
        fn reset_buffer(&mut self) -> anyhow::Result<()> {
            Ok(())
        }
        fn read_sync(&mut self, buf: &mut [u8]) -> anyhow::Result<usize> {
            use std::f64::consts::TAU;
            let k = 1.0 + (self.clock_ppm - f64::from(self.ppm)) * 1e-6;
            let fs = f64::from(self.rate_hz) * k;
            let lo = f64::from(self.freq_hz) * k;
            let n = (buf.len() / 2).min(self.rate_hz as usize / 50);
            for pair in buf[..n * 2].as_chunks_mut::<2>().0 {
                let t = self.samples as f64 / fs;
                self.samples += 1;
                let (mut re, mut im) = (0.0, 0.0);
                for rf in [162_400_000.0, 162_550_000.0] {
                    if (rf - lo).abs() >= fs / 2.0 {
                        continue;
                    }
                    let ph = TAU * (rf - lo) * t;
                    re += 0.2 * ph.cos();
                    im += 0.2 * ph.sin();
                }
                for v in [&mut re, &mut im] {
                    self.seed ^= self.seed << 13;
                    self.seed ^= self.seed >> 7;
                    self.seed ^= self.seed << 17;
                    *v += ((self.seed >> 11) as f64 / (1u64 << 53) as f64 - 0.5) * 0.05;
                }
                pair[0] = (re * 127.5 + 127.5).round().clamp(0.0, 255.0) as u8;
                pair[1] = (im * 127.5 + 127.5).round().clamp(0.0, 255.0) as u8;
            }
            Ok(n * 2)
        }
    }

    /// The reader's reopen path surveys the dongle, applies the correction that cancels its
    /// crystal error, keeps it through the restore, and a replug with a fresh handle lands on the
    /// same correction.
    #[test]
    fn a_reopened_dongle_is_calibrated_and_keeps_its_correction() {
        for clock_ppm in [3.2f64, -2.1] {
            let tuning = Tuning {
                center_freq_hz: 162_475_000,
                sample_rate_hz: 240_000,
                gain_db: 29.7,
            };
            let mut reader = reader_of::<MockRadio>(None, tuning);
            let mut caps = crate::control::tests::caps();
            caps.freq_min_hz = 162_000_000;
            caps.freq_max_hz = 163_000_000;
            caps.supported_sample_rates_hz = vec![240_000];
            reader.survey_caps = caps;
            let expected = clock_ppm.round() as i32;
            for plug in ["first plug", "replug"] {
                reader.reopen_with(|_| Ok(MockRadio::new(clock_ppm)));
                let report = lock(&reader.live.survey)
                    .take()
                    .expect("the reopen surveyed the dongle");
                assert_eq!(
                    report.ppm_correction,
                    Some(expected),
                    "{plug}, crystal {clock_ppm:+} ppm: {:?}",
                    report.ppm_estimate
                );
                let applied = reader.sdr.as_ref().map(|r| r.ppm);
                assert_eq!(applied, Some(expected), "{plug}: correction reverted");
                assert_eq!(reader.settings.ppm, expected, "{plug}");
                assert_eq!(reader.tuning.center_freq_hz, tuning.center_freq_hz);
                reader.sdr = None;
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_dongle_returning_zero_byte_reads_recovers_within_30_s() {
        a_wedged_dongle_recovers(Fault::Empty).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_dongle_whose_reads_block_recovers_within_30_s() {
        a_wedged_dongle_recovers(Fault::Blocked).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_dongle_streaming_frozen_samples_recovers_within_30_s() {
        a_wedged_dongle_recovers(Fault::Frozen).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_dongle_repeating_one_block_recovers_within_30_s() {
        a_wedged_dongle_recovers(Fault::Repeated).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn survey_cells_step_on_the_dwell_clock_each_with_its_own_psd() {
        let centers = [
            118_000_000,
            120_000_000,
            122_000_000,
            124_000_000,
            126_000_000,
        ];
        let n = centers.len() as u64;
        let rig = live_rig(cells(&centers, 120));
        // One cell past three cycles, so the third cycle's emissions have all been forwarded.
        rig.run_until(|rx| rx.sweep_cells_completed > 3 * n).await;
        rig.stop();
        let statuses = rig.statuses();
        let tiles = rig.psd_tiles();
        let rx = lock(&rig.plane)
            .receiver(&rig.dongle.receiver_id)
            .cloned()
            .unwrap();

        assert!(tiles.len() as u64 >= 3 * n, "{tiles:?}");
        for (k, (center, _)) in tiles.iter().enumerate() {
            assert_eq!(*center, centers[k % centers.len()], "{tiles:?}");
        }
        let cycles: Vec<_> = statuses
            .iter()
            .map(|(_, s)| s)
            .filter(|s| s.sweep_cycle_cells == n as u32 && s.sweep_cells_completed >= 2 * n)
            .collect();
        assert!(!cycles.is_empty(), "{statuses:?}");
        for cycle in cycles {
            let last = (cycle.sweep_cells_completed - 1) as usize;
            let observed_ms = tiles[last].1 - tiles[last - n as usize].1;
            assert!(
                (i64::from(cycle.sweep_cycle_ms) - observed_ms).abs() <= 20,
                "node reports {} ms, the cycle's tiles span {observed_ms} ms",
                cycle.sweep_cycle_ms
            );
        }
        let fastest_cell_ms = tiles.windows(2).map(|w| w[1].1 - w[0].1).min().unwrap();
        // A 120 ms dwell cell finishes well below the 1 s legacy tick even on contended CI debug runners.
        assert!(
            fastest_cell_ms < 900,
            "no cell took under {fastest_cell_ms} ms; a 1 s tick paces the sweep"
        );
        assert!(
            statuses.len() as u64 <= 2 + 2 * rx.sweep_cells_completed / n,
            "a survey sweep reports per cycle, not per cell: {} statuses",
            statuses.len()
        );
        assert!(
            (RIG_TRANSIENT_MS as u32..=RIG_TRANSIENT_MS as u32 + SETTLE_MARGIN_MS + 2)
                .contains(&rx.settle_ms),
            "measured settle {} ms",
            rx.settle_ms
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn hop_windows_step_on_the_node_and_report_each_settle_at_once() {
        let centers = [119_000_000, 127_000_000];
        let rig = live_rig(cells(&centers, SURVEY_CELL_MS));
        rig.run_until(|rx| rx.sweep_cells_completed >= 6).await;
        let statuses = rig.statuses();
        let rx = lock(&rig.plane)
            .receiver(&rig.dongle.receiver_id)
            .cloned()
            .unwrap();
        rig.stop();

        let current = rx.allocation.as_ref().unwrap();
        assert_eq!(current.center_freq_hz, rx.tuning.center_freq_hz);
        assert!(
            current
                .taps
                .iter()
                .all(|t| t.freq_hz == rx.tuning.center_freq_hz + 100_000),
            "the taps follow the hop window"
        );
        let mut gaps = Vec::new();
        for pair in statuses.windows(2) {
            let ((left_at, left), (right_at, right)) = (&pair[0], &pair[1]);
            if !left.settled && right.settled && left.center_freq_hz == right.center_freq_hz {
                gaps.push((left.center_freq_hz, right_at.duration_since(*left_at)));
            }
        }
        assert!(gaps.len() >= 5, "{gaps:?}");
        let measured = &gaps[SETTLE_MIN_HISTORY..];
        assert!(
            measured
                .iter()
                .all(|(_, gap)| *gap < Duration::from_millis(150)),
            "unsettled per hop once settle is measured: {measured:?}"
        );
    }

    /// A dongle whose dwell on cell 0 of a node-local allocation is over, with `iq` in that
    /// cell's epoch, and a reader that fails the retunes `fails` marks and logs every tuning
    /// asked of it.
    struct StepRig {
        dongle: Dongle,
        plane: Mutex<ControlPlane>,
        retunes: Arc<Mutex<Vec<Tuning>>>,
    }

    fn step_rig(sweep_cells: Vec<pb::SweepCellSpec>, iq: &[u8], fails: &[bool]) -> StepRig {
        let first = sweep_cells[0].clone();
        let mut rx = crate::control::tests::state();
        rx.tuning = Tuning {
            center_freq_hz: first.center_freq_hz,
            sample_rate_hz: RIG_RATE,
            gain_db: first.fixed_gain_db,
        };
        rx.band = first.band.clone();
        rx.allocation = Some(pb::AllocationSpec {
            allocation_id: "local-1".into(),
            receiver_id: rx.caps.receiver_id.clone(),
            center_freq_hz: first.center_freq_hz,
            sample_rate_hz: RIG_RATE,
            fixed_gain_db: first.fixed_gain_db,
            band: first.band.clone(),
            taps: first.taps.clone(),
            sweep_cells,
            ..Default::default()
        });
        let (tx, commands) = channel();
        let mut dongle = test_dongle(&rx);
        dongle.commands = Mutex::new(tx);
        dongle.ring = Arc::new(Mutex::new(TuneEpochRing::new(
            BandPolicy::default_rx_only(),
            40_000_000,
        )));
        let retunes = Arc::new(Mutex::new(Vec::new()));
        let log = retunes.clone();
        let mut fails: std::collections::VecDeque<bool> = fails.iter().copied().collect();
        let live = dongle.live.clone();
        std::thread::spawn(move || {
            while let Ok(command) = commands.recv() {
                if let ReaderCommand::Retune { tuning, ack, .. } = command {
                    lock(&log).push(tuning);
                    let result = if fails.pop_front().unwrap_or(false) {
                        // Rolled back: the old tuning keeps streaming.
                        live.set_settled(true);
                        Err(anyhow!("usb write failed"))
                    } else {
                        Ok(())
                    };
                    let _ = ack.send(result);
                }
            }
        });
        let t0 = now_unix_ms() - (iq.len() / 2) as i64 * 1000 / i64::from(RIG_RATE);
        let epoch = lock(&dongle.ring)
            .begin_epoch(
                TuneParams {
                    center_freq_hz: rx.tuning.center_freq_hz,
                    sample_rate_hz: RIG_RATE,
                    gain_db: rx.tuning.gain_db,
                },
                t0,
                0,
            )
            .unwrap();
        lock(&dongle.ring).push_samples(iq, t0).unwrap();
        dongle
            .live
            .epoch_id
            .store(epoch.epoch_id, Ordering::Release);
        dongle.live.settled.store(true, Ordering::Release);
        *lock(&dongle.last_autogain_ms) = now_unix_ms();
        let plane = Mutex::new(ControlPlane::new("node", "test", vec![rx]));
        {
            let mut guard = lock(&plane);
            let rx = guard.receiver_mut(&dongle.receiver_id).unwrap();
            dongle.sync_live(rx);
            lock(&dongle.sweep).arm(rx, Instant::now(), Duration::from_secs(3_600));
        }
        StepRig {
            dongle,
            plane,
            retunes,
        }
    }

    impl StepRig {
        fn rx(&self) -> ReceiverState {
            lock(&self.plane)
                .receiver(&self.dongle.receiver_id)
                .cloned()
                .unwrap()
        }

        /// Steps once the current dwell has ended, as the producer would.
        fn step_due(&self) -> Vec<Emission> {
            lock(&self.dongle.sweep).deadline = Some(Instant::now());
            self.dongle.step(&self.plane)
        }
    }

    fn psd_tiles_of(out: &[Emission]) -> Vec<u64> {
        out.iter()
            .filter_map(|e| match e {
                Emission::Telemetry(item) => match item.as_ref() {
                    pb::telemetry_item::Item::PsdTile(t) => Some(t.center_freq_hz),
                    _ => None,
                },
                _ => None,
            })
            .collect()
    }

    fn survey_cells(centers: &[u64]) -> Vec<pb::SweepCellSpec> {
        let mut cells = cells(centers, 140);
        for cell in &mut cells {
            cell.taps.clear();
        }
        cells
    }

    fn noise(samples: usize) -> Vec<u8> {
        VirtualIq::new(RIG_RATE, 5)
            .noise_floor_dbfs(-45.0)
            .next_cu8(samples)
    }

    #[test]
    fn a_failed_retune_neither_leaves_nor_counts_the_cell() {
        let centers = [118_000_000, 120_000_000];
        let rig = step_rig(
            survey_cells(&centers),
            &noise(RIG_RATE as usize / 5),
            &[true, true],
        );

        let failed: Vec<_> = (0..2).flat_map(|_| rig.step_due()).collect();
        let rx = rig.rx();
        assert_eq!(lock(&rig.retunes).len(), 2);
        assert_eq!(rx.tuning.center_freq_hz, centers[0]);
        assert_eq!(
            (rx.sweep_cells_completed, rx.sweep_cycle_cells),
            (0, 0),
            "no cell was left, so none was visited"
        );
        assert_eq!(lock(&rig.dongle.sweep).cell_index, 0);
        assert!(
            !psd_tiles_of(&failed).is_empty(),
            "the cell's PSD still goes out"
        );

        rig.step_due();
        let rx = rig.rx();
        assert_eq!(rx.tuning.center_freq_hz, centers[1]);
        assert_eq!(rx.sweep_cells_completed, 1);
    }

    #[test]
    fn a_cell_without_enough_iq_for_its_psd_stays_until_it_has_one() {
        let centers = [118_000_000, 120_000_000];
        let short = MIN_CELL_PSD_SAMPLES / 4;
        let rig = step_rig(survey_cells(&centers), &noise(short), &[]);

        let early = rig.dongle.step(&rig.plane);
        let rx = rig.rx();
        assert!(psd_tiles_of(&early).is_empty());
        assert!(lock(&rig.retunes).is_empty(), "left a cell with no PSD");
        assert_eq!(
            (rx.tuning.center_freq_hz, rx.sweep_cells_completed),
            (centers[0], 0)
        );
        assert!(
            lock(&rig.dongle.sweep)
                .deadline
                .is_some_and(|at| at > Instant::now()),
            "the cell keeps dwelling"
        );

        lock(&rig.dongle.ring)
            .push_samples(&noise(MIN_CELL_PSD_SAMPLES), now_unix_ms())
            .unwrap();
        let later = rig.step_due();
        let rx = rig.rx();
        assert_eq!(psd_tiles_of(&later), vec![centers[0]]);
        assert_eq!(
            (rx.tuning.center_freq_hz, rx.sweep_cells_completed),
            (centers[1], 1)
        );
    }

    #[test]
    fn a_hold_opened_at_the_dwell_deadline_keeps_the_receiver_on_its_window() {
        // Two full hop windows, and nine fast ones: every window runs its taps either way.
        for (windows, dwell_ms) in [(2, SURVEY_CELL_MS), (9, 140)] {
            let centers: Vec<u64> = (0..windows).map(|k| 146_000_000 + k * 2_000_000).collect();
            let mut cells = cells(&centers, dwell_ms);
            for cell in &mut cells {
                cell.band = "2m".into();
                cell.taps[0].mode = pb::DemodMode::Nfm as i32;
            }
            let keyed = VirtualIq::new(RIG_RATE, 7)
                .tone(100_000.0, -25.0)
                .next_cu8(RIG_RATE as usize / 2);
            let rig = step_rig(cells, &keyed, &[]);

            let out = rig.dongle.step(&rig.plane);
            let holds: Vec<_> = out
                .iter()
                .filter_map(|e| match e {
                    Emission::HoldChange(h) if h.active => Some(h.center_freq_hz),
                    _ => None,
                })
                .collect();
            let rx = rig.rx();
            assert_eq!(holds, vec![centers[0]], "{windows} windows");
            assert!(lock(&rig.retunes).is_empty(), "{windows} windows");
            assert_eq!(
                (rx.tuning.center_freq_hz, rx.sweep_cells_completed),
                (centers[0], 0),
                "{windows} windows"
            );
        }
    }

    fn hits_near(out: &[Emission], freq_hz: u64) -> Vec<pb::RfHitEvent> {
        out.iter()
            .filter_map(|e| match e {
                Emission::Telemetry(item) => match item.as_ref() {
                    pb::telemetry_item::Item::RfHit(h) if h.freq_hz.abs_diff(freq_hz) <= 5_000 => {
                        Some(h.clone())
                    }
                    _ => None,
                },
                _ => None,
            })
            .collect()
    }

    /// A transmission keyed across the dwell deadline holds the receiver on its window, and is
    /// one hit once it ends, not a first part cut off at the deadline and a continuation.
    #[test]
    fn a_transmission_held_across_the_dwell_deadline_is_one_hit() {
        let centers = [146_000_000u64, 148_000_000];
        let mut cells = cells(&centers, SURVEY_CELL_MS);
        for cell in &mut cells {
            cell.band = "2m".into();
            cell.taps[0].mode = pb::DemodMode::Nfm as i32;
        }
        let tone_hz = centers[0] + 100_000;
        let keyed = |seed, secs: f64| {
            VirtualIq::new(RIG_RATE, seed)
                .noise_floor_dbfs(-45.0)
                .tone(100_000.0, -25.0)
                .next_cu8((f64::from(RIG_RATE) * secs) as usize)
        };
        let rig = step_rig(cells, &keyed(7, 0.5), &[]);
        let t_end = {
            let ring = lock(&rig.dongle.ring);
            let epoch = ring.current_epoch().unwrap();
            epoch.start_unix_ms + (epoch.end_seq - epoch.start_seq) as i64 * 1_000 / 960_000
        };

        let mut out = rig.dongle.step(&rig.plane);
        assert!(lock(&rig.retunes).is_empty(), "the hold keeps the window");
        let mut more = keyed(8, 0.3);
        more.extend(noise(RIG_RATE as usize * 6 / 10));
        lock(&rig.dongle.ring).push_samples(&more, t_end).unwrap();
        for _ in 0..20 {
            out.extend(rig.dongle.tick(&rig.plane));
            out.extend(rig.step_due());
            if !lock(&rig.retunes).is_empty() {
                break;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        assert!(!lock(&rig.retunes).is_empty(), "the window was left");
        let hits = hits_near(&out, tone_hz);
        assert_eq!(hits.len(), 1, "{hits:?}");
        assert!(hits[0].duration_ms.abs_diff(800) <= 80, "{hits:?}");
    }

    /// A fast hop cell holding only a NOAA channel stays on its window until its periodic clip
    /// is cut, then moves on; the clip's time carries to the cell's next visit, which leaves at
    /// once until the next clip is due.
    #[test]
    fn a_fast_hop_cell_stays_for_its_noaa_clip_once_a_minute() {
        let centers = [162_450_000u64, 146_000_000];
        let mut cells = cells(&centers, 140);
        cells[0].band = "noaa".into();
        cells[0].taps[0] = pb::TapSpec {
            tap_id: "noaa-162550".into(),
            watch_id: "w".into(),
            freq_hz: NOAA_CHANNEL_HZ,
            bw_hz: 25_000,
            mode: pb::DemodMode::Nfm as i32,
            ..Default::default()
        };
        let rig = step_rig(cells, &noise(RIG_RATE as usize / 5), &[]);
        let clips = |out: &[Emission]| {
            out.iter()
                .filter(|e| {
                    matches!(e, Emission::Telemetry(item)
                        if matches!(item.as_ref(), pb::telemetry_item::Item::VoiceClip(_)))
                })
                .count()
        };

        let first = rig.step_due();
        let on_noaa = rig.rx();
        assert!(lock(&rig.retunes).is_empty(), "left before its NOAA clip");
        assert_eq!(clips(&first), 0);
        for tap in &mut lock(&rig.dongle.taps).periodic {
            tap.armed_at_ms -= PERIODIC_FIRST_DELAY_MS;
        }
        let cut = rig.step_due();
        assert_eq!(clips(&cut), 1);
        assert_eq!(lock(&rig.retunes).len(), 1, "left once the clip was cut");

        let mut next_cell = rig.rx();
        next_cell.tune_epoch_id += 1;
        rig.dongle.run_taps(&next_cell, now_unix_ms(), None);
        let mut revisit = on_noaa;
        revisit.tune_epoch_id += 2;
        rig.dongle.run_taps(&revisit, now_unix_ms(), None);
        assert_eq!(lock(&rig.dongle.taps).periodic.len(), 1);
        assert!(
            !rig.dongle.periodic_clip_pending(now_unix_ms()),
            "the next visit's clip is a minute away"
        );
    }

    /// A sweep that starts on the tuning a continuous allocation left behind keeps its epoch, and
    /// that allocation's PSD already consumed the epoch's IQ. The first cell waits for IQ of its
    /// own before it is counted.
    #[test]
    fn a_new_sweep_counts_its_first_cell_only_with_its_own_psd() {
        let centers = [118_000_000, 120_000_000];
        let rig = step_rig(survey_cells(&centers), &noise(RIG_RATE as usize / 5), &[]);
        {
            let ring = lock(&rig.dongle.ring);
            let epoch = ring.current_epoch().unwrap();
            *lock(&rig.dongle.psd_cursor) = Some((epoch.epoch_id, epoch.end_seq));
        }

        let early = rig.step_due();
        let rx = rig.rx();
        assert!(psd_tiles_of(&early).is_empty());
        assert!(
            lock(&rig.retunes).is_empty(),
            "left a cell with no PSD of its own"
        );
        assert_eq!(
            (rx.tuning.center_freq_hz, rx.sweep_cells_completed),
            (centers[0], 0)
        );

        lock(&rig.dongle.ring)
            .push_samples(&noise(MIN_CELL_PSD_SAMPLES), now_unix_ms())
            .unwrap();
        let later = rig.step_due();
        assert_eq!(psd_tiles_of(&later), vec![centers[0]]);
        assert_eq!(rig.rx().sweep_cells_completed, 1);
    }

    #[test]
    fn a_cell_asking_for_zero_gain_is_tuned_at_zero_gain() {
        let centers = [88_500_000, 98_500_000];
        let mut cells = survey_cells(&centers);
        cells[1].fixed_gain_db = 0.0;
        let rig = step_rig(cells, &noise(RIG_RATE as usize / 5), &[]);
        rig.step_due();
        let retunes = lock(&rig.retunes).clone();
        assert_eq!(retunes.len(), 1);
        assert_eq!(retunes[0].center_freq_hz, centers[1]);
        assert_eq!(retunes[0].gain_db, 0.0);
        assert_eq!(rig.rx().tuning.gain_db, 0.0);
    }

    #[test]
    fn a_burst_across_a_live_psd_window_boundary_is_one_hit() {
        let rate = 960_000u32;
        let mut rx = crate::control::tests::state();
        rx.tuning.sample_rate_hz = rate;
        let center = rx.tuning.center_freq_hz;
        let d = test_dongle(&rx);
        *lock(&d.ring) = TuneEpochRing::new(BandPolicy::default_rx_only(), 40_000_000);
        let quiet = |seed, secs: f64| {
            VirtualIq::new(rate, seed)
                .noise_floor_dbfs(-50.0)
                .next_cu8((f64::from(rate) * secs) as usize)
        };
        let burst = |seed, secs: f64| {
            VirtualIq::new(rate, seed)
                .noise_floor_dbfs(-50.0)
                .tone(244_500.0, -28.0)
                .next_cu8((f64::from(rate) * secs) as usize)
        };
        let t0 = now_unix_ms() - 10_000;
        let epoch = lock(&d.ring)
            .begin_epoch(
                TuneParams {
                    center_freq_hz: center,
                    sample_rate_hz: rate,
                    gain_db: rx.tuning.gain_db,
                },
                t0,
                0,
            )
            .unwrap();
        d.live.epoch_id.store(epoch.epoch_id, Ordering::Release);
        d.live.settled.store(true, Ordering::Release);
        *lock(&d.last_autogain_ms) = now_unix_ms();
        let plane = Mutex::new(ControlPlane::new("node", "test", vec![rx]));
        let mut first = quiet(1, 4.9);
        first.extend(burst(2, 0.1));
        lock(&d.ring).push_samples(&first, t0).unwrap();
        let mut out = d.tick(&plane);
        let mut second = burst(3, 0.1);
        second.extend(quiet(4, 4.9));
        lock(&d.ring).push_samples(&second, t0 + 5_000).unwrap();
        out.extend(d.tick(&plane));
        let hits: Vec<_> = out
            .iter()
            .filter_map(|e| match e {
                Emission::Telemetry(item) => match item.as_ref() {
                    pb::telemetry_item::Item::RfHit(h)
                        if h.freq_hz.abs_diff(center + 244_500) <= 2_000 =>
                    {
                        Some(h)
                    }
                    _ => None,
                },
                _ => None,
            })
            .collect();
        assert_eq!(hits.len(), 1, "{hits:?}");
        let start = hits[0].ts_unix_ms - t0;
        assert!((start - 4_900).abs() <= 60, "starts at {start} ms");
        assert!(hits[0].duration_ms.abs_diff(200) <= 60, "{hits:?}");
    }

    /// Replaces the rig dongle's reader with one that records every retune and acks it.
    fn record_retunes(d: &mut Dongle) -> Arc<Mutex<Vec<Tuning>>> {
        let (tx, commands) = channel();
        d.commands = Mutex::new(tx);
        let retunes = Arc::new(Mutex::new(Vec::new()));
        let log = retunes.clone();
        std::thread::spawn(move || {
            while let Ok(command) = commands.recv() {
                if let ReaderCommand::Retune { tuning, ack, .. } = command {
                    lock(&log).push(tuning);
                    let _ = ack.send(Ok(()));
                }
            }
        });
        retunes
    }

    #[test]
    fn a_reader_settled_off_the_plane_tuning_is_retuned_to_it() {
        let (mut d, plane, t0) = live_tick_rig(2);
        let retunes = record_retunes(&mut d);
        lock(&d.ring).push_samples(&quiet_iq(1, 1.0), t0).unwrap();
        let wanted = {
            let mut guard = lock(&plane);
            let rx = guard.receiver_mut(&d.receiver_id).unwrap();
            rx.tuning.center_freq_hz += 1_000_000;
            rx.tuning
        };
        d.tick(&plane);
        assert!(!lock(&plane).receiver(&d.receiver_id).unwrap().settled);
        assert!(
            lock(&retunes).is_empty(),
            "no retune before the grace period"
        );
        *lock(&d.stuck_since) = Some(Instant::now() - STUCK_RETUNE_AFTER - Duration::from_secs(1));
        d.tick(&plane);
        assert_eq!(*lock(&retunes), vec![wanted]);
    }

    #[test]
    fn auto_gain_never_retunes_from_a_tuning_the_plane_has_left() {
        let (mut d, plane, _) = live_tick_rig(2);
        let retunes = record_retunes(&mut d);
        let stale = lock(&plane).receiver(&d.receiver_id).cloned().unwrap();
        let moved = {
            let mut guard = lock(&plane);
            let rx = guard.receiver_mut(&d.receiver_id).unwrap();
            rx.tuning.center_freq_hz += 16_000_000;
            rx.tuning.gain_db = 25.4;
            rx.tuning
        };
        let summary = sparks_dsp::compute_psd_tile(
            &quiet_iq(2, 0.5),
            RIG_RATE,
            stale.tuning.center_freq_hz,
            stale.tuning.gain_db,
        );
        let clipping = sparks_dsp::EpochQualityStats {
            sample_count: 1_000_000,
            adc_rail_count: 100_000,
            headroom_p999_db: 0.0,
        };
        *lock(&d.last_autogain_ms) = 0;
        let mut out = Vec::new();
        d.auto_gain(
            &plane,
            &stale,
            (&summary, clipping),
            now_unix_ms(),
            &mut out,
        );
        assert!(lock(&retunes).is_empty(), "{:?}", lock(&retunes));
        assert_eq!(lock(&plane).receiver(&d.receiver_id).unwrap().tuning, moved);

        let current = lock(&plane).receiver(&d.receiver_id).cloned().unwrap();
        d.auto_gain(
            &plane,
            &current,
            (&summary, clipping),
            now_unix_ms(),
            &mut out,
        );
        let applied = lock(&retunes).clone();
        assert_eq!(applied.len(), 1, "a current tuning still auto-gains");
        assert_eq!(applied[0].center_freq_hz, moved.center_freq_hz);
        assert!(applied[0].gain_db < moved.gain_db);
    }

    /// A settled live receiver on one epoch that started `secs_ago`, its ring fed by the caller.
    fn live_tick_rig(secs_ago: i64) -> (Dongle, Mutex<ControlPlane>, i64) {
        let mut rx = crate::control::tests::state();
        rx.tuning.sample_rate_hz = RIG_RATE;
        let d = test_dongle(&rx);
        *lock(&d.ring) = TuneEpochRing::new(BandPolicy::default_rx_only(), 40_000_000);
        let t0 = now_unix_ms() - secs_ago * 1_000;
        let epoch = lock(&d.ring)
            .begin_epoch(
                TuneParams {
                    center_freq_hz: rx.tuning.center_freq_hz,
                    sample_rate_hz: RIG_RATE,
                    gain_db: rx.tuning.gain_db,
                },
                t0,
                0,
            )
            .unwrap();
        d.live.epoch_id.store(epoch.epoch_id, Ordering::Release);
        d.live.settled.store(true, Ordering::Release);
        *lock(&d.last_autogain_ms) = now_unix_ms();
        (
            d,
            Mutex::new(ControlPlane::new("node", "test", vec![rx])),
            t0,
        )
    }

    fn quiet_iq(seed: u64, secs: f64) -> Vec<u8> {
        VirtualIq::new(RIG_RATE, seed)
            .noise_floor_dbfs(-50.0)
            .next_cu8((f64::from(RIG_RATE) * secs) as usize)
    }

    fn keyed_iq(seed: u64, secs: f64) -> Vec<u8> {
        VirtualIq::new(RIG_RATE, seed)
            .noise_floor_dbfs(-50.0)
            .tone(244_500.0, -28.0)
            .next_cu8((f64::from(RIG_RATE) * secs) as usize)
    }

    fn tone_hits(out: &[Emission], center: u64) -> Vec<pb::RfHitEvent> {
        out.iter()
            .filter_map(|e| match e {
                Emission::Telemetry(item) => match item.as_ref() {
                    pb::telemetry_item::Item::RfHit(h)
                        if h.freq_hz.abs_diff(center + 244_500) <= 2_000 =>
                    {
                        Some(h.clone())
                    }
                    _ => None,
                },
                _ => None,
            })
            .collect()
    }

    #[test]
    fn a_late_tick_keeps_the_iq_between_live_psd_windows() {
        let (d, plane, t0) = live_tick_rig(11);
        let center = d.rx_center(&plane);
        lock(&d.ring).push_samples(&quiet_iq(1, 5.0), t0).unwrap();
        let mut out = d.tick(&plane);
        let mut gap = quiet_iq(2, 0.3);
        gap.extend(keyed_iq(3, 0.2));
        gap.extend(quiet_iq(4, 4.4));
        lock(&d.ring).push_samples(&gap, t0 + 5_000).unwrap();
        out.extend(d.tick(&plane));
        lock(&d.ring)
            .push_samples(&quiet_iq(5, 1.0), t0 + 9_900)
            .unwrap();
        out.extend(d.tick(&plane));

        let hits = tone_hits(&out, center);
        assert_eq!(hits.len(), 1, "{hits:?}");
        let start = hits[0].ts_unix_ms - t0;
        assert!((start - 5_300).abs() <= 60, "starts at {start} ms");
    }

    #[test]
    fn a_transmission_filling_a_live_psd_window_is_one_hit() {
        let (d, plane, t0) = live_tick_rig(16);
        let center = d.rx_center(&plane);
        let mut iq = quiet_iq(1, 4.5);
        iq.extend(keyed_iq(2, 6.0));
        iq.extend(quiet_iq(3, 4.5));
        let window = RIG_RATE as usize * 2 * 5;
        let mut out = Vec::new();
        for (k, chunk) in iq.chunks(window).enumerate() {
            lock(&d.ring)
                .push_samples(chunk, t0 + k as i64 * 5_000)
                .unwrap();
            out.extend(d.tick(&plane));
        }

        let hits = tone_hits(&out, center);
        assert_eq!(hits.len(), 1, "{hits:?}");
        let start = hits[0].ts_unix_ms - t0;
        assert!((start - 4_500).abs() <= 60, "starts at {start} ms");
        assert!(hits[0].duration_ms.abs_diff(6_000) <= 60, "{hits:?}");
        assert!(!hits[0].is_burst, "a 6 s transmission is not a burst");
    }

    #[test]
    fn a_carrier_that_stays_on_still_goes_out() {
        let mut joiner = BurstJoiner::default();
        let window = |k: i64| pb::RfHitEvent {
            ts_unix_ms: k * 5_000,
            duration_ms: 5_000,
            freq_hz: 162_550_000,
            bw_hz: 12_500,
            ..Default::default()
        };
        let released: Vec<_> = (0..20)
            .flat_map(|k| joiner.push(1, (k + 1) * 5_000, vec![window(k)]))
            .collect();
        assert!(!released.is_empty(), "a steady carrier was held for 100 s");
        assert!(
            released
                .iter()
                .all(|h| i64::from(h.duration_ms) <= MAX_HELD_HIT_MS + 5_000),
            "{released:?}"
        );
        assert!(released[0].duration_ms > 5_000, "{released:?}");
    }

    #[test]
    fn a_settle_edge_from_the_old_tuning_does_not_settle_the_new_one() {
        let (d, plane, _) = live_tick_rig(1);
        let old = d.rx_center(&plane);
        {
            let mut guard = lock(&plane);
            let rx = guard.receiver_mut(&d.receiver_id).unwrap();
            rx.tuning.center_freq_hz = 162_400_000;
            rx.settled = false;
        }
        let out = d.on_edge(&plane);
        let rx = lock(&plane).receiver(&d.receiver_id).cloned().unwrap();
        assert!(
            !rx.settled,
            "settled on {old} Hz IQ while tuned to 162.4 MHz"
        );
        assert!(
            out.iter()
                .all(|e| !matches!(e, Emission::Status(s) if s.settled)),
            "a settled status went out for the wrong epoch"
        );
    }

    #[test]
    fn rf_hit_events_keep_candidates_and_drop_confirmed_spurs_and_masked_hits() {
        let rate = 2_400_000u32;
        let center = 119_800_000u64;
        let cu8 = VirtualIq::new(rate, 61)
            .noise_floor_dbfs(-50.0)
            .tone(200_000.0, -30.0)
            .tone(-310_000.0, -30.0)
            .tone(-150_000.0, -30.0)
            .next_cu8(rate as usize * 2);
        let summary = sparks_dsp::compute_psd_tile(&cu8, rate, center, 0.0);
        let source = |birdies| RfHitSource {
            receiver_id: "rx-1",
            site_tag: "PHX",
            watch_id: "",
            epoch_id: 7,
            start_unix_ms: 1_000_000,
            birdies,
        };
        let mask = [pb::BirdieMask {
            freq_hz: center - 150_000,
            half_bw_hz: 2_000,
        }];
        let mut freqs: Vec<u64> = rf_hit_events(&summary, &cu8, &source(&mask))
            .iter()
            .map(|h| {
                assert_eq!(h.modulation_hint, "CW/Carrier");
                assert!(h.confidence > 0.0 && h.tune_epoch_id == 7);
                h.freq_hz
            })
            .collect();
        freqs.sort_unstable();
        assert_eq!(freqs.len(), 1, "{freqs:?}");
        assert!(freqs[0].abs_diff(center - 310_000) <= 600);
        assert_eq!(rf_hit_events(&summary, &cu8, &source(&[])).len(), 2);
    }

    #[test]
    fn drain_samples_skips_stale_backlog_when_far_behind() {
        let mut rx = crate::control::tests::state();
        let rate = 240_000u32;
        rx.tuning = Tuning {
            center_freq_hz: 146_520_000,
            sample_rate_hz: rate,
            gain_db: 29.7,
        };
        rx.allocation = Some(pb::AllocationSpec {
            allocation_id: "a1".into(),
            receiver_id: rx.caps.receiver_id.clone(),
            center_freq_hz: 146_520_000,
            sample_rate_hz: rate,
            fixed_gain_db: 29.7,
            band: "2m".into(),
            taps: vec![pb::TapSpec {
                tap_id: "t1".into(),
                watch_id: "w1".into(),
                freq_hz: 146_520_000,
                bw_hz: 12_500,
                mode: pb::DemodMode::Nfm as i32,
                ..Default::default()
            }],
            ..Default::default()
        });
        let d = test_dongle(&rx);
        let t0 = now_unix_ms() - 20_000;
        let epoch = lock(&d.ring)
            .begin_epoch(
                TuneParams {
                    center_freq_hz: rx.tuning.center_freq_hz,
                    sample_rate_hz: rate,
                    gain_db: rx.tuning.gain_db,
                },
                t0,
                0,
            )
            .unwrap();
        d.live.epoch_id.store(epoch.epoch_id, Ordering::Release);
        d.live.settled.store(true, Ordering::Release);
        let plane = Mutex::new(ControlPlane::new("node", "test", vec![rx]));

        let quiet = vec![128u8; rate as usize / 10 * 2];
        lock(&d.ring).push_samples(&quiet, t0).unwrap();
        let _ = d.tick(&plane);
        let after_prime = lock(&d.taps).cursor_seq.unwrap();

        let backlog = vec![128u8; rate as usize * 15 * 2];
        lock(&d.ring).push_samples(&backlog, t0 + 100).unwrap();
        let end_seq = lock(&d.ring)
            .epochs()
            .find(|h| h.epoch_id == epoch.epoch_id)
            .unwrap()
            .end_seq;
        assert!(end_seq - after_prime >= u64::from(rate) * 15);

        let state = lock(&plane).receiver(&d.receiver_id).unwrap().clone();
        let mut out = Vec::new();
        let mut taps = lock(&d.taps);
        d.drain_samples(&mut taps, &state, &mut out);
        assert_eq!(taps.cursor_seq, Some(end_seq));
    }

    #[tokio::test]
    async fn produce_reports_settle_edge_immediately_while_taps_lock_is_busy() {
        let mut rx = crate::control::tests::state();
        rx.settled = false;
        let d = Arc::new(test_dongle(&rx));
        let epoch = lock(&d.ring)
            .begin_epoch(
                TuneParams {
                    center_freq_hz: rx.tuning.center_freq_hz,
                    sample_rate_hz: rx.tuning.sample_rate_hz,
                    gain_db: rx.tuning.gain_db,
                },
                now_unix_ms(),
                0,
            )
            .unwrap();
        let plane = Arc::new(Mutex::new(ControlPlane::new("node", "test", vec![rx])));
        let uplink = Uplink::new();
        let (event_tx, mut events) = tokio::sync::mpsc::channel(16);
        uplink.attach(event_tx);

        let (locked_tx, locked_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let blocker = std::thread::spawn({
            let d = d.clone();
            move || {
                let _busy_taps = lock(&d.taps);
                let _ = locked_tx.send(());
                let _ = release_rx.recv();
            }
        });
        locked_rx.recv().unwrap();

        let producer = tokio::spawn(d.clone().produce(plane.clone(), uplink.clone()));
        tokio::task::yield_now().await;

        d.live.epoch_id.store(epoch.epoch_id, Ordering::Release);
        d.live.settled.store(true, Ordering::Release);
        d.live.edge.notify_one();

        let status = tokio::time::timeout(Duration::from_millis(500), events.recv())
            .await
            .expect("settle edge must not wait on busy taps DSP")
            .expect("status event emitted");
        assert!(matches!(
            status.payload,
            Some(pb::node_event::Payload::Status(s)) if s.settled && s.tune_epoch_id == epoch.epoch_id
        ));
        producer.abort();
        let _ = release_tx.send(());
        let _ = blocker.join();
    }
}

#[cfg(test)]
pub(crate) mod trial_tests {
    use sparks_dsp::VirtualIq;

    use super::*;

    const RATE: u32 = 2_400_000;
    const SHORT_US: f64 = 464.0;
    const LONG_US: f64 = 1_404.0;
    const SYNC_GAP_US: f64 = 14_000.0;

    /// Noise plus an EV1527 remote keying a carrier `offset_hz` from center, `lead_ms` in: its
    /// 24-bit `code` as PWM pulses (long is 1) and a short sync pulse, sent `repeats` times.
    pub(crate) fn ev1527_cu8(
        offset_hz: f64,
        code: u32,
        repeats: usize,
        lead_ms: f64,
        total_ms: f64,
    ) -> Vec<u8> {
        let mut edges = Vec::new();
        let mut t = lead_ms * 1_000.0;
        for _ in 0..repeats {
            for bit in (0..24).rev().map(|i| code >> i & 1 == 1).chain([false]) {
                let (on, off) = if bit {
                    (LONG_US, SHORT_US)
                } else {
                    (SHORT_US, LONG_US)
                };
                edges.push((t, t + on));
                t += on + off;
            }
            t += SYNC_GAP_US - LONG_US;
        }
        let n = (total_ms * f64::from(RATE) / 1_000.0) as usize;
        let noise = VirtualIq::new(RATE, 11)
            .noise_floor_dbfs(-45.0)
            .next_complex(n);
        let amplitude = 10f64.powf(-14.0 / 20.0);
        let step = std::f64::consts::TAU * offset_hz / f64::from(RATE);
        let mut cu8 = Vec::with_capacity(n * 2);
        let mut edge = 0;
        for (k, z) in noise.into_iter().enumerate() {
            let us = k as f64 * 1e6 / f64::from(RATE);
            while edge < edges.len() && edges[edge].1 <= us {
                edge += 1;
            }
            let on = edges.get(edge).is_some_and(|&(a, _)| a <= us);
            let (mut re, mut im) = (f64::from(z.re), f64::from(z.im));
            if on {
                let phase = step * k as f64;
                re += amplitude * phase.cos();
                im += amplitude * phase.sin();
            }
            for v in [re, im] {
                cu8.push((v * 127.5 + 127.5).round().clamp(0.0, 255.0) as u8);
            }
        }
        cu8
    }

    /// A settled receiver at `center_hz` with no allocation whose ring already holds `iq`, and
    /// the plane that tracks it.
    fn tuned(center_hz: u64, iq: &[u8], trial_program: &str) -> (Dongle, Mutex<ControlPlane>) {
        tuned_with(
            center_hz,
            iq,
            TrialDecoder::spawn(TrialPrograms {
                rtl433: trial_program.into(),
                dsd_fme: "/nonexistent/sparks-test-dsd-fme".into(),
            }),
        )
    }

    fn tuned_with(center_hz: u64, iq: &[u8], trial: TrialDecoder) -> (Dongle, Mutex<ControlPlane>) {
        let mut rx = crate::control::tests::state();
        rx.tuning = Tuning {
            center_freq_hz: center_hz,
            sample_rate_hz: RATE,
            gain_db: 32.8,
        };
        rx.allocation = None;
        let (tx, _) = channel();
        let dongle = Dongle {
            receiver_id: rx.caps.receiver_id.clone(),
            identity: shared_identity(PhysicalId::of(
                &super::tests::descriptor(0, "00000001", BoardVariant::Generic),
                &[],
            )),
            site_tag: "test".into(),
            lat: 0.0,
            lon: 0.0,
            info: DeviceInfo {
                serial: "00000001".into(),
                board: BoardVariant::Generic,
                tuner: TunerType::R828D,
            },
            ring: Arc::new(Mutex::new(TuneEpochRing::new(
                BandPolicy::default_rx_only(),
                iq.len() + 1_000_000,
            ))),
            live: Default::default(),
            commands: Mutex::new(tx),
            reader_stopped: Mutex::new(None),
            taps: Default::default(),
            rds_history: Default::default(),
            sweep: Mutex::new(LocalSweepState::default()),
            psd_cursor: Mutex::new(None),
            bursts: Mutex::default(),
            last_autogain_ms: Mutex::new(now_unix_ms()),
            retune: Mutex::new(()),
            stuck_since: Mutex::new(None),
            trial,
        };
        let t0 = now_unix_ms() - (iq.len() / 2) as i64 * 1_000 / i64::from(RATE);
        let epoch = lock(&dongle.ring)
            .begin_epoch(
                TuneParams {
                    center_freq_hz: center_hz,
                    sample_rate_hz: RATE,
                    gain_db: 32.8,
                },
                t0,
                0,
            )
            .unwrap();
        lock(&dongle.ring).push_samples(iq, t0).unwrap();
        dongle
            .live
            .epoch_id
            .store(epoch.epoch_id, Ordering::Release);
        dongle.live.settled.store(true, Ordering::Release);
        let plane = Mutex::new(ControlPlane::new("node", "test", vec![rx]));
        {
            let mut guard = lock(&plane);
            dongle.sync_live(guard.receiver_mut(&dongle.receiver_id).unwrap());
        }
        (dongle, plane)
    }

    fn telemetry(out: &[Emission]) -> impl Iterator<Item = &pb::telemetry_item::Item> {
        out.iter().filter_map(|e| match e {
            Emission::Telemetry(item) => Some(item.as_ref()),
            _ => None,
        })
    }

    /// Ticks until the trial decoder hands back packets, as the producer would.
    fn ticked_packets(
        dongle: &Dongle,
        plane: &Mutex<ControlPlane>,
    ) -> (Vec<pb::RfHitEvent>, Vec<pb::DecodedPacketEvent>) {
        let mut hits = Vec::new();
        let mut packets = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(60);
        while packets.is_empty() && Instant::now() < deadline {
            let out = dongle.tick(plane);
            for item in telemetry(&out) {
                match item {
                    pb::telemetry_item::Item::RfHit(h) => hits.push(h.clone()),
                    pb::telemetry_item::Item::DecodedPacket(p) => packets.push(p.clone()),
                    _ => {}
                }
            }
            std::thread::sleep(Duration::from_millis(200));
        }
        (hits, packets)
    }

    #[test]
    fn an_ook_burst_outside_the_ism_ranges_gets_an_rtl433_trial_on_its_own_channel() {
        let dir = std::env::temp_dir().join(format!("sparks-trial-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let script = dir.join("rtl_433");
        std::fs::write(
            &script,
            r#"#!/bin/sh
echo "$@" > "$(dirname "$0")/args"
wc -c > "$(dirname "$0")/bytes"
echo '{"model":"Generic-Remote","id":23100,"cmd":129,"freq":345.01,"time":"@0.160000s"}'
"#,
        )
        .unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();

        let (center, burst) = (344_750_000u64, 345_000_000u64);
        let iq = ev1527_cu8((burst - center) as f64, 0x5A_3C81, 6, 1_000.0, 5_200.0);
        let (dongle, plane) = tuned(center, &iq, script.to_str().unwrap());
        let (hits, packets) = ticked_packets(&dongle, &plane);

        let hit = hits
            .iter()
            .find(|h| h.freq_hz.abs_diff(burst) <= 5_000)
            .unwrap_or_else(|| panic!("the burst is a hit: {hits:?}"));
        assert!(hit.is_burst, "{hit:?}");
        assert_eq!(packets.len(), 1, "{packets:?}");
        assert_eq!(packets[0].decoder, "rtl_433");
        assert_eq!(packets[0].freq_hz, hit.freq_hz);
        assert_eq!(packets[0].bw_hz, hit.bw_hz);
        assert_eq!(packets[0].ts_unix_ms, hit.ts_unix_ms);
        let args = std::fs::read_to_string(dir.join("args")).unwrap();
        assert_eq!(
            args.trim(),
            format!("-r cs16:- -s 250000 -f {} -F json -M level", hit.freq_hz)
        );
        let bytes: i64 = std::fs::read_to_string(dir.join("bytes"))
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        let rewound_ms = i64::from(hit.duration_ms) + 2 * crate::decoders::TRIAL_PAD_MS;
        let expected = rewound_ms * 250 * 4;
        assert!(
            (bytes - expected).abs() <= expected / 10,
            "{bytes} bytes of 250 kS/s cs16 for the {rewound_ms} ms around the burst"
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A `dsd-fme` stand-in in `dir` that logs its arguments and the bytes it read, then one DMR
    /// call.
    fn fake_dsd_fme(dir: &std::path::Path) -> std::path::PathBuf {
        std::fs::create_dir_all(dir).unwrap();
        let script = dir.join("dsd-fme");
        std::fs::write(
            &script,
            r#"#!/bin/bash
here="$(dirname "$0")"
echo "$@" >> "$here/args"
while [ $# -gt 0 ]; do
  case "$1" in
    -i) port="${2##*:}"; shift ;;
    -J) log="$2"; shift ;;
  esac
  shift
done
exec 3<>"/dev/tcp/127.0.0.1/$port" || exit 1
cat <&3 | wc -c > "$here/bytes"
echo "2026-12-07 10:00:00 DMR TGT: 00000123; SRC: 00004567; CC: 01; Group;  Slot 1; " >> "$log"
"#,
        )
        .unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        script
    }

    /// A steady signal held for 60 s outlives a 30 s ring's oldest sample. Its trial reads the
    /// latest stretch of the hit, which the ring still holds, rather than its start, which it
    /// does not.
    #[test]
    fn a_sustained_digital_voice_hit_gets_its_trial_from_its_latest_iq() {
        let dir = std::env::temp_dir().join(format!("sparks-dsd-long-{}", std::process::id()));
        let script = fake_dsd_fme(&dir);
        let iq = VirtualIq::new(RATE, 11)
            .noise_floor_dbfs(-45.0)
            .next_cu8(RATE as usize * 2);
        let (dongle, plane) = tuned_with(
            445_900_000,
            &iq,
            TrialDecoder::spawn(TrialPrograms {
                rtl433: "/nonexistent/sparks-test-rtl_433".into(),
                dsd_fme: script.to_str().unwrap().into(),
            }),
        );
        let hit = pb::RfHitEvent {
            ts_unix_ms: now_unix_ms() - 61_000,
            receiver_id: dongle.receiver_id.clone(),
            freq_hz: 446_000_000,
            bw_hz: 12_000,
            duration_ms: 60_000,
            modulation_hint: sparks_dsp::ModulationHint::Fsk.as_str().into(),
            is_burst: false,
            ..Default::default()
        };
        let state = lock(&plane).receiver(&dongle.receiver_id).unwrap().clone();
        dongle.try_decoders_on(&state, std::slice::from_ref(&hit));
        let mut packets = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(30);
        while packets.is_empty() && Instant::now() < deadline {
            packets.extend(dongle.trial.drain());
            std::thread::sleep(Duration::from_millis(100));
        }
        assert_eq!(packets.len(), 1, "the trial ran: {packets:?}");
        let bytes: usize = std::fs::read_to_string(dir.join("bytes"))
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert!(bytes > 0, "dsd-fme read the hit's latest audio");
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A steady 12 kHz FSK signal at 446 MHz is a digital-voice candidate and nothing else: the
    /// cascade runs `dsd-fme` on it once, without an explicit digital-voice tap.
    #[test]
    fn a_digital_voice_hit_gets_a_dsd_fme_trial_without_a_tap() {
        let dir = std::env::temp_dir().join(format!("sparks-dsd-trial-{}", std::process::id()));
        let script = fake_dsd_fme(&dir);
        let center = 445_900_000u64;
        let iq = VirtualIq::new(RATE, 11)
            .noise_floor_dbfs(-45.0)
            .next_cu8(RATE as usize * 2);
        let (dongle, plane) = tuned_with(
            center,
            &iq,
            TrialDecoder::spawn(TrialPrograms {
                rtl433: "/nonexistent/sparks-test-rtl_433".into(),
                dsd_fme: script.to_str().unwrap().into(),
            }),
        );
        let hit = pb::RfHitEvent {
            ts_unix_ms: now_unix_ms() - 1_500,
            receiver_id: dongle.receiver_id.clone(),
            freq_hz: 446_000_000,
            bw_hz: 12_000,
            duration_ms: 1_000,
            modulation_hint: sparks_dsp::ModulationHint::Fsk.as_str().into(),
            is_burst: false,
            ..Default::default()
        };
        let state = lock(&plane).receiver(&dongle.receiver_id).unwrap().clone();
        dongle.try_decoders_on(&state, std::slice::from_ref(&hit));
        dongle.try_decoders_on(&state, std::slice::from_ref(&hit));
        let mut packets = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(30);
        while packets.is_empty() && Instant::now() < deadline {
            packets.extend(dongle.trial.drain());
            std::thread::sleep(Duration::from_millis(100));
        }
        std::thread::sleep(Duration::from_millis(500));
        packets.extend(dongle.trial.drain());
        assert_eq!(packets.len(), 1, "one trial per channel: {packets:?}");
        let packet = &packets[0];
        assert_eq!(
            (packet.decoder.as_str(), packet.kind.as_str()),
            ("dsd-fme", "digital_voice")
        );
        assert_eq!(
            (packet.freq_hz, packet.bw_hz, packet.ts_unix_ms),
            (hit.freq_hz, hit.bw_hz, hit.ts_unix_ms)
        );
        assert_eq!(packet.untrusted_text, "DMR TG 123 SRC 4567 CC 1 slot 1");
        let args = std::fs::read_to_string(dir.join("args")).unwrap();
        assert!(args.starts_with("-ft -i tcp:127.0.0.1:"), "{args}");
        let bytes: usize = std::fs::read_to_string(dir.join("bytes"))
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        let rewound_ms = 1_000 + 2 * crate::decoders::TRIAL_PAD_MS as usize;
        let expected = rewound_ms * 48 * 2;
        assert!(
            bytes.abs_diff(expected) <= expected / 10,
            "{bytes} bytes of 48 kHz s16 audio for the {rewound_ms} ms around the hit"
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Acceptance: `rtl_433` decodes a 315 MHz burst through the live hit path. It needs the real
    /// program, named by `SPARKS_TEST_RTL433_BIN`; without it the test says so and passes.
    #[test]
    fn rtl433_decodes_a_315_mhz_remote_burst_from_the_live_hit_path() {
        let Ok(program) = std::env::var("SPARKS_TEST_RTL433_BIN") else {
            eprintln!("SPARKS_TEST_RTL433_BIN unset; skipping the real rtl_433 decode");
            return;
        };
        let (center, burst) = (314_750_000u64, 315_000_000u64);
        let iq = ev1527_cu8((burst - center) as f64, 0x5A_3C81, 6, 1_000.0, 5_200.0);
        let (dongle, plane) = tuned(center, &iq, &program);
        let (hits, packets) = ticked_packets(&dongle, &plane);
        let hit = hits
            .iter()
            .find(|h| h.freq_hz.abs_diff(burst) <= 5_000)
            .unwrap_or_else(|| panic!("the burst is a hit: {hits:?}"));
        let remote = packets
            .iter()
            .find(|p| p.decoder == "rtl_433" && p.freq_hz == hit.freq_hz)
            .unwrap_or_else(|| panic!("rtl_433 decoded the burst: {packets:?}"));
        let payload: serde_json::Value = serde_json::from_str(&remote.payload_json).unwrap();
        assert_eq!(payload["model"], "Generic-Remote", "{payload}");
        assert_eq!(payload["id"], 0x5A3C, "{payload}");
        assert_eq!(payload["cmd"], 0x81, "{payload}");
    }
}
