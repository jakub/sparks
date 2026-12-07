use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::rtlsdr::{BoardVariant, DeviceId, READ_BLOCK_BYTES, RtlSdr, TunerType};
use anyhow::{Context, anyhow, bail};
use sparks_dsp::{IqChunk, TuneEpochRing, TuneParams, compute_psd_tile};
use sparks_proto::{BandPolicy, pb};
use tokio::time::{MissedTickBehavior, interval};
use tracing::{debug, error, info, warn};

use crate::capture::CapturedIq;
use crate::control::{
    ControlPlane, Driver, PROFILE_BLOG_V4, PROFILE_GENERIC_R820T2, ReceiverIdentity, ReceiverState,
    SUPPORTED_SAMPLE_RATE_HZ, Tuning,
};
use crate::tap::{SquelchTap, channel_wav};
use crate::uplink::Uplink;
use crate::util::{event_id, lock, now_unix_ms};

pub const RING_SECONDS: usize = 30;
pub const DEFAULT_CENTER_HZ: u64 = 162_475_000;
pub const NOAA_CHANNEL_HZ: u64 = 162_550_000;
const RETUNE_SETTLE_MS: usize = 300;
const PSD_PERIOD_TICKS: u64 = 5;
const PSD_WINDOW_MS: i64 = 5_000;
const PERIODIC_FIRST_DELAY_MS: i64 = 4_000;
const PERIODIC_EVERY_MS: i64 = 30_000;
const PERIODIC_CLIP_MS: i64 = 3_000;
const SQUELCH_MIN_WINDOW_MS: i64 = 250;
const DEFAULT_TAP_ID: &str = "default-noaa";

#[derive(Debug, Clone)]
pub struct HardwareOptions {
    pub node_id: String,
    pub site_tag: String,
    pub serial: Option<String>,
    pub gain_db: f32,
}

#[derive(Debug, Clone)]
struct DeviceInfo {
    serial: String,
    board: BoardVariant,
    tuner: TunerType,
}

enum ReaderCommand {
    Retune(Tuning),
    Shutdown,
}

#[derive(Default)]
struct Live {
    settled: AtomicBool,
    epoch_id: AtomicU64,
    dropped_samples: AtomicU64,
    failed: AtomicBool,
}

type SharedRing = Arc<Mutex<TuneEpochRing>>;

fn gain_tenth_db(gain_db: f32) -> i32 {
    (gain_db * 10.0).round() as i32
}

fn settle_bytes(sample_rate_hz: u32) -> usize {
    sample_rate_hz as usize * 2 * RETUNE_SETTLE_MS / 1000
}

fn capabilities(
    info: &DeviceInfo,
    receiver_id: &str,
    node_id: &str,
    site_tag: &str,
) -> pb::ReceiverCapabilities {
    let profile = match info.board {
        BoardVariant::RtlSdrBlogV4 => PROFILE_BLOG_V4,
        BoardVariant::Generic => PROFILE_GENERIC_R820T2,
    };
    profile.capabilities(&ReceiverIdentity {
        receiver_id: receiver_id.into(),
        node_id: node_id.into(),
        site_tag: site_tag.into(),
        serial: info.serial.clone(),
        lat: 0.0,
        lon: 0.0,
        is_virtual: false,
    })
}

fn default_tap() -> pb::TapSpec {
    pb::TapSpec {
        tap_id: DEFAULT_TAP_ID.into(),
        freq_hz: NOAA_CHANNEL_HZ,
        bw_hz: 12_500,
        mode: pb::DemodMode::Nfm as i32,
        label: "NOAA WX 162.550".into(),
        ..Default::default()
    }
}

enum TapKind {
    Periodic(PeriodicTap),
    Squelch(Box<SquelchTap>),
}

struct PeriodicTap {
    spec: pb::TapSpec,
    armed_at_ms: i64,
    last_clip_ms: Option<i64>,
}

#[derive(Default)]
struct TapSupervisor {
    key: Option<(u64, u64)>,
    cursor_ms: i64,
    taps: Vec<TapKind>,
}

enum Emission {
    Telemetry(Box<pb::telemetry_item::Item>),
    Noise { floor_dbfs: f32, clip_pct: f32 },
}

pub struct HardwareNode {
    plane: Arc<Mutex<ControlPlane>>,
    ring: SharedRing,
    live: Arc<Live>,
    commands: Sender<ReaderCommand>,
    taps: Mutex<TapSupervisor>,
    receiver_id: String,
    site_tag: String,
    info: DeviceInfo,
}

impl HardwareNode {
    pub fn open(options: &HardwareOptions) -> anyhow::Result<Arc<Self>> {
        let id = match options.serial.as_deref() {
            Some(serial) => DeviceId::Serial(serial),
            None => DeviceId::Index(0),
        };
        let mut sdr = RtlSdr::open(id).context("open RTL-SDR")?;
        let info = DeviceInfo {
            serial: sdr.descriptor().serial.clone(),
            board: sdr.board_variant(),
            tuner: sdr.tuner_type(),
        };

        let initial = Tuning {
            center_freq_hz: DEFAULT_CENTER_HZ,
            sample_rate_hz: SUPPORTED_SAMPLE_RATE_HZ,
            gain_db: options.gain_db,
        };
        sdr.set_sample_rate(initial.sample_rate_hz)?;
        sdr.set_center_freq(initial.center_freq_hz as u32)?;
        sdr.set_gain_manual(gain_tenth_db(initial.gain_db))?;
        sdr.reset_buffer()?;

        let flavor = if info.board == BoardVariant::RtlSdrBlogV4 {
            "v4"
        } else {
            "rtl"
        };
        let receiver_id = format!(
            "{}-{flavor}-{}",
            options.site_tag.to_lowercase(),
            if info.serial.is_empty() {
                "0"
            } else {
                &info.serial
            }
        );
        info!(
            receiver_id,
            board = ?info.board,
            tuner = ?info.tuner,
            serial = info.serial,
            "opened RTL-SDR"
        );

        let caps = capabilities(&info, &receiver_id, &options.node_id, &options.site_tag);
        let plane = Arc::new(Mutex::new(ControlPlane::new(
            &options.node_id,
            &options.site_tag,
            vec![ReceiverState::new(caps, initial, "noaa")],
        )));
        let ring: SharedRing = Arc::new(Mutex::new(TuneEpochRing::new(
            BandPolicy::default_rx_only(),
            RING_SECONDS * SUPPORTED_SAMPLE_RATE_HZ as usize * 2,
        )));
        let live = Arc::new(Live::default());
        let (commands, command_rx) = channel();

        std::thread::Builder::new()
            .name("sparks-iq-reader".into())
            .spawn({
                let (ring, live) = (ring.clone(), live.clone());
                move || reader_loop(sdr, command_rx, ring, live, initial)
            })
            .context("spawn IQ reader")?;

        Ok(Arc::new(Self {
            plane,
            ring,
            live,
            commands,
            taps: Mutex::new(TapSupervisor::default()),
            receiver_id,
            site_tag: options.site_tag.clone(),
            info,
        }))
    }

    fn sync_live(&self, state: &mut ReceiverState) {
        state.settled = self.live.settled.load(Ordering::Acquire);
        state.tune_epoch_id = self.live.epoch_id.load(Ordering::Acquire);
        state.dropped_samples = self.live.dropped_samples.load(Ordering::Acquire);
    }

    /// One producer pass: syncs reader state into the plane, then derives telemetry from the ring.
    fn tick(&self, tick: u64) -> Vec<Emission> {
        if self.live.failed.load(Ordering::Acquire) {
            return Vec::new();
        }
        let state = {
            let mut plane = lock(&self.plane);
            let Some(rx) = plane.receiver_mut(&self.receiver_id) else {
                return Vec::new();
            };
            self.sync_live(rx);
            rx.clone()
        };
        if !state.settled {
            return Vec::new();
        }
        let now = now_unix_ms();
        let center = state.tuning.center_freq_hz;
        let mut out = Vec::new();

        if tick.is_multiple_of(PSD_PERIOD_TICKS) {
            match lock(&self.ring).rewind(now - PSD_WINDOW_MS, now, center) {
                Ok(window) if !window.samples_cu8.is_empty() => {
                    let summary = compute_psd_tile(
                        &window.samples_cu8,
                        window.sample_rate_hz,
                        center,
                        state.tuning.gain_db,
                    );
                    let mut tile = summary.tile;
                    tile.event_id = event_id();
                    tile.ts_unix_ms = now;
                    tile.receiver_id = self.receiver_id.clone();
                    tile.site_tag = self.site_tag.clone();
                    tile.band = state.band.clone();
                    out.push(Emission::Noise {
                        floor_dbfs: summary.noise_floor_dbfs,
                        clip_pct: summary.adc_clip_pct,
                    });
                    out.push(Emission::Telemetry(Box::new(
                        pb::telemetry_item::Item::PsdTile(tile),
                    )));
                }
                Ok(_) => {}
                Err(error) => debug!("psd window unavailable: {error}"),
            }
        }

        out.extend(self.run_taps(&state, now));
        out
    }

    fn run_taps(&self, state: &ReceiverState, now: i64) -> Vec<Emission> {
        let epoch_id = state.tune_epoch_id;
        let key = (state.generation, epoch_id);
        let mut taps = lock(&self.taps);
        if taps.key != Some(key) {
            taps.key = Some(key);
            taps.cursor_ms = now;
            taps.taps = self.plan_taps(state, now);
        }

        let center = state.tuning.center_freq_hz;
        let mut out = Vec::new();

        let wants_squelch_window = taps.taps.iter().any(|t| matches!(t, TapKind::Squelch(_)));
        if wants_squelch_window && now - taps.cursor_ms >= SQUELCH_MIN_WINDOW_MS {
            let window = lock(&self.ring).rewind(taps.cursor_ms, now, center);
            taps.cursor_ms = now;
            if let Ok(window) = window {
                for tap in &mut taps.taps {
                    let TapKind::Squelch(tap) = tap else { continue };
                    for clip in tap.feed(&window.samples_cu8) {
                        match encode(&clip.audio) {
                            Ok(wav) => {
                                let ms = |s: u64| {
                                    (s * 1000 / u64::from(sparks_dsp::BASEBAND_RATE_HZ)) as i64
                                };
                                let end = now
                                    - ms(tap.baseband_position().saturating_sub(clip.end_sample));
                                let start = end - ms(clip.end_sample - clip.start_sample);
                                out.push(self.clip_emission(
                                    state,
                                    tap.spec(),
                                    start,
                                    end,
                                    clip.peak_snr_db,
                                    wav,
                                ));
                            }
                            Err(error) => warn!("clip encode failed: {error:#}"),
                        }
                    }
                }
            }
        }

        for tap in &mut taps.taps {
            let TapKind::Periodic(tap) = tap else {
                continue;
            };
            let due = now - tap.armed_at_ms >= PERIODIC_FIRST_DELAY_MS
                && tap
                    .last_clip_ms
                    .is_none_or(|t| now - t >= PERIODIC_EVERY_MS);
            if !due {
                continue;
            }
            tap.last_clip_ms = Some(now);
            let window = match lock(&self.ring).rewind(now - PERIODIC_CLIP_MS, now, center) {
                Ok(window) if !window.samples_cu8.is_empty() => window,
                _ => continue,
            };
            let offset_hz = tap.spec.freq_hz as f64 - center as f64;
            let (cu8, rate, mode) = (&window.samples_cu8, window.sample_rate_hz, tap.spec.mode());
            let snr = periodic_snr_db(cu8, rate, offset_hz);
            match channel_wav(cu8, rate, offset_hz, mode) {
                Ok(wav) => out.push(self.clip_emission(
                    state,
                    &tap.spec,
                    now - PERIODIC_CLIP_MS,
                    now,
                    snr,
                    wav,
                )),
                Err(error) => warn!("periodic clip failed: {error:#}"),
            }
        }
        out
    }

    fn plan_taps(&self, state: &ReceiverState, now: i64) -> Vec<TapKind> {
        let center = state.tuning.center_freq_hz;
        let rate = state.tuning.sample_rate_hz;
        match &state.allocation {
            None if center == DEFAULT_CENTER_HZ => vec![TapKind::Periodic(PeriodicTap {
                spec: default_tap(),
                armed_at_ms: now,
                last_clip_ms: None,
            })],
            None => Vec::new(),
            Some(allocation) => allocation
                .taps
                .iter()
                .filter(|tap| matches!(tap.mode(), pb::DemodMode::Am | pb::DemodMode::Nfm))
                .filter_map(|tap| {
                    if allocation.band == "noaa" {
                        return Some(TapKind::Periodic(PeriodicTap {
                            spec: tap.clone(),
                            armed_at_ms: now,
                            last_clip_ms: None,
                        }));
                    }
                    match SquelchTap::new(tap.clone(), center, rate) {
                        Ok(t) => Some(TapKind::Squelch(Box::new(t))),
                        Err(error) => {
                            warn!(tap = tap.tap_id, "tap not started: {error:#}");
                            None
                        }
                    }
                })
                .collect(),
        }
    }

    fn clip_emission(
        &self,
        state: &ReceiverState,
        tap: &pb::TapSpec,
        start_ms: i64,
        end_ms: i64,
        snr_db: f32,
        wav: Vec<u8>,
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
                bw_hz: if tap.bw_hz > 0 { tap.bw_hz } else { 12_500 },
                mode: tap.mode,
                snr_db,
                gain_db: state.tuning.gain_db,
                adc_clip_pct: state.adc_clip_pct,
                audio_format: "wav".into(),
                audio_bytes: wav,
                label: tap.label.clone(),
                precomputed_transcript: String::new(),
                reflex_bundle_id: String::new(),
            },
        )))
    }

    async fn produce(self: Arc<Self>, uplink: Uplink) {
        let mut ticker = interval(Duration::from_secs(1));
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut tick = 0u64;
        loop {
            ticker.tick().await;
            tick += 1;
            let worker = self.clone();
            let emissions = match tokio::task::spawn_blocking(move || worker.tick(tick)).await {
                Ok(emissions) => emissions,
                Err(error) => {
                    error!("hardware producer panicked: {error}");
                    continue;
                }
            };
            for emission in emissions {
                match emission {
                    Emission::Telemetry(item) => uplink.emit(*item),
                    Emission::Noise {
                        floor_dbfs,
                        clip_pct,
                    } => {
                        if let Some(rx) = lock(&self.plane).receiver_mut(&self.receiver_id) {
                            rx.noise_floor_dbfs = floor_dbfs;
                            rx.adc_clip_pct = clip_pct;
                        }
                    }
                }
            }
        }
    }
}

fn encode(audio: &[f32]) -> anyhow::Result<Vec<u8>> {
    sparks_dsp::encode_wav_16k(audio)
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

fn reader_loop(
    mut sdr: RtlSdr,
    commands: Receiver<ReaderCommand>,
    ring: SharedRing,
    live: Arc<Live>,
    initial: Tuning,
) {
    let mut tuning = initial;
    let mut discard_bytes = settle_bytes(tuning.sample_rate_hz);
    let mut buf = vec![0u8; READ_BLOCK_BYTES];

    loop {
        while let Ok(command) = commands.try_recv() {
            match command {
                ReaderCommand::Shutdown => return,
                ReaderCommand::Retune(next) => {
                    // Reset RTL2832U USB FIFO before I2C writes to avoid EP0 stall (-9) after bulk reads on Blog V4.
                    let _ = sdr.reset_buffer();
                    if next.center_freq_hz != tuning.center_freq_hz
                        && let Err(error) = sdr.set_center_freq(next.center_freq_hz as u32)
                    {
                        error!("retune failed: {error}");
                    }
                    if gain_tenth_db(next.gain_db) != gain_tenth_db(tuning.gain_db)
                        && let Err(error) = sdr.set_gain_manual(gain_tenth_db(next.gain_db))
                    {
                        error!("gain change failed: {error}");
                    }
                    if let Err(error) = sdr.reset_buffer() {
                        error!("reset buffer failed: {error}");
                    }
                    discard_bytes = settle_bytes(next.sample_rate_hz);
                    tuning = next;
                    live.settled.store(false, Ordering::Release);
                }
            }
        }

        let n = match sdr.read_sync(&mut buf) {
            Ok(n) if n > 0 => n,
            Ok(_) => continue,
            Err(error) => {
                error!("IQ stream failed: {error}");
                live.failed.store(true, Ordering::Release);
                live.settled.store(false, Ordering::Release);
                return;
            }
        };

        let mut samples = &buf[..n];
        if discard_bytes > 0 {
            let skip = discard_bytes.min(samples.len()) & !1;
            discard_bytes -= skip;
            samples = &samples[skip..];
            if samples.is_empty() {
                continue;
            }
        }

        let dropped_samples = 0u64;

        let end_ms = now_unix_ms();
        let span_ms = (samples.len() as u64 / 2 * 1000 / u64::from(tuning.sample_rate_hz)) as i64;
        let iq = IqChunk {
            tune: TuneParams {
                center_freq_hz: tuning.center_freq_hz,
                sample_rate_hz: tuning.sample_rate_hz,
                gain_db: tuning.gain_db,
            },
            wall_unix_ms: end_ms - span_ms,
            dropped_samples,
            samples_cu8: samples.to_vec(),
        };
        let mut ring = lock(&ring);
        match ring.ingest(&iq) {
            Ok(_) => {
                if let Some(epoch) = ring.current_epoch() {
                    live.epoch_id.store(epoch.epoch_id, Ordering::Release);
                }
                live.dropped_samples
                    .fetch_add(dropped_samples, Ordering::AcqRel);
                live.settled.store(true, Ordering::Release);
            }
            Err(error) => {
                live.settled.store(false, Ordering::Release);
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
        if receiver_id != self.receiver_id {
            bail!("unknown receiver '{receiver_id}'");
        }
        if self.live.failed.load(Ordering::Acquire) {
            bail!("IQ stream is down");
        }
        self.live.settled.store(false, Ordering::Release);
        self.commands
            .send(ReaderCommand::Retune(*tuning))
            .map_err(|_| anyhow!("IQ reader has exited"))
    }

    fn capture(
        &self,
        request: &pb::CaptureRequest,
    ) -> impl Future<Output = anyhow::Result<CapturedIq>> + Send {
        let ring = self.ring.clone();
        let plane = self.plane.clone();
        let own_id = self.receiver_id.clone();
        let request = request.clone();
        async move {
            if request.receiver_id != own_id {
                bail!("unknown receiver '{}'", request.receiver_id);
            }
            tokio::task::spawn_blocking(move || {
                let tuning = lock(&plane)
                    .receiver(&own_id)
                    .map(|r| r.tuning)
                    .context("receiver state missing")?;
                let t1 = if request.t1_unix_ms > 0 {
                    request.t1_unix_ms
                } else {
                    now_unix_ms()
                };
                let t0 = if request.t0_unix_ms > 0 {
                    request.t0_unix_ms
                } else {
                    t1 - 2_000
                };
                let t0 = t0.max(t1 - 10_000);
                let window = lock(&ring)
                    .rewind(t0, t1, tuning.center_freq_hz)
                    .context("rewind IQ ring")?;
                if window.samples_cu8.is_empty() {
                    bail!("ring holds no IQ for the requested window");
                }
                Ok(CapturedIq {
                    sample_rate_hz: window.sample_rate_hz,
                    center_freq_hz: window.center_freq_hz,
                    gain_db: window.gain_db,
                    start_unix_ms: window.start_unix_ms.map_or(t0, |t| t as i64),
                    partial_coverage: window.partial_coverage || window.epoch_gap || window.overrun,
                    samples_cu8: window.samples_cu8,
                })
            })
            .await
            .context("capture worker panicked")?
        }
    }

    fn start(self: &Arc<Self>, uplink: Uplink) {
        info!(
            receiver_id = self.receiver_id,
            board = ?self.info.board,
            tuner = ?self.info.tuner,
            "hardware producer started"
        );
        tokio::spawn(self.clone().produce(uplink));
    }
}

impl Drop for HardwareNode {
    fn drop(&mut self) {
        let _ = self.commands.send(ReaderCommand::Shutdown);
    }
}

#[cfg(test)]
mod tests {
    use sparks_dsp::{AudioSource, VirtualIq, adc_clip_pct};

    use crate::tap::demodulate;

    use super::*;

    fn info(board: BoardVariant) -> DeviceInfo {
        DeviceInfo {
            serial: "00000001".into(),
            board,
            tuner: TunerType::R828D,
        }
    }

    #[test]
    fn v4_and_generic_boards_advertise_distinct_capabilities() {
        let v4 = capabilities(
            &info(BoardVariant::RtlSdrBlogV4),
            "phx-v4-00000001",
            "n",
            "PHX",
        );
        assert_eq!(v4.tuner_model, "r828d_v4");
        assert_eq!(v4.serial, "00000001");
        assert!(!v4.is_virtual && v4.bias_t_allowed);
        assert_eq!(v4.supported_bands, ["airband", "ham_2m", "noaa", "hf"]);
        assert_eq!(v4.fixed_gain_table["airband"], 29.7);
        assert!(v4.freq_min_hz <= 1_000_000);

        let generic = capabilities(&info(BoardVariant::Generic), "phx-rtl-00000001", "n", "PHX");
        assert_eq!(generic.tuner_model, "r820t2");
        assert!(!generic.bias_t_allowed && generic.freq_min_hz >= 24_000_000);
        assert!(generic.supported_bands.contains(&"adsb".to_string()));
    }

    #[test]
    fn default_tap_sits_75khz_above_the_default_center() {
        let tap = default_tap();
        assert_eq!(tap.freq_hz - DEFAULT_CENTER_HZ, 75_000);
        assert_eq!(tap.mode(), pb::DemodMode::Nfm);
    }

    #[test]
    fn ring_budget_matches_thirty_seconds_of_cu8() {
        assert_eq!(
            RING_SECONDS * SUPPORTED_SAMPLE_RATE_HZ as usize * 2,
            144_000_000
        );
        assert_eq!(settle_bytes(2_400_000), 1_440_000);
        assert_eq!(gain_tenth_db(29.7), 297);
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
}
