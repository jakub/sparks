use std::f64::consts::TAU;

use anyhow::ensure;

use crate::ctcss::{CtcssDetection, CtcssDetector};
use crate::demod::{
    AUDIO_RATE_HZ, BASEBAND_RATE_HZ, CIC_ORDER, FirDecimator, NFM_DEVIATION_HZ, SquelchConfig,
    SquelchGate, SquelchMode, audio_filter, cic_taps, windowed_sinc_lowpass,
};
use crate::psd::{HannFft, NOISE_FLOOR_PERCENTILE, os_cfar_floor_dbfs};
use crate::ssb::{SsbCwDemodulator, SsbMode, ssb_bw_hz, ssb_passband_hz};
use crate::wfm::{IF_PASSBAND_HZ, WfmMonoAudioDemodulator};
use crate::{Complex32, DcBlocker, cu8_to_complex};

/// 40 ms of [`AUDIO_RATE_HZ`] audio per emitted frame.
pub const LIVE_FRAME_SAMPLES: usize = 640;
const FRAMES_PER_SEC: u32 = AUDIO_RATE_HZ / LIVE_FRAME_SAMPLES as u32;

const NFM_DEEMPHASIS_TAU_S: f64 = 750e-6;
const DEEMPHASIS_REFERENCE_HZ: f64 = 1_000.0;
const VOICE_HIGHPASS_HZ: f64 = 275.0;
const AM_AGC_TAU_S: f64 = 0.1;
const MIN_CHANNEL_CUTOFF_HZ: f64 = 2_000.0;
const MAX_CHANNEL_CUTOFF_HZ: f64 = 20_000.0;
const DEFAULT_AM_BW_HZ: u32 = 10_000;
const DEFAULT_NFM_BW_HZ: u32 = 12_500;
const DEFAULT_WFM_BW_HZ: u32 = 200_000;
/// Channelizer room beyond the SSB/CW passband edge; the product detector does the real selection.
const SSB_CHANNEL_MARGIN_HZ: f64 = 600.0;
const CTCSS_REFRESH_SECS: f64 = 1.0;
const SQUELCH_HANG_MS: u32 = 200;
#[cfg(test)]
const SQUELCH_HANG_FRAMES: u32 = 5;
const METER_SNAPSHOTS_PER_FRAME: usize = 4;
const METER_TARGET_BIN_HZ: f64 = 600.0;
const METER_MIN_FFT: usize = 256;
const METER_MAX_FFT: usize = 4_096;
/// Hann ENBW in bins: each bin of the shifted spectrum reads the power inside 1.5 bins.
const HANN_ENBW_BINS: f64 = 1.5;
/// Per-frame EMA weights, applied in dB so a strong carrier drops below the squelch in a few frames.
const LEVEL_ALPHA: f32 = 0.6;
const NOISE_ALPHA: f32 = 0.1;
const SILENT_DBFS: f32 = -120.0;
const NCO_RESYNC: u64 = 256;
/// Unit audio (full deviation / 100% AM) lands at -6 dBFS.
const PCM_UNIT: f32 = 16_384.0;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LiveMode {
    Am,
    Nfm,
    /// Broadcast WFM, mono audio only.
    WfmMono,
    /// Upper sideband: the channel frequency is the suppressed carrier (dial).
    Usb,
    /// Lower sideband: the channel frequency is the suppressed carrier (dial).
    Lsb,
    /// CW: a carrier 700 Hz above the channel (dial) frequency lands mid-passband.
    Cw,
}

impl LiveMode {
    pub fn ssb(self) -> Option<SsbMode> {
        match self {
            Self::Usb => Some(SsbMode::Usb),
            Self::Lsb => Some(SsbMode::Lsb),
            Self::Cw => Some(SsbMode::Cw),
            Self::Am | Self::Nfm | Self::WfmMono => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LiveDemodConfig {
    pub sample_rate_hz: u32,
    /// Channel center relative to the tuned center.
    pub offset_hz: f64,
    pub mode: LiveMode,
    /// Channel width; 0 picks the mode default (10 kHz AM, 12.5 kHz NFM, 200 kHz WFM, 2.8 kHz
    /// USB/LSB, 500 Hz CW). CW goes down to 200 Hz.
    pub bw_hz: u32,
    pub squelch_snr_db: f32,
    /// Forces the squelch open regardless of SNR.
    pub squelch_open: bool,
    /// 750 µs NFM de-emphasis; WFM always applies its 75 µs broadcast de-emphasis.
    pub deemphasis: bool,
}

fn effective_bw_hz(mode: LiveMode, bw_hz: u32) -> u32 {
    if let Some(ssb) = mode.ssb() {
        return ssb_bw_hz(ssb, bw_hz);
    }
    match (bw_hz, mode) {
        (0, LiveMode::Am) => DEFAULT_AM_BW_HZ,
        (0, LiveMode::Nfm) => DEFAULT_NFM_BW_HZ,
        (0, LiveMode::WfmMono) => DEFAULT_WFM_BW_HZ,
        (bw, _) => bw,
    }
}

/// Half-width of the AM/NFM channel filter for `bw_hz` (0 picks the mode default): half the
/// bandwidth, clamped to 2–20 kHz. SSB/CW channels reach just past the far passband edge. The
/// channel builds when `|offset| + cutoff <= rate / 2`.
pub fn live_channel_cutoff_hz(mode: LiveMode, bw_hz: u32) -> f64 {
    if let Some(ssb) = mode.ssb() {
        let (lo, hi) = ssb_passband_hz(ssb, bw_hz);
        return (lo.abs().max(hi.abs()) + SSB_CHANNEL_MARGIN_HZ).max(MIN_CHANNEL_CUTOFF_HZ);
    }
    (f64::from(effective_bw_hz(mode, bw_hz)) / 2.0)
        .clamp(MIN_CHANNEL_CUTOFF_HZ, MAX_CHANNEL_CUTOFF_HZ)
}

impl LiveDemodConfig {
    pub fn effective_bw_hz(&self) -> u32 {
        effective_bw_hz(self.mode, self.bw_hz)
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LiveTelemetry {
    /// Smoothed in-channel power.
    pub level_dbfs: f32,
    /// Broadband noise floor scaled to the channel bandwidth, so `snr_db = level - floor`.
    pub noise_floor_dbfs: f32,
    pub snr_db: f32,
    pub squelch_open: bool,
    pub ctcss: Option<CtcssDetection>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct LiveFrame {
    /// [`LIVE_FRAME_SAMPLES`] samples at [`AUDIO_RATE_HZ`] while the squelch is open, else empty.
    pub pcm: Vec<i16>,
    pub telemetry: LiveTelemetry,
}

impl LiveFrame {
    pub fn pcm_s16le(&self) -> Vec<u8> {
        self.pcm.iter().flat_map(|s| s.to_le_bytes()).collect()
    }
}

/// NCO mix to DC with a phase-resynced rotator, then the CIC + windowed-sinc decimation chain of
/// [`crate::NcoFirChannelizer`] down to [`BASEBAND_RATE_HZ`].
#[derive(Debug, Clone)]
enum LiveChanBackend {
    Integer {
        stage1: Option<FirDecimator<Complex32>>,
        stage2: FirDecimator<Complex32>,
        intermediate: Vec<Complex32>,
    },
    Rational(Box<crate::resample::RationalResampler>),
}

#[derive(Debug, Clone)]
struct Channelizer {
    nco_step: f64,
    nco_anchor: f64,
    nco_rot: (f64, f64),
    nco: (f64, f64),
    n: u64,
    backend: LiveChanBackend,
    mixed: Vec<Complex32>,
}

impl Channelizer {
    fn new(sample_rate_hz: u32, offset_hz: f64, cutoff_hz: f64) -> anyhow::Result<Self> {
        ensure!(
            crate::demod::supports_decimation_rate(sample_rate_hz, BASEBAND_RATE_HZ),
            "sample rate {sample_rate_hz} cannot cleanly decimate to {BASEBAND_RATE_HZ}"
        );
        let fs = f64::from(sample_rate_hz);
        ensure!(
            offset_hz.is_finite() && offset_hz.abs() + cutoff_hz <= fs / 2.0,
            "offset {offset_hz} Hz leaves no room for a ±{cutoff_hz} Hz channel"
        );
        let nco_step = -offset_hz / fs;
        let rot = TAU * nco_step;
        let backend = if sample_rate_hz.is_multiple_of(BASEBAND_RATE_HZ) {
            let output = f64::from(BASEBAND_RATE_HZ);
            let total = (sample_rate_hz / BASEBAND_RATE_HZ) as usize;
            let d2 = (4..=total)
                .find(|d| total.is_multiple_of(*d))
                .unwrap_or(total);
            let d1 = total / d2;
            let stage2_rate = output * d2 as f64;
            let transition = (output / 2.0 - cutoff_hz).max(1_000.0);
            let stage2_taps =
                ((4.0 * stage2_rate / transition).ceil() as usize | 1).clamp(31, 1023);
            LiveChanBackend::Integer {
                stage1: (d1 > 1).then(|| FirDecimator::new(cic_taps(d1, CIC_ORDER), d1)),
                stage2: FirDecimator::new(
                    windowed_sinc_lowpass(stage2_taps, cutoff_hz, stage2_rate),
                    d2,
                ),
                intermediate: Vec::new(),
            }
        } else {
            LiveChanBackend::Rational(Box::new(crate::resample::RationalResampler::new(
                sample_rate_hz,
                BASEBAND_RATE_HZ,
                cutoff_hz,
            )?))
        };
        Ok(Self {
            nco_step,
            nco_anchor: 0.0,
            nco_rot: (rot.cos(), rot.sin()),
            nco: (1.0, 0.0),
            n: 0,
            backend,
            mixed: Vec::new(),
        })
    }

    fn process(&mut self, input: &[Complex32], out: &mut Vec<Complex32>) {
        self.mixed.clear();
        for &s in input {
            if self.n.is_multiple_of(NCO_RESYNC) {
                let phase = TAU * self.nco_anchor;
                self.nco = (phase.cos(), phase.sin());
                self.nco_anchor =
                    (self.nco_anchor + self.nco_step * NCO_RESYNC as f64).rem_euclid(1.0);
            }
            let (c, si) = self.nco;
            self.mixed.push(s * Complex32::new(c as f32, si as f32));
            let (rc, rs) = self.nco_rot;
            self.nco = (c * rc - si * rs, c * rs + si * rc);
            self.n += 1;
        }
        match &mut self.backend {
            LiveChanBackend::Integer {
                stage1,
                stage2,
                intermediate,
            } => match stage1 {
                Some(stage1) => {
                    intermediate.clear();
                    stage1.process(&self.mixed, intermediate);
                    stage2.process(intermediate, out);
                }
                None => stage2.process(&self.mixed, out),
            },
            LiveChanBackend::Rational(rs) => {
                rs.process_into(&self.mixed, out);
            }
        }
    }
}

/// Hann FFT snapshots of the wideband input: in-channel power and the broadband floor.
struct PowerMeter {
    fft: HannFft,
    spacing: usize,
    countdown: usize,
    snapshot: Vec<Complex32>,
    power: Vec<f64>,
    acc: Vec<f64>,
    count: usize,
    channel_bins: std::ops::RangeInclusive<usize>,
}

impl std::fmt::Debug for PowerMeter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PowerMeter")
            .field("fft_len", &self.fft.len())
            .field("spacing", &self.spacing)
            .field("channel_bins", &self.channel_bins)
            .finish_non_exhaustive()
    }
}

impl PowerMeter {
    fn new(sample_rate_hz: u32, offset_hz: f64, bw_hz: f64) -> Self {
        let fs = f64::from(sample_rate_hz);
        let fft_len = ((fs / METER_TARGET_BIN_HZ) as usize)
            .next_power_of_two()
            .clamp(METER_MIN_FFT, METER_MAX_FFT);
        let frame_input = (sample_rate_hz / FRAMES_PER_SEC) as usize;
        let spacing = (frame_input / METER_SNAPSHOTS_PER_FRAME).max(fft_len);
        let bin_hz = fs / fft_len as f64;
        let half = (fft_len / 2) as f64;
        let last = (fft_len - 1) as f64;
        let lo = ((offset_hz - bw_hz / 2.0) / bin_hz + half)
            .ceil()
            .clamp(0.0, last) as usize;
        let hi = ((offset_hz + bw_hz / 2.0) / bin_hz + half)
            .floor()
            .clamp(0.0, last) as usize;
        let (lo, hi) = if lo > hi {
            let nearest = (offset_hz / bin_hz + half).round().clamp(0.0, last) as usize;
            (nearest, nearest)
        } else {
            (lo, hi)
        };
        Self {
            fft: HannFft::new(fft_len),
            spacing,
            countdown: 0,
            snapshot: Vec::with_capacity(fft_len),
            power: vec![0.0; fft_len],
            acc: vec![0.0; fft_len],
            count: 0,
            channel_bins: lo..=hi,
        }
    }

    fn feed(&mut self, mut input: &[Complex32]) {
        let n = self.fft.len();
        while !input.is_empty() {
            if self.countdown > 0 {
                let skip = self.countdown.min(input.len());
                self.countdown -= skip;
                input = &input[skip..];
                continue;
            }
            let take = (n - self.snapshot.len()).min(input.len());
            self.snapshot.extend_from_slice(&input[..take]);
            input = &input[take..];
            if self.snapshot.len() == n {
                self.fft.power_shifted(&self.snapshot, &mut self.power);
                self.acc
                    .iter_mut()
                    .zip(&self.power)
                    .for_each(|(a, p)| *a += p);
                self.count += 1;
                self.snapshot.clear();
                self.countdown = self.spacing - n;
            }
        }
    }

    /// `(channel power, channel-bandwidth noise)` in linear full-scale units since the last take.
    fn take(&mut self) -> Option<(f64, f64)> {
        if self.count == 0 {
            return None;
        }
        let count = self.count as f64;
        let spectrum_db: Vec<f32> = self
            .acc
            .iter()
            .map(|&p| (10.0 * (p / count + 1e-20).log10()) as f32)
            .collect();
        let n = spectrum_db.len();
        let guard = (n / 128).clamp(2, 8);
        let ref_bins = (n / 16).clamp(16, 96);
        let local_floor = os_cfar_floor_dbfs(&spectrum_db, guard, ref_bins, NOISE_FLOOR_PERCENTILE);
        let bins = self.channel_bins.clone();
        let num_bins = bins.clone().count() as f64;
        let ch_floor_db = {
            let mut f: Vec<f32> = local_floor[bins.clone()].to_vec();
            f.sort_by(f32::total_cmp);
            f[f.len() / 2]
        };
        let floor_per_bin = 10f64.powf(f64::from(ch_floor_db) / 10.0)
            / mean_of_exponentials_quantile(self.count, NOISE_FLOOR_PERCENTILE);
        let level = self.acc[bins].iter().sum::<f64>() / count / HANN_ENBW_BINS;
        let noise = floor_per_bin * num_bins / HANN_ENBW_BINS;
        self.acc.iter_mut().for_each(|a| *a = 0.0);
        self.count = 0;
        Some((level, noise))
    }
}

/// `p`-quantile of the mean of `k` independent unit-mean exponentials, i.e. `Gamma(k, 1/k)`. A
/// white-noise periodogram bin averaged over `k` snapshots follows it, so dividing the spectrum's
/// `p`-quantile by this recovers the true mean noise power per bin.
fn mean_of_exponentials_quantile(k: usize, p: f64) -> f64 {
    let k = k.max(1);
    let cdf = |x: f64| {
        let y = x * k as f64;
        let mut term = 1.0;
        let mut sum = 1.0;
        for i in 1..k {
            term *= y / i as f64;
            sum += term;
        }
        1.0 - (-y).exp() * sum
    };
    let (mut lo, mut hi) = (0.0, 4.0);
    for _ in 0..60 {
        let mid = 0.5 * (lo + hi);
        if cdf(mid) < p {
            lo = mid;
        } else {
            hi = mid;
        }
    }
    0.5 * (lo + hi)
}

#[derive(Debug, Clone)]
enum AudioPath {
    Am {
        channelizer: Channelizer,
        filter: FirDecimator<f32>,
        agc_alpha: f32,
        carrier: Option<f32>,
    },
    Nfm {
        channelizer: Channelizer,
        filter: FirDecimator<f32>,
        prev: Complex32,
    },
    Wfm(Box<WfmMonoAudioDemodulator>),
    Ssb {
        channelizer: Channelizer,
        demod: Box<SsbCwDemodulator>,
    },
}

fn to_db(power: f64) -> f32 {
    (10.0 * power.max(1e-20).log10()) as f32
}

/// Streaming single-channel monitor: tunes one channel out of any 48 kHz-multiple capture,
/// demodulates AM, NFM, WFM mono, USB, LSB or CW to [`AUDIO_RATE_HZ`], and emits [`LIVE_FRAME_SAMPLES`] frames
/// with level, broadband noise floor, SNR squelch and (NFM) rolling CTCSS telemetry.
#[derive(Debug)]
pub struct LiveDemodulator {
    cfg: LiveDemodConfig,
    dc_blocker: DcBlocker,
    path: AudioPath,
    meter: PowerMeter,
    frame_input: usize,
    pending_byte: Option<u8>,
    baseband: Vec<Complex32>,
    gate_baseband: Vec<Complex32>,
    detected: Vec<f32>,
    audio: Vec<f32>,
    pending: Vec<f32>,
    /// NFM discriminator audio ahead of de-emphasis and the voice high-pass, aligned with `pending`.
    pending_raw: Vec<f32>,
    deemphasis_alpha: f32,
    deemphasis_gain: f32,
    deemphasis_state: f32,
    highpass_alpha: f32,
    highpass_state: f32,
    level: Option<f32>,
    noise: Option<f32>,
    gate: SquelchGate,
    ctcss: Option<CtcssDetector>,
    ctcss_current: Option<CtcssDetection>,
}

impl LiveDemodulator {
    pub fn new(cfg: LiveDemodConfig) -> anyhow::Result<Self> {
        ensure!(cfg.sample_rate_hz > 0, "sample rate must be non-zero");
        let cutoff = live_channel_cutoff_hz(cfg.mode, cfg.bw_hz);
        let (meter_center, meter_bw) = match cfg.mode {
            LiveMode::Am | LiveMode::Nfm => (cfg.offset_hz, 2.0 * cutoff),
            LiveMode::WfmMono => (cfg.offset_hz, 2.0 * IF_PASSBAND_HZ),
            LiveMode::Usb | LiveMode::Lsb | LiveMode::Cw => {
                let ssb = cfg.mode.ssb().expect("ssb mode");
                let (lo, hi) = ssb_passband_hz(ssb, cfg.bw_hz);
                (cfg.offset_hz + (lo + hi) / 2.0, hi - lo)
            }
        };
        let path = match cfg.mode {
            LiveMode::Am => AudioPath::Am {
                channelizer: Channelizer::new(cfg.sample_rate_hz, cfg.offset_hz, cutoff)?,
                filter: audio_filter(),
                agc_alpha: (1.0 - (-1.0 / (f64::from(BASEBAND_RATE_HZ) * AM_AGC_TAU_S)).exp())
                    as f32,
                carrier: None,
            },
            LiveMode::Nfm => AudioPath::Nfm {
                channelizer: Channelizer::new(cfg.sample_rate_hz, cfg.offset_hz, cutoff)?,
                filter: audio_filter(),
                prev: Complex32::default(),
            },
            LiveMode::WfmMono => AudioPath::Wfm(Box::new(WfmMonoAudioDemodulator::new(
                cfg.sample_rate_hz,
                cfg.offset_hz,
            )?)),
            LiveMode::Usb | LiveMode::Lsb | LiveMode::Cw => AudioPath::Ssb {
                channelizer: Channelizer::new(cfg.sample_rate_hz, cfg.offset_hz, cutoff)?,
                demod: Box::new(SsbCwDemodulator::new(
                    cfg.mode.ssb().expect("ssb mode"),
                    cfg.bw_hz,
                )),
            },
        };
        let audio_rate = f64::from(AUDIO_RATE_HZ);
        let deemph_corner = TAU * DEEMPHASIS_REFERENCE_HZ * NFM_DEEMPHASIS_TAU_S;
        let mut gate = SquelchGate::new(
            SquelchConfig {
                open_snr_db: cfg.squelch_snr_db,
                hang_ms: SQUELCH_HANG_MS,
                min_clip_ms: 0,
                max_clip_ms: u32::MAX,
            },
            BASEBAND_RATE_HZ,
        );
        match cfg.mode {
            LiveMode::Am => gate.set_mode(SquelchMode::AmModulation),
            LiveMode::Nfm => gate.set_mode(SquelchMode::NfmQuieting {
                channel_bw_hz: 2.0 * cutoff,
            }),
            LiveMode::Usb | LiveMode::Lsb | LiveMode::Cw => gate.set_mode(SquelchMode::SsbCw),
            LiveMode::WfmMono => gate.set_mode(SquelchMode::Energy),
        }
        Ok(Self {
            dc_blocker: DcBlocker::default(),
            meter: PowerMeter::new(cfg.sample_rate_hz, meter_center, meter_bw),
            frame_input: (cfg.sample_rate_hz / FRAMES_PER_SEC).max(1) as usize,
            pending_byte: None,
            path,
            baseband: Vec::new(),
            gate_baseband: Vec::new(),
            detected: Vec::new(),
            audio: Vec::new(),
            pending: Vec::new(),
            pending_raw: Vec::new(),
            deemphasis_alpha: (1.0 - (-1.0 / (audio_rate * NFM_DEEMPHASIS_TAU_S)).exp()) as f32,
            deemphasis_gain: (1.0 + deemph_corner * deemph_corner).sqrt() as f32,
            deemphasis_state: 0.0,
            highpass_alpha: (1.0 - (-TAU * VOICE_HIGHPASS_HZ / audio_rate).exp()) as f32,
            highpass_state: 0.0,
            level: None,
            noise: None,
            gate,
            ctcss: (cfg.mode == LiveMode::Nfm).then(|| CtcssDetector::new(AUDIO_RATE_HZ)),
            ctcss_current: None,
            cfg,
        })
    }

    pub fn config(&self) -> &LiveDemodConfig {
        &self.cfg
    }

    pub fn set_squelch(&mut self, snr_db: f32, force_open: bool) {
        self.cfg.squelch_snr_db = snr_db;
        self.cfg.squelch_open = force_open;
        self.gate.set_open_snr_db(snr_db);
    }

    pub fn set_deemphasis(&mut self, on: bool) {
        self.cfg.deemphasis = on;
    }

    /// Accepts any chunking: an odd trailing byte is held for the next call.
    pub fn push_cu8(&mut self, cu8: &[u8]) -> Vec<LiveFrame> {
        let mut bytes = cu8;
        let mut samples = Vec::with_capacity(cu8.len() / 2 + 1);
        if let (Some(i), Some((&q, rest))) = (self.pending_byte, bytes.split_first()) {
            samples.extend(cu8_to_complex(&[i, q]));
            self.pending_byte = None;
            bytes = rest;
        }
        samples.extend(cu8_to_complex(bytes));
        if bytes.len() % 2 == 1 {
            self.pending_byte = bytes.last().copied();
        }
        self.push_complex(&samples)
    }

    pub fn push_complex(&mut self, input: &[Complex32]) -> Vec<LiveFrame> {
        let mut clean = input.to_vec();
        self.dc_blocker.process_in_place(&mut clean);
        let mut frames = Vec::new();
        for block in clean.chunks(self.frame_input) {
            self.meter.feed(block);
            self.demodulate(block);
            while self.pending.len() >= LIVE_FRAME_SAMPLES {
                frames.push(self.next_frame());
            }
        }
        frames
    }

    fn demodulate(&mut self, block: &[Complex32]) {
        self.audio.clear();
        match &mut self.path {
            AudioPath::Am {
                channelizer,
                filter,
                agc_alpha,
                carrier,
            } => {
                self.baseband.clear();
                channelizer.process(block, &mut self.baseband);
                self.gate_baseband.extend_from_slice(&self.baseband);
                self.detected.clear();
                for z in &self.baseband {
                    let mag = z.norm();
                    let c = carrier.get_or_insert(mag);
                    *c += *agc_alpha * (mag - *c);
                    self.detected.push((mag - *c) / c.max(1e-9));
                }
                filter.process(&self.detected, &mut self.audio);
                self.pending.extend_from_slice(&self.audio);
            }
            AudioPath::Nfm {
                channelizer,
                filter,
                prev,
            } => {
                self.baseband.clear();
                channelizer.process(block, &mut self.baseband);
                self.gate_baseband.extend_from_slice(&self.baseband);
                let gain = (f64::from(BASEBAND_RATE_HZ) / (TAU * NFM_DEVIATION_HZ)) as f32;
                self.detected.clear();
                for &z in &self.baseband {
                    self.detected.push((z * prev.conj()).arg() * gain);
                    *prev = z;
                }
                filter.process(&self.detected, &mut self.audio);
                self.pending_raw.extend_from_slice(&self.audio);
                for &x in &self.audio {
                    self.deemphasis_state += self.deemphasis_alpha * (x - self.deemphasis_state);
                    let shaped = if self.cfg.deemphasis {
                        self.deemphasis_state * self.deemphasis_gain
                    } else {
                        x
                    };
                    let high = shaped - self.highpass_state;
                    self.highpass_state += self.highpass_alpha * high;
                    self.pending.push((1.0 - 0.5 * self.highpass_alpha) * high);
                }
            }
            AudioPath::Wfm(demod) => {
                self.pending.extend(demod.process_complex(block));
            }
            AudioPath::Ssb { channelizer, demod } => {
                self.baseband.clear();
                channelizer.process(block, &mut self.baseband);
                self.pending.extend(demod.process(&self.baseband));
            }
        }
    }

    fn update_levels(&mut self) {
        if let Some((level, noise)) = self.meter.take() {
            let ema = |prev: Option<f32>, new: f32, alpha: f32| {
                Some(prev.map_or(new, |p| p + alpha * (new - p)))
            };
            self.level = ema(self.level, to_db(level), LEVEL_ALPHA);
            self.noise = ema(self.noise, to_db(noise), NOISE_ALPHA);
        }
    }

    fn next_frame(&mut self) -> LiveFrame {
        self.update_levels();
        let level_dbfs = self.level.unwrap_or(SILENT_DBFS);
        let noise_floor_dbfs = self.noise.unwrap_or(SILENT_DBFS);
        let snr_db = level_dbfs - noise_floor_dbfs;

        let bb_take = (LIVE_FRAME_SAMPLES * (BASEBAND_RATE_HZ / AUDIO_RATE_HZ) as usize)
            .min(self.gate_baseband.len());
        let bb_slice: Vec<Complex32> = self.gate_baseband.drain(..bb_take).collect();
        let gate_open = self.gate.step_streaming_frame(snr_db, &bb_slice);
        let squelch_open = self.cfg.squelch_open || gate_open;

        let audio: Vec<f32> = self.pending.drain(..LIVE_FRAME_SAMPLES).collect();
        let raw_len = LIVE_FRAME_SAMPLES.min(self.pending_raw.len());
        let raw: Vec<f32> = self.pending_raw.drain(..raw_len).collect();
        if let Some(detector) = &mut self.ctcss {
            if squelch_open {
                detector.extend(&raw);
                if detector.observed_secs() >= CTCSS_REFRESH_SECS {
                    self.ctcss_current = detector.detect();
                    detector.reset();
                }
            } else {
                detector.reset();
                self.ctcss_current = None;
            }
        }

        let pcm = if squelch_open {
            audio
                .iter()
                .map(|&x| (x * PCM_UNIT).round().clamp(-32_767.0, 32_767.0) as i16)
                .collect()
        } else {
            Vec::new()
        };
        LiveFrame {
            pcm,
            telemetry: LiveTelemetry {
                level_dbfs,
                noise_floor_dbfs,
                snr_db,
                squelch_open,
                ctcss: self.ctcss_current,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{AudioSource, VirtualIq};

    const TONE_HZ: f64 = 1_000.0;

    fn cfg(sample_rate_hz: u32, offset_hz: f64, mode: LiveMode) -> LiveDemodConfig {
        LiveDemodConfig {
            sample_rate_hz,
            offset_hz,
            mode,
            bw_hz: 0,
            squelch_snr_db: 10.0,
            squelch_open: false,
            deemphasis: true,
        }
    }

    fn run(demod: &mut LiveDemodulator, cu8: &[u8]) -> Vec<LiveFrame> {
        cu8.chunks(77_777).flat_map(|c| demod.push_cu8(c)).collect()
    }

    fn audio(frames: &[LiveFrame]) -> Vec<f32> {
        frames
            .iter()
            .flat_map(|f| f.pcm.iter().map(|&s| f32::from(s) / PCM_UNIT))
            .collect()
    }

    /// Least-squares amplitude of a `freq_hz` sinusoid.
    fn tone_amplitude(audio: &[f32], freq_hz: f64) -> f64 {
        let w = TAU * freq_hz / f64::from(AUDIO_RATE_HZ);
        let (re, im) = audio
            .iter()
            .enumerate()
            .fold((0.0, 0.0), |(re, im), (i, &x)| {
                let x = f64::from(x);
                (re + x * (w * i as f64).cos(), im + x * (w * i as f64).sin())
            });
        2.0 * (re * re + im * im).sqrt() / audio.len() as f64
    }

    fn assert_db_near(actual: f64, expected: f64, tol_db: f64, what: &str) {
        let err = 20.0 * (actual / expected).log10();
        assert!(
            err.abs() < tol_db,
            "{what}: {actual:.4} vs {expected:.4} ({err:+.2} dB)"
        );
    }

    #[test]
    fn frames_are_40ms_of_16khz_s16le() {
        let rate = 240_000;
        let cu8 = VirtualIq::new(rate, 1)
            .noise_floor_dbfs(-50.0)
            .nfm(
                30_000.0,
                -25.0,
                3_000.0,
                AudioSource::Tone { freq_hz: TONE_HZ },
            )
            .next_cu8(rate as usize);
        let mut demod = LiveDemodulator::new(cfg(rate, 30_000.0, LiveMode::Nfm)).unwrap();
        let frames = run(&mut demod, &cu8);
        assert!((23..=25).contains(&frames.len()), "{}", frames.len());
        let open = frames.iter().find(|f| f.telemetry.squelch_open).unwrap();
        assert_eq!(open.pcm.len(), LIVE_FRAME_SAMPLES);
        assert_eq!(open.pcm_s16le().len(), 1_280);
    }

    #[test]
    fn am_recovers_tone_with_carrier_agc_at_every_rate() {
        for rate in [240_000u32, 960_000, 2_400_000] {
            let offset = -f64::from(rate) / 6.0;
            let cu8 = VirtualIq::new(rate, 2)
                .noise_floor_dbfs(-50.0)
                .am(offset, -20.0, 0.6, AudioSource::Tone { freq_hz: TONE_HZ })
                .next_cu8(rate as usize);
            let mut demod = LiveDemodulator::new(cfg(rate, offset, LiveMode::Am)).unwrap();
            let frames = run(&mut demod, &cu8);
            let tail = &frames[10..];
            assert!(tail.iter().all(|f| f.telemetry.squelch_open), "{rate}");
            assert!(tail[0].telemetry.snr_db > 20.0, "{:?}", tail[0].telemetry);
            let level = tail[0].telemetry.level_dbfs;
            assert!(
                (level - (-20.0)).abs() < 1.5,
                "{rate}: am level {level:.2} dBFS"
            );
            assert_eq!(tail[0].telemetry.ctcss, None);
            assert_db_near(tone_amplitude(&audio(tail), TONE_HZ), 0.6, 1.0, "am tone");
        }
    }

    #[test]
    fn nfm_tone_level_with_and_without_deemphasis() {
        let rate = 960_000;
        let offset = 100_000.0;
        let synth = |tone: f64| {
            VirtualIq::new(rate, 3)
                .noise_floor_dbfs(-50.0)
                .nfm(offset, -25.0, 3_000.0, AudioSource::Tone { freq_hz: tone })
                .next_cu8(rate as usize)
        };
        let level = |tone: f64, deemphasis: bool| {
            let mut c = cfg(rate, offset, LiveMode::Nfm);
            c.deemphasis = deemphasis;
            let mut demod = LiveDemodulator::new(c).unwrap();
            let frames = run(&mut demod, &synth(tone));
            assert!(frames[5..].iter().all(|f| f.telemetry.squelch_open));
            tone_amplitude(&audio(&frames[5..]), tone)
        };
        let unit = 3_000.0 / NFM_DEVIATION_HZ;
        assert_db_near(level(1_000.0, true), unit, 1.0, "1 kHz de-emphasized");
        assert_db_near(level(1_000.0, false), unit, 1.0, "1 kHz flat");
        let tilt = 20.0 * (level(3_000.0, false) / level(3_000.0, true)).log10();
        let corner = |f: f64| (1.0 + (TAU * f * NFM_DEEMPHASIS_TAU_S).powi(2)).sqrt();
        let expected = 20.0 * (corner(3_000.0) / corner(1_000.0)).log10();
        assert!(
            (tilt - expected).abs() < 1.0,
            "tilt {tilt:.2} dB vs {expected:.2}"
        );
    }

    #[test]
    fn nfm_rolling_ctcss_tracks_the_tone_and_clears_on_close() {
        let rate = 2_400_000;
        let offset = -300_000.0;
        let keyed = VirtualIq::new(rate, 4)
            .noise_floor_dbfs(-55.0)
            .nfm(
                offset,
                -25.0,
                3_000.0,
                AudioSource::VoiceWithCtcss { ctcss_hz: 162.2 },
            )
            .next_cu8(rate as usize * 5 / 2);
        let quiet = VirtualIq::new(rate, 5)
            .noise_floor_dbfs(-55.0)
            .next_cu8(rate as usize);
        let mut demod = LiveDemodulator::new(cfg(rate, offset, LiveMode::Nfm)).unwrap();
        let frames = run(&mut demod, &keyed);
        assert!(frames[3..].iter().all(|f| f.telemetry.squelch_open));
        assert_eq!(
            frames[10].telemetry.ctcss, None,
            "needs a full second first"
        );
        let first = frames
            .iter()
            .position(|f| f.telemetry.ctcss.is_some())
            .expect("PL detected while keyed");
        assert!(first <= 30, "first PL at frame {first}");
        for f in &frames[first..] {
            let pl = f.telemetry.ctcss.expect("PL persists between refreshes");
            assert_eq!(pl.hz, 162.2);
            assert!(pl.confidence > 0.7, "{pl:?}");
        }
        let after = run(&mut demod, &quiet);
        let closed = after
            .iter()
            .position(|f| !f.telemetry.squelch_open)
            .expect("squelch closes on dead air");
        assert!(
            closed <= SQUELCH_HANG_FRAMES as usize + 4,
            "closed at {closed}"
        );
        for f in &after[closed..] {
            assert!(!f.telemetry.squelch_open);
            assert!(f.pcm.is_empty());
            assert_eq!(f.telemetry.ctcss, None);
        }
    }

    #[test]
    fn wfm_mono_recovers_broadcast_tone() {
        for rate in [960_000u32, 2_400_000] {
            let offset = 300_000.0;
            let cu8 = VirtualIq::new(rate, 6)
                .noise_floor_dbfs(-45.0)
                .nfm(
                    offset,
                    -15.0,
                    45_000.0,
                    AudioSource::Tone { freq_hz: TONE_HZ },
                )
                .next_cu8(rate as usize);
            let mut demod = LiveDemodulator::new(cfg(rate, offset, LiveMode::WfmMono)).unwrap();
            let frames = run(&mut demod, &cu8);
            assert!(
                frames[5..].iter().all(|f| f.telemetry.squelch_open),
                "{rate}"
            );
            let deemph =
                1.0 / (1.0 + (TAU * TONE_HZ * crate::wfm::WFM_DEEMPHASIS_TAU_S).powi(2)).sqrt();
            assert_db_near(
                tone_amplitude(&audio(&frames[5..]), TONE_HZ),
                0.6 * deemph,
                1.0,
                "wfm tone",
            );
        }
        let narrow = LiveDemodulator::new(cfg(240_000, 0.0, LiveMode::WfmMono));
        assert!(narrow.is_err(), "240 kS/s has no room for a WFM channel");
    }

    #[test]
    fn squelch_gates_noise_and_can_be_forced_open() {
        let rate = 960_000;
        let noise = VirtualIq::new(rate, 7)
            .noise_floor_dbfs(-40.0)
            .next_cu8(rate as usize);
        let mut demod = LiveDemodulator::new(cfg(rate, 50_000.0, LiveMode::Nfm)).unwrap();
        let frames = run(&mut demod, &noise);
        assert!(!frames.is_empty());
        for f in &frames {
            assert!(!f.telemetry.squelch_open, "{:?}", f.telemetry);
            assert!(f.pcm.is_empty());
            assert!(f.telemetry.noise_floor_dbfs.is_finite());
        }
        let mean_snr = frames.iter().map(|f| f.telemetry.snr_db).sum::<f32>() / frames.len() as f32;
        assert!(
            mean_snr.abs() < 1.0,
            "white noise reads {mean_snr:+.2} dB SNR"
        );

        demod.set_squelch(10.0, true);
        let forced = run(&mut demod, &noise);
        assert!(
            forced
                .iter()
                .all(|f| f.telemetry.squelch_open && f.pcm.len() == LIVE_FRAME_SAMPLES)
        );

        demod.set_squelch(-20.0, false);
        let low = run(&mut demod, &noise);
        assert!(low.iter().all(|f| f.telemetry.squelch_open));
    }

    #[test]
    fn low_squelch_stays_closed_on_white_noise() {
        for (rate, offset, mode) in [
            (960_000u32, 50_000.0, LiveMode::Nfm),
            (2_400_000, -300_000.0, LiveMode::Am),
            (960_000, 200_000.0, LiveMode::WfmMono),
        ] {
            let noise = VirtualIq::new(rate, 8)
                .noise_floor_dbfs(-40.0)
                .next_cu8(rate as usize * 2);
            let mut c = cfg(rate, offset, mode);
            c.squelch_snr_db = 2.5;
            let mut demod = LiveDemodulator::new(c).unwrap();
            let frames = run(&mut demod, &noise);
            let mean_snr =
                frames.iter().map(|f| f.telemetry.snr_db).sum::<f32>() / frames.len() as f32;
            assert!(mean_snr.abs() < 1.0, "{mode:?}: {mean_snr:+.2} dB");
            let open = frames.iter().filter(|f| f.telemetry.squelch_open).count();
            assert_eq!(open, 0, "{mode:?}: 2.5 dB squelch opened on noise");
        }
    }

    #[test]
    fn noise_floor_quantile_matches_the_chi_square_tables() {
        // chi2_2k 25th percentiles / 2k: k=1 -> ln(4/3), k=4 -> 5.0706/8.
        assert!((mean_of_exponentials_quantile(1, 0.25) - (4.0f64 / 3.0).ln()).abs() < 1e-9);
        assert!((mean_of_exponentials_quantile(4, 0.25) - 5.0706 / 8.0).abs() < 1e-4);
    }

    #[test]
    fn odd_cu8_chunks_match_even_chunks() {
        let rate = 960_000;
        let cu8 = VirtualIq::new(rate, 9)
            .noise_floor_dbfs(-50.0)
            .nfm(0.0, -25.0, 3_000.0, AudioSource::Tone { freq_hz: TONE_HZ })
            .next_cu8(rate as usize / 2);
        let mut c = cfg(rate, 0.0, LiveMode::Nfm);
        c.squelch_open = true;
        let mut even = LiveDemodulator::new(c).unwrap();
        let mut odd = LiveDemodulator::new(c).unwrap();
        let a: Vec<LiveFrame> = cu8.chunks(80_000).flat_map(|b| even.push_cu8(b)).collect();
        let b: Vec<LiveFrame> = cu8.chunks(77_777).flat_map(|b| odd.push_cu8(b)).collect();
        assert!(a.len() >= 10);
        assert_eq!(audio(&a), audio(&b));
    }

    #[test]
    fn channel_on_the_usable_edge_of_240k_builds() {
        let rate = 240_000;
        for mode in [LiveMode::Am, LiveMode::Nfm] {
            for offset in [100_000.0, -100_000.0] {
                let mut c = cfg(rate, offset, mode);
                c.bw_hz = 200_000;
                assert_eq!(live_channel_cutoff_hz(mode, c.bw_hz), 20_000.0);
                let mut demod = LiveDemodulator::new(c)
                    .unwrap_or_else(|e| panic!("{mode:?} at {offset} Hz: {e:#}"));
                let cu8 = VirtualIq::new(rate, 10)
                    .noise_floor_dbfs(-50.0)
                    .next_cu8(rate as usize / 2);
                assert!(!run(&mut demod, &cu8).is_empty());
            }
        }
    }

    #[test]
    fn ssb_and_cw_modes_demodulate_end_to_end() {
        let rate = 960_000;
        let offset = 100_000.0;
        for (mode, tone_offset, audio_hz) in [
            (LiveMode::Usb, 1_000.0, 1_000.0),
            (LiveMode::Lsb, -1_000.0, 1_000.0),
            (LiveMode::Cw, 700.0, 700.0),
        ] {
            let cu8 = VirtualIq::new(rate, 11)
                .noise_floor_dbfs(-60.0)
                .tone(offset + tone_offset, -30.0)
                .next_cu8(rate as usize * 3 / 2);
            let mut demod = LiveDemodulator::new(cfg(rate, offset, mode)).unwrap();
            let frames = run(&mut demod, &cu8);
            assert!(
                (36..=38).contains(&frames.len()),
                "{mode:?}: {}",
                frames.len()
            );
            let tail = &frames[12..];
            assert!(tail.iter().all(|f| f.telemetry.squelch_open), "{mode:?}");
            assert!(
                tail[0].telemetry.snr_db > 15.0,
                "{mode:?}: {:?}",
                tail[0].telemetry
            );
            assert_eq!(tail[0].telemetry.ctcss, None);
            let pcm = audio(tail);
            let wanted = tone_amplitude(&pcm, audio_hz);
            assert_db_near(wanted, 0.5, 1.5, "ssb agc level");
            let leak = tone_amplitude(&pcm, audio_hz + 400.0);
            assert!(leak < wanted / 30.0, "{mode:?}: {leak} vs {wanted}");
        }
        let usb = cfg(rate, offset, LiveMode::Usb);
        assert_eq!(usb.effective_bw_hz(), 2_800);
        let mut cw = cfg(rate, offset, LiveMode::Cw);
        assert_eq!(cw.effective_bw_hz(), 500);
        cw.bw_hz = 200;
        assert_eq!(cw.effective_bw_hz(), 200);
        assert!(LiveDemodulator::new(cw).is_ok());
        assert_eq!(live_channel_cutoff_hz(LiveMode::Usb, 0), 3_700.0);
        assert_eq!(live_channel_cutoff_hz(LiveMode::Cw, 0), 2_000.0);
    }

    #[test]
    fn narrow_cw_meter_reads_the_bin_nearest_the_pitch() {
        let rate = 2_400_000;
        let cu8 = VirtualIq::new(rate, 13)
            .noise_floor_dbfs(-60.0)
            .tone(700.0, -30.0)
            .next_cu8(rate as usize);
        let meter = |mode: LiveMode, bw_hz: u32| {
            let mut demod = LiveDemodulator::new(LiveDemodConfig {
                bw_hz,
                ..cfg(rate, 0.0, mode)
            })
            .unwrap();
            let last = run(&mut demod, &cu8).last().unwrap().telemetry;
            (demod.meter.channel_bins.clone(), last)
        };
        let (bins, cw) = meter(LiveMode::Cw, 200);
        assert_eq!(bins, 2_049..=2_049, "585.9 Hz bin, not 1171.9 Hz");
        let (_, usb) = meter(LiveMode::Usb, 0);
        // One Hann bin holds 2/3 of an on-bin tone over its 1.5-bin ENBW (-1.8 dB) plus 0.2 dB of
        // scalloping at 700 Hz; bin 2050 would read a further 3.7 dB low.
        assert!(
            (cw.level_dbfs - usb.level_dbfs).abs() < 2.5,
            "CW {cw:?} vs USB {usb:?}"
        );
        assert!(cw.snr_db > 20.0, "{cw:?}");
    }

    #[test]
    fn ssb_squelch_closes_on_white_noise() {
        let rate = 240_000;
        let noise = VirtualIq::new(rate, 12)
            .noise_floor_dbfs(-40.0)
            .next_cu8(rate as usize * 2);
        for mode in [LiveMode::Usb, LiveMode::Lsb, LiveMode::Cw] {
            let mut demod = LiveDemodulator::new(cfg(rate, 20_000.0, mode)).unwrap();
            let frames = run(&mut demod, &noise);
            assert!(!frames.is_empty());
            assert!(
                frames
                    .iter()
                    .all(|f| !f.telemetry.squelch_open && f.pcm.is_empty()),
                "{mode:?}"
            );
        }
    }

    #[test]
    fn rejects_channels_outside_the_capture() {
        assert!(LiveDemodulator::new(cfg(240_000, 115_000.0, LiveMode::Nfm)).is_err());
        assert!(LiveDemodulator::new(cfg(999_999, 0.0, LiveMode::Am)).is_err());
        assert!(LiveDemodulator::new(cfg(2_000_000, 0.0, LiveMode::Am)).is_ok());
        assert!(LiveDemodulator::new(cfg(2_048_000, 0.0, LiveMode::Nfm)).is_ok());
        assert!(LiveDemodulator::new(cfg(240_000, 90_000.0, LiveMode::Am)).is_ok());
    }
}
