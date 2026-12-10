use std::f64::consts::{PI, TAU};
use std::fmt;
use std::io::Cursor;
use std::ops::{Add, Mul};

use anyhow::ensure;
use serde::{Deserialize, Serialize};

use crate::ctcss::{CtcssDetection, CtcssDetector};
use crate::psd::{noise_floor_dbfs, welch_psd_dbfs};
use crate::{Complex32, adc_clip_pct, cu8_to_complex};

pub const BASEBAND_RATE_HZ: u32 = 48_000;
pub const AUDIO_RATE_HZ: u32 = 16_000;
pub const DEFAULT_CHANNEL_CUTOFF_HZ: f64 = 9_000.0;
pub const NFM_DEVIATION_HZ: f64 = 5_000.0;

pub(crate) const CIC_ORDER: usize = 3;
const AUDIO_DECIM: usize = (BASEBAND_RATE_HZ / AUDIO_RATE_HZ) as usize;
const AUDIO_CUTOFF_HZ: f64 = 3_400.0;
const AUDIO_TAPS: usize = 95;
pub(crate) const DC_BLOCK_POLE: f32 = 0.995;
const WAV_HEADROOM: f32 = 0.95;

/// Stateful polyphase-free FIR decimator: history carries across calls so chunk boundaries are
/// seamless.
#[derive(Debug, Clone)]
pub(crate) struct FirDecimator<T> {
    taps: Vec<f32>,
    decim: usize,
    buf: Vec<T>,
    next: usize,
}

impl<T> FirDecimator<T>
where
    T: Copy + Default + Add<Output = T> + Mul<f32, Output = T>,
{
    pub(crate) fn new(taps: Vec<f32>, decim: usize) -> Self {
        let history = taps.len() - 1;
        Self {
            buf: vec![T::default(); history],
            next: history,
            taps,
            decim: decim.max(1),
        }
    }

    pub(crate) fn process(&mut self, input: &[T], out: &mut Vec<T>) {
        self.buf.extend_from_slice(input);
        while self.next < self.buf.len() {
            let newest = self.next;
            let acc = self
                .taps
                .iter()
                .enumerate()
                .fold(T::default(), |acc, (k, &tap)| {
                    acc + self.buf[newest - k] * tap
                });
            out.push(acc);
            self.next += self.decim;
        }
        let consumed = self.buf.len() - (self.taps.len() - 1);
        self.buf.drain(..consumed);
        self.next -= consumed;
    }
}

fn normalize_dc(taps: &[f64]) -> Vec<f32> {
    let sum: f64 = taps.iter().sum();
    taps.iter().map(|t| (t / sum) as f32).collect()
}

pub(crate) fn windowed_sinc_lowpass(
    num_taps: usize,
    cutoff_hz: f64,
    sample_rate_hz: f64,
) -> Vec<f32> {
    let fc = cutoff_hz / sample_rate_hz;
    let mid = (num_taps - 1) as f64 / 2.0;
    let taps: Vec<f64> = (0..num_taps)
        .map(|n| {
            let x = n as f64 - mid;
            let sinc = if x == 0.0 {
                2.0 * fc
            } else {
                (TAU * fc * x).sin() / (PI * x)
            };
            let hann = 0.5 - 0.5 * (TAU * (n + 1) as f64 / (num_taps + 1) as f64).cos();
            sinc * hann
        })
        .collect();
    normalize_dc(&taps)
}

/// Cascaded boxcars: an order-N CIC expressed as an FIR so it shares the decimator.
pub(crate) fn cic_taps(decim: usize, order: usize) -> Vec<f32> {
    let mut taps = vec![1.0f64];
    for _ in 0..order {
        let mut next = vec![0.0; taps.len() + decim - 1];
        for (i, &t) in taps.iter().enumerate() {
            next[i..i + decim].iter_mut().for_each(|v| *v += t);
        }
        taps = next;
    }
    normalize_dc(&taps)
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ChannelizerConfig {
    pub input_rate_hz: u32,
    /// Channel center relative to the tuned center.
    pub offset_hz: f64,
    pub output_rate_hz: u32,
    /// One-sided channel low-pass cutoff at the output rate.
    pub cutoff_hz: f64,
}

impl ChannelizerConfig {
    pub fn new(input_rate_hz: u32, offset_hz: f64) -> Self {
        Self {
            input_rate_hz,
            offset_hz,
            output_rate_hz: BASEBAND_RATE_HZ,
            cutoff_hz: DEFAULT_CHANNEL_CUTOFF_HZ,
        }
    }
}

#[derive(Debug, Clone)]
enum ChannelizerBackend {
    Integer {
        stage1: Option<FirDecimator<Complex32>>,
        stage2: FirDecimator<Complex32>,
        intermediate: Vec<Complex32>,
    },
    Rational(Box<crate::resample::RationalResampler>),
}

/// Golden-reference channelizer: complex NCO mix to DC, CIC + FIR decimation for integer ratios
/// or polyphase rational resampling for arbitrary SDR rates such as `2.0` and `2.048 MS/s`.
#[derive(Debug, Clone)]
pub struct NcoFirChannelizer {
    cfg: ChannelizerConfig,
    phase: f64,
    phase_inc: f64,
    backend: ChannelizerBackend,
    mixed: Vec<Complex32>,
}

/// Returns true when `input_rate_hz` can decimate cleanly to `output_rate_hz` (either integer or
/// low-order rational interpolation <= 64, covering 2.0, 2.048, and 2.4 MS/s).
pub fn supports_decimation_rate(input_rate_hz: u32, output_rate_hz: u32) -> bool {
    if output_rate_hz == 0 || input_rate_hz < output_rate_hz {
        return false;
    }
    let g = crate::resample::gcd_u32(input_rate_hz, output_rate_hz);
    output_rate_hz / g <= 64
}

impl NcoFirChannelizer {
    pub fn new(cfg: ChannelizerConfig) -> anyhow::Result<Self> {
        ensure!(cfg.output_rate_hz > 0, "output rate must be non-zero");
        ensure!(
            supports_decimation_rate(cfg.input_rate_hz, cfg.output_rate_hz),
            "input rate {} cannot cleanly decimate to output rate {}",
            cfg.input_rate_hz,
            cfg.output_rate_hz
        );
        let output = f64::from(cfg.output_rate_hz);
        ensure!(
            cfg.cutoff_hz > 0.0 && cfg.cutoff_hz < output / 2.0,
            "cutoff {} Hz must lie inside (0, {})",
            cfg.cutoff_hz,
            output / 2.0
        );
        ensure!(
            cfg.offset_hz.abs() < f64::from(cfg.input_rate_hz) / 2.0,
            "offset {} Hz outside the sampled span",
            cfg.offset_hz
        );

        let backend = if cfg.input_rate_hz.is_multiple_of(cfg.output_rate_hz) {
            let total = (cfg.input_rate_hz / cfg.output_rate_hz) as usize;
            let d2 = (4..=total)
                .find(|d| total.is_multiple_of(*d))
                .unwrap_or(total);
            let d1 = total / d2;
            let stage2_rate = output * d2 as f64;
            let transition = (output / 2.0 - cfg.cutoff_hz).max(1_000.0);
            let stage2_taps =
                ((4.0 * stage2_rate / transition).ceil() as usize | 1).clamp(31, 1023);
            ChannelizerBackend::Integer {
                stage1: (d1 > 1).then(|| FirDecimator::new(cic_taps(d1, CIC_ORDER), d1)),
                stage2: FirDecimator::new(
                    windowed_sinc_lowpass(stage2_taps, cfg.cutoff_hz, stage2_rate),
                    d2,
                ),
                intermediate: Vec::new(),
            }
        } else {
            ChannelizerBackend::Rational(Box::new(crate::resample::RationalResampler::new(
                cfg.input_rate_hz,
                cfg.output_rate_hz,
                cfg.cutoff_hz,
            )?))
        };

        Ok(Self {
            phase: 0.0,
            phase_inc: -TAU * cfg.offset_hz / f64::from(cfg.input_rate_hz),
            backend,
            mixed: Vec::new(),
            cfg,
        })
    }

    pub fn config(&self) -> &ChannelizerConfig {
        &self.cfg
    }

    /// Retunes the NCO without resetting filter state or phase continuity.
    pub fn set_offset_hz(&mut self, offset_hz: f64) {
        self.cfg.offset_hz = offset_hz;
        self.phase_inc = -TAU * offset_hz / f64::from(self.cfg.input_rate_hz);
    }

    pub fn process(&mut self, input: &[Complex32]) -> Vec<Complex32> {
        self.mixed.clear();
        for &s in input {
            let (sin, cos) = self.phase.sin_cos();
            self.mixed.push(s * Complex32::new(cos as f32, sin as f32));
            self.phase = (self.phase + self.phase_inc).rem_euclid(TAU);
        }
        let ratio = (self.cfg.input_rate_hz / self.cfg.output_rate_hz).max(1) as usize;
        let mut out = Vec::with_capacity(input.len() / ratio + 2);
        match &mut self.backend {
            ChannelizerBackend::Integer {
                stage1,
                stage2,
                intermediate,
            } => match stage1 {
                Some(stage1) => {
                    intermediate.clear();
                    stage1.process(&self.mixed, intermediate);
                    stage2.process(intermediate, &mut out);
                }
                None => stage2.process(&self.mixed, &mut out),
            },
            ChannelizerBackend::Rational(rs) => {
                rs.process_into(&self.mixed, &mut out);
            }
        }
        out
    }

    pub fn process_cu8(&mut self, cu8: &[u8]) -> Vec<Complex32> {
        self.process(&cu8_to_complex(cu8))
    }
}

fn decimate_audio(baseband_rate_audio: &[f32]) -> Vec<f32> {
    let mut lpf = audio_filter();
    let mut out = Vec::with_capacity(baseband_rate_audio.len() / AUDIO_DECIM + 1);
    lpf.process(baseband_rate_audio, &mut out);
    out
}

pub(crate) fn audio_filter() -> FirDecimator<f32> {
    FirDecimator::new(
        windowed_sinc_lowpass(AUDIO_TAPS, AUDIO_CUTOFF_HZ, f64::from(BASEBAND_RATE_HZ)),
        AUDIO_DECIM,
    )
}

/// Envelope detector for baseband at [`BASEBAND_RATE_HZ`]; returns DC-blocked audio at
/// [`AUDIO_RATE_HZ`].
pub fn am_demod(baseband: &[Complex32]) -> Vec<f32> {
    let Some(first) = baseband.first() else {
        return Vec::new();
    };
    let mut x_prev = first.norm();
    let mut y_prev = 0.0f32;
    let detected: Vec<f32> = baseband
        .iter()
        .map(|s| {
            let x = s.norm();
            let y = x - x_prev + DC_BLOCK_POLE * y_prev;
            x_prev = x;
            y_prev = y;
            y
        })
        .collect();
    decimate_audio(&detected)
}

/// Quadrature discriminator for baseband at [`BASEBAND_RATE_HZ`]. `prev` carries the last sample
/// across calls. Use [`NfmDemodulator`] to preserve the audio filter state between blocks.
pub fn nfm_demod(baseband: &[Complex32], prev: &mut Complex32) -> Vec<f32> {
    let mut demod = NfmDemodulator {
        prev: *prev,
        ..Default::default()
    };
    let audio = demod.process(baseband);
    *prev = demod.prev;
    audio
}

/// Streaming quadrature discriminator with anti-alias filtering, 750 µs de-emphasis and a 275 Hz audio high-pass.
#[derive(Debug, Clone)]
pub struct NfmDemodulator {
    prev: Complex32,
    filter: FirDecimator<f32>,
    deemphasis: f32,
    dc_estimate: f32,
    ctcss: Option<CtcssDetector>,
}

impl Default for NfmDemodulator {
    fn default() -> Self {
        Self {
            prev: Complex32::default(),
            filter: audio_filter(),
            deemphasis: 0.0,
            dc_estimate: 0.0,
            ctcss: None,
        }
    }
}

impl NfmDemodulator {
    /// Also measures CTCSS on the discriminator audio ahead of de-emphasis and the 275 Hz
    /// high-pass, so 750 µs de-emphasis never tilts high PL tones down against mains hum.
    pub fn with_ctcss() -> Self {
        Self {
            ctcss: Some(CtcssDetector::new(AUDIO_RATE_HZ)),
            ..Self::default()
        }
    }

    pub fn ctcss(&self) -> Option<CtcssDetection> {
        self.ctcss.as_ref().and_then(CtcssDetector::detect)
    }

    pub fn reset_ctcss(&mut self) {
        if let Some(detector) = &mut self.ctcss {
            detector.reset();
        }
    }

    pub fn process(&mut self, baseband: &[Complex32]) -> Vec<f32> {
        let gain = (f64::from(BASEBAND_RATE_HZ) / (TAU * NFM_DEVIATION_HZ)) as f32;
        let discriminated: Vec<f32> = baseband
            .iter()
            .map(|&s| {
                let d = (s * self.prev.conj()).arg() * gain;
                self.prev = s;
                d
            })
            .collect();
        let mut audio = Vec::with_capacity(discriminated.len().div_ceil(AUDIO_DECIM));
        self.filter.process(&discriminated, &mut audio);
        let alpha = 1.0 - (-1.0 / (AUDIO_RATE_HZ as f32 * 0.000750)).exp();
        let dc_alpha = 1.0 - (-std::f32::consts::TAU * 275.0 / AUDIO_RATE_HZ as f32).exp();
        for x in &mut audio {
            if let Some(detector) = &mut self.ctcss {
                detector.push(*x);
            }
            self.deemphasis += alpha * (*x - self.deemphasis);
            let high = self.deemphasis - self.dc_estimate;
            self.dc_estimate += dc_alpha * high;
            *x = (1.0 - 0.5 * dc_alpha) * high;
        }
        audio
    }
}

/// Peak-normalized 16-bit mono WAV at [`AUDIO_RATE_HZ`].
pub fn encode_wav_16k(audio: &[f32]) -> anyhow::Result<Vec<u8>> {
    let spec = hound::WavSpec {
        channels: 1,
        sample_rate: AUDIO_RATE_HZ,
        bits_per_sample: 16,
        sample_format: hound::SampleFormat::Int,
    };
    let peak = audio
        .iter()
        .filter(|s| s.is_finite())
        .fold(0.0f32, |m, s| m.max(s.abs()));
    let scale = if peak > f32::EPSILON {
        WAV_HEADROOM * f32::from(i16::MAX) / peak
    } else {
        0.0
    };
    let mut cursor = Cursor::new(Vec::new());
    {
        let mut writer = hound::WavWriter::new(&mut cursor, spec)?;
        for &s in audio {
            let v = if s.is_finite() {
                (s * scale).round() as i16
            } else {
                0
            };
            writer.write_sample(v)?;
        }
        writer.finalize()?;
    }
    Ok(cursor.into_inner())
}

/// Deviation that [`FmDiscriminator`] maps to full scale. ±5 kHz FM lands near 42% of the s16
/// range, which leaves room for AFSK-1200 and C4FM/4FSK overshoot without clipping.
pub const FM_DISCRIMINATOR_FULL_SCALE_HZ: f64 = 12_000.0;

/// Streaming polar discriminator `arg(z[n] * conj(z[n-1]))` with no filtering or de-emphasis,
/// for decoders that need raw FM discriminator audio (AFSK, C4FM, 4FSK).
#[derive(Debug, Clone)]
pub struct FmDiscriminator {
    prev: Complex32,
    gain: f32,
}

impl FmDiscriminator {
    /// `full_scale_deviation_hz` maps to ±1.0 (±`i16::MAX` in the s16 outputs).
    pub fn new(sample_rate_hz: u32, full_scale_deviation_hz: f64) -> anyhow::Result<Self> {
        ensure!(sample_rate_hz > 0, "sample rate must be non-zero");
        ensure!(
            full_scale_deviation_hz.is_finite()
                && full_scale_deviation_hz > 0.0
                && full_scale_deviation_hz <= f64::from(sample_rate_hz) / 2.0,
            "full-scale deviation {full_scale_deviation_hz} Hz outside (0, {}]",
            f64::from(sample_rate_hz) / 2.0
        );
        Ok(Self {
            prev: Complex32::default(),
            gain: (f64::from(sample_rate_hz) / (TAU * full_scale_deviation_hz)) as f32,
        })
    }

    pub fn process(&mut self, baseband: &[Complex32]) -> Vec<f32> {
        baseband
            .iter()
            .map(|&s| {
                let s = if s.re.is_finite() && s.im.is_finite() {
                    s
                } else {
                    Complex32::default()
                };
                let prev = self.prev;
                self.prev = s;
                if s == Complex32::default() || prev == Complex32::default() {
                    return 0.0;
                }
                let (a, b) = (f64::from(s.re), f64::from(s.im));
                let (c, e) = (f64::from(prev.re), f64::from(prev.im));
                let (re, im) = (a * c + b * e, b * c - a * e);
                if re == 0.0 && im == 0.0 {
                    return 0.0;
                }
                let d = (im.atan2(re) * f64::from(self.gain)) as f32;
                if d.is_finite() { d } else { 0.0 }
            })
            .collect()
    }

    pub fn process_i16(&mut self, baseband: &[Complex32]) -> Vec<i16> {
        self.process(baseband)
            .into_iter()
            .map(|x| (x * f32::from(i16::MAX)).round().clamp(-32_768.0, 32_767.0) as i16)
            .collect()
    }

    pub fn process_s16le(&mut self, baseband: &[Complex32]) -> Vec<u8> {
        self.process_i16(baseband)
            .into_iter()
            .flat_map(i16::to_le_bytes)
            .collect()
    }
}

const UPSAMPLE_HALF_TAPS: i64 = 16;

/// 2x interpolation (8 kHz to 16 kHz) with a Blackman-windowed half-band sinc: even outputs are
/// the input samples, odd outputs are band-limited midpoints. Edges hold the end samples.
pub fn upsample_8k_to_16k(samples: &[f32]) -> Vec<f32> {
    let n = UPSAMPLE_HALF_TAPS;
    let raw: Vec<(i64, f64)> = (1 - n..=n)
        .map(|j| {
            let x = j as f64 - 0.5;
            let sinc = (PI * x).sin() / (PI * x);
            let r = x / n as f64;
            let window = 0.42 + 0.5 * (PI * r).cos() + 0.08 * (TAU * r).cos();
            (j, sinc * window)
        })
        .collect();
    let sum: f64 = raw.iter().map(|(_, h)| h).sum();
    let last = samples.len() as i64 - 1;
    let mut out = Vec::with_capacity(samples.len() * 2);
    for i in 0..samples.len() as i64 {
        out.push(samples[i as usize]);
        let mid: f64 = raw
            .iter()
            .map(|&(j, h)| h * f64::from(samples[(i + j).clamp(0, last) as usize]))
            .sum();
        out.push((mid / sum) as f32);
    }
    out
}

/// Largest WAV [`decode_wav_pcm_mono`] accepts.
pub const MAX_WAV_BYTES: usize = 16 * 1024 * 1024;

fn le_u16(b: &[u8], at: usize) -> u16 {
    u16::from_le_bytes([b[at], b[at + 1]])
}

fn le_u32(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes([b[at], b[at + 1], b[at + 2], b[at + 3]])
}

/// Parses a RIFF/WAVE PCM16 mono file into `(sample_rate_hz, samples in [-1, 1))`, rejecting
/// any other layout and any chunk that overruns the buffer.
const KSDATAFORMAT_SUBTYPE_PCM: [u8; 16] = [
    0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x10, 0x00, 0x80, 0x00, 0x00, 0xAA, 0x00, 0x38, 0x9B, 0x71,
];

pub fn decode_wav_pcm_mono(bytes: &[u8]) -> anyhow::Result<(u32, Vec<f32>)> {
    ensure!(
        bytes.len() <= MAX_WAV_BYTES,
        "WAV of {} bytes exceeds {MAX_WAV_BYTES}",
        bytes.len()
    );
    ensure!(
        bytes.len() >= 12 && &bytes[0..4] == b"RIFF" && &bytes[8..12] == b"WAVE",
        "not a RIFF/WAVE file"
    );
    let mut pos = 12usize;
    let mut rate = None;
    while pos + 8 <= bytes.len() {
        let id = &bytes[pos..pos + 4];
        let size = le_u32(bytes, pos + 4) as usize;
        let body = pos + 8;
        let avail = bytes.len() - body;
        match id {
            b"fmt " => {
                ensure!((16..=avail).contains(&size), "malformed fmt chunk");
                let format = le_u16(bytes, body);
                let channels = le_u16(bytes, body + 2);
                let sample_rate = le_u32(bytes, body + 4);
                let block_align = le_u16(bytes, body + 12);
                let bits = le_u16(bytes, body + 14);
                let pcm = format == 1
                    || (format == 0xFFFE
                        && size >= 40
                        && le_u16(bytes, body + 16) >= 22
                        && le_u16(bytes, body + 18) == 16
                        && bytes[body + 24..body + 40] == KSDATAFORMAT_SUBTYPE_PCM);
                ensure!(pcm, "WAV format {format:#06x} is not PCM");
                ensure!(channels == 1, "WAV has {channels} channels, want mono");
                ensure!(
                    bits == 16 && block_align == 2,
                    "WAV is {bits}-bit, want 16-bit"
                );
                ensure!(
                    (1..=192_000).contains(&sample_rate),
                    "WAV sample rate {sample_rate} Hz out of range"
                );
                rate = Some(sample_rate);
            }
            b"data" => {
                let Some(rate) = rate else {
                    anyhow::bail!("WAV data chunk precedes fmt chunk");
                };
                ensure!(size <= avail, "WAV data chunk overruns the file");
                let samples = bytes[body..body + (size & !1)]
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .map(|s| f32::from(i16::from_le_bytes(*s)) / 32_768.0)
                    .collect();
                return Ok((rate, samples));
            }
            _ => ensure!(size <= avail, "WAV chunk overruns the file"),
        }
        pos = body + size + (size & 1);
    }
    anyhow::bail!("WAV has no data chunk")
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct SquelchConfig {
    pub open_snr_db: f32,
    pub hang_ms: u32,
    pub min_clip_ms: u32,
    pub max_clip_ms: u32,
}

impl Default for SquelchConfig {
    fn default() -> Self {
        Self {
            open_snr_db: 10.0,
            hang_ms: 500,
            min_clip_ms: 300,
            max_clip_ms: 30_000,
        }
    }
}

/// Sample range relative to the first sample ever fed to the gate.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct ClipSegment {
    pub start_sample: u64,
    /// Exclusive; trimmed to the last frame above the close threshold.
    pub end_sample: u64,
    pub peak_snr_db: f32,
}

#[derive(Debug, Clone, Copy)]
struct OpenClip {
    start: u64,
    last_active_end: u64,
    peak_snr_db: f32,
}

const SQUELCH_FRAME_MS: u64 = 5;
const SQUELCH_CLOSE_HYSTERESIS_DB: f32 = 3.0;
const NOISE_RISE_DB_PER_SEC: f32 = 3.0;
const NOISE_FALL_ALPHA: f32 = 0.2;
/// Ultrasonic FM discriminator noise-quieting thresholds (dB below unquieted channel noise).
/// Pure band-limited Gaussian static sits near 0 dB (worst-case 5 ms dip < 2.5 dB across
/// 8.3–30 kHz channels); a real keyed NFM carrier at >= 8 dB RF SNR quiets 8–25+ dB.
const NFM_QUIETING_OPEN_DB: f32 = 5.5;
const NFM_QUIETING_COLD_OPEN_DB: f32 = 8.0;
const NFM_QUIETING_HOLD_DB: f32 = 3.5;
const NFM_QUIETING_COLD_HOLD_DB: f32 = 6.0;
/// Below this channel power (well under 8-bit RTL-SDR quantization noise), treat baseband as
/// digital silence so exact-zero frames never look like a quieted FM carrier.
const NFM_SILENCE_FLOOR_DBFS: f32 = -110.0;

/// FM discriminator ultrasonic noise-quieting detector (`5.5 kHz` 2nd-order Butterworth HPF on
/// instantaneous phase delta at 48 kHz baseband). Amplitude-invariant: broadband noise floor jumps
/// from band hops, gain changes, or RFI never look like a keyed FM carrier, while landing cold on
/// an already-keyed repeater quiets immediately on frame 1.
#[derive(Debug, Clone)]
struct NfmQuieting {
    unquieted_rms: f64,
    b0: f64,
    b1: f64,
    b2: f64,
    a1: f64,
    a2: f64,
    prev: Option<Complex32>,
    primed: bool,
    x1: f64,
    x2: f64,
    y1: f64,
    y2: f64,
    frame_hpf_energy: f64,
    frame_hpf_count: u64,
}

impl NfmQuieting {
    fn new(sample_rate_hz: u32, channel_bw_hz: f64) -> Self {
        let bw = channel_bw_hz.clamp(8_000.0, 30_000.0);
        let fc = (0.45 * bw).clamp(3_200.0, 5_500.0);
        let w0 = std::f64::consts::TAU * fc / f64::from(sample_rate_hz);
        let cosw = w0.cos();
        let alpha = w0.sin() / std::f64::consts::SQRT_2;
        let a0 = 1.0 + alpha;
        // Analytical unquieted HPF discriminator RMS scales linearly with channel bandwidth
        // (~0.037 rad/sample per kHz at 48 kHz with a 5.5 kHz HPF; scale with 48000 / fs).
        let unquieted_rms =
            0.037 * (bw / 1_000.0) * (f64::from(BASEBAND_RATE_HZ) / f64::from(sample_rate_hz));
        Self {
            unquieted_rms,
            b0: (1.0 + cosw) / (2.0 * a0),
            b1: -(1.0 + cosw) / a0,
            b2: (1.0 + cosw) / (2.0 * a0),
            a1: -2.0 * cosw / a0,
            a2: (1.0 - alpha) / a0,
            prev: None,
            primed: false,
            x1: 0.0,
            x2: 0.0,
            y1: 0.0,
            y2: 0.0,
            frame_hpf_energy: 0.0,
            frame_hpf_count: 0,
        }
    }

    fn push(&mut self, s: Complex32) {
        let Some(prev) = self.prev else {
            self.prev = Some(s);
            return;
        };
        self.prev = Some(s);
        let prod = s * prev.conj();
        let dphi = f64::from(prod.im).atan2(f64::from(prod.re));
        if !self.primed {
            // Prime delay line at constant `dphi` so an off-center carrier starts with zero HPF
            // transient (DC gain of the HPF is identically zero).
            self.x1 = dphi;
            self.x2 = dphi;
            self.y1 = 0.0;
            self.y2 = 0.0;
            self.primed = true;
        }
        let y = self.b0 * dphi + self.b1 * self.x1 + self.b2 * self.x2
            - self.a1 * self.y1
            - self.a2 * self.y2;
        self.x2 = self.x1;
        self.x1 = dphi;
        self.y2 = self.y1;
        self.y1 = y;
        self.frame_hpf_energy += y * y;
        self.frame_hpf_count += 1;
    }

    fn finish_frame(&mut self, power_db: f32) -> f32 {
        let count = self.frame_hpf_count;
        let energy = self.frame_hpf_energy;
        self.frame_hpf_energy = 0.0;
        self.frame_hpf_count = 0;
        if count == 0 || power_db <= NFM_SILENCE_FLOOR_DBFS {
            return 0.0;
        }
        let rms = (energy / count as f64 + 1e-12).sqrt();
        (20.0 * (self.unquieted_rms / rms).log10()) as f32
    }
}

/// Mode-specific squelch gating behavior shared by taps, replay, and Listen Live.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum SquelchMode {
    /// Pure SNR gate (e.g., WFM broadcast or generic energy).
    Energy,
    /// AM voice: requires SNR plus voice-band (300–3000 Hz) modulation evidence over high-band
    /// noise (4000–7500 Hz) so unmodulated birdies and broadband noise never open the gate.
    AmModulation,
    /// NFM voice: amplitude-invariant discriminator ultrasonic noise-quieting gate.
    NfmQuieting { channel_bw_hz: f64 },
    /// Suppressed-carrier SSB or narrow CW: energy/SNR gate without AM carrier assumptions.
    SsbCw,
}

const AM_MOD_OPEN_VOICE_RMS: f64 = 0.055;
const AM_MOD_HOLD_VOICE_RMS: f64 = 0.035;
const AM_MOD_OPEN_RATIO_DB: f32 = 4.5;
const AM_MOD_HOLD_RATIO_DB: f32 = 2.0;

#[derive(Debug, Clone)]
struct AmModulationMeter {
    carrier_alpha: f64,
    carrier: Option<f64>,
    hp_voice_alpha: f64,
    hp_voice_prev_x: f64,
    hp_voice_prev_y: f64,
    lp_voice_alpha: f64,
    lp_voice_y: f64,
    hp_high_alpha: f64,
    hp_high_prev_x: f64,
    hp_high_prev_y: f64,
    lp_high_alpha: f64,
    lp_high_y: f64,
    voice_energy: f64,
    high_energy: f64,
    count: u64,
}

impl AmModulationMeter {
    fn new(sample_rate_hz: u32) -> Self {
        let fs = f64::from(sample_rate_hz.max(1));
        let lp = |fc: f64| 1.0 - (-TAU * fc / fs).exp();
        let hp = |fc: f64| 1.0 / (1.0 + TAU * fc / fs);
        Self {
            carrier_alpha: 1.0 - (-1.0 / (fs * 0.05)).exp(),
            carrier: None,
            hp_voice_alpha: hp(300.0),
            hp_voice_prev_x: 0.0,
            hp_voice_prev_y: 0.0,
            lp_voice_alpha: lp(3_000.0),
            lp_voice_y: 0.0,
            hp_high_alpha: hp(4_000.0),
            hp_high_prev_x: 0.0,
            hp_high_prev_y: 0.0,
            lp_high_alpha: lp(7_500.0),
            lp_high_y: 0.0,
            voice_energy: 0.0,
            high_energy: 0.0,
            count: 0,
        }
    }

    fn push(&mut self, s: Complex32) {
        let mag = f64::from(s.norm());
        let c = self.carrier.get_or_insert(mag);
        *c += self.carrier_alpha * (mag - *c);
        let ac = (mag - *c) / c.max(1e-9);

        // Voice band: 300..3000 Hz
        let v_hp = self.hp_voice_alpha * (self.hp_voice_prev_y + ac - self.hp_voice_prev_x);
        self.hp_voice_prev_x = ac;
        self.hp_voice_prev_y = v_hp;
        self.lp_voice_y += self.lp_voice_alpha * (v_hp - self.lp_voice_y);

        // High-band noise: 4000..7500 Hz
        let h_hp = self.hp_high_alpha * (self.hp_high_prev_y + ac - self.hp_high_prev_x);
        self.hp_high_prev_x = ac;
        self.hp_high_prev_y = h_hp;
        self.lp_high_y += self.lp_high_alpha * (h_hp - self.lp_high_y);

        self.voice_energy += self.lp_voice_y * self.lp_voice_y;
        self.high_energy += self.lp_high_y * self.lp_high_y;
        self.count += 1;
    }

    /// Returns `(voice_rms, voice_to_high_density_db)` over the completed frame.
    fn finish_frame(&mut self) -> (f64, f32) {
        let count = self.count;
        let v_e = self.voice_energy;
        let h_e = self.high_energy;
        self.voice_energy = 0.0;
        self.high_energy = 0.0;
        self.count = 0;
        if count == 0 {
            return (0.0, -30.0);
        }
        let v_pow = v_e / count as f64;
        let h_pow = h_e / count as f64;
        let voice_rms = v_pow.sqrt();
        // Normalize by approximate passband widths (2700 Hz voice vs 3500 Hz high-band).
        let v_density = v_pow / 2_700.0;
        let h_density = h_pow / 3_500.0;
        let ratio_db = (10.0 * ((v_density + 1e-12) / (h_density + 1e-12)).log10()) as f32;
        (voice_rms, ratio_db)
    }
}

/// SNR-relative squelch over channelized baseband. The noise reference is frozen while open so a
/// long transmission cannot raise its own floor.
#[derive(Debug, Clone)]
pub struct SquelchGate {
    cfg: SquelchConfig,
    sample_rate_hz: u32,
    frame_len: u64,
    hang: u64,
    min_clip: u64,
    max_clip: u64,
    noise_rise_per_frame: f32,
    frame_energy: f64,
    initial_power_sq: f64,
    frame_fill: u64,
    position: u64,
    noise_db: Option<f32>,
    initial_floor_cap_db: Option<f32>,
    nfm_quieting: Option<NfmQuieting>,
    am_mod: Option<AmModulationMeter>,
    mode: SquelchMode,
    open: Option<OpenClip>,
}

impl SquelchGate {
    pub fn new(cfg: SquelchConfig, sample_rate_hz: u32) -> Self {
        let samples = |ms: u64| (ms * u64::from(sample_rate_hz) / 1000).max(1);
        Self {
            frame_len: samples(SQUELCH_FRAME_MS),
            hang: samples(u64::from(cfg.hang_ms)),
            min_clip: samples(u64::from(cfg.min_clip_ms)),
            max_clip: samples(u64::from(cfg.max_clip_ms)),
            noise_rise_per_frame: NOISE_RISE_DB_PER_SEC * SQUELCH_FRAME_MS as f32 / 1000.0,
            cfg,
            sample_rate_hz,
            frame_energy: 0.0,
            initial_power_sq: 0.0,
            frame_fill: 0,
            position: 0,
            noise_db: None,
            initial_floor_cap_db: None,
            nfm_quieting: None,
            am_mod: None,
            mode: SquelchMode::Energy,
            open: None,
        }
    }

    pub fn set_mode(&mut self, mode: SquelchMode) {
        self.mode = mode;
        self.nfm_quieting = match mode {
            SquelchMode::NfmQuieting { channel_bw_hz } => {
                Some(NfmQuieting::new(self.sample_rate_hz, channel_bw_hz))
            }
            _ => None,
        };
        self.am_mod = match mode {
            SquelchMode::AmModulation => Some(AmModulationMeter::new(self.sample_rate_hz)),
            _ => None,
        };
    }

    pub fn set_open_snr_db(&mut self, open_snr_db: f32) {
        self.cfg.open_snr_db = open_snr_db;
    }

    /// Enables amplitude-invariant FM discriminator ultrasonic noise-quieting squelch for NFM
    /// channels of width `channel_bw_hz`. Prevents false static opens across band hops or noise
    /// floor jumps while opening immediately when landing cold on an already-keyed FM carrier.
    pub fn enable_nfm_quieting(&mut self, channel_bw_hz: f64) {
        self.set_mode(SquelchMode::NfmQuieting { channel_bw_hz });
    }

    /// Enables AM voice-band modulation gating so unmodulated birdies and broadband noise cannot
    /// open or hold an AM squelch gate.
    pub fn enable_am_modulation(&mut self) {
        self.set_mode(SquelchMode::AmModulation);
    }

    pub fn seed_noise_floor(&mut self, db: f32) {
        if db.is_finite() && self.noise_db.is_none() {
            self.noise_db = Some(db);
        }
    }

    pub fn cap_initial_noise_floor(&mut self, db: f32) {
        self.initial_floor_cap_db = db.is_finite().then_some(db);
    }

    pub fn is_open(&self) -> bool {
        self.open.is_some()
    }

    pub fn noise_floor_db(&self) -> Option<f32> {
        self.noise_db
    }

    /// Advances the gate by one streaming monitor frame (used by `LiveDemodulator` so Listen Live
    /// shares the exact hysteresis, hang, and mode-gating state machine with taps and replay).
    pub fn step_streaming_frame(&mut self, snr_db: f32, baseband: &[Complex32]) -> bool {
        let mut quieting_db = None;
        let mut am_metrics = None;
        if let Some(q) = &mut self.nfm_quieting {
            for &s in baseband {
                q.push(s);
            }
            quieting_db = Some(q.finish_frame(0.0));
        }
        if let Some(am) = &mut self.am_mod {
            for &s in baseband {
                am.push(s);
            }
            am_metrics = Some(am.finish_frame());
        }
        let step_samples = baseband.len().max(self.frame_len as usize) as u64;
        self.position += step_samples;
        let frame_end = self.position;
        let frame_start = frame_end - step_samples;
        let (should_open, should_hold, effective_snr) =
            self.decide(snr_db, quieting_db, am_metrics);
        if let Some(clip) = self.open.as_mut() {
            if should_hold {
                clip.last_active_end = frame_end;
                clip.peak_snr_db = clip.peak_snr_db.max(effective_snr);
            } else if frame_end - clip.last_active_end >= self.hang {
                self.open = None;
            }
        } else if should_open {
            self.open = Some(OpenClip {
                start: frame_start,
                last_active_end: frame_end,
                peak_snr_db: effective_snr,
            });
        }
        self.open.is_some()
    }

    pub fn process(&mut self, baseband: &[Complex32]) -> Vec<ClipSegment> {
        let mut clips = Vec::new();
        for s in baseband {
            let power = f64::from(s.norm_sqr());
            self.frame_energy += power;
            if self.noise_db.is_none() && self.initial_floor_cap_db.is_some() {
                self.initial_power_sq += power * power;
            }
            if let Some(q) = &mut self.nfm_quieting {
                q.push(*s);
            }
            if let Some(am) = &mut self.am_mod {
                am.push(*s);
            }
            self.frame_fill += 1;
            self.position += 1;
            if self.frame_fill == self.frame_len {
                let power_db =
                    (10.0 * (self.frame_energy / self.frame_len as f64 + 1e-20).log10()) as f32;
                let quieting_db = self.nfm_quieting.as_mut().map(|q| q.finish_frame(power_db));
                let am_metrics = self.am_mod.as_mut().map(|am| am.finish_frame());
                if self.noise_db.is_none()
                    && let Some(cap) = self.initial_floor_cap_db
                {
                    // Complex Gaussian noise has E[P²]/E[P]² = 2, a constant-envelope carrier has 1.
                    let carrier_like = self.initial_power_sq * (self.frame_len as f64)
                        < 1.4 * self.frame_energy.powi(2);
                    if carrier_like {
                        self.noise_db = Some(power_db.min(cap));
                    }
                }
                self.frame_energy = 0.0;
                self.frame_fill = 0;
                self.on_frame(power_db, quieting_db, am_metrics, &mut clips);
            }
        }
        clips
    }

    /// Closes any open clip, emitting it if it meets `min_clip_ms`.
    pub fn flush(&mut self) -> Option<ClipSegment> {
        let clip = self.open.take()?;
        (clip.last_active_end - clip.start >= self.min_clip).then_some(ClipSegment {
            start_sample: clip.start,
            end_sample: clip.last_active_end,
            peak_snr_db: clip.peak_snr_db,
        })
    }

    fn decide(
        &self,
        snr: f32,
        quieting_db: Option<f32>,
        am_metrics: Option<(f64, f32)>,
    ) -> (bool, bool, f32) {
        // Explicit <= 0 dB squelch (e.g., Listen Live slider dragged below noise) acts as pure SNR.
        if self.cfg.open_snr_db <= 0.0 {
            return (
                snr >= self.cfg.open_snr_db,
                snr >= self.cfg.open_snr_db - SQUELCH_CLOSE_HYSTERESIS_DB,
                snr,
            );
        }
        if let Some(q_db) = quieting_db {
            // On NFM, require discriminator quieting so broadband noise jumps never open or
            // hold the gate; strong quieting also opens when landing cold on a keyed carrier.
            let open = (snr >= self.cfg.open_snr_db && q_db >= NFM_QUIETING_OPEN_DB)
                || q_db >= NFM_QUIETING_COLD_OPEN_DB;
            let hold = q_db >= NFM_QUIETING_HOLD_DB
                && (snr >= self.cfg.open_snr_db - SQUELCH_CLOSE_HYSTERESIS_DB
                    || q_db >= NFM_QUIETING_COLD_HOLD_DB);
            let eff = if snr >= self.cfg.open_snr_db {
                snr
            } else {
                snr.max(q_db)
            };
            return (open, hold, eff);
        }
        if let Some((voice_rms, ratio_db)) = am_metrics {
            let mod_open = voice_rms >= AM_MOD_OPEN_VOICE_RMS && ratio_db >= AM_MOD_OPEN_RATIO_DB;
            let mod_hold = voice_rms >= AM_MOD_HOLD_VOICE_RMS && ratio_db >= AM_MOD_HOLD_RATIO_DB;
            let open = snr >= self.cfg.open_snr_db && mod_open;
            let hold = snr >= self.cfg.open_snr_db - SQUELCH_CLOSE_HYSTERESIS_DB && mod_hold;
            return (open, hold, snr);
        }
        (
            snr >= self.cfg.open_snr_db,
            snr >= self.cfg.open_snr_db - SQUELCH_CLOSE_HYSTERESIS_DB,
            snr,
        )
    }

    fn on_frame(
        &mut self,
        power_db: f32,
        quieting_db: Option<f32>,
        am_metrics: Option<(f64, f32)>,
        clips: &mut Vec<ClipSegment>,
    ) {
        let frame_end = self.position;
        let frame_start = frame_end - self.frame_len;
        let noise = *self.noise_db.get_or_insert(power_db);
        let snr = power_db - noise;

        let (should_open, should_hold, effective_snr) = self.decide(snr, quieting_db, am_metrics);

        let Some(clip) = self.open.as_mut() else {
            if should_open {
                self.open = Some(OpenClip {
                    start: frame_start,
                    last_active_end: frame_end,
                    peak_snr_db: effective_snr,
                });
            } else {
                let delta = power_db - noise;
                let step = if delta < 0.0 {
                    NOISE_FALL_ALPHA * delta
                } else {
                    delta.min(self.noise_rise_per_frame)
                };
                self.noise_db = Some(noise + step);
            }
            return;
        };

        if should_hold {
            clip.last_active_end = frame_end;
            clip.peak_snr_db = clip.peak_snr_db.max(effective_snr);
        }
        if frame_end - clip.start >= self.max_clip {
            clips.push(ClipSegment {
                start_sample: clip.start,
                end_sample: frame_end,
                peak_snr_db: clip.peak_snr_db,
            });
            *clip = OpenClip {
                start: frame_end,
                last_active_end: frame_end,
                peak_snr_db: f32::NEG_INFINITY,
            };
        } else if frame_end - clip.last_active_end >= self.hang {
            let done = *clip;
            self.open = None;
            if done.last_active_end - done.start >= self.min_clip {
                clips.push(ClipSegment {
                    start_sample: done.start,
                    end_sample: done.last_active_end,
                    peak_snr_db: done.peak_snr_db,
                });
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ModulationHint {
    #[serde(rename = "CW/Carrier")]
    CwCarrier,
    #[serde(rename = "AM")]
    Am,
    #[serde(rename = "OOK/ASK")]
    OokAsk,
    #[serde(rename = "FM")]
    Fm,
    #[serde(rename = "FSK")]
    Fsk,
    #[serde(rename = "Wideband/Noise")]
    WidebandNoise,
    #[serde(rename = "Unknown")]
    Unknown,
}

impl ModulationHint {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::CwCarrier => "CW/Carrier",
            Self::Am => "AM",
            Self::OokAsk => "OOK/ASK",
            Self::Fm => "FM",
            Self::Fsk => "FSK",
            Self::WidebandNoise => "Wideband/Noise",
            Self::Unknown => "Unknown",
        }
    }
}

impl fmt::Display for ModulationHint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RfFeatures {
    /// Power-weighted centroid of the strongest emission.
    pub center_freq_hz: u64,
    pub occupied_bw_6db_hz: f64,
    pub occupied_bw_20db_hz: f64,
    /// ITU-R SM.328 99%-power bandwidth of the noise-subtracted emission.
    pub occupied_bw_99_hz: f64,
    pub papr_db: f32,
    pub peak_snr_db: f32,
    pub adc_clip_pct: f32,
    /// Coefficient of variation of the channelized baseband envelope.
    pub envelope_cv: f32,
    /// Standard deviation of instantaneous frequency over envelope-gated baseband samples.
    pub inst_freq_std_hz: f32,
    pub modulation_hint: ModulationHint,
    /// Classification confidence in `0.0..=1.0`.
    #[serde(default)]
    pub confidence: f32,
}

const FEATURE_MAX_SAMPLES: usize = 1 << 20;
const FEATURE_MIN_SAMPLES: usize = 256;
const FEATURE_TARGET_BIN_HZ: f64 = 60.0;
const FEATURE_MAX_FFT_LEN: usize = 1 << 16;
const FEATURE_MIN_WELCH_FRAMES: usize = 4;
const FEATURE_GAP_HZ: f64 = 1_500.0;
const FEATURE_SPAN_GAP_HZ: f64 = 10_000.0;
const FEATURE_SPAN_SNR_DB: f32 = 6.0;
const FEATURE_POWER_FRACTION: f64 = 0.99;
const FEATURE_MIN_SNR_DB: f32 = 6.0;
const FEATURE_WIDEBAND_FRACTION: f64 = 0.25;
const FEATURE_DEFAULT_CHANNEL_HZ: u32 = 25_000;
const FEATURE_MIN_SEARCH_HZ: u32 = 12_500;
const FEATURE_DEFAULT_FILTER_LIMIT_HZ: f64 = 50_000.0;
const FEATURE_MAX_UNTARGETED_FILTER_HZ: f64 = 250_000.0;
const FEATURE_MIN_FILTER_HZ: f64 = 8_000.0;
const FEATURE_FILTER_MARGIN: f64 = 1.25;
const FEATURE_MIN_BASEBAND_HZ: f64 = 48_000.0;
const FEATURE_SETTLE_SECS: f64 = 0.005;
const FEATURE_FREQ_SMOOTH_HZ: f64 = 12_000.0;
const FEATURE_MIN_BASEBAND_SAMPLES: usize = 64;

const OFF_LEVEL: f32 = 0.20;
const ACTIVE_LEVEL: f32 = 0.25;
const CENTER_BAND_SIGMAS: f64 = 0.35;

const OOK_MIN_OFF_FRACTION: f64 = 0.15;
const OOK_MIN_ENVELOPE_CV: f64 = 0.35;
const OOK_MAX_DC_CARRIER_SHARE: f64 = 0.62;
const AM_MIN_ENVELOPE_CV: f64 = 0.12;
const AM_MAX_INST_FREQ_STD_HZ: f64 = 500.0;
const AM_MIN_CARRIER_FRACTION: f64 = 0.8;
const CW_MAX_BW_HZ: f64 = 600.0;
const CW_MIN_BINS: f64 = 5.0;
const FM_MIN_INST_FREQ_STD_HZ: f64 = 150.0;
const FSK_MAX_CENTER_FRACTION: f64 = 0.12;
const FSK_MAX_KURTOSIS: f64 = 1.35;

/// Contiguous span around `peak` above `threshold`, bridging dips up to `gap` bins so AM
/// sidebands separated from their carrier still count as one emission.
fn occupied_span(spectrum: &[f32], peak: usize, threshold: f32, gap: usize) -> (usize, usize) {
    let (mut lo, mut hi) = (peak, peak);
    let mut i = peak;
    while i > 0 && lo - (i - 1) <= gap {
        i -= 1;
        if spectrum[i] >= threshold {
            lo = i;
        }
    }
    let mut i = peak;
    while i + 1 < spectrum.len() && i + 1 - hi <= gap {
        i += 1;
        if spectrum[i] >= threshold {
            hi = i;
        }
    }
    (lo, hi)
}

fn db_to_lin(db: f32) -> f64 {
    10f64.powf(f64::from(db) / 10.0)
}

#[derive(Debug, Clone, Copy)]
struct PowerSpan {
    bw_hz: f64,
    centroid_bin: f64,
    carrier_fraction: f64,
}

fn first_index_past(power: &[f64], tail: f64, mut indices: impl Iterator<Item = usize>) -> usize {
    let mut acc = 0.0;
    indices
        .find(|&i| {
            acc += power[i];
            acc > tail
        })
        .unwrap_or(0)
}

/// 99% power bandwidth, centroid, and the share held by the strongest bin's main lobe, all from
/// noise-subtracted linear power.
fn power_span(
    spectrum: &[f32],
    peak: usize,
    floor_db: f32,
    bin_hz: f64,
    max_gap_hz: f64,
) -> PowerSpan {
    let gap = ((max_gap_hz / bin_hz).round() as usize).max(2);
    let (lo, hi) = occupied_span(spectrum, peak, floor_db + FEATURE_SPAN_SNR_DB, gap);
    let floor = db_to_lin(floor_db);
    let power: Vec<f64> = spectrum[lo..=hi]
        .iter()
        .map(|&db| (db_to_lin(db) - floor).max(0.0))
        .collect();
    let total: f64 = power.iter().sum();
    if total <= 0.0 {
        return PowerSpan {
            bw_hz: bin_hz,
            centroid_bin: peak as f64,
            carrier_fraction: 1.0,
        };
    }
    let tail = total * (1.0 - FEATURE_POWER_FRACTION) / 2.0;
    let k_lo = first_index_past(&power, tail, 0..power.len());
    let k_hi = first_index_past(&power, tail, (0..power.len()).rev());
    let weighted: f64 = power
        .iter()
        .enumerate()
        .map(|(i, p)| (lo + i) as f64 * p)
        .sum();
    let lobe = (peak.saturating_sub(lo + 2)..=(peak - lo + 2).min(power.len() - 1))
        .map(|i| power[i])
        .sum::<f64>();
    PowerSpan {
        bw_hz: (k_hi.max(k_lo) - k_lo + 1) as f64 * bin_hz,
        centroid_bin: weighted / total,
        carrier_fraction: lobe / total,
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct BasebandStats {
    envelope_cv: f64,
    off_fraction: f64,
    dc_carrier_share: f64,
    inst_freq_std_hz: f64,
    inst_freq_kurtosis: f64,
    center_fraction: f64,
}

fn percentile(values: &[f32], p: f64) -> f32 {
    let mut sorted = values.to_vec();
    let k = ((sorted.len() - 1) as f64 * p).round() as usize;
    *sorted.select_nth_unstable_by(k, f32::total_cmp).1
}

/// Mixes `offset_hz` to DC and low-passes to `filter_bw_hz` at a decimated rate of roughly
/// [`FEATURE_MIN_BASEBAND_HZ`] or above. Returns the settled baseband and its rate.
fn channelize_for_features(
    samples: &[Complex32],
    sample_rate_hz: u32,
    offset_hz: f64,
    filter_bw_hz: f64,
) -> Option<(Vec<Complex32>, f64)> {
    let min_rate = (filter_bw_hz * FEATURE_FILTER_MARGIN * 1.6).max(FEATURE_MIN_BASEBAND_HZ);
    let max_decim = ((f64::from(sample_rate_hz) / min_rate).floor() as u32).max(1);
    let decim = (1..=max_decim)
        .rev()
        .find(|d| sample_rate_hz.is_multiple_of(*d))
        .unwrap_or(1);
    let output_rate_hz = sample_rate_hz / decim;
    let fs_bb = f64::from(output_rate_hz);
    let cfg = ChannelizerConfig {
        input_rate_hz: sample_rate_hz,
        offset_hz,
        output_rate_hz,
        cutoff_hz: (filter_bw_hz / 2.0).min(0.45 * fs_bb),
    };
    let baseband = NcoFirChannelizer::new(cfg).ok()?.process(samples);
    let settle = (fs_bb * FEATURE_SETTLE_SECS) as usize;
    (baseband.len() >= settle + FEATURE_MIN_BASEBAND_SAMPLES)
        .then(|| (baseband[settle..].to_vec(), fs_bb))
}

fn baseband_stats(z: &[Complex32], fs_bb: f64) -> BasebandStats {
    let env: Vec<f32> = z.iter().map(|s| s.norm()).collect();
    let n = env.len() as f64;
    let mean = env.iter().map(|&e| f64::from(e)).sum::<f64>() / n;
    if mean <= 0.0 {
        return BasebandStats::default();
    }
    let mean_sq = env
        .iter()
        .map(|&e| {
            let v = f64::from(e);
            v * v
        })
        .sum::<f64>()
        / n;
    let var = (mean_sq - mean * mean).max(0.0);
    let dc_carrier_share = if mean_sq > 0.0 {
        (mean * mean) / mean_sq
    } else {
        0.0
    };
    let on_ref = percentile(&env, 0.98);
    let off_fraction = env.iter().filter(|&&e| e < OFF_LEVEL * on_ref).count() as f64 / n;

    // Averaging per-sample discriminator output over a short window suppresses the f^2-shaped
    // noise without the wrap-around a long-lag phase difference would suffer.
    let smooth = ((fs_bb / FEATURE_FREQ_SMOOTH_HZ).round() as usize).max(1);
    let gate = ACTIVE_LEVEL * on_ref;
    let scale = fs_bb / TAU;
    let mut freqs = Vec::with_capacity(z.len());
    let (mut window_sum, mut active_run) = (0.0f64, 0usize);
    let step: Vec<f64> = z
        .windows(2)
        .map(|w| f64::from((w[1] * w[0].conj()).arg()) * scale)
        .collect();
    for (i, &f) in step.iter().enumerate() {
        window_sum += f;
        if i >= smooth {
            window_sum -= step[i - smooth];
        }
        active_run = if env[i] > gate && env[i + 1] > gate {
            active_run + 1
        } else {
            0
        };
        if active_run >= smooth {
            freqs.push(window_sum / smooth as f64);
        }
    }
    let (inst_freq_std_hz, inst_freq_kurtosis, center_fraction) = if freqs.len() < 2 {
        (0.0, 0.0, 0.0)
    } else {
        let m = freqs.len() as f64;
        let mean_f = freqs.iter().sum::<f64>() / m;
        let (m2, m4) = freqs.iter().fold((0.0, 0.0), |(a, b), f| {
            let d2 = (f - mean_f).powi(2);
            (a + d2, b + d2 * d2)
        });
        let (var_f, m4) = (m2 / m, m4 / m);
        let std_f = var_f.sqrt();
        let center = freqs
            .iter()
            .filter(|f| (*f - mean_f).abs() < CENTER_BAND_SIGMAS * std_f)
            .count() as f64
            / m;
        let kurt = if var_f > 0.0 {
            m4 / (var_f * var_f)
        } else {
            0.0
        };
        (std_f, kurt, center)
    };
    BasebandStats {
        envelope_cv: var.sqrt() / mean,
        off_fraction,
        dc_carrier_share,
        inst_freq_std_hz,
        inst_freq_kurtosis,
        center_fraction,
    }
}

/// Spectral width decides CW before the discriminator statistics because their noise grows fast at
/// low in-channel SNR; a strong discrete carrier keeps noisy AM out of the FM branch. Ambiguous
/// signals return [`ModulationHint::Unknown`] with low confidence instead of forcing AM or FM.
fn classify(
    stats: &BasebandStats,
    span: &PowerSpan,
    bin_hz: f64,
    peak_snr_db: f32,
) -> (ModulationHint, f32) {
    let strong_carrier = span.carrier_fraction >= AM_MIN_CARRIER_FRACTION;
    let cw_bw_limit = CW_MAX_BW_HZ.max(CW_MIN_BINS * bin_hz);
    let snr_factor = ((peak_snr_db - FEATURE_MIN_SNR_DB) / 20.0).clamp(0.25, 1.0);
    if stats.off_fraction >= OOK_MIN_OFF_FRACTION
        && stats.envelope_cv >= OOK_MIN_ENVELOPE_CV
        && stats.dc_carrier_share < OOK_MAX_DC_CARRIER_SHARE
    {
        (ModulationHint::OokAsk, (0.85 * snr_factor).clamp(0.4, 0.95))
    } else if span.bw_hz <= cw_bw_limit && stats.envelope_cv < AM_MIN_ENVELOPE_CV {
        (
            ModulationHint::CwCarrier,
            (0.9 * snr_factor).clamp(0.45, 0.95),
        )
    } else if stats.envelope_cv >= AM_MIN_ENVELOPE_CV
        && (stats.inst_freq_std_hz < AM_MAX_INST_FREQ_STD_HZ || strong_carrier)
    {
        let conf = if strong_carrier { 0.88 } else { 0.72 };
        (ModulationHint::Am, (conf * snr_factor).clamp(0.35, 0.95))
    } else if stats.inst_freq_std_hz >= FM_MIN_INST_FREQ_STD_HZ {
        if stats.center_fraction < FSK_MAX_CENTER_FRACTION
            && stats.inst_freq_kurtosis < FSK_MAX_KURTOSIS
        {
            (ModulationHint::Fsk, (0.85 * snr_factor).clamp(0.4, 0.95))
        } else {
            (ModulationHint::Fm, (0.85 * snr_factor).clamp(0.4, 0.95))
        }
    } else if span.bw_hz <= cw_bw_limit {
        (
            ModulationHint::CwCarrier,
            (0.65 * snr_factor).clamp(0.3, 0.8),
        )
    } else {
        (ModulationHint::Unknown, (0.3 * snr_factor).clamp(0.1, 0.45))
    }
}

/// Isolates the active in-channel portion of `baseband`: if the channel is mostly silent with an
/// intermittent burst, selects the highest-energy window of up to `burst_window_samples`; if the
/// channel is steady (active across most of the capture, like continuous FM voice), keeps up to
/// `steady_max_samples` so brief speech pauses do not mask modulation.
fn active_baseband_window(
    baseband: &[Complex32],
    burst_window_samples: usize,
    steady_max_samples: usize,
) -> &[Complex32] {
    if baseband.is_empty() {
        return baseband;
    }
    let burst_w = burst_window_samples.max(1);
    let steady_w = steady_max_samples.max(burst_w);
    if baseband.len() <= burst_w {
        return baseband;
    }
    // Check whether the capture is bursty vs steady by comparing median block energy to peak block energy.
    let probe_len = (burst_w / 4).clamp(64, 4_096);
    let mut energies: Vec<f64> = baseband
        .chunks(probe_len)
        .filter(|c| c.len() == probe_len)
        .map(|c| c.iter().step_by(4).map(|z| f64::from(z.norm_sqr())).sum())
        .collect();
    let is_steady = if energies.len() >= 4 {
        energies.sort_by(f64::total_cmp);
        let p50 = energies[energies.len() / 2];
        let p95 = energies[(energies.len() - 1) * 95 / 100];
        p95 > 0.0 && p50 >= 0.25 * p95
    } else {
        true
    };
    let target_len = if is_steady {
        steady_w.min(baseband.len())
    } else {
        burst_w.min(baseband.len())
    };
    if baseband.len() <= target_len {
        return baseband;
    }
    let step = (target_len / 2).max(1);
    let mut best = (0usize, 0.0f64);
    for start in (0..baseband.len() - target_len)
        .step_by(step)
        .chain(std::iter::once(baseband.len() - target_len))
    {
        let energy: f64 = baseband[start..start + target_len]
            .iter()
            .step_by(4)
            .map(|z| f64::from(z.norm_sqr()))
            .sum();
        if energy > best.1 {
            best = (start, energy);
        }
    }
    &baseband[best.0..best.0 + target_len]
}

fn papr_db(samples: &[Complex32]) -> f32 {
    let (peak_power, sum_power) = samples.iter().fold((0.0f64, 0.0f64), |(m, s), x| {
        let p = f64::from(x.norm_sqr());
        (m.max(p), s + p)
    });
    let mean_power = sum_power / samples.len() as f64;
    if mean_power > 0.0 {
        (10.0 * (peak_power / mean_power).log10()) as f32
    } else {
        0.0
    }
}

fn feature_fft_len(sample_rate_hz: u32, num_samples: usize) -> usize {
    let wanted = ((f64::from(sample_rate_hz) / FEATURE_TARGET_BIN_HZ).ceil() as usize)
        .next_power_of_two()
        .min(FEATURE_MAX_FFT_LEN);
    let affordable = 1usize << (num_samples / FEATURE_MIN_WELCH_FRAMES).max(64).ilog2();
    wanted.min(affordable).max(64)
}

fn active_feature_window(cu8: &[u8]) -> &[u8] {
    let width = FEATURE_MAX_SAMPLES * 2;
    if cu8.len() <= width {
        return cu8;
    }
    let mut best = (0, 0u64);
    for start in (0..cu8.len() - width)
        .step_by(width / 2)
        .chain(std::iter::once((cu8.len() - width) & !1))
    {
        let energy = cu8[start..start + width]
            .as_chunks::<2>()
            .0
            .iter()
            .step_by(64)
            .map(|iq| {
                let i = 2 * i32::from(iq[0]) - 255;
                let q = 2 * i32::from(iq[1]) - 255;
                (i * i + q * q) as u64
            })
            .sum();
        if energy > best.1 {
            best = (start, energy);
        }
    }
    &cu8[best.0..best.0 + width]
}

pub fn extract_rf_features(cu8: &[u8], sample_rate_hz: u32, center_freq_hz: u64) -> RfFeatures {
    extract_channel_rf_features(cu8, sample_rate_hz, center_freq_hz, None, None)
}

/// RF features of the emission nearest `target_freq_hz` (or the strongest one when untargeted).
/// The noise floor always comes from the whole capture.
pub fn extract_channel_rf_features(
    cu8: &[u8],
    sample_rate_hz: u32,
    center_freq_hz: u64,
    target_freq_hz: Option<u64>,
    channel_bw_hz: Option<u32>,
) -> RfFeatures {
    let clip = adc_clip_pct(cu8);
    let quiet = |center_freq_hz: u64| RfFeatures {
        center_freq_hz,
        occupied_bw_6db_hz: 0.0,
        occupied_bw_20db_hz: 0.0,
        occupied_bw_99_hz: 0.0,
        papr_db: 0.0,
        peak_snr_db: 0.0,
        adc_clip_pct: clip,
        envelope_cv: 0.0,
        inst_freq_std_hz: 0.0,
        modulation_hint: ModulationHint::WidebandNoise,
        confidence: 0.0,
    };
    let num_samples = cu8.len() / 2;
    if num_samples < FEATURE_MIN_SAMPLES || sample_rate_hz == 0 {
        return quiet(target_freq_hz.unwrap_or(center_freq_hz));
    }
    let rate = f64::from(sample_rate_hz);
    let target_offset_hz = target_freq_hz.map(|tf| tf as f64 - center_freq_hz as f64);
    if let (Some(tf), Some(off)) = (target_freq_hz, target_offset_hz)
        && off.abs() >= rate / 2.0
    {
        return quiet(tf);
    }

    // For targeted captures, channelize across the full capture first (up to 4 s) and window on
    // in-channel energy so bursts are never hidden by louder wideband signals elsewhere in span.
    // Skip DC subtraction only when the caller explicitly targets a carrier right at DC (0 Hz),
    // where subtracting the complex mean would strip an AM carrier placed at offset 0.
    let strip_dc = !target_offset_hz.is_some_and(|off| off.abs() < 1_000.0);
    let spectrum_slice = active_feature_window(cu8);
    let mut samples = cu8_to_complex(spectrum_slice);
    if strip_dc {
        crate::remove_dc(&mut samples);
    }

    let fft_len = feature_fft_len(sample_rate_hz, samples.len());
    let spectrum = welch_psd_dbfs(&samples, fft_len);
    let bin_hz = rate / fft_len as f64;
    let dc_bin = (fft_len / 2) as f64;
    let cfar_floor = crate::psd::os_cfar_floor_dbfs(
        &spectrum,
        (fft_len / 512).max(4),
        (fft_len / 42).clamp(16, 128),
        0.25,
    );
    let global_floor = noise_floor_dbfs(&spectrum);

    let (win_lo, win_hi) = match target_offset_hz {
        Some(off) => {
            let half = f64::from(
                channel_bw_hz
                    .unwrap_or(FEATURE_DEFAULT_CHANNEL_HZ)
                    .max(FEATURE_MIN_SEARCH_HZ),
            ) / 2.0;
            let to_bin = |hz: f64| {
                (dc_bin + hz / bin_hz)
                    .round()
                    .clamp(0.0, (fft_len - 1) as f64)
            };
            (to_bin(off - half) as usize, to_bin(off + half) as usize)
        }
        None => (0, fft_len - 1),
    };
    let window = &spectrum[win_lo..=win_hi];
    let mask_dc = target_offset_hz.is_none();
    let (peak, peak_db, floor) = window
        .iter()
        .copied()
        .enumerate()
        .filter(|&(idx, _)| {
            if !mask_dc {
                return true;
            }
            let abs_bin = win_lo + idx;
            let f = (center_freq_hz as f64 + (abs_bin as f64 - dc_bin) * bin_hz)
                .round()
                .max(0.0) as u64;
            !crate::psd::is_dc_bin_freq(f, center_freq_hz, sample_rate_hz, fft_len)
        })
        .max_by(|(a_i, a_v), (b_i, b_v)| {
            let a_snr = *a_v - cfar_floor[win_lo + *a_i];
            let b_snr = *b_v - cfar_floor[win_lo + *b_i];
            a_snr.total_cmp(&b_snr)
        })
        .map(|(i, v)| (i, v, cfar_floor[win_lo + i].min(global_floor + 18.0)))
        .unwrap_or((0, global_floor, global_floor));
    let peak_snr_db = peak_db - floor;

    let gap = ((FEATURE_GAP_HZ / bin_hz).round() as usize).max(2);
    // Never let the threshold sink into the noise, or a weak signal "occupies" the whole band.
    let threshold = |down_db: f32| (peak_db - down_db).max(floor + 3.0);
    let (lo6, hi6) = occupied_span(window, peak, threshold(6.0), gap);
    let (lo20, hi20) = occupied_span(window, peak, threshold(20.0), gap);
    let bw6 = (hi6 - lo6 + 1) as f64 * bin_hz;
    let bw20 = (hi20 - lo20 + 1) as f64 * bin_hz;

    let span_gap_hz = match channel_bw_hz {
        Some(ch_bw) => (f64::from(ch_bw) / 2.0).clamp(2_000.0, FEATURE_SPAN_GAP_HZ),
        None => FEATURE_SPAN_GAP_HZ,
    };
    let span = power_span(window, peak, floor, bin_hz, span_gap_hz);
    let offset_hz = (win_lo as f64 + span.centroid_bin - dc_bin) * bin_hz;
    let center = (center_freq_hz as f64 + offset_hz).round().max(0.0) as u64;

    let too_wide = target_offset_hz.is_none() && bw6 > FEATURE_WIDEBAND_FRACTION * rate;
    let (stats, modulation_hint, confidence, channel_papr) =
        if peak_snr_db < FEATURE_MIN_SNR_DB || too_wide {
            (
                BasebandStats::default(),
                ModulationHint::WidebandNoise,
                0.0,
                papr_db(&samples),
            )
        } else {
            let limit = match channel_bw_hz {
                Some(ch_bw) => f64::from(ch_bw),
                None => (span.bw_hz * FEATURE_FILTER_MARGIN).clamp(
                    FEATURE_DEFAULT_FILTER_LIMIT_HZ,
                    FEATURE_MAX_UNTARGETED_FILTER_HZ,
                ),
            };
            let filter_bw = (span.bw_hz * FEATURE_FILTER_MARGIN)
                .max(FEATURE_MIN_FILTER_HZ)
                .min(limit.max(FEATURE_MIN_FILTER_HZ / 2.0));
            // Channelize across up to 4x FEATURE_MAX_SAMPLES (if targeted) so intermittent
            // in-channel bursts are found before slicing the active baseband window.
            let chan_input = if target_offset_hz.is_some() && cu8.len() > spectrum_slice.len() {
                let cap_bytes = (FEATURE_MAX_SAMPLES * 4 * 2).min(cu8.len() & !1);
                let mut full = cu8_to_complex(&cu8[..cap_bytes]);
                if strip_dc {
                    crate::remove_dc(&mut full);
                }
                full
            } else {
                samples.clone()
            };
            match channelize_for_features(&chan_input, sample_rate_hz, offset_hz, filter_bw) {
                Some((baseband, fs_bb)) => {
                    let window_secs = FEATURE_MAX_SAMPLES as f64 / f64::from(sample_rate_hz);
                    let burst_bb =
                        ((fs_bb * window_secs).round() as usize).max(FEATURE_MIN_BASEBAND_SAMPLES);
                    let steady_bb = ((fs_bb * 4.0).round() as usize).max(burst_bb);
                    let active_bb = active_baseband_window(&baseband, burst_bb, steady_bb);
                    let stats = baseband_stats(active_bb, fs_bb);
                    let (hint, conf) = classify(&stats, &span, bin_hz, peak_snr_db);
                    (stats, hint, conf, papr_db(active_bb))
                }
                None => (
                    BasebandStats::default(),
                    ModulationHint::WidebandNoise,
                    0.0,
                    papr_db(&samples),
                ),
            }
        };

    RfFeatures {
        center_freq_hz: center,
        occupied_bw_6db_hz: bw6,
        occupied_bw_20db_hz: bw20,
        occupied_bw_99_hz: span.bw_hz,
        papr_db: channel_papr,
        peak_snr_db,
        adc_clip_pct: clip,
        envelope_cv: stats.envelope_cv as f32,
        inst_freq_std_hz: stats.inst_freq_std_hz as f32,
        modulation_hint,
        confidence,
    }
}

/// Longest stretch of a steady event, and of a burst, that [`classify_rf_hit`] analyses.
const RF_HIT_STEADY_ANALYSIS_SECS: f64 = 0.1;
const RF_HIT_BURST_ANALYSIS_SECS: f64 = 0.2;
const RF_HIT_MIN_FILTER_HZ: f64 = 2_000.0;
const RF_HIT_MIN_IN_CHANNEL_SNR_DB: f32 = 6.0;
/// Noise and OFDM have a Rayleigh envelope (CV 0.52, 15% of samples below the off level); a keyed
/// burst trimmed to its own span swings harder and sits off more often.
const RF_HIT_OOK_MIN_ENVELOPE_CV: f64 = 0.6;
const RF_HIT_OOK_MIN_OFF_FRACTION: f64 = 0.2;
/// No continuous modulation reaches this envelope CV; only pulses do.
const RF_HIT_PULSED_ENVELOPE_CV: f64 = 1.0;
const RF_HIT_MAX_FILTER_HZ: f64 = 250_000.0;

/// Trims leading and trailing silence so a burst's own on-off keying is all that remains.
fn trim_to_active(baseband: &[Complex32]) -> &[Complex32] {
    if baseband.len() < FEATURE_MIN_BASEBAND_SAMPLES {
        return baseband;
    }
    let env: Vec<f32> = baseband.iter().map(|s| s.norm()).collect();
    let gate = ACTIVE_LEVEL * percentile(&env, 0.98);
    let first = env.iter().position(|&e| e > gate).unwrap_or(0);
    let last = env.iter().rposition(|&e| e > gate).unwrap_or(env.len() - 1);
    if last <= first || last + 1 - first < FEATURE_MIN_BASEBAND_SAMPLES {
        return baseband;
    }
    &baseband[first..=last]
}

/// Modulation hint and confidence for one detected event. Works in the event's own channel and
/// time span: `cu8` is the IQ the event was detected in, `center_freq_hz` its tuning.
pub fn classify_rf_hit(
    cu8: &[u8],
    sample_rate_hz: u32,
    center_freq_hz: u64,
    hit: &crate::psd::RfHit,
) -> (ModulationHint, f32) {
    let rate = f64::from(sample_rate_hz);
    let total = cu8.len() / 2;
    if sample_rate_hz == 0 || total < FEATURE_MIN_SAMPLES {
        return (ModulationHint::Unknown, 0.0);
    }
    let offset_hz = hit.freq_hz as f64 - center_freq_hz as f64;
    if offset_hz.abs() >= rate / 2.0 {
        return (ModulationHint::Unknown, 0.0);
    }
    let start = (f64::from(hit.start_offset_ms) / 1000.0 * rate) as usize;
    let duration = (f64::from(hit.duration_ms) / 1000.0 * rate) as usize;
    let (from, len) = if hit.is_burst {
        let len = duration.min((RF_HIT_BURST_ANALYSIS_SECS * rate) as usize);
        (start, len)
    } else {
        let len = duration.min((RF_HIT_STEADY_ANALYSIS_SECS * rate) as usize);
        (start + duration.saturating_sub(len) / 2, len)
    };
    let margin = ((FEATURE_SETTLE_SECS + 0.002) * rate) as usize;
    let from = from.saturating_sub(margin).min(total);
    let to = (from + len + 2 * margin).min(total);
    let mut samples = cu8_to_complex(&cu8[from * 2..to * 2]);
    crate::remove_dc(&mut samples);

    let filter_bw = (f64::from(hit.bw_hz) * FEATURE_FILTER_MARGIN)
        .clamp(RF_HIT_MIN_FILTER_HZ, RF_HIT_MAX_FILTER_HZ);
    let Some((baseband, fs_bb)) =
        channelize_for_features(&samples, sample_rate_hz, offset_hz, filter_bw)
    else {
        return (ModulationHint::Unknown, 0.0);
    };
    let active = trim_to_active(&baseband);
    let stats = baseband_stats(active, fs_bb);

    let fft_len = feature_fft_len(fs_bb as u32, active.len());
    let spectrum = welch_psd_dbfs(active, fft_len);
    let bin_hz = fs_bb / fft_len as f64;
    let wideband_bin_hz = rate / crate::psd::PSD_FFT_LEN as f64;
    let floor_db =
        hit.peak_power_dbfs - hit.snr_db + (10.0 * (bin_hz / wideband_bin_hz).log10()) as f32;
    let half = ((filter_bw / 2.0 / bin_hz) as usize).min(fft_len / 2 - 1);
    let dc = fft_len / 2;
    let peak = (dc - half..=dc + half)
        .max_by(|&a, &b| spectrum[a].total_cmp(&spectrum[b]))
        .unwrap_or(dc);
    let span = power_span(&spectrum, peak, floor_db, bin_hz, FEATURE_SPAN_GAP_HZ);
    let floor = db_to_lin(floor_db);
    let signal: f64 = spectrum[dc - half..=dc + half]
        .iter()
        .map(|&db| (db_to_lin(db) - floor).max(0.0))
        .sum();
    let in_channel_snr_db = (10.0 * (signal / (floor * (2 * half + 1) as f64)).log10()) as f32;
    classify_event(&stats, &span, bin_hz, hit.snr_db, in_channel_snr_db)
}

/// The events of one PSD window that leave the node as RF hits, each with its modulation hint
/// and confidence. Confirmed spurs are dropped; `cu8` is the IQ the summary was built from.
pub fn classified_rf_hits<'a>(
    summary: &'a crate::psd::PsdSummary,
    cu8: &[u8],
) -> Vec<(&'a crate::psd::RfHit, ModulationHint, f32)> {
    summary
        .rf_hits
        .iter()
        .filter(|hit| !hit.is_static_spur)
        .map(|hit| {
            let (hint, confidence) =
                classify_rf_hit(cu8, summary.sample_rate_hz, summary.center_freq_hz, hit);
            (hit, hint, confidence)
        })
        .collect()
}

/// [`classify`] for a detected event. Spectral shape decides a carrier first and envelope gaps
/// decide keying next, because both survive low in-channel SNR; below
/// [`RF_HIT_MIN_IN_CHANNEL_SNR_DB`] the discriminator statistics are mostly noise and the event
/// stays unknown.
fn classify_event(
    stats: &BasebandStats,
    span: &PowerSpan,
    bin_hz: f64,
    peak_snr_db: f32,
    in_channel_snr_db: f32,
) -> (ModulationHint, f32) {
    let snr_factor = ((peak_snr_db - FEATURE_MIN_SNR_DB) / 20.0).clamp(0.25, 1.0);
    if span.bw_hz <= CW_MAX_BW_HZ.max(CW_MIN_BINS * bin_hz)
        && span.carrier_fraction >= AM_MIN_CARRIER_FRACTION
    {
        (
            ModulationHint::CwCarrier,
            (0.9 * snr_factor).clamp(0.45, 0.95),
        )
    } else if (stats.off_fraction >= RF_HIT_OOK_MIN_OFF_FRACTION
        && stats.envelope_cv >= RF_HIT_OOK_MIN_ENVELOPE_CV)
        || stats.envelope_cv >= RF_HIT_PULSED_ENVELOPE_CV
    {
        (ModulationHint::OokAsk, (0.85 * snr_factor).clamp(0.4, 0.95))
    } else if in_channel_snr_db < RF_HIT_MIN_IN_CHANNEL_SNR_DB {
        (ModulationHint::Unknown, (0.2 * snr_factor).clamp(0.05, 0.3))
    } else {
        classify(stats, span, bin_hz, peak_snr_db)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::virtual_iq::{AudioSource, VirtualIq};

    fn hint_of_strongest_hit(cu8: &[u8], rate: u32, center: u64) -> (ModulationHint, f32) {
        let summary = crate::psd::compute_psd_tile(cu8, rate, center, 0.0);
        let hit = summary
            .rf_hits
            .iter()
            .max_by(|a, b| a.snr_db.total_cmp(&b.snr_db))
            .expect("the emitter is detected");
        classify_rf_hit(cu8, rate, center, hit)
    }

    #[test]
    fn rf_hits_get_the_modulation_of_their_own_channel() {
        let rate = 2_400_000u32;
        let center = 146_000_000u64;
        let secs = rate as usize * 2;
        let cases = [
            (
                VirtualIq::new(rate, 31).tone(-310_000.0, -30.0),
                ModulationHint::CwCarrier,
            ),
            (
                VirtualIq::new(rate, 32).nfm(-310_000.0, -25.0, 4_000.0, AudioSource::VoiceLike),
                ModulationHint::Fm,
            ),
            (
                VirtualIq::new(rate, 33).am(-310_000.0, -25.0, 0.8, AudioSource::VoiceLike),
                ModulationHint::Am,
            ),
            (
                VirtualIq::new(rate, 34).ook(-310_000.0, -25.0, 2_000.0, 0.5),
                ModulationHint::OokAsk,
            ),
        ];
        for (iq, expected) in cases {
            let cu8 = iq.noise_floor_dbfs(-50.0).next_cu8(secs);
            let (hint, confidence) = hint_of_strongest_hit(&cu8, rate, center);
            assert_eq!(hint, expected);
            assert!(confidence >= 0.4, "{expected}: confidence {confidence}");
        }
    }

    #[test]
    fn rf_hit_hint_uses_the_burst_span_not_the_whole_window() {
        let rate = 2_400_000u32;
        let center = 433_920_000u64;
        let mut cu8 = VirtualIq::new(rate, 41)
            .noise_floor_dbfs(-50.0)
            .nfm(300_000.0, -25.0, 4_000.0, AudioSource::VoiceLike)
            .next_cu8(rate as usize);
        cu8.extend(
            VirtualIq::new(rate, 42)
                .noise_floor_dbfs(-50.0)
                .nfm(300_000.0, -25.0, 4_000.0, AudioSource::VoiceLike)
                .ook(-200_000.0, -22.0, 2_000.0, 0.5)
                .next_cu8(rate as usize / 8),
        );
        cu8.extend(
            VirtualIq::new(rate, 43)
                .noise_floor_dbfs(-50.0)
                .nfm(300_000.0, -25.0, 4_000.0, AudioSource::VoiceLike)
                .next_cu8(rate as usize),
        );
        let summary = crate::psd::compute_psd_tile(&cu8, rate, center, 0.0);
        let burst = summary
            .rf_hits
            .iter()
            .find(|h| h.freq_hz.abs_diff(center - 200_000) <= 3_000)
            .expect("burst detected");
        assert!(burst.is_burst, "{burst:?}");
        assert_eq!(
            classify_rf_hit(&cu8, rate, center, burst).0,
            ModulationHint::OokAsk
        );
    }

    const RATE: u32 = 960_000;
    const SIGNAL_OFFSET_HZ: f64 = 100_000.0;
    const ADJACENT_OFFSET_HZ: f64 = 125_000.0;
    const TONE: AudioSource = AudioSource::Tone { freq_hz: 1_000.0 };

    /// Fraction of AC power concentrated at `freq_hz`, measured over an integer number of cycles.
    fn tone_purity(audio: &[f32], freq_hz: f64) -> f64 {
        let n = audio.len();
        let mean = audio.iter().map(|&x| f64::from(x)).sum::<f64>() / n as f64;
        let w = TAU * freq_hz / f64::from(AUDIO_RATE_HZ);
        let (mut re, mut im, mut power) = (0.0, 0.0, 0.0);
        for (i, &x) in audio.iter().enumerate() {
            let x = f64::from(x) - mean;
            re += x * (w * i as f64).cos();
            im += x * (w * i as f64).sin();
            power += x * x;
        }
        let tone_power = 2.0 * (re * re + im * im) / (n as f64 * n as f64);
        tone_power / (power / n as f64)
    }

    fn channelize(cu8: &[u8]) -> Vec<Complex32> {
        let mut ch =
            NcoFirChannelizer::new(ChannelizerConfig::new(RATE, SIGNAL_OFFSET_HZ)).unwrap();
        // Split mid-stream at an odd size to exercise filter state across chunk boundaries.
        let split = 2 * 77_777;
        let mut out = ch.process_cu8(&cu8[..split]);
        out.extend(ch.process_cu8(&cu8[split..]));
        out
    }

    /// 250 ms window (exactly 250 tone cycles) after the filter transients settle.
    fn steady_window(audio: &[f32]) -> &[f32] {
        let start = AUDIO_RATE_HZ as usize / 10;
        &audio[start..start + AUDIO_RATE_HZ as usize / 4]
    }

    #[test]
    fn nfm_recovers_tone_beside_strong_adjacent_carrier() {
        let cu8 = VirtualIq::new(RATE, 11)
            .noise_floor_dbfs(-55.0)
            .nfm(SIGNAL_OFFSET_HZ, -30.0, 3_000.0, TONE)
            .tone(ADJACENT_OFFSET_HZ, -10.0)
            .next_cu8(RATE as usize / 2);
        let baseband = channelize(&cu8);
        assert_eq!(baseband.len(), BASEBAND_RATE_HZ as usize / 2);

        let mut prev = Complex32::default();
        let audio = nfm_demod(&baseband, &mut prev);
        let window = steady_window(&audio);
        let purity = tone_purity(window, 1_000.0);
        assert!(purity > 0.9, "1 kHz purity {purity}");

        let rms = (window.iter().map(|x| x * x).sum::<f32>() / window.len() as f32).sqrt();
        let gain_1khz = (1.0 + (std::f32::consts::TAU * 1_000.0 * 0.000750).powi(2))
            .sqrt()
            .recip();
        let expected_rms = gain_1khz * 3_000.0 / NFM_DEVIATION_HZ as f32 / 2f32.sqrt();
        assert!(
            (rms / expected_rms - 1.0).abs() < 0.1,
            "rms {rms} vs {expected_rms}"
        );
    }

    #[test]
    fn am_recovers_tone_beside_strong_adjacent_carrier() {
        let cu8 = VirtualIq::new(RATE, 12)
            .noise_floor_dbfs(-55.0)
            .am(SIGNAL_OFFSET_HZ, -30.0, 0.8, TONE)
            .tone(ADJACENT_OFFSET_HZ, -10.0)
            .next_cu8(RATE as usize / 2);
        let audio = am_demod(&channelize(&cu8));
        let purity = tone_purity(steady_window(&audio), 1_000.0);
        assert!(purity > 0.9, "1 kHz purity {purity}");
    }

    #[test]
    fn channelizer_rejects_adjacent_carrier() {
        let cu8 = VirtualIq::new(RATE, 13)
            .tone(ADJACENT_OFFSET_HZ, -10.0)
            .next_cu8(RATE as usize / 4);
        let baseband = channelize(&cu8);
        let tail = &baseband[baseband.len() / 2..];
        let p = tail.iter().map(|s| f64::from(s.norm_sqr())).sum::<f64>() / tail.len() as f64;
        let rejection_db = -10.0 - 10.0 * p.log10();
        assert!(rejection_db > 40.0, "adjacent rejection {rejection_db} dB");
    }

    #[test]
    fn channelizer_validates_rates() {
        assert!(NcoFirChannelizer::new(ChannelizerConfig::new(999_999, 0.0)).is_err());
        assert!(NcoFirChannelizer::new(ChannelizerConfig::new(2_400_000, 1_300_000.0)).is_err());
        assert!(NcoFirChannelizer::new(ChannelizerConfig::new(2_000_000, 100_000.0)).is_ok());
        assert!(NcoFirChannelizer::new(ChannelizerConfig::new(2_048_000, 100_000.0)).is_ok());
        assert!(NcoFirChannelizer::new(ChannelizerConfig::new(2_400_000, 500_000.0)).is_ok());
        assert!(NcoFirChannelizer::new(ChannelizerConfig::new(48_000, 0.0)).is_ok());
    }

    #[test]
    fn wav_is_16k_mono_16bit_and_normalized() {
        let audio: Vec<f32> = (0..1600).map(|i| 0.1 * (i as f32 * 0.3).sin()).collect();
        let wav = encode_wav_16k(&audio).unwrap();
        let reader = hound::WavReader::new(Cursor::new(wav)).unwrap();
        let spec = reader.spec();
        assert_eq!(
            (spec.channels, spec.sample_rate, spec.bits_per_sample),
            (1, 16_000, 16)
        );
        let samples: Vec<i16> = reader.into_samples().map(Result::unwrap).collect();
        assert_eq!(samples.len(), 1600);
        let peak = samples.iter().map(|s| s.unsigned_abs()).max().unwrap();
        assert_eq!(peak, (WAV_HEADROOM * f32::from(i16::MAX)).round() as u16);
        assert!(encode_wav_16k(&[0.0; 10]).is_ok());
    }

    #[test]
    fn late_burst_selected_and_flat_capture_starts_at_zero() {
        let mut iq = vec![128; 6 * FEATURE_MAX_SAMPLES];
        assert_eq!(active_feature_window(&iq).as_ptr(), iq.as_ptr());
        let tone = VirtualIq::new(2_400_000, 53)
            .tone(100_000.0, -22.0)
            .next_cu8(FEATURE_MAX_SAMPLES);
        iq[3 * FEATURE_MAX_SAMPLES..5 * FEATURE_MAX_SAMPLES].copy_from_slice(&tone);
        assert_eq!(active_feature_window(&iq), tone);
        let features = extract_channel_rf_features(
            &iq,
            2_400_000,
            146_000_000,
            Some(146_100_000),
            Some(25_000),
        );
        assert_eq!(features.modulation_hint, ModulationHint::CwCarrier);
        assert!(features.center_freq_hz.abs_diff(146_100_000) < 200);
    }

    #[test]
    fn streaming_nfm_matches_whole_clip_with_deemphasis() {
        let samples: Vec<_> = (0..2000)
            .map(|i| Complex32::from_polar(1.0, 0.2 * i as f32))
            .collect();
        let whole = nfm_demod(&samples, &mut Complex32::default());
        let mut demod = NfmDemodulator::default();
        let split: Vec<_> = samples.chunks(7).flat_map(|b| demod.process(b)).collect();
        assert_eq!(whole, split);
        assert!(whole.iter().any(|x| x.abs() > 0.01));
        assert!(whole[200..].iter().all(|x| x.abs() < 0.0001));
    }

    #[test]
    fn nfm_high_pass_attenuates_subaudible_tones() {
        for hz in [100.0, 275.0] {
            let baseband = VirtualIq::new(BASEBAND_RATE_HZ, 7)
                .noise_floor_dbfs(-100.0)
                .nfm(
                    0.0,
                    -10.0,
                    NFM_DEVIATION_HZ,
                    AudioSource::Tone { freq_hz: hz },
                )
                .next_complex(BASEBAND_RATE_HZ as usize / 2);
            let audio = NfmDemodulator::default().process(&baseband);
            let window = steady_window(&audio);
            let rms = (window.iter().map(|x| f64::from(*x).powi(2)).sum::<f64>()
                / window.len() as f64)
                .sqrt();
            let deemphasis_gain = (1.0 + (TAU * hz * 0.000750).powi(2)).sqrt().recip();
            let high_pass_gain = rms * 2.0_f64.sqrt() / deemphasis_gain;
            let expected = hz / hz.hypot(275.0);
            assert!(
                (high_pass_gain - expected).abs() < 0.025,
                "{hz} Hz gain {high_pass_gain}"
            );
        }
    }

    #[test]
    fn nfm_ctcss_is_measured_before_the_voice_high_pass() {
        let keyed = |audio: AudioSource, seed: u64| {
            VirtualIq::new(BASEBAND_RATE_HZ, seed)
                .noise_floor_dbfs(-60.0)
                .nfm(800.0, -10.0, NFM_DEVIATION_HZ, audio)
                .next_complex(BASEBAND_RATE_HZ as usize * 3 / 2)
        };
        for hz in [67.0, 100.0, 162.2, 250.3] {
            let baseband = keyed(AudioSource::VoiceWithCtcss { ctcss_hz: hz }, 21);
            let mut demod = NfmDemodulator::with_ctcss();
            let audio: Vec<f32> = baseband
                .chunks(4_801)
                .flat_map(|b| demod.process(b))
                .collect();
            let hit = demod.ctcss().unwrap_or_else(|| panic!("{hz} Hz missed"));
            assert_eq!(hit.hz, hz as f32);
            assert!(hit.confidence > 0.8, "{hit:?}");
            assert_eq!(audio, NfmDemodulator::default().process(&baseband));
            demod.reset_ctcss();
            assert_eq!(demod.ctcss(), None);
        }
        let voice: Vec<_> = (30..34)
            .flat_map(|seed| keyed(AudioSource::VoiceLike, seed))
            .collect();
        for secs in [0.5, 0.6, 1.0, 3.0] {
            let n = (f64::from(BASEBAND_RATE_HZ) * secs) as usize;
            for start in (0..voice.len() - n).step_by(4_919) {
                let mut voice_only = NfmDemodulator::with_ctcss();
                voice_only.process(&voice[start..start + n]);
                assert_eq!(voice_only.ctcss(), None, "{secs}s window at {start}");
            }
        }
        assert_eq!(NfmDemodulator::default().ctcss(), None);
    }

    #[test]
    fn nfm_ctcss_is_measured_before_de_emphasis() {
        // 750 µs de-emphasis would sink 254.1 Hz ~3.5 dB against 60 Hz and leave only ~12.5 dB.
        let hum = 10f64.powf(-16.0 / 20.0);
        let fs = f64::from(BASEBAND_RATE_HZ);
        let mut phase = 0.0f64;
        let baseband: Vec<Complex32> = (0..BASEBAND_RATE_HZ as usize * 2)
            .map(|i| {
                let t = i as f64 / fs;
                let audio = 0.15 * ((TAU * 254.1 * t).sin() + hum * (TAU * 60.0 * t).sin());
                phase += TAU * NFM_DEVIATION_HZ * audio / fs;
                Complex32::from_polar(1.0, phase as f32)
            })
            .collect();
        let mut demod = NfmDemodulator::with_ctcss();
        demod.process(&baseband);
        assert_eq!(demod.ctcss().map(|d| d.hz), Some(254.1));
    }

    #[test]
    fn later_psd_seeds_preserve_the_adapted_channel_floor() {
        let mut gate = SquelchGate::new(Default::default(), BASEBAND_RATE_HZ);
        gate.seed_noise_floor(-35.0);
        let channel = vec![Complex32::new(0.025, 0.0); BASEBAND_RATE_HZ as usize * 2];
        gate.process(&channel);
        let floor = gate.noise_floor_db().unwrap();
        assert!(floor > -33.0);
        gate.seed_noise_floor(-70.0);
        assert_eq!(gate.noise_floor_db(), Some(floor));
        assert!(gate.process(&channel).is_empty());
        assert!(!gate.is_open());
    }

    #[test]
    fn initial_nfm_cap_does_not_open_on_loud_noise() {
        let mut gate = SquelchGate::new(Default::default(), BASEBAND_RATE_HZ);
        gate.cap_initial_noise_floor(-55.0);
        let noise = VirtualIq::new(BASEBAND_RATE_HZ, 37)
            .noise_floor_dbfs(-24.0)
            .next_cu8(4800);
        gate.process(&cu8_to_complex(&noise));
        assert!(!gate.is_open());
    }

    #[test]
    fn seed_or_initial_cap_opens_on_first_keyed_frame() {
        for seeded in [true, false] {
            let mut gate = SquelchGate::new(Default::default(), BASEBAND_RATE_HZ);
            if seeded {
                gate.seed_noise_floor(-65.0);
            } else {
                gate.cap_initial_noise_floor(-55.0);
            }
            gate.process(&vec![Complex32::new(0.05, 0.0); 240]);
            assert!(gate.is_open());
        }
    }

    #[test]
    fn nfm_quieting_rejects_static_floor_jumps_and_opens_cold_on_keyed_carrier() {
        use crate::{ChannelizerConfig, NcoFirChannelizer};

        let rate = 240_000u32;
        for bw_hz in [12_500.0, 25_000.0] {
            // 1. Broadband static + stale -20 dB lower seed must never open NFM squelch.
            let mut ch = NcoFirChannelizer::new(ChannelizerConfig {
                cutoff_hz: bw_hz / 2.0,
                ..ChannelizerConfig::new(rate, 0.0)
            })
            .unwrap();
            let loud_noise = VirtualIq::new(rate, 71)
                .noise_floor_dbfs(-28.0)
                .next_cu8(rate as usize);
            let bb_noise = ch.process_cu8(&loud_noise);

            let mut gate = SquelchGate::new(Default::default(), BASEBAND_RATE_HZ);
            gate.enable_nfm_quieting(bw_hz);
            gate.seed_noise_floor(-65.0);
            let clips = gate.process(&bb_noise);
            assert!(
                clips.is_empty() && !gate.is_open(),
                "bw={bw_hz}: static with stale low seed must stay closed"
            );

            // 2. Digital silence (exact zeros) must never trigger NFM quieting.
            let mut zero_gate = SquelchGate::new(Default::default(), BASEBAND_RATE_HZ);
            zero_gate.enable_nfm_quieting(bw_hz);
            assert!(
                zero_gate
                    .process(&vec![Complex32::default(); 2400])
                    .is_empty()
            );
            assert!(!zero_gate.is_open());

            // 3. Cold start landing directly on an already-keyed NFM carrier (no prior seed)
            // opens immediately and closes cleanly when the carrier drops back to static, even if
            // the static floor jumps +15 dB higher than before.
            let mut ch_sig = NcoFirChannelizer::new(ChannelizerConfig {
                cutoff_hz: bw_hz / 2.0,
                ..ChannelizerConfig::new(rate, 0.0)
            })
            .unwrap();
            let keyed = VirtualIq::new(rate, 72)
                .noise_floor_dbfs(-45.0)
                .nfm(1_500.0, -32.0, 4_000.0, AudioSource::VoiceLike)
                .next_cu8(rate as usize);
            let louder_static = VirtualIq::new(rate, 73)
                .noise_floor_dbfs(-30.0)
                .next_cu8(rate as usize);
            let bb_keyed = ch_sig.process_cu8(&keyed);
            let bb_after = ch_sig.process_cu8(&louder_static);

            let mut cold_gate = SquelchGate::new(Default::default(), BASEBAND_RATE_HZ);
            cold_gate.enable_nfm_quieting(bw_hz);
            assert!(cold_gate.process(&bb_keyed).is_empty());
            assert!(
                cold_gate.is_open(),
                "bw={bw_hz}: cold landing on keyed FM carrier must open immediately"
            );
            let closed = cold_gate.process(&bb_after);
            assert_eq!(
                closed.len(),
                1,
                "bw={bw_hz}: dropping carrier into +15 dB louder static must close clip"
            );
            assert!(!cold_gate.is_open());
        }
    }

    #[test]
    fn squelch_segments_bursts_and_bridges_short_gaps() {
        let rate = BASEBAND_RATE_HZ;
        let ms = |m: u64| (m * u64::from(rate) / 1000) as usize;
        let mut noise = VirtualIq::new(rate, 5).noise_floor_dbfs(-60.0);
        let mut burst = VirtualIq::new(rate, 6)
            .noise_floor_dbfs(-60.0)
            .tone(1_000.0, -35.0);

        let mut stream = noise.next_complex(ms(1000));
        stream.extend(burst.next_complex(ms(600)));
        stream.extend(noise.next_complex(ms(150)));
        stream.extend(burst.next_complex(ms(400)));
        stream.extend(noise.next_complex(ms(1000)));
        stream.extend(burst.next_complex(ms(100)));
        stream.extend(noise.next_complex(ms(1000)));

        let cfg = SquelchConfig {
            open_snr_db: 10.0,
            hang_ms: 300,
            min_clip_ms: 250,
            max_clip_ms: 30_000,
        };
        let mut gate = SquelchGate::new(cfg, rate);
        let mut clips = gate.process(&stream);
        clips.extend(gate.flush());

        assert_eq!(clips.len(), 1, "{clips:?}");
        let clip = clips[0];
        let tol = ms(10) as u64;
        assert!(clip.start_sample.abs_diff(ms(1000) as u64) <= tol);
        assert!(clip.end_sample.abs_diff(ms(2150) as u64) <= tol);
        assert!(clip.peak_snr_db > 20.0);
    }

    #[test]
    fn squelch_splits_at_max_clip() {
        let rate = BASEBAND_RATE_HZ;
        let mut noise = VirtualIq::new(rate, 1).noise_floor_dbfs(-60.0);
        let mut carrier = VirtualIq::new(rate, 2)
            .noise_floor_dbfs(-60.0)
            .tone(0.0, -30.0);
        let mut stream = noise.next_complex(rate as usize / 2);
        stream.extend(carrier.next_complex(rate as usize * 2));
        let cfg = SquelchConfig {
            max_clip_ms: 800,
            ..SquelchConfig::default()
        };
        let mut gate = SquelchGate::new(cfg, rate);
        let clips = gate.process(&stream);
        assert_eq!(clips.len(), 2);
        assert!(
            clips
                .iter()
                .all(|c| c.end_sample - c.start_sample == u64::from(rate) * 8 / 10)
        );
        assert!(gate.is_open());
    }

    const FEATURE_CENTER_HZ: u64 = 144_000_000;
    const WIDEBAND_RATE: u32 = 2_400_000;

    fn features_of(rate: u32, iq: VirtualIq, secs: f64, target: Option<(i64, u32)>) -> RfFeatures {
        let cu8 = iq
            .noise_floor_dbfs(-45.0)
            .next_cu8((f64::from(rate) * secs) as usize);
        extract_channel_rf_features(
            &cu8,
            rate,
            FEATURE_CENTER_HZ,
            target.map(|(off, _)| FEATURE_CENTER_HZ.saturating_add_signed(off)),
            target.map(|(_, bw)| bw),
        )
    }

    fn assert_hint(f: &RfFeatures, hint: ModulationHint) {
        assert_eq!(f.modulation_hint, hint, "{f:?}");
    }

    #[test]
    fn rf_features_classify_modulation() {
        let rate = 240_000;
        let center = 144_000_000;
        let capture = |iq: VirtualIq| iq.noise_floor_dbfs(-40.0).next_cu8(rate as usize / 4);

        let cw = extract_rf_features(
            &capture(VirtualIq::new(rate, 1).tone(30_000.0, -20.0)),
            rate,
            center,
        );
        assert_hint(&cw, ModulationHint::CwCarrier);
        assert!(cw.center_freq_hz.abs_diff(center + 30_000) < 100);
        assert!(cw.occupied_bw_6db_hz < 500.0);
        assert!(cw.occupied_bw_99_hz < 500.0, "{cw:?}");
        assert!(
            cw.envelope_cv < 0.12 && cw.inst_freq_std_hz < 150.0,
            "{cw:?}"
        );
        assert!(cw.peak_snr_db > 30.0);

        let am = extract_rf_features(
            &capture(VirtualIq::new(rate, 2).am(-20_000.0, -20.0, 0.5, TONE)),
            rate,
            center,
        );
        assert_hint(&am, ModulationHint::Am);
        assert!(am.occupied_bw_20db_hz >= 2_000.0, "{am:?}");
        assert!((1_900.0..3_000.0).contains(&am.occupied_bw_99_hz), "{am:?}");
        assert!(am.center_freq_hz.abs_diff(center - 20_000) < 200);

        let fm = extract_rf_features(
            &capture(VirtualIq::new(rate, 3).nfm(10_000.0, -20.0, 3_000.0, TONE)),
            rate,
            center,
        );
        assert_hint(&fm, ModulationHint::Fm);
        assert!(
            (4_000.0..12_000.0).contains(&fm.occupied_bw_20db_hz),
            "{fm:?}"
        );

        let noise = extract_rf_features(&capture(VirtualIq::new(rate, 4)), rate, center);
        assert_hint(&noise, ModulationHint::WidebandNoise);

        assert_eq!(serde_json::to_value(fm.modulation_hint).unwrap(), "FM");
        assert_eq!(cw.adc_clip_pct, 0.0);
    }

    #[test]
    fn hint_names_are_stable() {
        let names: Vec<_> = [
            ModulationHint::CwCarrier,
            ModulationHint::Am,
            ModulationHint::OokAsk,
            ModulationHint::Fm,
            ModulationHint::Fsk,
            ModulationHint::WidebandNoise,
        ]
        .iter()
        .map(|h| {
            let json = serde_json::to_value(h).unwrap();
            assert_eq!(json, h.as_str());
            h.to_string()
        })
        .collect();
        assert_eq!(
            names,
            ["CW/Carrier", "AM", "OOK/ASK", "FM", "FSK", "Wideband/Noise"]
        );
    }

    #[test]
    fn am_voice_is_am_with_voice_bandwidth_at_both_rates() {
        for rate in [240_000, WIDEBAND_RATE] {
            let voice = features_of(
                rate,
                VirtualIq::new(rate, 2).am(-20_000.0, -25.0, 0.8, AudioSource::VoiceLike),
                0.25,
                None,
            );
            assert_hint(&voice, ModulationHint::Am);
            assert!(
                (3_000.0..7_000.0).contains(&voice.occupied_bw_99_hz),
                "{voice:?}"
            );
            assert!(voice.envelope_cv >= 0.12, "{voice:?}");
            assert!(voice.center_freq_hz.abs_diff(FEATURE_CENTER_HZ - 20_000) < 200);

            let tone = features_of(
                rate,
                VirtualIq::new(rate, 3).am(-20_000.0, -25.0, 0.5, TONE),
                0.1,
                None,
            );
            assert_hint(&tone, ModulationHint::Am);
            assert!(tone.occupied_bw_99_hz >= 1_900.0, "{tone:?}");
        }
    }

    #[test]
    fn ook_bursts_are_ook() {
        let rate = 240_000;
        let ook = features_of(
            rate,
            VirtualIq::new(rate, 4).ook(15_000.0, -25.0, 2_000.0, 0.5),
            0.25,
            None,
        );
        assert_hint(&ook, ModulationHint::OokAsk);
        assert!(ook.envelope_cv >= 0.35, "{ook:?}");
        assert!(ook.occupied_bw_99_hz > 2_000.0, "{ook:?}");
    }

    #[test]
    fn nfm_tone_and_voice_are_fm() {
        let rate = 240_000;
        for (seed, audio) in [(5, TONE), (6, AudioSource::VoiceLike)] {
            let fm = features_of(
                rate,
                VirtualIq::new(rate, seed).nfm(10_000.0, -25.0, 3_000.0, audio),
                0.25,
                None,
            );
            assert_hint(&fm, ModulationHint::Fm);
            assert!(
                (6_000.0..14_000.0).contains(&fm.occupied_bw_99_hz),
                "{fm:?}"
            );
            assert!(
                fm.envelope_cv < 0.18 && fm.inst_freq_std_hz >= 150.0,
                "{fm:?}"
            );
        }
    }

    #[test]
    fn two_level_fsk_is_fsk() {
        let rate = 240_000;
        for (shift, baud) in [(4_500.0, 1_200.0), (2_400.0, 600.0), (2_400.0, 2_400.0)] {
            let fsk = features_of(
                rate,
                VirtualIq::new(rate, 7).fsk(10_000.0, -25.0, shift, baud),
                0.25,
                None,
            );
            assert_hint(&fsk, ModulationHint::Fsk);
            assert!(
                (f64::from(fsk.inst_freq_std_hz) - shift).abs() < 0.15 * shift,
                "{shift}/{baud}: {fsk:?}"
            );
        }
        let wide = features_of(
            rate,
            VirtualIq::new(rate, 8).fsk(10_000.0, -25.0, 4_500.0, 1_200.0),
            0.25,
            None,
        );
        assert!(
            (8_000.0..15_000.0).contains(&wide.occupied_bw_99_hz),
            "{wide:?}"
        );
    }

    #[test]
    fn targeted_channel_ignores_stronger_adjacent_carrier() {
        let rate = WIDEBAND_RATE;
        let scene = || {
            VirtualIq::new(rate, 11)
                .am(100_000.0, -25.0, 0.8, AudioSource::VoiceLike)
                .tone(300_000.0, -10.0)
                .nfm(-150_000.0, -25.0, 3_000.0, AudioSource::VoiceLike)
        };

        let am = features_of(rate, scene(), 0.25, Some((100_000, 25_000)));
        assert_hint(&am, ModulationHint::Am);
        assert!(am.center_freq_hz.abs_diff(FEATURE_CENTER_HZ + 100_000) < 200);
        assert!(am.occupied_bw_99_hz >= 2_500.0, "{am:?}");

        let fm = features_of(rate, scene(), 0.25, Some((-150_000, 15_000)));
        assert_hint(&fm, ModulationHint::Fm);
        assert!(fm.center_freq_hz.abs_diff(FEATURE_CENTER_HZ - 150_000) < 500);

        let untargeted = features_of(rate, scene(), 0.25, None);
        assert_hint(&untargeted, ModulationHint::CwCarrier);
        assert!(
            untargeted
                .center_freq_hz
                .abs_diff(FEATURE_CENTER_HZ + 300_000)
                < 100
        );

        let empty = features_of(rate, scene(), 0.1, Some((500_000, 25_000)));
        assert_hint(&empty, ModulationHint::WidebandNoise);

        let outside = features_of(rate, scene(), 0.05, Some((1_300_000, 25_000)));
        assert_hint(&outside, ModulationHint::WidebandNoise);
        assert_eq!(outside.peak_snr_db, 0.0);
    }

    #[test]
    fn short_input_is_wideband_noise() {
        let f = extract_channel_rf_features(&[127; 100], 240_000, 1, Some(1), None);
        assert_hint(&f, ModulationHint::WidebandNoise);
        assert_eq!(f.occupied_bw_99_hz, 0.0);
    }

    #[test]
    fn modulation_edge_cases_classify_cleanly() {
        let rate = 240_000;

        // 1. High-modulation-index AM (m = 0.95) must remain AM, not OOK/ASK.
        let deep_am = features_of(
            rate,
            VirtualIq::new(rate, 41).am(10_000.0, -25.0, 0.95, TONE),
            0.25,
            None,
        );
        assert_hint(&deep_am, ModulationHint::Am);

        // 2. Low-duty-cycle OOK (8% duty) must still classify as OOK/ASK via p98 reference.
        let sparse_ook = features_of(
            rate,
            VirtualIq::new(rate, 42).ook(10_000.0, -25.0, 1_000.0, 0.08),
            0.25,
            None,
        );
        assert_hint(&sparse_ook, ModulationHint::OokAsk);

        // 3. Slow wide 2-FSK (±4.5 kHz @ 300 baud) and 3 kHz tone AM stay bridged into one span.
        let slow_fsk = features_of(
            rate,
            VirtualIq::new(rate, 43).fsk(10_000.0, -25.0, 4_500.0, 300.0),
            0.25,
            None,
        );
        assert_hint(&slow_fsk, ModulationHint::Fsk);
        assert!(slow_fsk.occupied_bw_99_hz >= 8_000.0, "{slow_fsk:?}");

        let high_tone_am = features_of(
            rate,
            VirtualIq::new(rate, 44).am(
                10_000.0,
                -25.0,
                0.6,
                AudioSource::Tone { freq_hz: 3_000.0 },
            ),
            0.25,
            None,
        );
        assert_hint(&high_tone_am, ModulationHint::Am);
        assert!(
            high_tone_am.occupied_bw_99_hz >= 5_500.0,
            "{high_tone_am:?}"
        );

        // 4. Untargeted wideband FM (±75 kHz) is not clipped into OOK/ASK.
        let wfm = features_of(
            WIDEBAND_RATE,
            VirtualIq::new(WIDEBAND_RATE, 45).nfm(
                200_000.0,
                -20.0,
                75_000.0,
                AudioSource::VoiceLike,
            ),
            0.05,
            None,
        );
        assert_hint(&wfm, ModulationHint::Fm);

        // 5. Short 2.4 MS/s CW capture with coarse FFT bins (~293 Hz) still classifies as CW.
        let short_cw = extract_rf_features(
            &VirtualIq::new(WIDEBAND_RATE, 46)
                .noise_floor_dbfs(-45.0)
                .tone(100_000.0, -20.0)
                .next_cu8(24_000),
            WIDEBAND_RATE,
            FEATURE_CENTER_HZ,
        );
        assert_hint(&short_cw, ModulationHint::CwCarrier);
    }

    fn fm_baseband(rate: u32, tone_hz: f64, deviation_hz: f64, n: usize) -> Vec<Complex32> {
        let mut phase = 0.0f64;
        (0..n)
            .map(|i| {
                let t = i as f64 / f64::from(rate);
                phase += TAU * deviation_hz * (TAU * tone_hz * t).sin() / f64::from(rate);
                Complex32::new(phase.cos() as f32, phase.sin() as f32)
            })
            .collect()
    }

    #[test]
    fn fm_discriminator_recovers_tone_deviation_continuously() {
        let rate = BASEBAND_RATE_HZ;
        let iq = fm_baseband(rate, 1_200.0, 5_000.0, 48_000);
        let mut whole = FmDiscriminator::new(rate, FM_DISCRIMINATOR_FULL_SCALE_HZ).unwrap();
        let reference = whole.process(&iq);
        let mut chunked = FmDiscriminator::new(rate, FM_DISCRIMINATOR_FULL_SCALE_HZ).unwrap();
        let mut pieces = Vec::new();
        for chunk in iq.chunks(997) {
            pieces.extend(chunked.process(chunk));
        }
        assert_eq!(pieces, reference, "chunk boundaries are phase continuous");

        let settled = &reference[1..];
        let peak = settled.iter().fold(0.0f32, |m, x| m.max(x.abs()));
        let want = (5_000.0 / FM_DISCRIMINATOR_FULL_SCALE_HZ) as f32;
        assert!((peak - want).abs() < 0.01, "peak {peak} want {want}");
        // tone_purity assumes AUDIO_RATE_HZ; 400 Hz there is 1.2 kHz at the 48 kHz baseband.
        assert!(tone_purity(settled, 400.0) > 0.99);

        let s16 = FmDiscriminator::new(rate, FM_DISCRIMINATOR_FULL_SCALE_HZ)
            .unwrap()
            .process_i16(&iq);
        let s16_peak = s16.iter().map(|v| v.unsigned_abs()).max().unwrap();
        assert!((13_000..=14_300).contains(&s16_peak), "{s16_peak}");
        let bytes = FmDiscriminator::new(rate, FM_DISCRIMINATOR_FULL_SCALE_HZ)
            .unwrap()
            .process_s16le(&iq);
        assert_eq!(bytes.len(), iq.len() * 2);
        assert_eq!(i16::from_le_bytes([bytes[200], bytes[201]]), s16[100]);

        let carrier: Vec<Complex32> = (0..480)
            .map(|i| {
                let p = TAU * 3_000.0 * i as f64 / f64::from(rate);
                Complex32::new(p.cos() as f32, p.sin() as f32)
            })
            .collect();
        let offset = FmDiscriminator::new(rate, 12_000.0)
            .unwrap()
            .process(&carrier);
        assert!(offset[1..].iter().all(|v| (v - 0.25).abs() < 1e-3));
    }

    #[test]
    fn fm_discriminator_is_finite_on_zero_and_garbage_iq() {
        let mut d = FmDiscriminator::new(BASEBAND_RATE_HZ, FM_DISCRIMINATOR_FULL_SCALE_HZ).unwrap();
        let zeros = d.process(&[Complex32::default(); 256]);
        assert!(zeros.iter().all(|v| *v == 0.0));
        let junk = [
            Complex32::new(f32::NAN, 1.0),
            Complex32::new(f32::INFINITY, 0.0),
            Complex32::new(1.0, 0.0),
            Complex32::default(),
        ];
        assert!(d.process(&junk).iter().all(|v| v.is_finite()));
        assert!(d.process_i16(&junk).iter().all(|v| *v > i16::MIN));
        let mut q3 =
            FmDiscriminator::new(BASEBAND_RATE_HZ, FM_DISCRIMINATOR_FULL_SCALE_HZ).unwrap();
        assert_eq!(
            q3.process_i16(&[Complex32::new(-0.5, -0.5)]),
            [0],
            "first sample after a zero prev is not a rail spike"
        );
        assert_eq!(q3.process(&[Complex32::new(0.0, 0.0)]), [0.0]);
        assert_eq!(q3.process(&[Complex32::new(-0.0, -0.0)]), [0.0]);
        let mut big =
            FmDiscriminator::new(BASEBAND_RATE_HZ, FM_DISCRIMINATOR_FULL_SCALE_HZ).unwrap();
        let huge = big.process(&[
            Complex32::new(1e25, 1e25),
            Complex32::new(-1e25, 1e25),
            Complex32::new(f32::MAX, -f32::MAX),
        ]);
        assert!(huge.iter().all(|v| v.is_finite()), "{huge:?}");
        assert!(
            huge[1] > 0.0,
            "quarter turn survives large magnitudes: {huge:?}"
        );
        assert!(FmDiscriminator::new(0, 5_000.0).is_err());
        assert!(FmDiscriminator::new(48_000, 0.0).is_err());
        assert!(FmDiscriminator::new(48_000, 30_000.0).is_err());
    }

    #[test]
    fn upsample_8k_to_16k_interpolates_band_limited_midpoints() {
        let tone = |rate: f64, n: usize| -> Vec<f32> {
            (0..n)
                .map(|i| (TAU * 1_000.0 * i as f64 / rate).sin() as f32 * 0.5)
                .collect()
        };
        let input = tone(8_000.0, 800);
        let out = upsample_8k_to_16k(&input);
        assert_eq!(out.len(), 1_600);
        assert!(out.iter().step_by(2).zip(&input).all(|(a, b)| a == b));
        let ideal = tone(16_000.0, 1_600);
        let worst = out[64..1_536]
            .iter()
            .zip(&ideal[64..1_536])
            .map(|(a, b)| (a - b).abs())
            .fold(0.0f32, f32::max);
        assert!(worst < 2e-3, "max error {worst}");
        assert!(upsample_8k_to_16k(&[]).is_empty());
        assert_eq!(upsample_8k_to_16k(&[0.25]), vec![0.25, 0.25]);
    }

    fn pcm16_wav(rate: u32, samples: &[i16]) -> Vec<u8> {
        let spec = hound::WavSpec {
            channels: 1,
            sample_rate: rate,
            bits_per_sample: 16,
            sample_format: hound::SampleFormat::Int,
        };
        let mut cursor = Cursor::new(Vec::new());
        let mut w = hound::WavWriter::new(&mut cursor, spec).unwrap();
        for &s in samples {
            w.write_sample(s).unwrap();
        }
        w.finalize().unwrap();
        cursor.into_inner()
    }

    #[test]
    fn decode_wav_pcm_mono_round_trips_pcm16() {
        let samples: Vec<i16> = (0..400)
            .map(|i| ((i * 97) % 2_000 - 1_000) as i16)
            .collect();
        let (rate, decoded) = decode_wav_pcm_mono(&pcm16_wav(8_000, &samples)).unwrap();
        assert_eq!(rate, 8_000);
        assert_eq!(decoded.len(), samples.len());
        assert!(
            decoded
                .iter()
                .zip(&samples)
                .all(|(d, s)| (d * 32_768.0).round() as i16 == *s)
        );

        let wav = encode_wav_16k(&[0.0, 0.5, -0.5, 0.25]).unwrap();
        let (rate, decoded) = decode_wav_pcm_mono(&wav).unwrap();
        assert_eq!((rate, decoded.len()), (16_000, 4));
        assert!(decoded[1] > 0.9 && decoded[2] < -0.9);
    }

    #[test]
    fn decode_wav_pcm_mono_rejects_malformed_files() {
        let good = pcm16_wav(8_000, &[1, 2, 3, 4]);
        let stereo = {
            let spec = hound::WavSpec {
                channels: 2,
                sample_rate: 8_000,
                bits_per_sample: 16,
                sample_format: hound::SampleFormat::Int,
            };
            let mut cursor = Cursor::new(Vec::new());
            let mut w = hound::WavWriter::new(&mut cursor, spec).unwrap();
            for s in [1i16, 2, 3, 4] {
                w.write_sample(s).unwrap();
            }
            w.finalize().unwrap();
            cursor.into_inner()
        };
        let eight_bit = {
            let spec = hound::WavSpec {
                channels: 1,
                sample_rate: 8_000,
                bits_per_sample: 8,
                sample_format: hound::SampleFormat::Int,
            };
            let mut cursor = Cursor::new(Vec::new());
            let mut w = hound::WavWriter::new(&mut cursor, spec).unwrap();
            w.write_sample(1i8).unwrap();
            w.finalize().unwrap();
            cursor.into_inner()
        };
        let mut overrun = good.clone();
        overrun.truncate(good.len() - 2);
        let mut no_fmt = good.clone();
        no_fmt[12..16].copy_from_slice(b"junk");
        let mut zero_rate = good.clone();
        zero_rate[24..28].copy_from_slice(&0u32.to_le_bytes());
        let extensible = |tweak: fn(&mut [u8])| {
            let mut fmt = vec![0u8; 40];
            fmt[0..2].copy_from_slice(&0xFFFEu16.to_le_bytes());
            fmt[2..4].copy_from_slice(&1u16.to_le_bytes());
            fmt[4..8].copy_from_slice(&8_000u32.to_le_bytes());
            fmt[8..12].copy_from_slice(&16_000u32.to_le_bytes());
            fmt[12..14].copy_from_slice(&2u16.to_le_bytes());
            fmt[14..16].copy_from_slice(&16u16.to_le_bytes());
            fmt[16..18].copy_from_slice(&22u16.to_le_bytes());
            fmt[18..20].copy_from_slice(&16u16.to_le_bytes());
            fmt[20..24].copy_from_slice(&4u32.to_le_bytes());
            fmt[24..40].copy_from_slice(&KSDATAFORMAT_SUBTYPE_PCM);
            tweak(&mut fmt);
            let mut wav = b"RIFF\0\0\0\0WAVEfmt ".to_vec();
            wav.extend_from_slice(&40u32.to_le_bytes());
            wav.extend_from_slice(&fmt);
            wav.extend_from_slice(b"data");
            wav.extend_from_slice(&4u32.to_le_bytes());
            wav.extend_from_slice(&[1, 0, 2, 0]);
            wav
        };
        let mut huge_chunk = good.clone();
        huge_chunk[16..20].copy_from_slice(&u32::MAX.to_le_bytes());
        let cases: Vec<(&str, Vec<u8>)> = vec![
            ("empty", Vec::new()),
            ("not riff", b"RIFX\0\0\0\0WAVEfmt ".to_vec()),
            ("header only", good[..12].to_vec()),
            ("stereo", stereo),
            ("8-bit", eight_bit),
            ("data overrun", overrun),
            ("data before fmt", no_fmt),
            ("zero rate", zero_rate),
            ("fmt overrun", huge_chunk),
            ("no data", good[..36].to_vec()),
            ("oversize", vec![0u8; MAX_WAV_BYTES + 1]),
            ("extensible cbSize", extensible(|f| f[16] = 0)),
            ("extensible valid bits", extensible(|f| f[18] = 12)),
            ("extensible float guid", extensible(|f| f[24] = 3)),
            ("extensible guid tail", extensible(|f| f[39] = 0)),
        ];
        assert!(decode_wav_pcm_mono(&extensible(|_| {})).is_ok());
        for (name, bytes) in cases {
            assert!(decode_wav_pcm_mono(&bytes).is_err(), "{name} accepted");
        }
        assert!(decode_wav_pcm_mono(&good).is_ok());
    }

    #[test]
    fn am_modulation_squelch_rejects_unmodulated_birdie_and_opens_on_am_voice() {
        let rate = 960_000;
        let offset = 100_000.0;
        let birdie_iq = VirtualIq::new(rate, 41)
            .noise_floor_dbfs(-55.0)
            .tone(offset, -20.0)
            .next_cu8(rate as usize);
        let mut ch = NcoFirChannelizer::new(ChannelizerConfig::new(rate, offset)).unwrap();
        let bb_birdie = ch.process_cu8(&birdie_iq);
        let mut gate = SquelchGate::new(SquelchConfig::default(), BASEBAND_RATE_HZ);
        gate.enable_am_modulation();
        gate.seed_noise_floor(-65.0);
        let mut clips = gate.process(&bb_birdie);
        clips.extend(gate.flush());
        assert!(
            clips.is_empty(),
            "unmodulated birdie must not open AM squelch: {clips:?}"
        );

        let voice_iq = VirtualIq::new(rate, 42)
            .noise_floor_dbfs(-55.0)
            .am(offset, -20.0, 0.7, AudioSource::VoiceLike)
            .next_cu8(rate as usize);
        let mut ch2 = NcoFirChannelizer::new(ChannelizerConfig::new(rate, offset)).unwrap();
        let bb_voice = ch2.process_cu8(&voice_iq);
        let mut gate2 = SquelchGate::new(SquelchConfig::default(), BASEBAND_RATE_HZ);
        gate2.enable_am_modulation();
        gate2.seed_noise_floor(-65.0);
        let mut clips2 = gate2.process(&bb_voice);
        clips2.extend(gate2.flush());
        assert!(!clips2.is_empty(), "AM voice must open AM squelch");
    }
}
