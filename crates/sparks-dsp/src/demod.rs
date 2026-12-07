use std::f64::consts::{PI, TAU};
use std::fmt;
use std::io::Cursor;
use std::ops::{Add, Mul};

use anyhow::ensure;
use serde::{Deserialize, Serialize};

use crate::psd::{noise_floor_dbfs, welch_psd_dbfs};
use crate::{Complex32, adc_clip_pct, cu8_to_complex};

pub const BASEBAND_RATE_HZ: u32 = 48_000;
pub const AUDIO_RATE_HZ: u32 = 16_000;
pub const DEFAULT_CHANNEL_CUTOFF_HZ: f64 = 9_000.0;
pub const NFM_DEVIATION_HZ: f64 = 5_000.0;

const CIC_ORDER: usize = 3;
const AUDIO_DECIM: usize = (BASEBAND_RATE_HZ / AUDIO_RATE_HZ) as usize;
const AUDIO_CUTOFF_HZ: f64 = 3_400.0;
const AUDIO_TAPS: usize = 95;
const DC_BLOCK_POLE: f32 = 0.995;
const WAV_HEADROOM: f32 = 0.95;

/// Stateful polyphase-free FIR decimator: history carries across calls so chunk boundaries are
/// seamless.
#[derive(Debug, Clone)]
struct FirDecimator<T> {
    taps: Vec<f32>,
    decim: usize,
    buf: Vec<T>,
    next: usize,
}

impl<T> FirDecimator<T>
where
    T: Copy + Default + Add<Output = T> + Mul<f32, Output = T>,
{
    fn new(taps: Vec<f32>, decim: usize) -> Self {
        let history = taps.len() - 1;
        Self {
            buf: vec![T::default(); history],
            next: history,
            taps,
            decim: decim.max(1),
        }
    }

    fn process(&mut self, input: &[T], out: &mut Vec<T>) {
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

fn windowed_sinc_lowpass(num_taps: usize, cutoff_hz: f64, sample_rate_hz: f64) -> Vec<f32> {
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
fn cic_taps(decim: usize, order: usize) -> Vec<f32> {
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

/// Golden-reference channelizer: complex NCO mix to DC, CIC stage-1 decimation, then a
/// Hann-windowed sinc FIR that sets adjacent-channel rejection before the final decimation.
#[derive(Debug, Clone)]
pub struct NcoFirChannelizer {
    cfg: ChannelizerConfig,
    phase: f64,
    phase_inc: f64,
    stage1: Option<FirDecimator<Complex32>>,
    stage2: FirDecimator<Complex32>,
    mixed: Vec<Complex32>,
    intermediate: Vec<Complex32>,
}

impl NcoFirChannelizer {
    pub fn new(cfg: ChannelizerConfig) -> anyhow::Result<Self> {
        ensure!(cfg.output_rate_hz > 0, "output rate must be non-zero");
        ensure!(
            cfg.input_rate_hz >= cfg.output_rate_hz
                && cfg.input_rate_hz.is_multiple_of(cfg.output_rate_hz),
            "input rate {} must be an integer multiple of output rate {}",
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

        let total = (cfg.input_rate_hz / cfg.output_rate_hz) as usize;
        let d2 = (4..=total)
            .find(|d| total.is_multiple_of(*d))
            .unwrap_or(total);
        let d1 = total / d2;
        let stage2_rate = output * d2 as f64;
        let transition = (output / 2.0 - cfg.cutoff_hz).max(1_000.0);
        let stage2_taps = ((4.0 * stage2_rate / transition).ceil() as usize | 1).clamp(31, 1023);

        Ok(Self {
            phase: 0.0,
            phase_inc: -TAU * cfg.offset_hz / f64::from(cfg.input_rate_hz),
            stage1: (d1 > 1).then(|| FirDecimator::new(cic_taps(d1, CIC_ORDER), d1)),
            stage2: FirDecimator::new(
                windowed_sinc_lowpass(stage2_taps, cfg.cutoff_hz, stage2_rate),
                d2,
            ),
            mixed: Vec::new(),
            intermediate: Vec::new(),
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
        let ratio = (self.cfg.input_rate_hz / self.cfg.output_rate_hz) as usize;
        let mut out = Vec::with_capacity(input.len() / ratio + 1);
        match &mut self.stage1 {
            Some(stage1) => {
                self.intermediate.clear();
                stage1.process(&self.mixed, &mut self.intermediate);
                self.stage2.process(&self.intermediate, &mut out);
            }
            None => self.stage2.process(&self.mixed, &mut out),
        }
        out
    }

    pub fn process_cu8(&mut self, cu8: &[u8]) -> Vec<Complex32> {
        self.process(&cu8_to_complex(cu8))
    }
}

fn decimate_audio(baseband_rate_audio: &[f32]) -> Vec<f32> {
    let mut lpf = FirDecimator::new(
        windowed_sinc_lowpass(AUDIO_TAPS, AUDIO_CUTOFF_HZ, f64::from(BASEBAND_RATE_HZ)),
        AUDIO_DECIM,
    );
    let mut out = Vec::with_capacity(baseband_rate_audio.len() / AUDIO_DECIM + 1);
    lpf.process(baseband_rate_audio, &mut out);
    out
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
/// across calls. Output is scaled so ±[`NFM_DEVIATION_HZ`] maps to ±1, at [`AUDIO_RATE_HZ`].
pub fn nfm_demod(baseband: &[Complex32], prev: &mut Complex32) -> Vec<f32> {
    let gain = (f64::from(BASEBAND_RATE_HZ) / (TAU * NFM_DEVIATION_HZ)) as f32;
    let discriminated: Vec<f32> = baseband
        .iter()
        .map(|&s| {
            let d = (s * prev.conj()).arg() * gain;
            *prev = s;
            d
        })
        .collect();
    decimate_audio(&discriminated)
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

/// SNR-relative squelch over channelized baseband. The noise reference is frozen while open so a
/// long transmission cannot raise its own floor.
#[derive(Debug, Clone)]
pub struct SquelchGate {
    cfg: SquelchConfig,
    frame_len: u64,
    hang: u64,
    min_clip: u64,
    max_clip: u64,
    noise_rise_per_frame: f32,
    frame_energy: f64,
    frame_fill: u64,
    position: u64,
    noise_db: Option<f32>,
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
            frame_energy: 0.0,
            frame_fill: 0,
            position: 0,
            noise_db: None,
            open: None,
        }
    }

    pub fn is_open(&self) -> bool {
        self.open.is_some()
    }

    pub fn noise_floor_db(&self) -> Option<f32> {
        self.noise_db
    }

    pub fn process(&mut self, baseband: &[Complex32]) -> Vec<ClipSegment> {
        let mut clips = Vec::new();
        for s in baseband {
            self.frame_energy += f64::from(s.norm_sqr());
            self.frame_fill += 1;
            self.position += 1;
            if self.frame_fill == self.frame_len {
                let power_db =
                    (10.0 * (self.frame_energy / self.frame_len as f64 + 1e-20).log10()) as f32;
                self.frame_energy = 0.0;
                self.frame_fill = 0;
                self.on_frame(power_db, &mut clips);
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

    fn on_frame(&mut self, power_db: f32, clips: &mut Vec<ClipSegment>) {
        let frame_end = self.position;
        let frame_start = frame_end - self.frame_len;
        let noise = *self.noise_db.get_or_insert(power_db);
        let snr = power_db - noise;

        let Some(clip) = self.open.as_mut() else {
            if snr >= self.cfg.open_snr_db {
                self.open = Some(OpenClip {
                    start: frame_start,
                    last_active_end: frame_end,
                    peak_snr_db: snr,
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

        if snr >= self.cfg.open_snr_db - SQUELCH_CLOSE_HYSTERESIS_DB {
            clip.last_active_end = frame_end;
            clip.peak_snr_db = clip.peak_snr_db.max(snr);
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
    #[serde(rename = "AM/OOK")]
    AmOok,
    #[serde(rename = "FM/FSK")]
    FmFsk,
    #[serde(rename = "Wideband/Noise")]
    WidebandNoise,
}

impl ModulationHint {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::CwCarrier => "CW/Carrier",
            Self::AmOok => "AM/OOK",
            Self::FmFsk => "FM/FSK",
            Self::WidebandNoise => "Wideband/Noise",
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
    pub papr_db: f32,
    pub peak_snr_db: f32,
    pub adc_clip_pct: f32,
    pub modulation_hint: ModulationHint,
}

const FEATURE_FFT_LEN: usize = 4096;
const FEATURE_MIN_SAMPLES: usize = 256;
const FEATURE_GAP_HZ: f64 = 1_500.0;
const FEATURE_MIN_SNR_DB: f32 = 6.0;
const FEATURE_WIDEBAND_FRACTION: f64 = 0.25;
const FEATURE_AM_ENVELOPE_CV: f64 = 0.15;
const FEATURE_CW_MAX_BINS: f64 = 6.0;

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

/// Coefficient of variation of the envelope after mixing `offset_hz` to DC and boxcar-filtering to
/// roughly twice the occupied bandwidth.
fn envelope_cv(samples: &[Complex32], sample_rate_hz: f64, offset_hz: f64, bw_hz: f64) -> f64 {
    let len =
        ((0.4 * sample_rate_hz / bw_hz).floor() as usize).clamp(1, (samples.len() / 16).max(1));
    let inc = -TAU * offset_hz / sample_rate_hz;
    let mut window = std::collections::VecDeque::with_capacity(len);
    let mut acc = Complex32::default();
    let (mut sum, mut sum_sq, mut count) = (0.0f64, 0.0f64, 0usize);
    for (n, &s) in samples.iter().enumerate() {
        let (sin, cos) = (inc * n as f64).rem_euclid(TAU).sin_cos();
        let mixed = s * Complex32::new(cos as f32, sin as f32);
        acc += mixed;
        window.push_back(mixed);
        if window.len() > len {
            acc -= window.pop_front().unwrap_or_default();
        }
        if window.len() == len {
            let env = f64::from(acc.norm()) / len as f64;
            sum += env;
            sum_sq += env * env;
            count += 1;
        }
    }
    if count == 0 || sum <= 0.0 {
        return 0.0;
    }
    let mean = sum / count as f64;
    let var = (sum_sq / count as f64 - mean * mean).max(0.0);
    var.sqrt() / mean
}

pub fn extract_rf_features(cu8: &[u8], sample_rate_hz: u32, center_freq_hz: u64) -> RfFeatures {
    let samples = cu8_to_complex(cu8);
    let clip = adc_clip_pct(cu8);
    if samples.len() < FEATURE_MIN_SAMPLES || sample_rate_hz == 0 {
        return RfFeatures {
            center_freq_hz,
            occupied_bw_6db_hz: 0.0,
            occupied_bw_20db_hz: 0.0,
            papr_db: 0.0,
            peak_snr_db: 0.0,
            adc_clip_pct: clip,
            modulation_hint: ModulationHint::WidebandNoise,
        };
    }
    let rate = f64::from(sample_rate_hz);
    let fft_len = 1usize << samples.len().min(FEATURE_FFT_LEN).ilog2();
    let spectrum = welch_psd_dbfs(&samples, fft_len);
    let bin_hz = rate / fft_len as f64;
    let floor = noise_floor_dbfs(&spectrum);
    let (peak_bin, peak_db) = spectrum
        .iter()
        .copied()
        .enumerate()
        .max_by(|a, b| a.1.total_cmp(&b.1))
        .unwrap_or((fft_len / 2, floor));
    let peak_snr_db = peak_db - floor;

    let gap = ((FEATURE_GAP_HZ / bin_hz).round() as usize).max(2);
    // Never let the threshold sink into the noise, or a weak signal "occupies" the whole band.
    let threshold = |down_db: f32| (peak_db - down_db).max(floor + 3.0);
    let (lo6, hi6) = occupied_span(&spectrum, peak_bin, threshold(6.0), gap);
    let (lo20, hi20) = occupied_span(&spectrum, peak_bin, threshold(20.0), gap);
    let bw6 = (hi6 - lo6 + 1) as f64 * bin_hz;
    let bw20 = (hi20 - lo20 + 1) as f64 * bin_hz;

    let (weighted, total) = (lo20..=hi20).fold((0.0, 0.0), |(w, t), k| {
        let p = 10f64.powf(f64::from(spectrum[k]) / 10.0);
        (w + p * k as f64, t + p)
    });
    let centroid_bin = if total > 0.0 {
        weighted / total
    } else {
        peak_bin as f64
    };
    let offset_hz = (centroid_bin - (fft_len / 2) as f64) * bin_hz;

    let (peak_power, sum_power) = samples.iter().fold((0.0f64, 0.0f64), |(m, s), x| {
        let p = f64::from(x.norm_sqr());
        (m.max(p), s + p)
    });
    let mean_power = sum_power / samples.len() as f64;
    let papr_db = if mean_power > 0.0 {
        (10.0 * (peak_power / mean_power).log10()) as f32
    } else {
        0.0
    };

    let modulation_hint =
        if peak_snr_db < FEATURE_MIN_SNR_DB || bw6 > FEATURE_WIDEBAND_FRACTION * rate {
            ModulationHint::WidebandNoise
        } else if envelope_cv(&samples, rate, offset_hz, bw20.max(4.0 * bin_hz))
            > FEATURE_AM_ENVELOPE_CV
        {
            ModulationHint::AmOok
        } else if bw20 <= FEATURE_CW_MAX_BINS * bin_hz {
            ModulationHint::CwCarrier
        } else {
            ModulationHint::FmFsk
        };

    RfFeatures {
        center_freq_hz: (center_freq_hz as f64 + offset_hz).round().max(0.0) as u64,
        occupied_bw_6db_hz: bw6,
        occupied_bw_20db_hz: bw20,
        papr_db,
        peak_snr_db,
        adc_clip_pct: clip,
        modulation_hint,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::virtual_iq::{AudioSource, VirtualIq};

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
        let expected_rms = 3_000.0 / NFM_DEVIATION_HZ as f32 / 2f32.sqrt();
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
        assert!(NcoFirChannelizer::new(ChannelizerConfig::new(1_000_000, 0.0)).is_err());
        assert!(NcoFirChannelizer::new(ChannelizerConfig::new(2_400_000, 1_300_000.0)).is_err());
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
        assert_eq!(cw.modulation_hint, ModulationHint::CwCarrier);
        assert!(cw.center_freq_hz.abs_diff(center + 30_000) < 100);
        assert!(cw.occupied_bw_6db_hz < 500.0);
        assert!(cw.peak_snr_db > 30.0);

        let am = extract_rf_features(
            &capture(VirtualIq::new(rate, 2).am(-20_000.0, -20.0, 0.5, TONE)),
            rate,
            center,
        );
        assert_eq!(am.modulation_hint, ModulationHint::AmOok, "{am:?}");
        assert!(am.occupied_bw_20db_hz >= 2_000.0, "{am:?}");
        assert!(am.center_freq_hz.abs_diff(center - 20_000) < 200);

        let fm = extract_rf_features(
            &capture(VirtualIq::new(rate, 3).nfm(10_000.0, -20.0, 3_000.0, TONE)),
            rate,
            center,
        );
        assert_eq!(fm.modulation_hint, ModulationHint::FmFsk, "{fm:?}");
        assert!(
            (4_000.0..12_000.0).contains(&fm.occupied_bw_20db_hz),
            "{fm:?}"
        );

        let noise = extract_rf_features(&capture(VirtualIq::new(rate, 4)), rate, center);
        assert_eq!(
            noise.modulation_hint,
            ModulationHint::WidebandNoise,
            "{noise:?}"
        );

        assert_eq!(serde_json::to_value(fm.modulation_hint).unwrap(), "FM/FSK");
        assert_eq!(cw.adc_clip_pct, 0.0);
    }
}
