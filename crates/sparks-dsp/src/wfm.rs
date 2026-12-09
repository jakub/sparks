use std::f64::consts::TAU;

use anyhow::ensure;

use crate::channelizer::{kaiser_lowpass, kaiser_transition_hz};
use crate::demod::{AUDIO_RATE_HZ, FirDecimator};
use crate::psd::welch_psd_dbfs;
use crate::{Complex32, cu8_to_complex};

/// Output rate of the FM multiplex, matching `redsea -r 240000`.
pub const WFM_MPX_RATE_HZ: u32 = 240_000;
/// i16 counts per radian of phase step: π rad/sample (±120 kHz at 240 kHz) maps to ±12000, so
/// 75 kHz peak deviation lands near ±7500 with headroom.
pub const WFM_MPX_SCALE: f32 = 12_000.0 / std::f32::consts::PI;

pub(crate) const IF_PASSBAND_HZ: f64 = 90_000.0;
/// One-sided IF stopband edge: a WFM tap needs this much room inside the capture's Nyquist span.
pub const WFM_CHANNEL_HALF_WIDTH_HZ: u32 = 125_000;
const IF_STOPBAND_HZ: f64 = WFM_CHANNEL_HALF_WIDTH_HZ as f64;
const IF_STOPBAND_DB: f64 = 70.0;
const NCO_RESYNC: u64 = 256;
const PILOT_HZ: f64 = 19_000.0;
const SNR_FFT_LEN: usize = 4_096;

/// Wideband FM discriminator producing the composite baseband multiplex (mono audio, 19 kHz pilot,
/// 38 kHz stereo, 57 kHz RDS) at [`WFM_MPX_RATE_HZ`] as `s16`.
#[derive(Debug, Clone)]
pub struct WfmMpxDemodulator {
    sample_rate_hz: u32,
    offset_hz: f64,
    decim: usize,
    taps: Vec<f32>,
    buf: Vec<Complex32>,
    next: usize,
    rational: Option<Box<crate::resample::RationalResampler>>,
    mixed_tmp: Vec<Complex32>,
    resampled_tmp: Vec<Complex32>,
    nco_step: f64,
    nco_anchor: f64,
    nco_rot: (f64, f64),
    nco: (f64, f64),
    n: u64,
    prev: Complex32,
    pending_byte: Option<u8>,
}

impl WfmMpxDemodulator {
    pub fn new(sample_rate_hz: u32, offset_hz: f64) -> anyhow::Result<Self> {
        ensure!(
            crate::demod::supports_decimation_rate(sample_rate_hz, WFM_MPX_RATE_HZ),
            "sample rate {sample_rate_hz} cannot cleanly decimate to {WFM_MPX_RATE_HZ}"
        );
        let fs = f64::from(sample_rate_hz);
        ensure!(
            offset_hz.is_finite() && offset_hz.abs() + IF_STOPBAND_HZ <= fs / 2.0,
            "offset {offset_hz} Hz leaves no room for a ±{IF_STOPBAND_HZ} Hz channel"
        );
        let nco_step = -offset_hz / fs;
        let rot = TAU * nco_step;
        if sample_rate_hz.is_multiple_of(WFM_MPX_RATE_HZ) {
            let width = IF_STOPBAND_HZ - IF_PASSBAND_HZ;
            let mut num_taps = 3;
            while kaiser_transition_hz(num_taps, IF_STOPBAND_DB, fs) > width {
                num_taps += 2;
            }
            let taps = kaiser_lowpass(
                num_taps,
                (IF_PASSBAND_HZ + IF_STOPBAND_HZ) / 2.0,
                fs,
                IF_STOPBAND_DB,
            )
            .into_iter()
            .map(|t| t as f32)
            .collect();
            Ok(Self {
                sample_rate_hz,
                offset_hz,
                decim: (sample_rate_hz / WFM_MPX_RATE_HZ) as usize,
                buf: vec![Complex32::default(); num_taps - 1],
                next: num_taps - 1,
                taps,
                rational: None,
                mixed_tmp: Vec::new(),
                resampled_tmp: Vec::new(),
                nco_step,
                nco_anchor: 0.0,
                nco_rot: (rot.cos(), rot.sin()),
                nco: (1.0, 0.0),
                n: 0,
                prev: Complex32::default(),
                pending_byte: None,
            })
        } else {
            let rs = crate::resample::RationalResampler::new(
                sample_rate_hz,
                WFM_MPX_RATE_HZ,
                (IF_PASSBAND_HZ + IF_STOPBAND_HZ) / 2.0,
            )?;
            Ok(Self {
                sample_rate_hz,
                offset_hz,
                decim: (sample_rate_hz / WFM_MPX_RATE_HZ).max(1) as usize,
                buf: Vec::new(),
                next: 0,
                taps: Vec::new(),
                rational: Some(Box::new(rs)),
                mixed_tmp: Vec::new(),
                resampled_tmp: Vec::new(),
                nco_step,
                nco_anchor: 0.0,
                nco_rot: (rot.cos(), rot.sin()),
                nco: (1.0, 0.0),
                n: 0,
                prev: Complex32::default(),
                pending_byte: None,
            })
        }
    }

    pub fn sample_rate_hz(&self) -> u32 {
        self.sample_rate_hz
    }

    pub fn offset_hz(&self) -> f64 {
        self.offset_hz
    }

    pub fn process_cu8(&mut self, cu8: &[u8]) -> Vec<i16> {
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
        self.process_complex(&samples)
    }

    pub fn process_complex(&mut self, input: &[Complex32]) -> Vec<i16> {
        if let Some(rs) = &mut self.rational {
            self.mixed_tmp.clear();
            self.mixed_tmp.reserve(input.len());
            for &s in input {
                if self.n.is_multiple_of(NCO_RESYNC) {
                    let phase = TAU * self.nco_anchor;
                    self.nco = (phase.cos(), phase.sin());
                    self.nco_anchor =
                        (self.nco_anchor + self.nco_step * NCO_RESYNC as f64).rem_euclid(1.0);
                }
                let (c, si) = self.nco;
                self.mixed_tmp.push(s * Complex32::new(c as f32, si as f32));
                let (rc, rs_sin) = self.nco_rot;
                self.nco = (c * rc - si * rs_sin, c * rs_sin + si * rc);
                self.n += 1;
            }
            self.resampled_tmp.clear();
            rs.process_into(&self.mixed_tmp, &mut self.resampled_tmp);
            let mut out = Vec::with_capacity(self.resampled_tmp.len());
            for &z in &self.resampled_tmp {
                let d = (z * self.prev.conj()).arg();
                self.prev = z;
                out.push((d * WFM_MPX_SCALE).round().clamp(-32_767.0, 32_767.0) as i16);
            }
            return out;
        }
        self.buf.reserve(input.len());
        for &s in input {
            if self.n.is_multiple_of(NCO_RESYNC) {
                let phase = TAU * self.nco_anchor;
                self.nco = (phase.cos(), phase.sin());
                self.nco_anchor =
                    (self.nco_anchor + self.nco_step * NCO_RESYNC as f64).rem_euclid(1.0);
            }
            let (c, si) = self.nco;
            self.buf.push(s * Complex32::new(c as f32, si as f32));
            let (rc, rs) = self.nco_rot;
            self.nco = (c * rc - si * rs, c * rs + si * rc);
            self.n += 1;
        }

        let mut out = Vec::with_capacity(input.len() / self.decim + 1);
        while self.next < self.buf.len() {
            let newest = self.next;
            let z: Complex32 = self
                .taps
                .iter()
                .enumerate()
                .map(|(k, &t)| self.buf[newest - k] * t)
                .sum();
            let d = (z * self.prev.conj()).arg();
            self.prev = z;
            out.push((d * WFM_MPX_SCALE).round().clamp(-32_767.0, 32_767.0) as i16);
            self.next += self.decim;
        }
        let consumed = self.buf.len() - (self.taps.len() - 1);
        self.buf.drain(..consumed);
        self.next -= consumed;
        out
    }
}

/// US broadcast FM de-emphasis time constant.
pub const WFM_DEEMPHASIS_TAU_S: f64 = 75e-6;
const WFM_PEAK_DEVIATION_HZ: f64 = 75_000.0;
const MONO_STAGE1_DECIM: usize = 5;
const MONO_STAGE2_DECIM: usize = 3;
const MONO_PASSBAND_HZ: f64 = 15_000.0;
const MONO_STAGE1_STOPBAND_HZ: f64 = 33_000.0;
const MONO_AUDIO_PASSBAND_HZ: f64 = 7_000.0;
const MONO_AUDIO_STOPBAND_HZ: f64 = 8_000.0;
const MONO_STOPBAND_DB: f64 = 60.0;
const MONO_DC_BLOCK_HZ: f64 = 25.0;

fn kaiser_decimator(
    passband_hz: f64,
    stopband_hz: f64,
    sample_rate_hz: f64,
    decim: usize,
) -> FirDecimator<f32> {
    let mut num_taps = 3;
    while kaiser_transition_hz(num_taps, MONO_STOPBAND_DB, sample_rate_hz)
        > stopband_hz - passband_hz
    {
        num_taps += 2;
    }
    let taps = kaiser_lowpass(
        num_taps,
        (passband_hz + stopband_hz) / 2.0,
        sample_rate_hz,
        MONO_STOPBAND_DB,
    )
    .into_iter()
    .map(|t| t as f32)
    .collect();
    FirDecimator::new(taps, decim)
}

/// Broadcast mono audio at [`AUDIO_RATE_HZ`]: the [`WfmMpxDemodulator`] multiplex through a 15 kHz
/// low-pass (240 → 48 kHz), 75 µs de-emphasis, then a 7 kHz anti-alias low-pass (48 → 16 kHz),
/// an exact 15× decimation, and a 25 Hz DC blocker so a mistuned carrier reads as silence.
/// Full ±75 kHz deviation maps to ±1.0.
#[derive(Debug, Clone)]
pub struct WfmMonoAudioDemodulator {
    mpx: WfmMpxDemodulator,
    stage1: FirDecimator<f32>,
    stage2: FirDecimator<f32>,
    deemphasis_alpha: f32,
    deemphasis: f32,
    dc_pole: f32,
    dc_prev_in: f32,
    dc_prev_out: f32,
    scaled: Vec<f32>,
    mid: Vec<f32>,
}

impl WfmMonoAudioDemodulator {
    pub fn new(sample_rate_hz: u32, offset_hz: f64) -> anyhow::Result<Self> {
        let mpx_rate = f64::from(WFM_MPX_RATE_HZ);
        let mid_rate = mpx_rate / MONO_STAGE1_DECIM as f64;
        debug_assert_eq!(
            WFM_MPX_RATE_HZ as usize / (MONO_STAGE1_DECIM * MONO_STAGE2_DECIM),
            AUDIO_RATE_HZ as usize
        );
        Ok(Self {
            mpx: WfmMpxDemodulator::new(sample_rate_hz, offset_hz)?,
            stage1: kaiser_decimator(
                MONO_PASSBAND_HZ,
                MONO_STAGE1_STOPBAND_HZ,
                mpx_rate,
                MONO_STAGE1_DECIM,
            ),
            stage2: kaiser_decimator(
                MONO_AUDIO_PASSBAND_HZ,
                MONO_AUDIO_STOPBAND_HZ,
                mid_rate,
                MONO_STAGE2_DECIM,
            ),
            deemphasis_alpha: (1.0 - (-1.0 / (mid_rate * WFM_DEEMPHASIS_TAU_S)).exp()) as f32,
            deemphasis: 0.0,
            dc_pole: (1.0 - TAU * MONO_DC_BLOCK_HZ / f64::from(AUDIO_RATE_HZ)) as f32,
            dc_prev_in: 0.0,
            dc_prev_out: 0.0,
            scaled: Vec::new(),
            mid: Vec::new(),
        })
    }

    pub fn sample_rate_hz(&self) -> u32 {
        self.mpx.sample_rate_hz()
    }

    pub fn offset_hz(&self) -> f64 {
        self.mpx.offset_hz()
    }

    pub fn process_cu8(&mut self, cu8: &[u8]) -> Vec<f32> {
        let mpx = self.mpx.process_cu8(cu8);
        self.audio(&mpx)
    }

    pub fn process_complex(&mut self, input: &[Complex32]) -> Vec<f32> {
        let mpx = self.mpx.process_complex(input);
        self.audio(&mpx)
    }

    fn audio(&mut self, mpx: &[i16]) -> Vec<f32> {
        let rad_per_sample_to_unit = (f64::from(WFM_MPX_RATE_HZ)
            / (TAU * WFM_PEAK_DEVIATION_HZ)
            / f64::from(WFM_MPX_SCALE)) as f32;
        self.scaled.clear();
        self.scaled
            .extend(mpx.iter().map(|&s| f32::from(s) * rad_per_sample_to_unit));
        self.mid.clear();
        self.stage1.process(&self.scaled, &mut self.mid);
        for x in &mut self.mid {
            self.deemphasis += self.deemphasis_alpha * (*x - self.deemphasis);
            *x = self.deemphasis;
        }
        let mut out = Vec::with_capacity(self.mid.len() / MONO_STAGE2_DECIM + 1);
        self.stage2.process(&self.mid, &mut out);
        for x in &mut out {
            let y = *x - self.dc_prev_in + self.dc_pole * self.dc_prev_out;
            self.dc_prev_in = *x;
            self.dc_prev_out = y;
            *x = y;
        }
        out
    }
}

/// Little-endian byte stream for piping into `redsea -r 240000`.
pub fn mpx_to_s16le(mpx: &[i16]) -> Vec<u8> {
    mpx.iter().flat_map(|s| s.to_le_bytes()).collect()
}

/// Power of a narrow tone over the median noise in flanking bands `guard_hz..span_hz` away, in dB.
fn tone_snr_db(mpx: &[i16], freq_hz: f64, guard_hz: f64, span_hz: f64) -> f32 {
    if mpx.len() < SNR_FFT_LEN {
        return f32::NEG_INFINITY;
    }
    let samples: Vec<Complex32> = mpx
        .iter()
        .map(|&s| Complex32::new(f32::from(s) / 32_768.0, 0.0))
        .collect();
    let psd = welch_psd_dbfs(&samples, SNR_FFT_LEN);
    let bin_hz = f64::from(WFM_MPX_RATE_HZ) / SNR_FFT_LEN as f64;
    let bin = |f: f64| (SNR_FFT_LEN as f64 / 2.0 + f / bin_hz).round() as usize;
    let lin = |db: f32| 10f64.powf(f64::from(db) / 10.0);
    let tone_half = 3;
    let center = bin(freq_hz);
    let tone: f64 = (center - tone_half..=center + tone_half)
        .map(|k| lin(psd[k]))
        .sum();
    let mut noise: Vec<f64> = (bin(freq_hz - span_hz)..=bin(freq_hz - guard_hz))
        .chain(bin(freq_hz + guard_hz)..=bin(freq_hz + span_hz))
        .map(|k| lin(psd[k]))
        .collect();
    noise.sort_by(f64::total_cmp);
    let floor = noise[noise.len() / 2].max(1e-30) * (2 * tone_half + 1) as f64;
    (10.0 * ((tone - floor).max(1e-30) / floor).log10()) as f32
}

/// SNR of the 19 kHz stereo pilot in a [`WFM_MPX_RATE_HZ`] multiplex; ≳ 15 dB means an FM
/// broadcast with stereo (and usually RDS) is present.
pub fn pilot_19khz_snr_db(mpx: &[i16]) -> f32 {
    tone_snr_db(mpx, PILOT_HZ, 1_000.0, 3_000.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    const RATE: u32 = 2_400_000;
    const OFFSET: f64 = 250_000.0;
    const AUDIO_DEV: f64 = 45_000.0;
    const PILOT_DEV: f64 = 7_500.0;
    const RDS_DEV: f64 = 3_000.0;

    /// Broadcast-like FM at `offset_hz`: 1 kHz audio + 19 kHz pilot + 57 kHz subcarrier, plus
    /// deterministic complex noise.
    fn broadcast(num_samples: usize, offset_hz: f64) -> Vec<Complex32> {
        let fs = f64::from(RATE);
        let mut phase = 0.0f64;
        let mut seed = 0x9E37_79B9_7F4A_7C15u64;
        let mut uniform = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed >> 11) as f64 / (1u64 << 53) as f64 - 0.5
        };
        (0..num_samples)
            .map(|n| {
                let t = n as f64 / fs;
                let dev = AUDIO_DEV * (TAU * 1_000.0 * t).sin()
                    + PILOT_DEV * (TAU * PILOT_HZ * t).sin()
                    + RDS_DEV * (TAU * 57_000.0 * t).sin();
                let s = Complex32::from_polar(0.5, phase as f32)
                    + Complex32::new(0.02 * uniform() as f32, 0.02 * uniform() as f32);
                phase = (phase + TAU * (offset_hz + dev) / fs).rem_euclid(TAU);
                s
            })
            .collect()
    }

    /// Amplitude of the `freq_hz` component over a whole number of its cycles.
    fn tone_amplitude(mpx: &[i16], freq_hz: f64) -> f64 {
        let w = TAU * freq_hz / f64::from(WFM_MPX_RATE_HZ);
        let n = mpx.len();
        let (re, im) = mpx
            .iter()
            .enumerate()
            .fold((0.0, 0.0), |(re, im), (i, &x)| {
                let x = f64::from(x);
                (re + x * (w * i as f64).cos(), im + x * (w * i as f64).sin())
            });
        2.0 * (re * re + im * im).sqrt() / n as f64
    }

    /// Expected i16 amplitude of a `freq_hz` modulating tone of `dev_hz` peak deviation, including
    /// the sinc droop of a one-sample phase-difference discriminator.
    fn expected_counts(freq_hz: f64, dev_hz: f64) -> f64 {
        let x = std::f64::consts::PI * freq_hz / f64::from(WFM_MPX_RATE_HZ);
        TAU * dev_hz / f64::from(WFM_MPX_RATE_HZ) * f64::from(WFM_MPX_SCALE) * x.sin() / x
    }

    #[test]
    fn recovers_pilot_rds_and_audio_off_center() {
        let input = broadcast(RATE as usize / 5, OFFSET);
        let mut demod = WfmMpxDemodulator::new(RATE, OFFSET).unwrap();
        let mpx = demod.process_complex(&input);
        assert_eq!(mpx.len(), WFM_MPX_RATE_HZ as usize / 5);

        let steady = &mpx[2_400..2_400 + 24_000];
        let pilot = pilot_19khz_snr_db(steady);
        assert!(pilot > 15.0, "pilot snr {pilot} dB");
        let rds = tone_snr_db(steady, 57_000.0, 1_000.0, 3_000.0);
        assert!(rds > 15.0, "rds snr {rds} dB");

        for (freq, dev) in [
            (1_000.0, AUDIO_DEV),
            (PILOT_HZ, PILOT_DEV),
            (57_000.0, RDS_DEV),
        ] {
            let ratio_db =
                20.0 * (tone_amplitude(steady, freq) / expected_counts(freq, dev)).log10();
            assert!(
                ratio_db.abs() < 0.5,
                "{freq} Hz level off by {ratio_db:.2} dB"
            );
        }
        let peak = steady.iter().map(|s| s.unsigned_abs()).max().unwrap();
        assert!(peak < 10_000, "peak {peak} leaves headroom");
    }

    #[test]
    fn silence_has_no_pilot() {
        let fs = f64::from(RATE);
        let carrier: Vec<Complex32> = (0..RATE as usize / 10)
            .map(|n| {
                let cycles = (-OFFSET * n as f64 / fs).rem_euclid(1.0);
                Complex32::from_polar(0.5, (TAU * cycles) as f32)
            })
            .collect();
        let mpx = WfmMpxDemodulator::new(RATE, -OFFSET)
            .unwrap()
            .process_complex(&carrier);
        assert!(pilot_19khz_snr_db(&mpx[1_000..]) < 6.0);
    }

    #[test]
    fn streaming_is_seamless_across_chunks() {
        let cu8 = crate::complex_to_cu8(&broadcast(240_000, OFFSET));
        let whole = WfmMpxDemodulator::new(RATE, OFFSET)
            .unwrap()
            .process_cu8(&cu8);
        let mut demod = WfmMpxDemodulator::new(RATE, OFFSET).unwrap();
        let mut pieces = Vec::new();
        let sizes = [1usize, 513, 4_097, 77, 20_000, 3];
        let (mut pos, mut i) = (0, 0);
        while pos < cu8.len() {
            let end = (pos + sizes[i % sizes.len()]).min(cu8.len());
            pieces.extend(demod.process_cu8(&cu8[pos..end]));
            pos = end;
            i += 1;
        }
        assert_eq!(whole, pieces);
        assert_eq!(whole.len(), 24_000);
        assert_eq!(mpx_to_s16le(&whole[..2]).len(), 4);
    }

    /// Mono broadcast at `rate`: `AUDIO_DEV` of 1 kHz plus pilot and 57 kHz subcarrier.
    fn broadcast_at(rate: u32, num_samples: usize, offset_hz: f64) -> Vec<u8> {
        let fs = f64::from(rate);
        let mut phase = 0.0f64;
        let samples: Vec<Complex32> = (0..num_samples)
            .map(|n| {
                let t = n as f64 / fs;
                let dev = AUDIO_DEV * (TAU * 1_000.0 * t).sin()
                    + PILOT_DEV * (TAU * PILOT_HZ * t).sin()
                    + RDS_DEV * (TAU * 57_000.0 * t).sin();
                let s = Complex32::from_polar(0.5, phase as f32);
                phase = (phase + TAU * (offset_hz + dev) / fs).rem_euclid(TAU);
                s
            })
            .collect();
        crate::complex_to_cu8(&samples)
    }

    /// Least-squares fit of a `freq_hz` sinusoid: (amplitude, residual RMS).
    fn fit_tone(audio: &[f32], freq_hz: f64, rate: f64) -> (f64, f64) {
        let w = TAU * freq_hz / rate;
        let n = audio.len() as f64;
        let (re, im) = audio
            .iter()
            .enumerate()
            .fold((0.0, 0.0), |(re, im), (i, &x)| {
                let x = f64::from(x);
                (re + x * (w * i as f64).cos(), im + x * (w * i as f64).sin())
            });
        let (a, b) = (2.0 * re / n, 2.0 * im / n);
        let residual = audio
            .iter()
            .enumerate()
            .map(|(i, &x)| {
                let fit = a * (w * i as f64).cos() + b * (w * i as f64).sin();
                (f64::from(x) - fit).powi(2)
            })
            .sum::<f64>()
            / n;
        ((a * a + b * b).sqrt(), residual.sqrt())
    }

    #[test]
    fn mono_audio_recovers_a_1khz_tone_at_16khz() {
        let deemph = 1.0 / (1.0 + (TAU * 1_000.0 * WFM_DEEMPHASIS_TAU_S).powi(2)).sqrt();
        let expected = AUDIO_DEV / WFM_PEAK_DEVIATION_HZ * deemph;
        for (rate, offset) in [(2_400_000u32, OFFSET), (960_000, -OFFSET)] {
            let cu8 = broadcast_at(rate, rate as usize / 2, offset);
            let mut demod = WfmMonoAudioDemodulator::new(rate, offset).unwrap();
            let mut audio = Vec::new();
            for piece in cu8.chunks(12_345) {
                audio.extend(demod.process_cu8(piece));
            }
            assert_eq!(audio.len(), AUDIO_RATE_HZ as usize / 2, "{rate}");
            let steady = &audio[1_600..1_600 + 4_800];
            let (amplitude, residual) = fit_tone(steady, 1_000.0, f64::from(AUDIO_RATE_HZ));
            let level_db = 20.0 * (amplitude / expected).log10();
            assert!(
                level_db.abs() < 0.5,
                "{rate}: level off by {level_db:.2} dB"
            );
            let sinad = 20.0 * (amplitude / std::f64::consts::SQRT_2 / residual).log10();
            assert!(sinad > 40.0, "{rate}: SINAD {sinad:.1} dB");
        }
    }

    #[test]
    fn mono_audio_blocks_dc_from_a_mistuned_carrier() {
        let rate = 960_000u32;
        let fs = f64::from(rate);
        let mut phase = 0.0f64;
        let carrier: Vec<Complex32> = (0..rate as usize)
            .map(|_| {
                let s = Complex32::from_polar(0.5, phase as f32);
                phase = (phase + TAU * (OFFSET + 10_000.0) / fs).rem_euclid(TAU);
                s
            })
            .collect();
        let mut demod = WfmMonoAudioDemodulator::new(rate, OFFSET).unwrap();
        let mut audio = Vec::new();
        for piece in carrier.chunks(9_600) {
            audio.extend(demod.process_complex(piece));
        }
        let steady = &audio[audio.len() / 2..];
        let mean = steady.iter().map(|&x| f64::from(x)).sum::<f64>() / steady.len() as f64;
        assert!(mean.abs() < 0.01, "DC {mean:.4}");
    }

    #[test]
    fn mono_audio_rejects_the_rate_the_multiplex_rejects() {
        assert!(WfmMonoAudioDemodulator::new(999_999, 0.0).is_err());
        assert!(WfmMonoAudioDemodulator::new(240_000, 0.0).is_err());
        assert!(WfmMonoAudioDemodulator::new(2_000_000, 0.0).is_ok());
        assert!(WfmMonoAudioDemodulator::new(2_048_000, 0.0).is_ok());
        assert!(WfmMonoAudioDemodulator::new(480_000, 0.0).is_ok());
    }

    #[test]
    fn validates_rate_and_offset() {
        assert!(WfmMpxDemodulator::new(999_999, 0.0).is_err());
        assert!(WfmMpxDemodulator::new(RATE, 1_100_000.0).is_err());
        assert!(WfmMpxDemodulator::new(2_000_000, 0.0).is_ok());
        assert!(WfmMpxDemodulator::new(2_048_000, 0.0).is_ok());
        assert!(WfmMpxDemodulator::new(480_000, 0.0).is_ok());
    }
}
