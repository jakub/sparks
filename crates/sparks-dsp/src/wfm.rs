use std::f64::consts::TAU;

use anyhow::ensure;

use crate::channelizer::{kaiser_lowpass, kaiser_transition_hz};
use crate::psd::welch_psd_dbfs;
use crate::{Complex32, cu8_to_complex};

/// Output rate of the FM multiplex, matching `redsea -r 240000`.
pub const WFM_MPX_RATE_HZ: u32 = 240_000;
/// i16 counts per radian of phase step: π rad/sample (±120 kHz at 240 kHz) maps to ±12000, so
/// 75 kHz peak deviation lands near ±7500 with headroom.
pub const WFM_MPX_SCALE: f32 = 12_000.0 / std::f32::consts::PI;

const IF_PASSBAND_HZ: f64 = 90_000.0;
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
            sample_rate_hz >= WFM_MPX_RATE_HZ && sample_rate_hz.is_multiple_of(WFM_MPX_RATE_HZ),
            "sample rate {sample_rate_hz} must be a non-zero multiple of {WFM_MPX_RATE_HZ}"
        );
        let fs = f64::from(sample_rate_hz);
        ensure!(
            offset_hz.is_finite() && offset_hz.abs() + IF_STOPBAND_HZ <= fs / 2.0,
            "offset {offset_hz} Hz leaves no room for a ±{IF_STOPBAND_HZ} Hz channel"
        );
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
        let nco_step = -offset_hz / fs;
        let rot = TAU * nco_step;
        Ok(Self {
            sample_rate_hz,
            offset_hz,
            decim: (sample_rate_hz / WFM_MPX_RATE_HZ) as usize,
            buf: vec![Complex32::default(); num_taps - 1],
            next: num_taps - 1,
            taps,
            nco_step,
            nco_anchor: 0.0,
            nco_rot: (rot.cos(), rot.sin()),
            nco: (1.0, 0.0),
            n: 0,
            prev: Complex32::default(),
            pending_byte: None,
        })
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

    #[test]
    fn validates_rate_and_offset() {
        assert!(WfmMpxDemodulator::new(2_048_000, 0.0).is_err());
        assert!(WfmMpxDemodulator::new(RATE, 1_100_000.0).is_err());
        assert!(WfmMpxDemodulator::new(480_000, 0.0).is_ok());
    }
}
