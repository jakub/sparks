use std::f64::consts::TAU;

use crate::Complex32;
use crate::channelizer::kaiser_lowpass;
use crate::demod::{AUDIO_RATE_HZ, BASEBAND_RATE_HZ};

/// Output rate of [`SsbMode::UsbWeakSignal`], the rate `decode_ft8` and `wsprd` expect.
pub const WEAK_SIGNAL_RATE_HZ: u32 = 12_000;
/// Audio passband of [`SsbMode::UsbWeakSignal`] above the dial frequency.
pub const WEAK_SIGNAL_AUDIO_LO_HZ: f64 = 200.0;
pub const WEAK_SIGNAL_AUDIO_HI_HZ: f64 = 3_100.0;
/// Suppressed-carrier offset of the voice passband edge nearest the carrier.
pub const SSB_LOW_CUT_HZ: f64 = 300.0;
/// CW tone pitch: a carrier this far above the dial lands mid-passband.
pub const CW_PITCH_HZ: f64 = 700.0;
pub const DEFAULT_SSB_BW_HZ: u32 = 2_800;
pub const DEFAULT_CW_BW_HZ: u32 = 500;
pub const MIN_CW_BW_HZ: u32 = 200;
const MAX_CW_BW_HZ: u32 = 1_000;
const MIN_SSB_BW_HZ: u32 = 500;
const MAX_SSB_BW_HZ: u32 = 3_600;
const STOPBAND_DB: f64 = 70.0;
const TRANSITION_HZ: f64 = 300.0;
const DC_BLOCK_HZ: f64 = 25.0;
const AGC_TARGET: f32 = 0.5;
const AGC_ATTACK_S: f64 = 0.002;
const AGC_RELEASE_S: f64 = 0.4;
const AGC_FLOOR: f32 = 1e-5;
const AGC_MAX_GAIN: f32 = 1e4;
const SOFT_CLIP_KNEE: f32 = 0.9;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SsbMode {
    Usb,
    Lsb,
    Cw,
    /// Flat linear USB passband `200..3100 Hz` at [`WEAK_SIGNAL_RATE_HZ`] with no AGC, so FT8/FT4/WSPR
    /// decoders see true relative SNR.
    UsbWeakSignal,
}

/// Effective audio bandwidth for `mode` (0 picks the mode default), clamped to what the filter
/// supports.
pub fn ssb_bw_hz(mode: SsbMode, bw_hz: u32) -> u32 {
    match mode {
        SsbMode::Cw if bw_hz == 0 => DEFAULT_CW_BW_HZ,
        SsbMode::Cw => bw_hz.clamp(MIN_CW_BW_HZ, MAX_CW_BW_HZ),
        SsbMode::Usb | SsbMode::Lsb if bw_hz == 0 => DEFAULT_SSB_BW_HZ,
        SsbMode::Usb | SsbMode::Lsb => bw_hz.clamp(MIN_SSB_BW_HZ, MAX_SSB_BW_HZ),
        SsbMode::UsbWeakSignal => (WEAK_SIGNAL_AUDIO_HI_HZ - WEAK_SIGNAL_AUDIO_LO_HZ) as u32,
    }
}

/// Flat passband `(lo, hi)` in Hz relative to the suppressed carrier; negative for LSB.
pub fn ssb_passband_hz(mode: SsbMode, bw_hz: u32) -> (f64, f64) {
    let bw = f64::from(ssb_bw_hz(mode, bw_hz));
    match mode {
        SsbMode::Usb => (SSB_LOW_CUT_HZ, SSB_LOW_CUT_HZ + bw),
        SsbMode::Lsb => (-SSB_LOW_CUT_HZ - bw, -SSB_LOW_CUT_HZ),
        SsbMode::Cw => (CW_PITCH_HZ - bw / 2.0, CW_PITCH_HZ + bw / 2.0),
        SsbMode::UsbWeakSignal => (WEAK_SIGNAL_AUDIO_LO_HZ, WEAK_SIGNAL_AUDIO_HI_HZ),
    }
}

#[derive(Debug, Clone)]
struct Agc {
    attack: f32,
    release: f32,
    envelope: f32,
}

impl Agc {
    fn new(rate_hz: f64) -> Self {
        let alpha = |tau: f64| (1.0 - (-1.0 / (rate_hz * tau)).exp()) as f32;
        Self {
            attack: alpha(AGC_ATTACK_S),
            release: alpha(AGC_RELEASE_S),
            envelope: AGC_FLOOR,
        }
    }

    fn apply(&mut self, x: f32) -> f32 {
        let mag = x.abs();
        let alpha = if mag > self.envelope {
            self.attack
        } else {
            self.release
        };
        self.envelope = (self.envelope + alpha * (mag - self.envelope)).max(AGC_FLOOR);
        x * (AGC_TARGET / self.envelope).min(AGC_MAX_GAIN)
    }
}

fn soft_clip(x: f32) -> f32 {
    let mag = x.abs();
    if mag <= SOFT_CLIP_KNEE {
        return x;
    }
    let room = 1.0 - SOFT_CLIP_KNEE;
    (SOFT_CLIP_KNEE + room * ((mag - SOFT_CLIP_KNEE) / room).tanh()).copysign(x)
}

/// Single-sideband / CW product detector for [`BASEBAND_RATE_HZ`] complex baseband with the
/// suppressed carrier at DC.
///
/// A Kaiser low-pass prototype shifted onto the wanted sideband gives a complex asymmetric band-pass;
/// its real part is the audio, with the opposite sideband in the stopband. Outputs are computed
/// only at the decimated positions: 3x to [`AUDIO_RATE_HZ`] for voice/CW, 4x to
/// [`WEAK_SIGNAL_RATE_HZ`] for [`SsbMode::UsbWeakSignal`].
#[derive(Debug, Clone)]
pub struct SsbCwDemodulator {
    mode: SsbMode,
    bw_hz: u32,
    taps_re: Vec<f32>,
    taps_im: Vec<f32>,
    decim: usize,
    history: Vec<Complex32>,
    next: usize,
    agc: Option<Agc>,
    dc_pole: f32,
    dc_prev_in: f32,
    dc_prev_out: f32,
}

impl SsbCwDemodulator {
    /// `bw_hz = 0` picks the mode default (2.8 kHz SSB, 500 Hz CW).
    pub fn new(mode: SsbMode, bw_hz: u32) -> Self {
        let bw_hz = ssb_bw_hz(mode, bw_hz);
        let (lo, hi) = ssb_passband_hz(mode, bw_hz);
        let fs = f64::from(BASEBAND_RATE_HZ);
        let num_taps =
            ((STOPBAND_DB - 7.95) * fs / (2.285 * TAU * TRANSITION_HZ)).ceil() as usize | 1;
        let prototype = kaiser_lowpass(
            num_taps,
            (hi - lo) / 2.0 + TRANSITION_HZ / 2.0,
            fs,
            STOPBAND_DB,
        );
        let shift = TAU * (lo + hi) / 2.0 / fs;
        let mid = (num_taps - 1) as f64 / 2.0;
        let (taps_re, taps_im) = prototype
            .iter()
            .enumerate()
            .map(|(k, &h)| {
                let phase = shift * (k as f64 - mid);
                ((h * phase.cos()) as f32, (h * phase.sin()) as f32)
            })
            .unzip();
        let output_rate = match mode {
            SsbMode::UsbWeakSignal => WEAK_SIGNAL_RATE_HZ,
            _ => AUDIO_RATE_HZ,
        };
        let voice = mode != SsbMode::UsbWeakSignal;
        Self {
            mode,
            bw_hz,
            taps_re,
            taps_im,
            decim: (BASEBAND_RATE_HZ / output_rate) as usize,
            history: vec![Complex32::default(); num_taps - 1],
            next: num_taps - 1,
            agc: voice.then(|| Agc::new(f64::from(output_rate))),
            dc_pole: (-TAU * DC_BLOCK_HZ / f64::from(output_rate)).exp() as f32,
            dc_prev_in: 0.0,
            dc_prev_out: 0.0,
        }
    }

    /// Linear, un-AGC'd, DC-blocked 200..3100 Hz USB at 12 kHz for `decode_ft8` / `wsprd`.
    pub fn new_usb_weak_signal() -> Self {
        Self::new(SsbMode::UsbWeakSignal, 0)
    }

    pub fn mode(&self) -> SsbMode {
        self.mode
    }

    pub fn bw_hz(&self) -> u32 {
        self.bw_hz
    }

    pub fn output_rate_hz(&self) -> u32 {
        BASEBAND_RATE_HZ / self.decim as u32
    }

    /// Flat passband relative to the carrier.
    pub fn passband_hz(&self) -> (f64, f64) {
        ssb_passband_hz(self.mode, self.bw_hz)
    }

    pub fn process(&mut self, baseband: &[Complex32]) -> Vec<f32> {
        let finite = |z: &Complex32| {
            if z.re.is_finite() && z.im.is_finite() {
                *z
            } else {
                Complex32::default()
            }
        };
        self.history.extend(baseband.iter().map(finite));
        let len = self.taps_re.len();
        let mut out = Vec::with_capacity(baseband.len() / self.decim + 1);
        while self.next < self.history.len() {
            let window = &self.history[self.next + 1 - len..=self.next];
            let mut acc = 0.0f32;
            for ((z, &hr), &hi) in window.iter().rev().zip(&self.taps_re).zip(&self.taps_im) {
                acc += z.re * hr - z.im * hi;
            }
            out.push(self.post(acc));
            self.next += self.decim;
        }
        let consumed = self.history.len() - (len - 1);
        self.history.drain(..consumed);
        self.next -= consumed;
        out
    }

    fn post(&mut self, x: f32) -> f32 {
        let x = if x.is_finite() { x } else { 0.0 };
        let y = x - self.dc_prev_in + self.dc_pole * self.dc_prev_out;
        self.dc_prev_in = x;
        self.dc_prev_out = y;
        match &mut self.agc {
            Some(agc) => soft_clip(agc.apply(y)),
            None => soft_clip(y),
        }
    }
}

/// Peak-normalized 16-bit mono PCM RIFF/WAVE at [`WEAK_SIGNAL_RATE_HZ`] with the canonical
/// 44-byte header (`wsprd` skips exactly 44 bytes).
pub fn encode_wav_12k(samples: &[f32]) -> anyhow::Result<Vec<u8>> {
    let data_bytes = u32::try_from(samples.len() * 2)
        .ok()
        .filter(|n| *n <= u32::MAX - 36)
        .ok_or_else(|| anyhow::anyhow!("{} samples overflow a WAV", samples.len()))?;
    let peak = samples
        .iter()
        .filter(|s| s.is_finite())
        .fold(0.0f32, |m, s| m.max(s.abs()));
    let scale = if peak > f32::EPSILON {
        0.95 * f32::from(i16::MAX) / peak
    } else {
        0.0
    };
    let rate = WEAK_SIGNAL_RATE_HZ;
    let mut wav = Vec::with_capacity(44 + data_bytes as usize);
    wav.extend_from_slice(b"RIFF");
    wav.extend_from_slice(&(36 + data_bytes).to_le_bytes());
    wav.extend_from_slice(b"WAVEfmt ");
    wav.extend_from_slice(&16u32.to_le_bytes());
    wav.extend_from_slice(&1u16.to_le_bytes());
    wav.extend_from_slice(&1u16.to_le_bytes());
    wav.extend_from_slice(&rate.to_le_bytes());
    wav.extend_from_slice(&(rate * 2).to_le_bytes());
    wav.extend_from_slice(&2u16.to_le_bytes());
    wav.extend_from_slice(&16u16.to_le_bytes());
    wav.extend_from_slice(b"data");
    wav.extend_from_slice(&data_bytes.to_le_bytes());
    for &s in samples {
        let v = if s.is_finite() {
            (s * scale).round().clamp(-32_767.0, 32_767.0) as i16
        } else {
            0
        };
        wav.extend_from_slice(&v.to_le_bytes());
    }
    Ok(wav)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::decode_wav_pcm_mono;

    const FS: f64 = BASEBAND_RATE_HZ as f64;

    fn tones(spec: &[(f64, f32)], seconds: f64) -> Vec<Complex32> {
        let n = (FS * seconds) as usize;
        (0..n)
            .map(|i| {
                spec.iter().fold(Complex32::default(), |acc, &(f, a)| {
                    let ph = TAU * f * i as f64 / FS;
                    acc + Complex32::new(a * ph.cos() as f32, a * ph.sin() as f32)
                })
            })
            .collect()
    }

    /// Least-squares amplitude of a `freq_hz` sinusoid.
    fn amplitude(audio: &[f32], freq_hz: f64, rate_hz: u32) -> f64 {
        let w = TAU * freq_hz / f64::from(rate_hz);
        let (re, im) = audio
            .iter()
            .enumerate()
            .fold((0.0, 0.0), |(re, im), (i, &x)| {
                let x = f64::from(x);
                (re + x * (w * i as f64).cos(), im + x * (w * i as f64).sin())
            });
        2.0 * (re * re + im * im).sqrt() / audio.len() as f64
    }

    fn run_chunked(demod: &mut SsbCwDemodulator, input: &[Complex32]) -> Vec<f32> {
        input.chunks(4_801).flat_map(|c| demod.process(c)).collect()
    }

    fn settled(audio: &[f32], rate: u32) -> &[f32] {
        &audio[rate as usize / 2..]
    }

    fn db(ratio: f64) -> f64 {
        20.0 * ratio.log10()
    }

    #[test]
    fn usb_recovers_upper_sideband_and_rejects_lower_image() {
        let mut demod = SsbCwDemodulator::new(SsbMode::Usb, 0);
        assert_eq!(demod.output_rate_hz(), AUDIO_RATE_HZ);
        let audio = run_chunked(&mut demod, &tones(&[(1_000.0, 0.2)], 1.5));
        let audio = settled(&audio, AUDIO_RATE_HZ);
        let a = amplitude(audio, 1_000.0, AUDIO_RATE_HZ);
        assert!((a - f64::from(AGC_TARGET)).abs() < 0.1, "agc level {a}");

        let mut demod = SsbCwDemodulator::new(SsbMode::Usb, 0);
        let both = tones(&[(1_500.0, 0.2), (-1_000.0, 0.2)], 1.5);
        let audio = run_chunked(&mut demod, &both);
        let audio = settled(&audio, AUDIO_RATE_HZ);
        let rejection =
            db(amplitude(audio, 1_500.0, AUDIO_RATE_HZ) / amplitude(audio, 1_000.0, AUDIO_RATE_HZ));
        assert!(rejection > 45.0, "USB image rejection {rejection:.1} dB");
    }

    #[test]
    fn lsb_recovers_lower_sideband_and_rejects_upper_image() {
        let mut demod = SsbCwDemodulator::new(SsbMode::Lsb, 0);
        let audio = run_chunked(&mut demod, &tones(&[(-1_000.0, 0.2)], 1.5));
        let audio = settled(&audio, AUDIO_RATE_HZ);
        let a = amplitude(audio, 1_000.0, AUDIO_RATE_HZ);
        assert!((a - f64::from(AGC_TARGET)).abs() < 0.1, "agc level {a}");

        let mut demod = SsbCwDemodulator::new(SsbMode::Lsb, 0);
        let both = tones(&[(-1_500.0, 0.2), (1_000.0, 0.2)], 1.5);
        let audio = run_chunked(&mut demod, &both);
        let audio = settled(&audio, AUDIO_RATE_HZ);
        let rejection =
            db(amplitude(audio, 1_500.0, AUDIO_RATE_HZ) / amplitude(audio, 1_000.0, AUDIO_RATE_HZ));
        assert!(rejection > 45.0, "LSB image rejection {rejection:.1} dB");
    }

    #[test]
    fn linear_sideband_rejection_exceeds_55_db() {
        for (wanted, image) in [(1_000.0, -1_000.0), (2_000.0, -2_000.0)] {
            let gain = |f: f64| {
                let mut demod = SsbCwDemodulator::new_usb_weak_signal();
                let audio = run_chunked(&mut demod, &tones(&[(f, 0.5)], 1.0));
                amplitude(
                    settled(&audio, WEAK_SIGNAL_RATE_HZ),
                    f.abs(),
                    WEAK_SIGNAL_RATE_HZ,
                )
            };
            let rejection = db(gain(wanted) / gain(image));
            assert!(rejection > 55.0, "{wanted} Hz: {rejection:.1} dB");
        }
    }

    #[test]
    fn cw_passes_pitch_and_rejects_off_channel() {
        let mut demod = SsbCwDemodulator::new(SsbMode::Cw, 0);
        assert_eq!(demod.bw_hz(), DEFAULT_CW_BW_HZ);
        let both = tones(&[(700.0, 0.1), (2_500.0, 0.1)], 1.5);
        let audio = run_chunked(&mut demod, &both);
        let audio = settled(&audio, AUDIO_RATE_HZ);
        let a = amplitude(audio, 700.0, AUDIO_RATE_HZ);
        assert!((a - f64::from(AGC_TARGET)).abs() < 0.1, "cw level {a}");
        let rejection = db(a / amplitude(audio, 2_500.0, AUDIO_RATE_HZ));
        assert!(
            rejection > 40.0,
            "CW off-channel rejection {rejection:.1} dB"
        );
        assert_eq!(SsbCwDemodulator::new(SsbMode::Cw, 50).bw_hz(), MIN_CW_BW_HZ);
    }

    #[test]
    fn weak_signal_is_linear_at_12k() {
        let mut demod = SsbCwDemodulator::new_usb_weak_signal();
        assert_eq!(demod.output_rate_hz(), WEAK_SIGNAL_RATE_HZ);
        assert_eq!(demod.passband_hz(), (200.0, 3_100.0));
        let input = tones(&[(1_500.0, 0.01)], 2.0);
        let audio = run_chunked(&mut demod, &input);
        assert_eq!(audio.len(), input.len() / 4);
        let audio = settled(&audio, WEAK_SIGNAL_RATE_HZ);
        let a = amplitude(audio, 1_500.0, WEAK_SIGNAL_RATE_HZ);
        assert!((a - 0.01).abs() < 0.0005, "linear amplitude {a}");
        let off = amplitude(audio, 1_450.0, WEAK_SIGNAL_RATE_HZ);
        assert!(
            off < a / 100.0,
            "tone lands exactly at 1500 Hz: {off} vs {a}"
        );

        let mut loud = SsbCwDemodulator::new_usb_weak_signal();
        let audio = run_chunked(&mut loud, &tones(&[(1_500.0, 0.1)], 2.0));
        let ratio = amplitude(
            settled(&audio, WEAK_SIGNAL_RATE_HZ),
            1_500.0,
            WEAK_SIGNAL_RATE_HZ,
        ) / a;
        assert!((ratio - 10.0).abs() < 0.1, "no AGC: 20 dB in, {ratio}x out");
    }

    #[test]
    fn weak_signal_blocks_a_strong_dc_carrier() {
        let mut demod = SsbCwDemodulator::new_usb_weak_signal();
        let audio = run_chunked(&mut demod, &tones(&[(0.0, 0.5), (1_500.0, 0.005)], 2.0));
        let audio = settled(&audio, WEAK_SIGNAL_RATE_HZ);
        let dc = audio.iter().map(|&x| f64::from(x)).sum::<f64>() / audio.len() as f64;
        let dc_rejection = db(0.5 / dc.abs().max(1e-12));
        assert!(dc_rejection > 40.0, "DC rejection {dc_rejection:.1} dB");
        let tone = amplitude(audio, 1_500.0, WEAK_SIGNAL_RATE_HZ);
        assert!((tone - 0.005).abs() < 0.000_25, "tone amplitude {tone}");
    }

    #[test]
    fn cw_bandwidth_caps_at_1_khz_and_stays_above_dc() {
        assert_eq!(ssb_bw_hz(SsbMode::Cw, 5_000), 1_000);
        let (lo, _) = ssb_passband_hz(SsbMode::Cw, 5_000);
        assert!(lo - TRANSITION_HZ / 2.0 > 0.0, "-6 dB skirt at {lo} Hz");
    }

    #[test]
    fn chunking_is_seamless_and_never_emits_nan() {
        let input = tones(&[(1_200.0, 0.3)], 0.5);
        let mut whole = SsbCwDemodulator::new(SsbMode::Usb, 0);
        let mut split = SsbCwDemodulator::new(SsbMode::Usb, 0);
        let a = whole.process(&input);
        let b: Vec<f32> = input.chunks(7).flat_map(|c| split.process(c)).collect();
        assert_eq!(a, b);

        for mode in [
            SsbMode::Usb,
            SsbMode::Lsb,
            SsbMode::Cw,
            SsbMode::UsbWeakSignal,
        ] {
            let mut demod = SsbCwDemodulator::new(mode, 0);
            let mut bad = vec![Complex32::default(); 9_600];
            bad[100] = Complex32::new(f32::NAN, 0.0);
            bad[200] = Complex32::new(f32::INFINITY, f32::NEG_INFINITY);
            let out = demod.process(&bad);
            assert!(!out.is_empty());
            assert!(out.iter().all(|x| x.is_finite() && *x == 0.0), "{mode:?}");
        }
    }

    #[test]
    fn wav_12k_round_trips_with_a_44_byte_header() {
        let tone: Vec<f32> = (0..12_000)
            .map(|i| (TAU * 1_000.0 * i as f64 / 12_000.0).sin() as f32 * 0.01)
            .collect();
        let wav = encode_wav_12k(&tone).unwrap();
        assert_eq!(wav.len(), 44 + tone.len() * 2);
        assert_eq!(&wav[36..40], b"data");
        let (rate, decoded) = decode_wav_pcm_mono(&wav).unwrap();
        assert_eq!(rate, WEAK_SIGNAL_RATE_HZ);
        assert_eq!(decoded.len(), tone.len());
        let peak = decoded.iter().fold(0.0f32, |m, s| m.max(s.abs()));
        assert!((peak - 0.95).abs() < 0.01, "peak-normalized: {peak}");
        assert!(
            encode_wav_12k(&[0.0; 10]).unwrap()[44..]
                .iter()
                .all(|b| *b == 0)
        );
    }
}
