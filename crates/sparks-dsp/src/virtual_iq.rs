use std::f64::consts::TAU;
use std::sync::OnceLock;

use crate::{Complex32, complex_to_cu8};

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum AudioSource {
    Tone {
        freq_hz: f64,
    },
    /// Harmonic-rich glottal pulse train shaped by three formants and a ~4 Hz syllabic envelope.
    VoiceLike,
    /// [`Self::VoiceLike`] at 85% plus a continuous CTCSS tone at 15% of peak deviation.
    VoiceWithCtcss {
        ctcss_hz: f64,
    },
}

const VOICE_FORMANTS_HZ: [(f64, f64); 3] = [(700.0, 130.0), (1_220.0, 180.0), (2_600.0, 250.0)];
const VOICE_HARMONICS: usize = 24;

fn voice_harmonic_weights() -> &'static [f64; VOICE_HARMONICS] {
    static WEIGHTS: OnceLock<[f64; VOICE_HARMONICS]> = OnceLock::new();
    WEIGHTS.get_or_init(|| {
        let mut raw = [0.0f64; VOICE_HARMONICS];
        let mut norm = 0.0;
        for (i, slot) in raw.iter_mut().enumerate() {
            let k = (i + 1) as f64;
            let fk = 125.0 * k;
            let g = VOICE_FORMANTS_HZ
                .iter()
                .map(|&(fc, bw)| (-((fk - fc) / bw).powi(2)).exp())
                .sum::<f64>()
                + 0.05 / k;
            *slot = g;
            norm += g;
        }
        for slot in &mut raw {
            *slot = *slot / norm * 2.5;
        }
        raw
    })
}

impl AudioSource {
    fn sample(&self, t: f64) -> f64 {
        match *self {
            Self::Tone { freq_hz } => (TAU * freq_hz * t).sin(),
            Self::VoiceLike => {
                let (f0, vibrato_depth, vibrato_hz) = (125.0, 12.0, 0.7);
                let pitch_phase =
                    TAU * f0 * t - vibrato_depth / vibrato_hz * (TAU * vibrato_hz * t).cos();
                let weights = voice_harmonic_weights();
                let mut sum = 0.0;
                for (i, &w) in weights.iter().enumerate() {
                    sum += w * ((i + 1) as f64 * pitch_phase).sin();
                }
                let syllable = (0.5 - 0.5 * (TAU * 3.7 * t).cos()).powf(0.7);
                (syllable * sum).clamp(-1.0, 1.0)
            }
            Self::VoiceWithCtcss { ctcss_hz } => {
                0.85 * Self::VoiceLike.sample(t) + 0.15 * (TAU * ctcss_hz * t).sin()
            }
        }
    }
}

#[derive(Debug, Clone)]
enum Emitter {
    Tone {
        offset_hz: f64,
        amplitude: f64,
    },
    Am {
        offset_hz: f64,
        amplitude: f64,
        mod_index: f64,
        audio: AudioSource,
    },
    Nfm {
        offset_hz: f64,
        amplitude: f64,
        deviation_hz: f64,
        audio: AudioSource,
        phase: f64,
    },
    Fsk {
        offset_hz: f64,
        amplitude: f64,
        shift_hz: f64,
        baud_rate: f64,
        salt: u64,
        phase: f64,
    },
    Ook {
        offset_hz: f64,
        amplitude: f64,
        symbol_rate_hz: f64,
        duty_cycle: f64,
        salt: u64,
    },
}

const OOK_EDGE_FRACTION: f64 = 0.3;

/// Stateless SplitMix64 finalizer, so a symbol's value depends only on its index.
fn symbol_unit(salt: u64, symbol: i64) -> f64 {
    let mut z = salt ^ (symbol as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^= z >> 31;
    (z >> 11) as f64 / (1u64 << 53) as f64
}

fn symbol_salt(seed: u64, offset_hz: f64, rate: f64, kind: u64) -> u64 {
    seed.rotate_left(7) ^ offset_hz.to_bits() ^ rate.to_bits().rotate_left(17) ^ kind
}

/// On/off level at symbol time `t_sym`, with raised-cosine edges spanning [`OOK_EDGE_FRACTION`]
/// of a symbol centred on each boundary.
fn ook_level(salt: u64, duty_cycle: f64, t_sym: f64) -> f64 {
    if !t_sym.is_finite() {
        return 0.0;
    }
    let duty = duty_cycle.clamp(0.0, 1.0);
    let bit = |k: i64| f64::from(u8::from(symbol_unit(salt, k) < duty));
    let k = t_sym.floor() as i64;
    let u = t_sym - k as f64;
    let half = OOK_EDGE_FRACTION / 2.0;
    let (from, to, d) = if u < half {
        (bit(k - 1), bit(k), u)
    } else if u > 1.0 - half {
        (bit(k), bit(k + 1), u - 1.0)
    } else {
        return bit(k);
    };
    let w = 0.5 + 0.5 * (std::f64::consts::PI * d / OOK_EDGE_FRACTION).sin();
    from + (to - from) * w
}

/// SplitMix64: tiny, deterministic, and statistically adequate for test noise.
#[derive(Debug, Clone)]
struct SplitMix64(u64);

impl SplitMix64 {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Uniform in (0, 1].
    fn next_unit(&mut self) -> f64 {
        ((self.next_u64() >> 11) + 1) as f64 / (1u64 << 53) as f64
    }

    fn next_gaussian_pair(&mut self) -> (f64, f64) {
        let r = (-2.0 * self.next_unit().ln()).sqrt();
        let theta = TAU * self.next_unit();
        (r * theta.cos(), r * theta.sin())
    }
}

fn dbfs_to_amplitude(dbfs: f32) -> f64 {
    10f64.powf(f64::from(dbfs) / 20.0)
}

/// Deterministic synthetic IQ source. Successive `next_*` calls continue the same waveform.
///
/// Power levels are dBFS where 0 dBFS is a full-scale complex exponential (|s| = 1).
#[derive(Debug, Clone)]
pub struct VirtualIq {
    sample_rate_hz: u32,
    seed: u64,
    noise_sigma: f64,
    emitters: Vec<Emitter>,
    rng: SplitMix64,
    n: u64,
}

impl VirtualIq {
    pub fn new(sample_rate_hz: u32, seed: u64) -> Self {
        Self {
            sample_rate_hz,
            seed,
            noise_sigma: 0.0,
            emitters: Vec::new(),
            rng: SplitMix64(seed),
            n: 0,
        }
    }

    pub fn sample_rate_hz(&self) -> u32 {
        self.sample_rate_hz
    }

    /// Total complex Gaussian noise power across the full sampled bandwidth.
    pub fn noise_floor_dbfs(mut self, total_power_dbfs: f32) -> Self {
        self.noise_sigma = dbfs_to_amplitude(total_power_dbfs) / 2f64.sqrt();
        self
    }

    pub fn tone(mut self, offset_hz: f64, power_dbfs: f32) -> Self {
        self.emitters.push(Emitter::Tone {
            offset_hz,
            amplitude: dbfs_to_amplitude(power_dbfs),
        });
        self
    }

    pub fn am(
        mut self,
        offset_hz: f64,
        carrier_dbfs: f32,
        mod_index: f64,
        audio: AudioSource,
    ) -> Self {
        self.emitters.push(Emitter::Am {
            offset_hz,
            amplitude: dbfs_to_amplitude(carrier_dbfs),
            mod_index,
            audio,
        });
        self
    }

    pub fn nfm(
        mut self,
        offset_hz: f64,
        power_dbfs: f32,
        deviation_hz: f64,
        audio: AudioSource,
    ) -> Self {
        self.emitters.push(Emitter::Nfm {
            offset_hz,
            amplitude: dbfs_to_amplitude(power_dbfs),
            deviation_hz,
            audio,
            phase: 0.0,
        });
        self
    }

    /// Continuous-phase 2-FSK at `offset_hz ± shift_hz` with a deterministic pseudo-random bit
    /// stream.
    pub fn fsk(mut self, offset_hz: f64, power_dbfs: f32, shift_hz: f64, baud_rate: f64) -> Self {
        let baud = if baud_rate.is_finite() && baud_rate > 0.0 {
            baud_rate
        } else {
            0.0
        };
        self.emitters.push(Emitter::Fsk {
            offset_hz,
            amplitude: dbfs_to_amplitude(power_dbfs),
            shift_hz,
            baud_rate: baud,
            salt: symbol_salt(self.seed, offset_hz, baud, 0xF5C0),
            phase: 0.0,
        });
        self
    }

    /// On-off keyed carrier: pseudo-random symbols, `duty_cycle` of them on, with raised-cosine
    /// transitions.
    pub fn ook(
        mut self,
        offset_hz: f64,
        power_dbfs: f32,
        symbol_rate_hz: f64,
        duty_cycle: f64,
    ) -> Self {
        let rate = if symbol_rate_hz.is_finite() && symbol_rate_hz > 0.0 {
            symbol_rate_hz
        } else {
            0.0
        };
        self.emitters.push(Emitter::Ook {
            offset_hz,
            amplitude: dbfs_to_amplitude(power_dbfs),
            symbol_rate_hz: rate,
            duty_cycle: duty_cycle.clamp(0.0, 1.0),
            salt: symbol_salt(self.seed, offset_hz, rate, 0x00C0),
        });
        self
    }

    pub fn next_complex(&mut self, num_samples: usize) -> Vec<Complex32> {
        let fs = f64::from(self.sample_rate_hz);
        let mut out = Vec::with_capacity(num_samples);
        for _ in 0..num_samples {
            let n = self.n;
            let t = n as f64 / fs;
            // Carrier phase from the exact sample index keeps long runs free of accumulated drift.
            let carrier = |offset_hz: f64| {
                let cycles = (offset_hz * n as f64 / fs).rem_euclid(1.0);
                Complex32::from_polar(1.0, (TAU * cycles) as f32)
            };
            let mut s = Complex32::default();
            for emitter in &mut self.emitters {
                match emitter {
                    Emitter::Tone {
                        offset_hz,
                        amplitude,
                    } => {
                        s += carrier(*offset_hz) * *amplitude as f32;
                    }
                    Emitter::Am {
                        offset_hz,
                        amplitude,
                        mod_index,
                        audio,
                    } => {
                        let envelope = *amplitude * (1.0 + *mod_index * audio.sample(t));
                        s += carrier(*offset_hz) * envelope as f32;
                    }
                    Emitter::Nfm {
                        offset_hz,
                        amplitude,
                        deviation_hz,
                        audio,
                        phase,
                    } => {
                        s += Complex32::from_polar(*amplitude as f32, *phase as f32);
                        let inst_hz = *offset_hz + *deviation_hz * audio.sample(t);
                        *phase = (*phase + TAU * inst_hz / fs).rem_euclid(TAU);
                    }
                    Emitter::Fsk {
                        offset_hz,
                        amplitude,
                        shift_hz,
                        baud_rate,
                        salt,
                        phase,
                    } => {
                        s += Complex32::from_polar(*amplitude as f32, *phase as f32);
                        let symbol = (t * *baud_rate).floor() as i64;
                        let sign = if symbol_unit(*salt, symbol) < 0.5 {
                            -1.0
                        } else {
                            1.0
                        };
                        let inst_hz = *offset_hz + sign * *shift_hz;
                        *phase = (*phase + TAU * inst_hz / fs).rem_euclid(TAU);
                    }
                    Emitter::Ook {
                        offset_hz,
                        amplitude,
                        symbol_rate_hz,
                        duty_cycle,
                        salt,
                    } => {
                        let level = ook_level(*salt, *duty_cycle, t * *symbol_rate_hz);
                        s += carrier(*offset_hz) * (*amplitude * level) as f32;
                    }
                }
            }
            if self.noise_sigma > 0.0 {
                let (i, q) = self.rng.next_gaussian_pair();
                s += Complex32::new((i * self.noise_sigma) as f32, (q * self.noise_sigma) as f32);
            }
            out.push(s);
            self.n += 1;
        }
        out
    }

    pub fn next_cu8(&mut self, num_samples: usize) -> Vec<u8> {
        complex_to_cu8(&self.next_complex(num_samples))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deterministic_and_calibrated() {
        let a = VirtualIq::new(240_000, 9)
            .noise_floor_dbfs(-20.0)
            .next_cu8(4096);
        let b = VirtualIq::new(240_000, 9)
            .noise_floor_dbfs(-20.0)
            .next_cu8(4096);
        assert_eq!(a, b);

        let noise = VirtualIq::new(240_000, 1)
            .noise_floor_dbfs(-20.0)
            .next_complex(200_000);
        let p = noise.iter().map(|s| f64::from(s.norm_sqr())).sum::<f64>() / noise.len() as f64;
        assert!((10.0 * p.log10() + 20.0).abs() < 0.1);

        let tone = VirtualIq::new(240_000, 1)
            .tone(10_000.0, -6.0)
            .next_complex(1000);
        assert!(
            tone.iter()
                .all(|s| (20.0 * s.norm().log10() + 6.0).abs() < 1e-3)
        );
    }

    #[test]
    fn fsk_and_ook_continue_seamlessly_across_calls() {
        let build = || {
            VirtualIq::new(48_000, 4)
                .fsk(1_000.0, -6.0, 3_000.0, 1_200.0)
                .ook(-8_000.0, -6.0, 2_000.0, 0.5)
        };
        let whole = build().next_complex(9_000);
        let mut split = build();
        let mut parts = split.next_complex(4_321);
        parts.extend(split.next_complex(9_000 - 4_321));
        assert_eq!(whole, parts);
    }

    #[test]
    fn ook_duty_cycle_and_smooth_edges() {
        let rate = 48_000;
        let samples = VirtualIq::new(rate, 1)
            .ook(0.0, 0.0, 1_000.0, 0.5)
            .next_complex(rate as usize);
        let on = samples.iter().filter(|s| s.norm() > 0.5).count() as f64 / samples.len() as f64;
        assert!((0.4..0.6).contains(&on), "on fraction {on}");
        let max_step = samples
            .windows(2)
            .map(|w| (w[1].norm() - w[0].norm()).abs())
            .fold(0.0f32, f32::max);
        assert!(max_step < 0.2, "edge step {max_step}");
    }

    #[test]
    fn fsk_dwells_on_two_tones() {
        let rate = 48_000;
        let samples = VirtualIq::new(rate, 1)
            .fsk(0.0, 0.0, 3_000.0, 1_200.0)
            .next_complex(rate as usize / 4);
        let freqs: Vec<f64> = samples
            .windows(2)
            .map(|w| f64::from((w[1] * w[0].conj()).arg()) * f64::from(rate) / TAU)
            .collect();
        assert!(freqs.iter().all(|f| (f.abs() - 3_000.0).abs() < 1.0));
        let high = freqs.iter().filter(|&&f| f > 0.0).count() as f64 / freqs.len() as f64;
        assert!((0.35..0.65).contains(&high), "mark fraction {high}");
    }

    #[test]
    fn voice_like_audio_is_bounded_and_active() {
        let v = AudioSource::VoiceLike;
        let samples: Vec<f64> = (0..16_000).map(|i| v.sample(i as f64 / 16_000.0)).collect();
        assert!(samples.iter().all(|s| s.abs() <= 1.0));
        let rms = (samples.iter().map(|s| s * s).sum::<f64>() / samples.len() as f64).sqrt();
        assert!(rms > 0.1, "rms {rms}");
    }
}
