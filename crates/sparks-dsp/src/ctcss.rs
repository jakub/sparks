use std::f64::consts::TAU;

/// EIA/TIA-603 CTCSS (PL) tones in Hz.
pub const CTCSS_TONES_HZ: [f32; 50] = [
    67.0, 69.3, 71.9, 74.4, 77.0, 79.7, 82.5, 85.4, 88.5, 91.5, 94.8, 97.4, 100.0, 103.5, 107.2,
    110.9, 114.8, 118.8, 123.0, 127.3, 131.8, 136.5, 141.3, 146.2, 151.4, 156.7, 159.8, 162.2,
    165.5, 167.9, 171.3, 173.8, 177.3, 179.9, 183.5, 186.2, 189.9, 192.8, 196.6, 199.5, 203.5,
    206.5, 210.7, 218.1, 225.7, 229.1, 233.6, 241.8, 250.3, 254.1,
];

/// Mains hum fundamental and harmonics (60 Hz grid) probed as guard bins.
pub const MAINS_HUM_HZ: [f32; 4] = [60.0, 120.0, 180.0, 240.0];

/// Goertzel block length. Its Hann mainlobe (-3 dB at ±1.44 Hz) spans the EIA/TIA-603 ±0.5%
/// tone tolerance; non-coherent averaging over blocks keeps fades, rekeys and reverse-burst phase
/// flips from cancelling the tone the way one long coherent window would.
const BLOCK_SECS: f64 = 0.5;
/// A sustained vowel at a vibrato extreme holds its pitch within ~1 Hz for ~0.3 s and reads as a
/// PL tone in shorter windows, so decisions wait for one full block; a trailing partial block is
/// never scored.
pub const CTCSS_MIN_OBSERVATION_SECS: f64 = BLOCK_SECS;
/// Flank probes on each side of every tone, for estimating where inside the mainlobe the tone sits.
const FLANK_HZ: f64 = 1.5;
/// Widest tone offset from its nominal probe that the flank estimate resolves.
const MAX_OFFSET_HZ: f64 = 2.0;
const MIN_OVER_MEDIAN_DB: f64 = 15.0;
const MIN_OVER_RIVAL_DB: f64 = 15.0;
const MIN_OVER_HUM_DB: f64 = 15.0;
const CONFIDENCE_SPAN_DB: f64 = 15.0;
const FULL_CONFIDENCE_SECS: f64 = 1.0;
const DC_BLOCK_CORNER_HZ: f64 = 5.0;
const MAINS_HZ: f64 = 60.0;
const TONE_TOLERANCE: f64 = 0.005;

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CtcssDetection {
    pub hz: f32,
    /// `0.5` at the decision thresholds, rising to `1.0` with wide margins over at least 1 s.
    pub confidence: f32,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum ProbeKind {
    Tone,
    Hum,
    Midpoint,
    Flank,
}

#[derive(Debug, Clone)]
struct Probe {
    hz: f64,
    kind: ProbeKind,
    coeff: f64,
    /// Sum of normalized power over completed blocks.
    acc: f64,
}

/// Hann-windowed Goertzel power per probe over `x`, normalized so a unit-amplitude tone on a probe
/// reads `0.25`.
fn block_powers(probes: &[Probe], x: &[f64], window: &[f64]) -> Vec<f64> {
    let gain: f64 = window.iter().sum();
    let xw: Vec<f64> = x.iter().zip(window).map(|(x, w)| x * w).collect();
    probes
        .iter()
        .map(|p| {
            let (mut s1, mut s2) = (0.0, 0.0);
            for &v in &xw {
                let s = v + p.coeff * s1 - s2;
                s2 = s1;
                s1 = s;
            }
            (s1 * s1 + s2 * s2 - p.coeff * s1 * s2).max(0.0) / (gain * gain)
        })
        .collect()
}

fn hann(len: usize) -> Vec<f64> {
    let span = (len.max(2) - 1) as f64;
    (0..len)
        .map(|n| 0.5 - 0.5 * (TAU * n as f64 / span).cos())
        .collect()
}

/// Squared response of a length-`len` symmetric Hann window to a tone `delta_hz` off the probe,
/// relative to an on-probe tone.
fn hann_leakage(delta_hz: f64, len: usize, fs: f64) -> f64 {
    let n = len.max(2) as f64;
    let dirichlet = |x: f64| {
        let den = (x / 2.0).sin();
        if den.abs() < 1e-12 {
            n
        } else {
            (n * x / 2.0).sin() / den
        }
    };
    let alpha = TAU / (n - 1.0);
    let response = |theta: f64| {
        0.5 * dirichlet(theta) + 0.25 * dirichlet(theta - alpha) + 0.25 * dirichlet(theta + alpha)
    };
    (response(TAU * delta_hz / fs) / response(0.0)).powi(2)
}

/// Streaming bank of Hann-windowed Goertzel probes over the 50 PL tones, the 60/120/180/240 Hz hum
/// guards, the midpoints between adjacent PL tones and a flank pair around each tone, averaged
/// non-coherently over [`BLOCK_SECS`] blocks. Feed it discriminator audio *before* de-emphasis or
/// any voice high-pass, so high PL tones keep their level against low-frequency hum.
#[derive(Debug, Clone)]
pub struct CtcssDetector {
    sample_rate_hz: f64,
    probes: Vec<Probe>,
    window: Vec<f64>,
    block: Vec<f64>,
    blocks: u64,
    dc_pole: f64,
    dc_x: f64,
    dc_y: f64,
    samples: u64,
}

const TONES: usize = CTCSS_TONES_HZ.len();
const FLANK_LO: usize = TONES + MAINS_HUM_HZ.len() + TONES - 1;
const FLANK_HI: usize = FLANK_LO + TONES;

impl CtcssDetector {
    pub fn new(sample_rate_hz: u32) -> Self {
        let fs = f64::from(sample_rate_hz.max(1));
        let tones = CTCSS_TONES_HZ
            .iter()
            .map(|&hz| (f64::from(hz), ProbeKind::Tone));
        let hums = MAINS_HUM_HZ
            .iter()
            .map(|&hz| (f64::from(hz), ProbeKind::Hum));
        let mids = CTCSS_TONES_HZ.windows(2).map(|w| {
            (
                (f64::from(w[0]) + f64::from(w[1])) / 2.0,
                ProbeKind::Midpoint,
            )
        });
        let flanks_lo = CTCSS_TONES_HZ
            .iter()
            .map(|&hz| (f64::from(hz) - FLANK_HZ, ProbeKind::Flank));
        let flanks_hi = CTCSS_TONES_HZ
            .iter()
            .map(|&hz| (f64::from(hz) + FLANK_HZ, ProbeKind::Flank));
        let probes: Vec<Probe> = tones
            .chain(hums)
            .chain(mids)
            .chain(flanks_lo)
            .chain(flanks_hi)
            .map(|(hz, kind)| Probe {
                hz,
                kind,
                coeff: 2.0 * (TAU * hz / fs).cos(),
                acc: 0.0,
            })
            .collect();
        debug_assert_eq!(probes.len(), FLANK_HI + TONES);
        let block_len = ((fs * BLOCK_SECS).round() as usize).max(2);
        Self {
            sample_rate_hz: fs,
            probes,
            window: hann(block_len),
            block: Vec::with_capacity(block_len),
            blocks: 0,
            dc_pole: (-TAU * DC_BLOCK_CORNER_HZ / fs).exp(),
            dc_x: 0.0,
            dc_y: 0.0,
            samples: 0,
        }
    }

    pub fn reset(&mut self) {
        for p in &mut self.probes {
            p.acc = 0.0;
        }
        self.block.clear();
        self.blocks = 0;
        self.dc_x = 0.0;
        self.dc_y = 0.0;
        self.samples = 0;
    }

    pub fn observed_secs(&self) -> f64 {
        self.samples as f64 / self.sample_rate_hz
    }

    #[inline]
    pub fn push(&mut self, x: f32) {
        let x = f64::from(x);
        if !x.is_finite() {
            return;
        }
        if self.samples == 0 {
            self.dc_x = x;
        }
        let y = x - self.dc_x + self.dc_pole * self.dc_y;
        self.dc_x = x;
        self.dc_y = y;
        self.block.push(y);
        self.samples += 1;
        if self.block.len() == self.window.len() {
            let powers = block_powers(&self.probes, &self.block, &self.window);
            for (p, pw) in self.probes.iter_mut().zip(powers) {
                p.acc += pw;
            }
            self.blocks += 1;
            self.block.clear();
        }
    }

    pub fn extend(&mut self, audio: &[f32]) {
        for &x in audio {
            self.push(x);
        }
    }

    /// Offset of the tone from probe `tone` that reproduces the measured flank ratio.
    fn tone_offset_hz(&self, powers: &[f64], tone: usize, len: usize) -> f64 {
        let (lo, hi) = (powers[FLANK_LO + tone], powers[FLANK_HI + tone]);
        if lo <= 0.0 || hi <= 0.0 {
            return 0.0;
        }
        let leak = |d: f64| hann_leakage(d, len, self.sample_rate_hz).max(1e-300);
        let target = (hi / lo).ln();
        let mismatch = |d: f64| (leak(d - FLANK_HZ) / leak(d + FLANK_HZ)).ln() - target;
        let (mut a, mut b) = (-MAX_OFFSET_HZ, MAX_OFFSET_HZ);
        if mismatch(a) >= 0.0 {
            return a;
        }
        if mismatch(b) <= 0.0 {
            return b;
        }
        for _ in 0..48 {
            let m = 0.5 * (a + b);
            if mismatch(m) < 0.0 {
                a = m;
            } else {
                b = m;
            }
        }
        0.5 * (a + b)
    }

    pub fn detect(&self) -> Option<CtcssDetection> {
        if self.blocks == 0 {
            return None;
        }
        let powers: Vec<f64> = self
            .probes
            .iter()
            .map(|p| p.acc / self.blocks as f64)
            .collect();
        let len = self.window.len();
        let secs = self.observed_secs();
        let mut sorted: Vec<f64> = self
            .probes
            .iter()
            .zip(&powers)
            .filter(|(p, _)| p.kind != ProbeKind::Flank)
            .map(|(_, &pw)| pw)
            .collect();
        sorted.sort_by(f64::total_cmp);
        let median = sorted[sorted.len() / 2];

        let (best_idx, best) = powers[..TONES]
            .iter()
            .copied()
            .enumerate()
            .max_by(|a, b| a.1.total_cmp(&b.1))?;
        if best <= 0.0 {
            return None;
        }
        let best_hz = self.probes[best_idx].hz;
        let floor = median.max(best * 1e-9);

        // A real PL encoder never radiates the 60 Hz fundamental or its 120 Hz harmonic, so a
        // tone sitting on a mains harmonic alongside either one is a drifted hum comb.
        let strong = floor * 10f64.powf(MIN_OVER_MEDIAN_DB / 10.0);
        let on_harmonic = MAINS_HUM_HZ
            .iter()
            .any(|&h| (f64::from(h) - best_hz).abs() <= best_hz * TONE_TOLERANCE);
        let comb = self
            .probes
            .iter()
            .zip(&powers)
            .any(|(p, &pw)| p.kind == ProbeKind::Hum && p.hz <= 2.0 * MAINS_HZ && pw >= strong);
        if on_harmonic && comb {
            return None;
        }

        let tone_hz = best_hz + self.tone_offset_hz(&powers, best_idx, len);
        let leak = |hz: f64| hann_leakage(hz - tone_hz, len, self.sample_rate_hz);
        let amplitude = best / leak(best_hz).max(1e-12);

        // Tones inside the Hann mainlobe (±2 bins) are not independently resolvable; their share
        // is the fitted tone's leakage, and the flank estimate already placed the tone.
        let mainlobe_hz = 2.0 * self.sample_rate_hz / len as f64;
        let mut rival = floor;
        let mut hum = floor;
        for (i, (p, &pw)) in self.probes.iter().zip(&powers).enumerate() {
            if i == best_idx
                || matches!(p.kind, ProbeKind::Midpoint | ProbeKind::Flank)
                || (p.kind == ProbeKind::Tone && (p.hz - tone_hz).abs() < mainlobe_hz)
            {
                continue;
            }
            // A line between two probes lands in whichever bin sits closer to it.
            if p.kind == ProbeKind::Hum && pw >= best {
                return None;
            }
            let residual = pw - amplitude * leak(p.hz);
            match p.kind {
                ProbeKind::Tone => rival = rival.max(residual),
                ProbeKind::Hum => hum = hum.max(residual),
                ProbeKind::Midpoint | ProbeKind::Flank => {}
            }
        }

        let db = |r: f64| 10.0 * (best / r).log10();
        let (over_median, over_rival, over_hum) = (db(floor), db(rival), db(hum));
        if over_median < MIN_OVER_MEDIAN_DB
            || over_rival < MIN_OVER_RIVAL_DB
            || over_hum < MIN_OVER_HUM_DB
        {
            return None;
        }
        let margin = [
            over_median - MIN_OVER_MEDIAN_DB,
            over_rival - MIN_OVER_RIVAL_DB,
            over_hum - MIN_OVER_HUM_DB,
        ]
        .into_iter()
        .fold(f64::INFINITY, f64::min);
        let strength = (margin / CONFIDENCE_SPAN_DB).clamp(0.0, 1.0);
        let duration = (secs / FULL_CONFIDENCE_SECS).clamp(0.0, 1.0);
        Some(CtcssDetection {
            hz: best_hz as f32,
            confidence: (0.5 + 0.5 * strength * duration) as f32,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const FS: u32 = 16_000;

    struct Lcg(u64);

    impl Lcg {
        fn uniform(&mut self) -> f64 {
            self.0 = self
                .0
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            ((self.0 >> 11) as f64 + 0.5) / (1u64 << 53) as f64
        }

        fn gaussian(&mut self) -> f64 {
            let (u1, u2) = (self.uniform(), self.uniform());
            (-2.0 * u1.ln()).sqrt() * (TAU * u2).cos()
        }
    }

    fn synth(secs: f64, seed: u64, f: impl Fn(f64, &mut Lcg) -> f64) -> Vec<f32> {
        let mut rng = Lcg(seed);
        (0..(secs * f64::from(FS)) as usize)
            .map(|i| f(i as f64 / f64::from(FS), &mut rng) as f32)
            .collect()
    }

    fn sine(hz: f64, t: f64) -> f64 {
        (TAU * hz * t).sin()
    }

    fn speech_band(t: f64) -> f64 {
        let syllable = 0.5 - 0.5 * (TAU * 3.7 * t).cos();
        syllable * (0.5 * sine(1_000.0, t) + 0.3 * sine(650.0, t) + 0.2 * sine(2_300.0, t))
    }

    fn detect(audio: &[f32]) -> Option<CtcssDetection> {
        let mut d = CtcssDetector::new(FS);
        d.extend(audio);
        d.detect()
    }

    #[test]
    fn tone_table_is_the_eia_603_set() {
        assert_eq!(CTCSS_TONES_HZ.len(), 50);
        assert!(CTCSS_TONES_HZ.windows(2).all(|w| w[0] < w[1]));
        assert!(CTCSS_TONES_HZ.contains(&162.2));
        assert_eq!((CTCSS_TONES_HZ[0], CTCSS_TONES_HZ[49]), (67.0, 254.1));
    }

    #[test]
    fn detects_pl_tones_under_speech_and_noise() {
        for (k, &hz) in [67.0, 100.0, 141.3, 162.2, 250.3].iter().enumerate() {
            for secs in [0.5, 2.0] {
                let audio = synth(secs, 11 + k as u64, |t, rng| {
                    0.12 * sine(hz, t) + speech_band(t) + 0.08 * rng.gaussian() + 0.05
                });
                let hit = detect(&audio).unwrap_or_else(|| panic!("{hz} Hz over {secs}s missed"));
                assert_eq!(hit.hz, hz as f32);
                assert!((0.5..=1.0).contains(&hit.confidence), "{hit:?}");
                if secs >= 1.0 {
                    assert!(hit.confidence > 0.8, "{hz}: {hit:?}");
                }
            }
        }
    }

    #[test]
    fn resolves_adjacent_tones_and_tone_beside_hum() {
        for hz in [159.8, 69.3, 118.8, 179.9, 241.8] {
            let audio = synth(2.0, 5, |t, rng| 0.1 * sine(hz, t) + 0.02 * rng.gaussian());
            assert_eq!(detect(&audio).map(|d| d.hz), Some(hz as f32), "{hz}");
        }
    }

    #[test]
    fn rejects_speech_noise_and_mains_hum() {
        for secs in [0.3, 1.0, 4.0] {
            assert_eq!(detect(&synth(secs, 1, |t, _| speech_band(t))), None);
            for seed in 0..8 {
                let noise = synth(secs, seed, |_, rng| 0.3 * rng.gaussian());
                assert_eq!(detect(&noise), None, "noise seed {seed} {secs}s");
            }
            for hz in MAINS_HUM_HZ {
                let hum = synth(secs, 2, |t, rng| {
                    0.2 * sine(f64::from(hz), t) + speech_band(t) + 0.01 * rng.gaussian()
                });
                assert_eq!(detect(&hum), None, "{hz} Hz hum {secs}s");
            }
            let harmonics = synth(secs, 3, |t, _| {
                0.2 * sine(60.0, t) + 0.1 * sine(120.0, t) + 0.08 * sine(180.0, t)
            });
            assert_eq!(detect(&harmonics), None, "60 Hz harmonic stack {secs}s");
        }
    }

    #[test]
    fn needs_half_a_second_and_resets_cleanly() {
        let tone = synth(1.0, 4, |t, _| 0.1 * sine(100.0, t));
        let mut d = CtcssDetector::new(FS);
        d.extend(&tone[..7_999]);
        assert_eq!(d.detect(), None, "one sample short of a block");
        d.extend(&tone[7_999..8_000]);
        assert_eq!(d.detect().map(|x| x.hz), Some(100.0));
        d.extend(&tone[8_000..]);
        assert_eq!(d.detect().map(|x| x.hz), Some(100.0));
        d.reset();
        assert_eq!(d.observed_secs(), 0.0);
        assert_eq!(d.detect(), None);
        d.extend(&synth(1.0, 5, |t, _| 0.1 * sine(203.5, t)));
        assert_eq!(d.detect().map(|x| x.hz), Some(203.5));
    }

    #[test]
    fn detects_tones_drifted_to_the_eia_tolerance_over_long_clips() {
        for (k, &hz) in [67.0, 162.2, 254.1].iter().enumerate() {
            for drift in [-0.004, 0.004] {
                let actual = hz * (1.0 + drift);
                for secs in [1.0, 5.0, 10.0] {
                    let audio = synth(secs, 70 + k as u64, |t, rng| {
                        0.12 * sine(actual, t) + speech_band(t) + 0.08 * rng.gaussian()
                    });
                    let hit = detect(&audio)
                        .unwrap_or_else(|| panic!("{hz} Hz drifted to {actual} over {secs}s"));
                    assert_eq!(hit.hz, hz as f32, "{actual} over {secs}s");
                    assert!(hit.confidence > 0.8, "{actual} {secs}s: {hit:?}");
                }
            }
        }
    }

    #[test]
    fn reverse_burst_phase_flip_still_detects() {
        for (hz, flip_at, secs) in [(67.0, 1.37, 3.0), (162.2, 0.61, 1.2), (254.1, 4.2, 4.4)] {
            let audio = synth(secs, 9, |t, rng| {
                let sign = if t < flip_at { 1.0 } else { -1.0 };
                sign * 0.1 * sine(hz, t) + 0.02 * rng.gaussian()
            });
            assert_eq!(detect(&audio).map(|d| d.hz), Some(hz as f32), "{hz}");
        }
    }

    #[test]
    fn high_tone_survives_hum_16_db_down() {
        let hum = 0.1 * 10f64.powf(-16.0 / 20.0);
        for secs in [1.0, 4.0] {
            let audio = synth(secs, 12, |t, rng| {
                0.1 * sine(254.1, t) + hum * sine(60.0, t) + 0.01 * rng.gaussian()
            });
            assert_eq!(detect(&audio).map(|d| d.hz), Some(254.1), "{secs}s");
        }
    }

    #[test]
    fn drifted_mains_comb_never_reads_as_179_9() {
        let mains = 59.96;
        for (a1, a2, a3) in [
            (0.2, 0.1, 0.08),
            (0.02, 0.03, 0.2),
            (0.01, 0.005, 0.2),
            (0.005, 0.01, 0.2),
        ] {
            for secs in [0.5, 1.0, 4.0] {
                let comb = synth(secs, 3, |t, rng| {
                    a1 * sine(mains, t)
                        + a2 * sine(2.0 * mains, t)
                        + a3 * sine(3.0 * mains, t)
                        + 0.005 * rng.gaussian()
                });
                assert_eq!(detect(&comb), None, "{a1}/{a2}/{a3} over {secs}s");
            }
        }
        let tone = synth(2.0, 3, |t, rng| {
            0.1 * sine(179.9, t) + 0.005 * rng.gaussian()
        });
        assert_eq!(detect(&tone).map(|d| d.hz), Some(179.9));
    }

    #[test]
    fn two_simultaneous_tones_are_ambiguous() {
        let audio = synth(2.0, 6, |t, _| 0.1 * sine(100.0, t) + 0.09 * sine(146.2, t));
        assert_eq!(detect(&audio), None);
    }
}
