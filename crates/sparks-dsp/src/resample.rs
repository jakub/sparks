use std::f64::consts::TAU;

use anyhow::ensure;

use crate::Complex32;

/// Greatest common divisor for rational rate reduction.
pub fn gcd_u32(mut a: u32, mut b: u32) -> u32 {
    while b != 0 {
        let r = a % b;
        a = b;
        b = r;
    }
    a
}

/// Streaming polyphase rational resampler (`interp / decim`) for complex IQ streams.
///
/// Allows non-integer-multiple SDR sample rates such as `2.0 MS/s` (`125:3` to `48 kHz`, `25:3` to
/// `240 kHz`) and `2.048 MS/s` (`128:3` to `48 kHz`, `128:15` to `240 kHz`) to feed every voice,
/// WFM, Listen Live, and contract decoder pipeline cleanly.
#[derive(Debug, Clone)]
pub struct RationalResampler {
    interp: usize,
    decim: usize,
    taps_per_phase: usize,
    /// Polyphase filter bank laid out as `phases[p][k]` for phase `p in 0..interp`.
    phases: Vec<Vec<f32>>,
    history: Vec<Complex32>,
    phase: usize,
    skip: usize,
}

impl RationalResampler {
    /// Builds a streaming resampler converting `input_rate_hz` to `output_rate_hz` with low-pass
    /// anti-alias cutoff `cutoff_hz`.
    pub fn new(input_rate_hz: u32, output_rate_hz: u32, cutoff_hz: f64) -> anyhow::Result<Self> {
        ensure!(
            input_rate_hz > 0 && output_rate_hz > 0,
            "resampler rates must be non-zero ({input_rate_hz} -> {output_rate_hz})"
        );
        let g = gcd_u32(input_rate_hz, output_rate_hz);
        let interp = (output_rate_hz / g) as usize;
        let decim = (input_rate_hz / g) as usize;
        ensure!(
            interp <= 256,
            "rational interpolation factor {interp} ({input_rate_hz} -> {output_rate_hz}) too large"
        );
        let max_cutoff = 0.45 * f64::from(input_rate_hz.min(output_rate_hz));
        let fc = cutoff_hz.clamp(500.0, max_cutoff);
        let proto_rate = f64::from(input_rate_hz) * interp as f64;
        // Choose ~16 taps per polyphase branch (clamped for small/large ratios) for >60 dB stopband.
        let taps_per_phase = ((decim * 2 / interp).clamp(15, 31)) | 1;
        let total_taps = taps_per_phase * interp;
        let mid = (total_taps - 1) as f64 / 2.0;
        let norm_fc = fc / proto_rate;

        let mut proto = Vec::with_capacity(total_taps);
        let mut dc_sum = 0.0f64;
        for i in 0..total_taps {
            let x = i as f64 - mid;
            let sinc = if x.abs() < 1e-12 {
                2.0 * norm_fc
            } else {
                (TAU * norm_fc * x).sin() / (std::f64::consts::PI * x)
            };
            // Blackman window for strong alias rejection (>65 dB).
            let t = i as f64 / (total_taps - 1) as f64;
            let w = 0.42 - 0.5 * (TAU * t).cos() + 0.08 * (2.0 * TAU * t).cos();
            let v = sinc * w;
            proto.push(v);
            dc_sum += v;
        }
        // Scale by `interp` so unit DC gain is preserved after polyphase decimation.
        let scale = if dc_sum.abs() > 1e-12 {
            interp as f64 / dc_sum
        } else {
            1.0
        };
        let mut phases = vec![vec![0.0f32; taps_per_phase]; interp];
        for (idx, &v) in proto.iter().enumerate() {
            let p = idx % interp;
            let k = idx / interp;
            phases[p][k] = (v * scale) as f32;
        }
        Ok(Self {
            interp,
            decim,
            taps_per_phase,
            phases,
            history: vec![Complex32::default(); taps_per_phase - 1],
            phase: 0,
            skip: 0,
        })
    }

    pub fn ratio(&self) -> (usize, usize) {
        (self.interp, self.decim)
    }

    pub fn process(&mut self, input: &[Complex32]) -> Vec<Complex32> {
        let mut out = Vec::with_capacity(input.len() * self.interp / self.decim + 2);
        self.process_into(input, &mut out);
        out
    }

    pub fn process_into(&mut self, input: &[Complex32], out: &mut Vec<Complex32>) {
        if input.is_empty() {
            return;
        }
        let hist_len = self.taps_per_phase - 1;
        self.history.extend_from_slice(input);
        let mut pos = hist_len + self.skip;
        while pos < self.history.len() {
            let taps = &self.phases[self.phase];
            let mut acc_re = 0.0f32;
            let mut acc_im = 0.0f32;
            for (k, &h) in taps.iter().enumerate() {
                let s = self.history[pos - k];
                acc_re += s.re * h;
                acc_im += s.im * h;
            }
            out.push(Complex32::new(acc_re, acc_im));
            let next_phase = self.phase + self.decim;
            let advance = next_phase / self.interp;
            self.phase = next_phase % self.interp;
            pos += advance;
        }
        self.skip = pos.saturating_sub(self.history.len());
        let drop = self.history.len().saturating_sub(hist_len);
        self.history.drain(..drop);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resamples_2m_and_2m048_to_48k_and_240k_preserving_tone() {
        for (in_rate, out_rate, tone_hz) in [
            (2_000_000u32, 48_000u32, 1_500.0f64),
            (2_048_000u32, 48_000u32, 1_500.0f64),
            (2_000_000u32, 240_000u32, 19_000.0f64),
            (2_048_000u32, 240_000u32, 19_000.0f64),
        ] {
            let n = in_rate as usize / 10; // 100 ms
            let input: Vec<Complex32> = (0..n)
                .map(|i| {
                    let ph = TAU * tone_hz * i as f64 / f64::from(in_rate);
                    Complex32::new(ph.cos() as f32, ph.sin() as f32)
                })
                .collect();
            let mut rs =
                RationalResampler::new(in_rate, out_rate, f64::from(out_rate) * 0.35).unwrap();
            // Feed in irregular chunks to verify streaming phase continuity.
            let mut out = Vec::new();
            for chunk in input.chunks(7_777) {
                rs.process_into(chunk, &mut out);
            }
            let expected_len = out_rate as usize / 10;
            assert!(
                out.len().abs_diff(expected_len) <= 4,
                "{in_rate}->{out_rate}: got {} expected ~{expected_len}",
                out.len()
            );
            // Measure tone amplitude in the settled middle half.
            let settled = &out[out.len() / 4..out.len() * 3 / 4];
            let (mut re, mut im) = (0.0f64, 0.0f64);
            for (i, s) in settled.iter().enumerate() {
                let ph = -TAU * tone_hz * i as f64 / f64::from(out_rate);
                re += f64::from(s.re) * ph.cos() - f64::from(s.im) * ph.sin();
                im += f64::from(s.re) * ph.sin() + f64::from(s.im) * ph.cos();
            }
            let mag = (re * re + im * im).sqrt() / settled.len() as f64;
            assert!(
                (mag - 1.0).abs() < 0.05,
                "{in_rate}->{out_rate}: tone amplitude {mag:.3} != 1.0"
            );
        }
    }
}
