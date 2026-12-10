use anyhow::ensure;

use crate::Complex32;
use crate::channelizer::kaiser_lowpass;
use crate::demod::FirDecimator;

/// Stopband attenuation every rational resampler is designed for; the acceptance floor is 60 dB.
const STOPBAND_DB: f64 = 75.0;
const MAX_TAPS: usize = 16_383;

/// Greatest common divisor for rational rate reduction.
pub fn gcd_u32(mut a: u32, mut b: u32) -> u32 {
    while b != 0 {
        let r = a % b;
        a = b;
        b = r;
    }
    a
}

/// Odd Kaiser length reaching [`STOPBAND_DB`] across a `transition_hz` wide band at `rate_hz`.
fn kaiser_len(transition_hz: f64, rate_hz: f64) -> usize {
    let n = ((STOPBAND_DB - 7.95) * rate_hz / (2.285 * std::f64::consts::TAU * transition_hz))
        .ceil() as usize
        + 1;
    n | 1
}

/// Streaming rational resampler (`interp / decim`) for complex IQ streams.
///
/// Allows non-integer-multiple SDR sample rates such as `2.0 MS/s` and `2.048 MS/s` to feed every
/// voice, WFM, Listen Live and contract decoder pipeline. `cutoff_hz` is the -6 dB edge. Every
/// input frequency that would fold into `±cutoff_hz` at the output rate is attenuated by at least
/// [`STOPBAND_DB`]: an integer FIR pre-decimator brings the input down to an intermediate rate,
/// then a polyphase stage designed for that rate's alias edges finishes the conversion. The split
/// is chosen per rate pair to minimise multiply-accumulates per second.
#[derive(Debug, Clone)]
pub struct RationalResampler {
    stage1: Option<FirDecimator<Complex32>>,
    stage1_out: Vec<Complex32>,
    interp: usize,
    decim: usize,
    taps_per_phase: usize,
    /// Polyphase filter bank laid out as `phases[p][k]` for phase `p in 0..interp`.
    phases: Vec<Vec<f32>>,
    history: Vec<Complex32>,
    phase: usize,
    skip: usize,
}

struct Plan {
    pre_decim: usize,
    stage1_taps: usize,
    stage1_cutoff_hz: f64,
    interp: usize,
    decim: usize,
    stage2_taps: usize,
}

fn plan(
    input_rate_hz: u32,
    output_rate_hz: u32,
    cutoff_hz: f64,
    transition_hz: f64,
) -> Option<Plan> {
    let input = f64::from(input_rate_hz);
    let output = f64::from(output_rate_hz);
    let stop_hz = cutoff_hz + transition_hz / 2.0;
    let mut best: Option<(f64, Plan)> = None;
    for pre_decim in 1..=(input_rate_hz / output_rate_hz).max(1) {
        if !input_rate_hz.is_multiple_of(pre_decim) {
            continue;
        }
        let mid_rate = input_rate_hz / pre_decim;
        let g = gcd_u32(mid_rate, output_rate_hz);
        let (interp, decim) = ((output_rate_hz / g) as usize, (mid_rate / g) as usize);
        if interp > 256 {
            continue;
        }
        let mid = f64::from(mid_rate);
        let (stage1_taps, stage1_cutoff_hz) = if pre_decim == 1 {
            (0, 0.0)
        } else {
            // Anything that folds into the second stage's band ±stop_hz must be gone first.
            let width = mid - 2.0 * stop_hz;
            if width <= 0.0 {
                continue;
            }
            (kaiser_len(width, input), mid / 2.0)
        };
        let stage2_taps = kaiser_len(transition_hz, mid * interp as f64);
        if stage1_taps > MAX_TAPS || stage2_taps > MAX_TAPS * interp.max(1) {
            continue;
        }
        let cost = stage1_taps as f64 * mid + stage2_taps as f64 / interp as f64 * output;
        if best.as_ref().is_none_or(|(c, _)| cost < *c) {
            best = Some((
                cost,
                Plan {
                    pre_decim: pre_decim as usize,
                    stage1_taps,
                    stage1_cutoff_hz,
                    interp,
                    decim,
                    stage2_taps,
                },
            ));
        }
    }
    best.map(|(_, p)| p)
}

impl RationalResampler {
    /// Builds a streaming resampler converting `input_rate_hz` to `output_rate_hz` with its -6 dB
    /// low-pass edge at `cutoff_hz`.
    pub fn new(input_rate_hz: u32, output_rate_hz: u32, cutoff_hz: f64) -> anyhow::Result<Self> {
        ensure!(
            input_rate_hz > 0 && output_rate_hz > 0,
            "resampler rates must be non-zero ({input_rate_hz} -> {output_rate_hz})"
        );
        let output = f64::from(output_rate_hz);
        let fc = cutoff_hz.clamp(500.0, 0.45 * f64::from(input_rate_hz.min(output_rate_hz)));
        // The stopband must start before `output - fc`, where a blocker folds into the channel.
        let transition_hz = fc.min(output - 2.0 * fc);
        let plan = plan(input_rate_hz, output_rate_hz, fc, transition_hz).ok_or_else(|| {
            anyhow::anyhow!("no rational resampler for {input_rate_hz} -> {output_rate_hz}")
        })?;
        let mid_rate = f64::from(input_rate_hz) / plan.pre_decim as f64;
        let stage1 = (plan.pre_decim > 1).then(|| {
            let taps = kaiser_lowpass(
                plan.stage1_taps,
                plan.stage1_cutoff_hz,
                f64::from(input_rate_hz),
                STOPBAND_DB,
            );
            FirDecimator::new(taps.into_iter().map(|t| t as f32).collect(), plan.pre_decim)
        });
        let interp = plan.interp;
        let taps_per_phase = plan.stage2_taps.div_ceil(interp);
        let total_taps = taps_per_phase * interp;
        let proto = kaiser_lowpass(total_taps, fc, mid_rate * interp as f64, STOPBAND_DB);
        let mut phases = vec![vec![0.0f32; taps_per_phase]; interp];
        for (idx, &v) in proto.iter().enumerate() {
            phases[idx % interp][idx / interp] = (v * interp as f64) as f32;
        }
        Ok(Self {
            stage1,
            stage1_out: Vec::new(),
            interp,
            decim: plan.decim,
            taps_per_phase,
            phases,
            history: vec![Complex32::default(); taps_per_phase - 1],
            phase: 0,
            skip: 0,
        })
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
        match &mut self.stage1 {
            Some(stage1) => {
                self.stage1_out.clear();
                stage1.process(input, &mut self.stage1_out);
                self.history.extend_from_slice(&self.stage1_out);
            }
            None => self.history.extend_from_slice(input),
        }
        let hist_len = self.taps_per_phase - 1;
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
    use std::f64::consts::TAU;

    use super::*;

    fn tone(rate: u32, freq_hz: f64, n: usize) -> Vec<Complex32> {
        (0..n)
            .map(|i| {
                let ph = TAU * freq_hz * i as f64 / f64::from(rate);
                Complex32::new(ph.cos() as f32, ph.sin() as f32)
            })
            .collect()
    }

    fn settled_power(out: &[Complex32]) -> f64 {
        let settled = &out[out.len() / 4..out.len() * 3 / 4];
        settled.iter().map(|s| f64::from(s.norm_sqr())).sum::<f64>() / settled.len() as f64
    }

    #[test]
    fn resamples_2m_and_2m048_to_48k_and_240k_preserving_tone() {
        for (in_rate, out_rate, tone_hz) in [
            (2_000_000u32, 48_000u32, 1_500.0f64),
            (2_048_000u32, 48_000u32, 1_500.0f64),
            (2_000_000u32, 240_000u32, 19_000.0f64),
            (2_048_000u32, 240_000u32, 19_000.0f64),
        ] {
            let input = tone(in_rate, tone_hz, in_rate as usize / 10);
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

    #[test]
    fn every_input_that_folds_into_the_channel_is_60_db_down() {
        for (in_rate, out_rate, cutoff) in [
            (2_000_000u32, 48_000u32, 6_250.0f64),
            (2_048_000, 48_000, 6_250.0),
            (2_000_000, 240_000, 107_500.0),
            (2_048_000, 240_000, 107_500.0),
        ] {
            let n = in_rate as usize / 5;
            let mut rs = RationalResampler::new(in_rate, out_rate, cutoff).unwrap();
            let reference = settled_power(&rs.process(&tone(in_rate, cutoff * 0.25, n)));
            let out = f64::from(out_rate);
            // Probe the alias edge and every image of the channel up to the input's Nyquist.
            let mut probes = vec![out - cutoff, out - cutoff * 0.25];
            let mut k = 1.0;
            while k * out + cutoff < f64::from(in_rate) / 2.0 {
                probes.extend([
                    k * out - cutoff * 0.9,
                    k * out + cutoff * 0.9,
                    k * out + 731.0,
                ]);
                k += 1.0;
            }
            for f in probes {
                for sign in [1.0, -1.0] {
                    let mut rs = RationalResampler::new(in_rate, out_rate, cutoff).unwrap();
                    let leak = settled_power(&rs.process(&tone(in_rate, sign * f, n)));
                    let rejection = 10.0 * (reference / leak.max(1e-30)).log10();
                    assert!(
                        rejection >= 60.0,
                        "{in_rate}->{out_rate} cutoff {cutoff}: {:+.0} Hz only {rejection:.1} dB down",
                        sign * f
                    );
                }
            }
        }
    }
}
