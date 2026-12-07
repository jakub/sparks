use anyhow::{Context, bail};
use sparks_dsp::{
    ChannelizerConfig, Complex32, NcoFirChannelizer, SquelchConfig, SquelchGate, am_demod,
    encode_wav_16k, nfm_demod,
};
use sparks_proto::pb;

const BASEBAND_RATE_HZ: u32 = sparks_dsp::BASEBAND_RATE_HZ;
const CHANNELIZE_BLOCK_BYTES: usize = 1 << 20;
const DEFAULT_PRE_ROLL_MS: u32 = 250;
const MAX_CLIP_MS: u32 = 10_000;
const RETAINED_BASEBAND_SECS: u64 = 15;

pub fn demodulate(baseband: &[Complex32], mode: pb::DemodMode) -> anyhow::Result<Vec<f32>> {
    match mode {
        pb::DemodMode::Am => Ok(am_demod(baseband)),
        pb::DemodMode::Nfm => Ok(nfm_demod(baseband, &mut Complex32::default())),
        other => bail!("demod mode {} has no voice path", other.as_str_name()),
    }
}

fn channelize(cu8: &[u8], channelizer: &mut NcoFirChannelizer, out: &mut Vec<Complex32>) {
    for block in cu8.chunks(CHANNELIZE_BLOCK_BYTES) {
        out.extend(channelizer.process_cu8(&block[..block.len() & !1]));
    }
}

/// Mixes a channel at `offset_hz` to baseband, demodulates it, and returns a 16 kHz WAV.
pub fn channel_wav(
    cu8: &[u8],
    sample_rate_hz: u32,
    offset_hz: f64,
    mode: pb::DemodMode,
) -> anyhow::Result<Vec<u8>> {
    let mut channelizer = NcoFirChannelizer::new(ChannelizerConfig::new(sample_rate_hz, offset_hz))
        .context("build channelizer")?;
    let mut baseband =
        Vec::with_capacity(cu8.len() / 2 / (sample_rate_hz / BASEBAND_RATE_HZ) as usize + 1);
    channelize(cu8, &mut channelizer, &mut baseband);
    encode_wav_16k(&demodulate(&baseband, mode)?)
}

#[derive(Debug, Clone, PartialEq)]
pub struct TapClip {
    pub start_sample: u64,
    pub end_sample: u64,
    pub peak_snr_db: f32,
    pub audio: Vec<f32>,
}

/// Continuous per-tap pipeline: NCO channelizer, SNR squelch, and clip demodulation. Baseband is
/// retained long enough to cut a finished clip out of it, including pre-roll.
pub struct SquelchTap {
    spec: pb::TapSpec,
    mode: pb::DemodMode,
    channelizer: NcoFirChannelizer,
    gate: SquelchGate,
    pre_roll_samples: u64,
    baseband: Vec<Complex32>,
    origin: u64,
}

impl SquelchTap {
    pub fn new(
        spec: pb::TapSpec,
        center_freq_hz: u64,
        sample_rate_hz: u32,
    ) -> anyhow::Result<Self> {
        let mode = spec.mode();
        if !matches!(mode, pb::DemodMode::Am | pb::DemodMode::Nfm) {
            bail!(
                "tap '{}' mode {} has no voice path",
                spec.tap_id,
                mode.as_str_name()
            );
        }
        let offset_hz = spec.freq_hz as f64 - center_freq_hz as f64;
        let channelizer = NcoFirChannelizer::new(ChannelizerConfig::new(sample_rate_hz, offset_hz))
            .context("build channelizer")?;
        let defaults = SquelchConfig::default();
        let config = SquelchConfig {
            open_snr_db: if spec.squelch_snr_db > 0.0 {
                spec.squelch_snr_db
            } else {
                defaults.open_snr_db
            },
            hang_ms: if spec.hang_time_ms > 0 {
                spec.hang_time_ms
            } else {
                defaults.hang_ms
            },
            max_clip_ms: MAX_CLIP_MS,
            ..defaults
        };
        let pre_roll_ms = if spec.pre_roll_ms > 0 {
            spec.pre_roll_ms
        } else {
            DEFAULT_PRE_ROLL_MS
        };
        Ok(Self {
            pre_roll_samples: u64::from(pre_roll_ms) * u64::from(BASEBAND_RATE_HZ) / 1000,
            gate: SquelchGate::new(config, BASEBAND_RATE_HZ),
            spec,
            mode,
            channelizer,
            baseband: Vec::new(),
            origin: 0,
        })
    }

    pub fn spec(&self) -> &pb::TapSpec {
        &self.spec
    }

    #[cfg(test)]
    pub fn is_open(&self) -> bool {
        self.gate.is_open()
    }

    pub fn baseband_position(&self) -> u64 {
        self.origin + self.baseband.len() as u64
    }

    pub fn feed(&mut self, cu8: &[u8]) -> Vec<TapClip> {
        let mut fresh = Vec::new();
        channelize(cu8, &mut self.channelizer, &mut fresh);
        let segments = self.gate.process(&fresh);
        self.baseband.extend_from_slice(&fresh);

        let end_of_data = self.baseband_position();
        let clips = segments
            .into_iter()
            .filter_map(|segment| {
                let start = segment
                    .start_sample
                    .saturating_sub(self.pre_roll_samples)
                    .max(self.origin);
                let end = segment.end_sample.min(end_of_data);
                if end <= start {
                    return None;
                }
                let slice =
                    &self.baseband[(start - self.origin) as usize..(end - self.origin) as usize];
                let audio = demodulate(slice, self.mode).ok()?;
                Some(TapClip {
                    start_sample: start,
                    end_sample: end,
                    peak_snr_db: segment.peak_snr_db,
                    audio,
                })
            })
            .collect();

        let keep = (RETAINED_BASEBAND_SECS * u64::from(BASEBAND_RATE_HZ)) as usize;
        if self.baseband.len() > keep {
            let excess = self.baseband.len() - keep;
            self.baseband.drain(..excess);
            self.origin += excess as u64;
        }
        clips
    }
}

#[cfg(test)]
mod tests {
    use sparks_dsp::{AudioSource, VirtualIq};

    use super::*;

    const RATE: u32 = 960_000;
    const CENTER: u64 = 146_000_000;

    fn spec(freq_hz: u64, mode: pb::DemodMode) -> pb::TapSpec {
        pb::TapSpec {
            tap_id: "t1".into(),
            freq_hz,
            mode: mode as i32,
            ..Default::default()
        }
    }

    fn silence(seed: u64, secs: f64) -> Vec<u8> {
        VirtualIq::new(RATE, seed)
            .noise_floor_dbfs(-55.0)
            .next_cu8((f64::from(RATE) * secs) as usize)
    }

    fn burst(seed: u64, secs: f64) -> Vec<u8> {
        VirtualIq::new(RATE, seed)
            .noise_floor_dbfs(-55.0)
            .nfm(100_000.0, -25.0, 3_000.0, AudioSource::VoiceLike)
            .next_cu8((f64::from(RATE) * secs) as usize)
    }

    #[test]
    fn squelch_tap_cuts_a_clip_across_feed_boundaries() {
        let mut tap =
            SquelchTap::new(spec(CENTER + 100_000, pb::DemodMode::Nfm), CENTER, RATE).unwrap();
        let mut clips = tap.feed(&silence(1, 1.0));
        assert!(clips.is_empty());
        clips.extend(tap.feed(&burst(2, 0.8)));
        clips.extend(tap.feed(&silence(3, 1.5)));
        clips.extend(tap.feed(&silence(4, 0.5)));

        assert_eq!(clips.len(), 1, "{clips:?}");
        let clip = &clips[0];
        assert!(clip.peak_snr_db > 15.0, "{}", clip.peak_snr_db);
        let secs = (clip.end_sample - clip.start_sample) as f64 / f64::from(BASEBAND_RATE_HZ);
        assert!((0.7..1.6).contains(&secs), "clip {secs}s");
        assert!(!clip.audio.is_empty());
        assert!(clip.audio.iter().any(|s| s.abs() > 0.05));
        assert!(!tap.is_open());
    }

    #[test]
    fn quiet_channel_never_opens() {
        let mut tap =
            SquelchTap::new(spec(CENTER + 100_000, pb::DemodMode::Nfm), CENTER, RATE).unwrap();
        for seed in 0..4 {
            assert!(tap.feed(&silence(seed, 1.0)).is_empty());
        }
    }

    #[test]
    fn non_voice_modes_are_refused() {
        assert!(SquelchTap::new(spec(CENTER, pb::DemodMode::RawIq), CENTER, RATE).is_err());
        assert!(SquelchTap::new(spec(CENTER, pb::DemodMode::WfmMpx), CENTER, RATE).is_err());
    }

    #[test]
    fn channel_wav_decodes_modulated_tone() {
        let cu8 = VirtualIq::new(RATE, 9)
            .noise_floor_dbfs(-55.0)
            .am(
                -150_000.0,
                -25.0,
                0.8,
                AudioSource::Tone { freq_hz: 1_000.0 },
            )
            .next_cu8(RATE as usize / 2);
        let wav = channel_wav(&cu8, RATE, -150_000.0, pb::DemodMode::Am).unwrap();
        let reader = hound::WavReader::new(std::io::Cursor::new(wav)).unwrap();
        assert_eq!(reader.spec().sample_rate, 16_000);
        let samples: Vec<i16> = reader.into_samples().map(Result::unwrap).collect();
        assert!(samples.len() > 7_000);
        assert!(samples.iter().any(|s| s.unsigned_abs() > 10_000));
    }
}
