use anyhow::{Context, bail};
use sparks_dsp::{
    ChannelSpec, ChannelizerConfig, Complex32, CtcssDetection, EnergyPeak, NcoFirChannelizer,
    NfmDemodulator, OverlapSaveChannelizer, PsdSummary, SquelchConfig, SquelchGate, SquelchMode,
    SsbCwDemodulator, SsbMode, am_demod, detect_energy_peaks_with_floor, encode_wav_16k,
    is_dc_bin_freq,
};
use sparks_proto::pb;

use crate::control::usable_half_span_hz;

const BASEBAND_RATE_HZ: u32 = sparks_dsp::BASEBAND_RATE_HZ;
const CHANNELIZE_BLOCK_BYTES: usize = 1 << 20;
const DEFAULT_PRE_ROLL_MS: u32 = 250;
const MAX_CLIP_MS: u32 = 10_000;
const RETAINED_BASEBAND_SECS: u64 = 15;
/// Two-sided channel width matching the NCO path's 9 kHz one-sided cutoff.
const DEFAULT_CHANNEL_BW_HZ: f64 = 18_000.0;
const MAX_CHANNEL_BW_HZ: f64 = 30_000.0;
/// Symmetric pre-filter around an SSB/CW dial; the product detector selects the sideband.
const SSB_CHANNEL_BW_HZ: f64 = 8_000.0;
pub const MAX_DYNAMIC_TAPS: usize = 4;
pub const DYNAMIC_IDLE_PRUNE_MS: i64 = 60_000;
const DYNAMIC_THRESHOLD_DB: f32 = 12.0;
const DYNAMIC_RASTER_HZ: u64 = 2_500;
const DYNAMIC_DEFAULT_SPACING_HZ: u64 = 12_500;

/// Voice audio at 16 kHz plus, for NFM, the CTCSS tone measured over the whole input.
pub fn demodulate(
    baseband: &[Complex32],
    mode: pb::DemodMode,
) -> anyhow::Result<(Vec<f32>, Option<CtcssDetection>)> {
    demodulate_keyed(baseband, mode, 0, 0)
}

/// Like [`demodulate`], but CTCSS ignores the first `keyed_at` samples (squelch pre-roll) and
/// SSB/CW use the tap's `bw_hz` (0 picks the mode default).
fn demodulate_keyed(
    baseband: &[Complex32],
    mode: pb::DemodMode,
    keyed_at: usize,
    bw_hz: u32,
) -> anyhow::Result<(Vec<f32>, Option<CtcssDetection>)> {
    match mode {
        pb::DemodMode::Am => Ok((am_demod(baseband), None)),
        pb::DemodMode::Usb | pb::DemodMode::Lsb | pb::DemodMode::Cw => {
            let ssb = ssb_mode(mode).expect("ssb mode");
            Ok((SsbCwDemodulator::new(ssb, bw_hz).process(baseband), None))
        }
        pb::DemodMode::Nfm => {
            let (pre_roll, keyed) = baseband.split_at(keyed_at.min(baseband.len()));
            let mut demod = NfmDemodulator::with_ctcss();
            let mut audio = demod.process(pre_roll);
            demod.reset_ctcss();
            audio.extend(demod.process(keyed));
            Ok((audio, demod.ctcss()))
        }
        other => bail!("demod mode {} has no voice path", other.as_str_name()),
    }
}

fn snap_to_raster(freq_hz: u64) -> u64 {
    (freq_hz + DYNAMIC_RASTER_HZ / 2) / DYNAMIC_RASTER_HZ * DYNAMIC_RASTER_HZ
}

pub fn is_voice(mode: pb::DemodMode) -> bool {
    matches!(
        mode,
        pb::DemodMode::Am
            | pb::DemodMode::Nfm
            | pb::DemodMode::Usb
            | pb::DemodMode::Lsb
            | pb::DemodMode::Cw
    )
}

pub(crate) fn ssb_mode(mode: pb::DemodMode) -> Option<SsbMode> {
    match mode {
        pb::DemodMode::Usb => Some(SsbMode::Usb),
        pb::DemodMode::Lsb => Some(SsbMode::Lsb),
        pb::DemodMode::Cw => Some(SsbMode::Cw),
        _ => None,
    }
}

fn channelize(cu8: &[u8], channelizer: &mut NcoFirChannelizer, out: &mut Vec<Complex32>) {
    for block in cu8.chunks(CHANNELIZE_BLOCK_BYTES) {
        out.extend(channelizer.process_cu8(&block[..block.len() & !1]));
    }
}

/// Mixes a channel at `offset_hz` to baseband, demodulates it, and returns a 16 kHz WAV plus any
/// CTCSS tone.
pub fn channel_wav(
    cu8: &[u8],
    sample_rate_hz: u32,
    offset_hz: f64,
    mode: pb::DemodMode,
) -> anyhow::Result<(Vec<u8>, Option<CtcssDetection>)> {
    let mut channelizer = NcoFirChannelizer::new(ChannelizerConfig::new(sample_rate_hz, offset_hz))
        .context("build channelizer")?;
    let mut baseband =
        Vec::with_capacity(cu8.len() / 2 / (sample_rate_hz / BASEBAND_RATE_HZ) as usize + 1);
    channelize(cu8, &mut channelizer, &mut baseband);
    let (audio, ctcss) = demodulate(&baseband, mode)?;
    Ok((encode_wav_16k(&audio)?, ctcss))
}

#[derive(Debug, Clone, PartialEq)]
pub struct TapClip {
    pub start_sample: u64,
    pub end_sample: u64,
    pub peak_snr_db: f32,
    pub audio: Vec<f32>,
    pub ctcss: Option<CtcssDetection>,
}

/// A clip cut by a voice tap, plus how far (in baseband samples) its end lies behind the newest
/// baseband sample the tap has seen, for wall-clock stamping.
#[derive(Debug, Clone)]
pub struct FinishedClip {
    pub spec: pb::TapSpec,
    pub clip: TapClip,
    pub lag_samples: u64,
}

impl FinishedClip {
    /// `(start_ms, end_ms)` given the wall time of the newest fed sample.
    pub fn wall_span_ms(&self, newest_ms: i64) -> (i64, i64) {
        let ms = |s: u64| (s * 1000 / u64::from(BASEBAND_RATE_HZ)) as i64;
        let end = newest_ms - ms(self.lag_samples);
        (end - ms(self.clip.end_sample - self.clip.start_sample), end)
    }
}

/// Squelch gate plus retained baseband for one channel; cuts finished clips (with pre-roll) out
/// of whatever baseband the owning channelizer hands it.
struct ClipCutter {
    spec: pb::TapSpec,
    mode: pb::DemodMode,
    gate: SquelchGate,
    pre_roll_samples: u64,
    baseband: Vec<Complex32>,
    origin: u64,
}

impl ClipCutter {
    fn new(spec: pb::TapSpec) -> anyhow::Result<Self> {
        let mode = spec.mode();
        if !is_voice(mode) {
            bail!(
                "tap '{}' mode {} has no voice path",
                spec.tap_id,
                mode.as_str_name()
            );
        }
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
        let mut gate = SquelchGate::new(config, BASEBAND_RATE_HZ);
        match mode {
            pb::DemodMode::Nfm => gate.enable_nfm_quieting(channel_spec(&spec, 0).bw_hz),
            pb::DemodMode::Am => gate.enable_am_modulation(),
            pb::DemodMode::Usb | pb::DemodMode::Lsb | pb::DemodMode::Cw => {
                gate.set_mode(SquelchMode::SsbCw)
            }
            _ => {}
        }
        Ok(Self {
            pre_roll_samples: u64::from(pre_roll_ms) * u64::from(BASEBAND_RATE_HZ) / 1000,
            gate,
            spec,
            mode,
            baseband: Vec::new(),
            origin: 0,
        })
    }

    fn position(&self) -> u64 {
        self.origin + self.baseband.len() as u64
    }

    fn cut(&self, segment: &sparks_dsp::ClipSegment) -> Option<TapClip> {
        let start = segment
            .start_sample
            .saturating_sub(self.pre_roll_samples)
            .max(self.origin);
        let end = segment.end_sample.min(self.position());
        if end <= start {
            return None;
        }
        let slice = &self.baseband[(start - self.origin) as usize..(end - self.origin) as usize];
        let keyed_at = segment.start_sample.saturating_sub(start) as usize;
        let (audio, ctcss) = demodulate_keyed(slice, self.mode, keyed_at, self.spec.bw_hz).ok()?;
        Some(TapClip {
            start_sample: start,
            end_sample: end,
            peak_snr_db: segment.peak_snr_db,
            audio,
            ctcss,
        })
    }

    fn push(&mut self, fresh: &[Complex32]) -> Vec<TapClip> {
        let segments = self.gate.process(fresh);
        self.baseband.extend_from_slice(fresh);
        let clips = segments.iter().filter_map(|s| self.cut(s)).collect();
        let keep = (RETAINED_BASEBAND_SECS * u64::from(BASEBAND_RATE_HZ)) as usize;
        if self.baseband.len() > keep {
            let excess = self.baseband.len() - keep;
            self.baseband.drain(..excess);
            self.origin += excess as u64;
        }
        clips
    }

    fn flush(&mut self) -> Option<TapClip> {
        let segment = self.gate.flush()?;
        self.cut(&segment)
    }

    fn finished(&self, clip: TapClip) -> FinishedClip {
        FinishedClip {
            spec: self.spec.clone(),
            lag_samples: self.position().saturating_sub(clip.end_sample),
            clip,
        }
    }
}

/// Single-channel squelch tap on its own NCO + FIR channelizer.
pub struct SquelchTap {
    cutter: ClipCutter,
    channelizer: NcoFirChannelizer,
}

impl SquelchTap {
    pub fn new(
        spec: pb::TapSpec,
        center_freq_hz: u64,
        sample_rate_hz: u32,
    ) -> anyhow::Result<Self> {
        let offset_hz = spec.freq_hz as f64 - center_freq_hz as f64;
        let config = ChannelizerConfig {
            cutoff_hz: channel_spec(&spec, center_freq_hz).bw_hz / 2.0,
            ..ChannelizerConfig::new(sample_rate_hz, offset_hz)
        };
        let cutter = ClipCutter::new(spec)?;
        let channelizer = NcoFirChannelizer::new(config).context("build channelizer")?;
        Ok(Self {
            cutter,
            channelizer,
        })
    }

    #[cfg(test)]
    pub fn is_open(&self) -> bool {
        self.cutter.gate.is_open()
    }

    pub fn feed(&mut self, cu8: &[u8]) -> Vec<TapClip> {
        let mut fresh = Vec::new();
        channelize(cu8, &mut self.channelizer, &mut fresh);
        self.cutter.push(&fresh)
    }

    fn feed_finished(&mut self, cu8: &[u8]) -> Vec<FinishedClip> {
        let clips = self.feed(cu8);
        clips.into_iter().map(|c| self.cutter.finished(c)).collect()
    }

    fn flush(&mut self) -> Vec<FinishedClip> {
        let clip = self.cutter.flush();
        clip.into_iter().map(|c| self.cutter.finished(c)).collect()
    }
}

fn channel_spec(spec: &pb::TapSpec, center_freq_hz: u64) -> ChannelSpec {
    let bw = if ssb_mode(spec.mode()).is_some() {
        SSB_CHANNEL_BW_HZ
    } else if spec.bw_hz > 0 {
        f64::from(spec.bw_hz).clamp(6_000.0, MAX_CHANNEL_BW_HZ)
    } else {
        DEFAULT_CHANNEL_BW_HZ
    };
    ChannelSpec::new(
        spec.tap_id.clone(),
        spec.freq_hz as f64 - center_freq_hz as f64,
        bw,
    )
}

/// Many squelch taps sharing one overlap-save channelizer: a single forward FFT per block feeds
/// every channel's fold, demodulator and squelch gate.
pub struct SquelchBank {
    center_freq_hz: u64,
    sample_rate_hz: u32,
    channelizer: OverlapSaveChannelizer,
    cutters: Vec<ClipCutter>,
}

impl SquelchBank {
    pub fn new(
        specs: Vec<pb::TapSpec>,
        center_freq_hz: u64,
        sample_rate_hz: u32,
    ) -> anyhow::Result<Self> {
        let cutters = specs
            .into_iter()
            .map(ClipCutter::new)
            .collect::<anyhow::Result<Vec<_>>>()?;
        let channelizer = Self::build(&cutters, center_freq_hz, sample_rate_hz)?;
        Ok(Self {
            center_freq_hz,
            sample_rate_hz,
            channelizer,
            cutters,
        })
    }

    fn build(
        cutters: &[ClipCutter],
        center_freq_hz: u64,
        sample_rate_hz: u32,
    ) -> anyhow::Result<OverlapSaveChannelizer> {
        let channels = cutters
            .iter()
            .map(|c| channel_spec(&c.spec, center_freq_hz))
            .collect();
        OverlapSaveChannelizer::new(sample_rate_hz, channels).context("build channel bank")
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.cutters.len()
    }

    /// Replaces the channel set, keeping squelch state and retained baseband of taps whose
    /// `tap_id` survives.
    pub fn set_channels(&mut self, specs: Vec<pb::TapSpec>) -> anyhow::Result<()> {
        let mut old: Vec<Option<ClipCutter>> = std::mem::take(&mut self.cutters)
            .into_iter()
            .map(Some)
            .collect();
        let mut next = Vec::with_capacity(specs.len());
        for spec in specs {
            let kept = old
                .iter_mut()
                .find(|c| c.as_ref().is_some_and(|c| c.spec.tap_id == spec.tap_id))
                .and_then(Option::take);
            next.push(match kept {
                Some(cutter) => cutter,
                None => ClipCutter::new(spec)?,
            });
        }
        self.channelizer = Self::build(&next, self.center_freq_hz, self.sample_rate_hz)?;
        self.cutters = next;
        Ok(())
    }

    pub fn feed(&mut self, cu8: &[u8]) -> Vec<FinishedClip> {
        let mut out = Vec::new();
        let mut remaining = cu8.len();
        for block in cu8.chunks(CHANNELIZE_BLOCK_BYTES) {
            remaining -= block.len();
            let tail_samples = (remaining as u64 / 2) * u64::from(BASEBAND_RATE_HZ)
                / u64::from(self.sample_rate_hz);
            let per_channel = self.channelizer.process_cu8(block);
            for (cutter, fresh) in self.cutters.iter_mut().zip(per_channel) {
                let clips = cutter.push(&fresh);
                out.extend(clips.into_iter().map(|c| {
                    let mut clip = cutter.finished(c);
                    clip.lag_samples += tail_samples;
                    clip
                }));
            }
        }
        out
    }

    pub fn flush(&mut self) -> Vec<FinishedClip> {
        let mut out = Vec::new();
        for cutter in &mut self.cutters {
            if let Some(clip) = cutter.flush() {
                out.push(cutter.finished(clip));
            }
        }
        out
    }

    fn is_open(&self, tap_id: &str) -> bool {
        self.cutters
            .iter()
            .any(|c| c.spec.tap_id == tap_id && c.gate.is_open())
    }
}

enum VoicePath {
    Single(Box<SquelchTap>),
    Bank(Box<SquelchBank>),
}

struct DynamicTap {
    spec: pb::TapSpec,
    last_active_ms: i64,
}

/// All voice taps of one allocation: static squelch taps plus temporary taps spawned on energy
/// peaks inside `dynamic_energy` sub-bands. One tap runs on its own NCO channelizer; two or more
/// share an overlap-save bank.
pub struct VoiceTaps {
    center_freq_hz: u64,
    sample_rate_hz: u32,
    statics: Vec<pb::TapSpec>,
    templates: Vec<pb::TapSpec>,
    birdies: Vec<pb::BirdieMask>,
    dynamic: Vec<DynamicTap>,
    path: Option<VoicePath>,
}

impl VoiceTaps {
    pub fn new(taps: &[pb::TapSpec], center_freq_hz: u64, sample_rate_hz: u32) -> Self {
        let (templates, statics): (Vec<_>, Vec<_>) = taps
            .iter()
            .filter(|t| is_voice(t.mode()))
            .cloned()
            .partition(|t| t.dynamic_energy);
        let mut out = Self {
            center_freq_hz,
            sample_rate_hz,
            statics,
            templates,
            birdies: Vec::new(),
            dynamic: Vec::new(),
            path: None,
        };
        out.rebuild();
        out
    }

    /// Spans where dynamic energy discovery never spawns a tap. Pinned taps are unaffected.
    pub fn with_birdie_masks(mut self, masks: &[pb::BirdieMask]) -> Self {
        self.birdies = masks.iter().filter(|m| m.freq_hz > 0).copied().collect();
        self
    }

    fn is_birdie(&self, freq_hz: u64) -> bool {
        self.birdies
            .iter()
            .any(|m| freq_hz.abs_diff(m.freq_hz) <= u64::from(m.half_bw_hz))
    }

    #[cfg(test)]
    pub fn sample_rate_hz(&self) -> u32 {
        self.sample_rate_hz
    }

    #[cfg(test)]
    pub fn birdie_masks(&self) -> &[pb::BirdieMask] {
        &self.birdies
    }

    pub fn is_empty(&self) -> bool {
        self.statics.is_empty() && self.templates.is_empty()
    }

    pub fn open_spec(&self) -> Option<&pb::TapSpec> {
        match self.path.as_ref()? {
            VoicePath::Single(tap) => tap.cutter.gate.is_open().then_some(&tap.cutter.spec),
            VoicePath::Bank(bank) => bank
                .cutters
                .iter()
                .find(|c| c.gate.is_open())
                .map(|c| &c.spec),
        }
    }

    pub fn seed_floor(&mut self, floor: f32) {
        let bin_enbw = 1.5 * f64::from(self.sample_rate_hz) / sparks_dsp::PSD_FFT_LEN as f64;
        let seed = |c: &mut ClipCutter| {
            let bw = channel_spec(&c.spec, self.center_freq_hz).bw_hz;
            c.gate
                .seed_noise_floor(floor + (10.0 * (bw / bin_enbw).log10()) as f32);
        };
        match self.path.as_mut() {
            Some(VoicePath::Single(tap)) => seed(&mut tap.cutter),
            Some(VoicePath::Bank(bank)) => bank.cutters.iter_mut().for_each(seed),
            None => {}
        }
    }

    /// Seeds each active voice tap from the local per-bin OS-CFAR floor at its own channel
    /// frequency rather than a single wideband scalar floor.
    pub fn seed_floor_spectrum(&mut self, floor_dbfs: &[f32]) {
        if floor_dbfs.is_empty() || self.sample_rate_hz == 0 {
            return;
        }
        let n = floor_dbfs.len();
        let bin_hz = f64::from(self.sample_rate_hz) / n as f64;
        let bin_enbw = 1.5 * bin_hz;
        let center = self.center_freq_hz;
        let seed = |c: &mut ClipCutter| {
            let offset = c.spec.freq_hz as f64 - center as f64;
            let bin = ((n / 2) as f64 + offset / bin_hz)
                .round()
                .clamp(0.0, (n - 1) as f64) as usize;
            let bw = channel_spec(&c.spec, center).bw_hz;
            c.gate
                .seed_noise_floor(floor_dbfs[bin] + (10.0 * (bw / bin_enbw).log10()) as f32);
        };
        match self.path.as_mut() {
            Some(VoicePath::Single(tap)) => seed(&mut tap.cutter),
            Some(VoicePath::Bank(bank)) => bank.cutters.iter_mut().for_each(seed),
            None => {}
        }
    }

    /// Rewinds pre-roll IQ from the current tune epoch into newly spawned dynamic taps only,
    /// recovering the start of a burst that triggered tap creation without double-feeding older
    /// channels.
    pub fn feed_preroll_for(
        &mut self,
        tap_ids: &[String],
        cu8: &[u8],
        now_ms: i64,
    ) -> Vec<FinishedClip> {
        if tap_ids.is_empty() || cu8.is_empty() {
            return Vec::new();
        }
        let mut out = Vec::new();
        let sample_rate_hz = self.sample_rate_hz;
        let center_freq_hz = self.center_freq_hz;
        let feed_one = |cutter: &mut ClipCutter| -> Vec<FinishedClip> {
            let offset_hz = cutter.spec.freq_hz as f64 - center_freq_hz as f64;
            let cfg = ChannelizerConfig {
                cutoff_hz: channel_spec(&cutter.spec, center_freq_hz).bw_hz / 2.0,
                ..ChannelizerConfig::new(sample_rate_hz, offset_hz)
            };
            let Ok(mut ch) = NcoFirChannelizer::new(cfg) else {
                return Vec::new();
            };
            let mut bb = Vec::new();
            channelize(cu8, &mut ch, &mut bb);
            let clips = cutter.push(&bb);
            clips.into_iter().map(|c| cutter.finished(c)).collect()
        };
        match self.path.as_mut() {
            Some(VoicePath::Single(tap))
                if tap_ids.iter().any(|id| id == &tap.cutter.spec.tap_id) =>
            {
                out.extend(feed_one(&mut tap.cutter));
            }
            Some(VoicePath::Bank(bank)) => {
                for cutter in &mut bank.cutters {
                    if tap_ids.iter().any(|id| id == &cutter.spec.tap_id) {
                        out.extend(feed_one(cutter));
                    }
                }
            }
            _ => {}
        }
        for d in &mut self.dynamic {
            if out.iter().any(|c| c.spec.tap_id == d.spec.tap_id) {
                d.last_active_ms = now_ms;
            }
        }
        out
    }

    pub fn wants_spectrum(&self) -> bool {
        !self.templates.is_empty()
    }

    #[cfg(test)]
    pub fn uses_bank(&self) -> bool {
        matches!(self.path, Some(VoicePath::Bank(_)))
    }

    #[cfg(test)]
    pub fn channel_count(&self) -> usize {
        match &self.path {
            None => 0,
            Some(VoicePath::Single(_)) => 1,
            Some(VoicePath::Bank(bank)) => bank.len(),
        }
    }

    pub fn dynamic_specs(&self) -> impl Iterator<Item = &pb::TapSpec> {
        self.dynamic.iter().map(|d| &d.spec)
    }

    fn active_specs(&self) -> Vec<pb::TapSpec> {
        let span = usable_half_span_hz(self.sample_rate_hz);
        self.statics
            .iter()
            .chain(self.dynamic.iter().map(|d| &d.spec))
            .filter(|t| t.freq_hz.abs_diff(self.center_freq_hz) <= span)
            .cloned()
            .collect()
    }

    fn rebuild(&mut self) {
        let specs = self.active_specs();
        let single = specs.len() == 1 && self.templates.is_empty();
        if !specs.is_empty()
            && !single
            && let Some(VoicePath::Bank(bank)) = &mut self.path
        {
            if let Err(error) = bank.set_channels(specs) {
                tracing::warn!("voice bank rebuild failed: {error:#}");
                self.path = None;
            }
            return;
        }
        if specs.is_empty() {
            self.path = None;
            return;
        }
        let built = match specs.len() {
            1 if single => {
                SquelchTap::new(specs[0].clone(), self.center_freq_hz, self.sample_rate_hz)
                    .map(|tap| VoicePath::Single(Box::new(tap)))
            }
            _ => SquelchBank::new(specs, self.center_freq_hz, self.sample_rate_hz)
                .map(|bank| VoicePath::Bank(Box::new(bank))),
        };
        self.path = built
            .inspect_err(|error| tracing::warn!("voice taps not started: {error:#}"))
            .ok();
    }

    pub fn feed(&mut self, cu8: &[u8], now_ms: i64) -> Vec<FinishedClip> {
        let clips = match &mut self.path {
            None => Vec::new(),
            Some(VoicePath::Single(tap)) => tap.feed_finished(cu8),
            Some(VoicePath::Bank(bank)) => bank.feed(cu8),
        };
        if let Some(VoicePath::Bank(bank)) = &self.path {
            for d in &mut self.dynamic {
                if bank.is_open(&d.spec.tap_id)
                    || clips.iter().any(|c| c.spec.tap_id == d.spec.tap_id)
                {
                    d.last_active_ms = now_ms;
                }
            }
        }
        clips
    }

    pub fn flush(&mut self) -> Vec<FinishedClip> {
        match &mut self.path {
            None => Vec::new(),
            Some(VoicePath::Single(tap)) => tap.flush(),
            Some(VoicePath::Bank(bank)) => bank.flush(),
        }
    }

    /// Spawns temporary taps from a full [`PsdSummary`] (using per-bin OS-CFAR floor, DC masking,
    /// static-spur rejection, and short burst hits) and returns the newly spawned tap specs so the
    /// caller can rewind pre-roll IQ into them.
    pub fn observe_psd(&mut self, summary: &PsdSummary, now_ms: i64) -> Vec<pb::TapSpec> {
        if self.templates.is_empty() {
            return Vec::new();
        }
        let before = self.dynamic.len();
        self.dynamic
            .retain(|d| now_ms - d.last_active_ms < DYNAMIC_IDLE_PRUNE_MS);
        let mut changed = self.dynamic.len() != before;
        let mut spawned = Vec::new();

        let spur_freqs: Vec<u64> = summary
            .rf_hits
            .iter()
            .filter(|h| h.is_static_spur)
            .map(|h| h.freq_hz)
            .collect();
        let is_spur = |f: u64| spur_freqs.iter().any(|&sf| sf.abs_diff(f) <= 3_000);
        let span = usable_half_span_hz(self.sample_rate_hz);
        let (lo_edge, hi_edge) = (
            self.center_freq_hz.saturating_sub(span),
            self.center_freq_hz + span,
        );
        for template in self.templates.clone() {
            let spacing = if template.bw_hz > 0 {
                u64::from(template.bw_hz)
            } else {
                DYNAMIC_DEFAULT_SPACING_HZ
            };
            let (lo, hi) = if template.subband_end_hz > template.subband_start_hz {
                (template.subband_start_hz, template.subband_end_hz)
            } else {
                (lo_edge, hi_edge)
            };
            let range = lo.max(lo_edge)..=hi.min(hi_edge);
            let eligible = |f: u64| {
                range.contains(&f)
                    && !self.is_birdie(f)
                    && !is_spur(f)
                    && !is_dc_bin_freq(
                        f,
                        self.center_freq_hz,
                        self.sample_rate_hz,
                        summary.spectrum_dbfs.len(),
                    )
            };
            let mut peaks: Vec<EnergyPeak> = detect_energy_peaks_with_floor(
                &summary.spectrum_dbfs,
                &summary.floor_dbfs,
                self.sample_rate_hz,
                self.center_freq_hz,
                DYNAMIC_THRESHOLD_DB,
                spacing as f64,
                |f| eligible(f) && eligible(snap_to_raster(f)),
            );
            // Include hits that Welch averaging may have flattened, except confirmed spurs.
            for hit in &summary.rf_hits {
                if !hit.is_static_spur
                    && hit.snr_db >= DYNAMIC_THRESHOLD_DB
                    && eligible(hit.freq_hz)
                    && eligible(snap_to_raster(hit.freq_hz))
                    && !peaks
                        .iter()
                        .any(|p| p.freq_hz.abs_diff(hit.freq_hz) < spacing)
                {
                    peaks.push(EnergyPeak {
                        freq_hz: hit.freq_hz,
                        power_dbfs: hit.peak_power_dbfs,
                        snr_db: hit.snr_db,
                    });
                }
            }
            peaks.sort_by(|a, b| b.snr_db.total_cmp(&a.snr_db));
            for peak in peaks {
                let freq = snap_to_raster(peak.freq_hz);
                let near = |f: u64| f.abs_diff(freq) < spacing / 2 + DYNAMIC_RASTER_HZ;
                if self.statics.iter().any(|t| near(t.freq_hz)) {
                    continue;
                }
                if let Some(existing) = self.dynamic.iter_mut().find(|d| near(d.spec.freq_hz)) {
                    existing.last_active_ms = now_ms;
                    continue;
                }
                if self.dynamic.len() >= MAX_DYNAMIC_TAPS {
                    break;
                }
                let spec = pb::TapSpec {
                    tap_id: format!("{}:dyn:{freq}", template.tap_id),
                    freq_hz: freq,
                    bw_hz: if template.mode() == pb::DemodMode::Am {
                        12_500
                    } else {
                        25_000
                    },
                    dynamic_energy: false,
                    subband_start_hz: 0,
                    subband_end_hz: 0,
                    label: if template.label.is_empty() {
                        format!("{:.4} MHz", freq as f64 / 1e6)
                    } else {
                        format!("{} {:.4} MHz", template.label, freq as f64 / 1e6)
                    },
                    ..template.clone()
                };
                spawned.push(spec.clone());
                self.dynamic.push(DynamicTap {
                    spec,
                    last_active_ms: now_ms,
                });
                changed = true;
            }
        }
        if changed {
            self.rebuild();
        }
        spawned
    }

    /// Spawns temporary taps on energy peaks inside each dynamic template's sub-band and prunes
    /// taps idle for [`DYNAMIC_IDLE_PRUNE_MS`]. Returns whether the channel set changed.
    #[cfg(test)]
    pub fn observe_spectrum(
        &mut self,
        spectrum_dbfs: &[f32],
        noise_floor_dbfs: f32,
        now_ms: i64,
    ) -> bool {
        if self.templates.is_empty() {
            return false;
        }
        let before = self.dynamic.len();
        self.dynamic
            .retain(|d| now_ms - d.last_active_ms < DYNAMIC_IDLE_PRUNE_MS);
        let mut changed = self.dynamic.len() != before;

        let span = usable_half_span_hz(self.sample_rate_hz);
        let (lo_edge, hi_edge) = (
            self.center_freq_hz.saturating_sub(span),
            self.center_freq_hz + span,
        );
        for template in self.templates.clone() {
            let spacing = if template.bw_hz > 0 {
                u64::from(template.bw_hz)
            } else {
                DYNAMIC_DEFAULT_SPACING_HZ
            };
            let (lo, hi) = if template.subband_end_hz > template.subband_start_hz {
                (template.subband_start_hz, template.subband_end_hz)
            } else {
                (lo_edge, hi_edge)
            };
            let range = lo.max(lo_edge)..=hi.min(hi_edge);
            let eligible = |f: u64| range.contains(&f) && !self.is_birdie(f);
            let mut peaks: Vec<EnergyPeak> = sparks_dsp::detect_energy_peaks_where(
                spectrum_dbfs,
                self.sample_rate_hz,
                self.center_freq_hz,
                noise_floor_dbfs,
                DYNAMIC_THRESHOLD_DB,
                spacing as f64,
                |f| eligible(f) && eligible(snap_to_raster(f)),
            );
            peaks.sort_by(|a, b| b.snr_db.total_cmp(&a.snr_db));
            for peak in peaks {
                let freq = snap_to_raster(peak.freq_hz);
                let near = |f: u64| f.abs_diff(freq) < spacing / 2 + DYNAMIC_RASTER_HZ;
                if self.statics.iter().any(|t| near(t.freq_hz)) {
                    continue;
                }
                if let Some(existing) = self.dynamic.iter_mut().find(|d| near(d.spec.freq_hz)) {
                    existing.last_active_ms = now_ms;
                    continue;
                }
                if self.dynamic.len() >= MAX_DYNAMIC_TAPS {
                    break;
                }
                self.dynamic.push(DynamicTap {
                    spec: pb::TapSpec {
                        tap_id: format!("{}:dyn:{freq}", template.tap_id),
                        freq_hz: freq,
                        bw_hz: if template.mode() == pb::DemodMode::Am {
                            12_500
                        } else {
                            25_000
                        },
                        dynamic_energy: false,
                        subband_start_hz: 0,
                        subband_end_hz: 0,
                        label: if template.label.is_empty() {
                            format!("{:.4} MHz", freq as f64 / 1e6)
                        } else {
                            format!("{} {:.4} MHz", template.label, freq as f64 / 1e6)
                        },
                        ..template.clone()
                    },
                    last_active_ms: now_ms,
                });
                changed = true;
            }
        }
        if changed {
            self.rebuild();
        }
        changed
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
    fn single_filter_uses_requested_width_and_psd_bin_enbw() {
        let mut spec = spec(CENTER + 100_000, pb::DemodMode::Nfm);
        spec.bw_hz = 12_500;
        let mut voice = VoiceTaps::new(&[spec], CENTER, RATE);
        voice.seed_floor(-80.0);
        let Some(VoicePath::Single(tap)) = voice.path else {
            panic!()
        };
        assert_eq!(tap.channelizer.config().cutoff_hz, 6250.0);
        let expected =
            -80.0 + 10.0 * (12500.0 / (1.5 * RATE as f32 / sparks_dsp::PSD_FFT_LEN as f32)).log10();
        assert!((tap.cutter.gate.noise_floor_db().unwrap() - expected).abs() < 0.001);
    }

    #[test]
    fn dynamic_mask_precedes_spacing_and_sets_voice_bandwidth() {
        let mut t = template();
        t.subband_start_hz = CENTER + 10_000;
        t.bw_hz = 50_000;
        let mut voice = VoiceTaps::new(&[t], CENTER, RATE);
        let mut spectrum = vec![-80.0; 960];
        spectrum[489] = -10.0; // CENTER + 9 kHz (outside subband, must not suppress neighbor)
        spectrum[495] = -40.0; // CENTER + 15 kHz (inside subband)
        assert!(voice.observe_spectrum(&spectrum, -80.0, 0));
        let tap = voice.dynamic_specs().next().unwrap();
        assert_eq!((tap.freq_hz, tap.bw_hz), (CENTER + 15_000, 25_000));
    }

    #[test]
    fn bank_clip_timestamp_is_invariant_to_feed_size() {
        let specs = [
            tap("active", CENTER + 100_000),
            tap("quiet", CENTER - 200_000),
        ];
        let mut joined = VoiceTaps::new(&specs, CENTER, RATE);
        let mut split = VoiceTaps::new(&specs, CENTER, RATE);
        let bytes = [silence(1, 0.5), burst(2, 0.8), silence(3, 2.0)].concat();
        let expected = joined.feed(&bytes, 3300);
        let mut spans = Vec::new();
        let mut fed = 0;
        for block in bytes.chunks(CHANNELIZE_BLOCK_BYTES) {
            fed += block.len();
            let end = fed as i64 * 500 / i64::from(RATE);
            spans.extend(
                split
                    .feed(block, end)
                    .iter()
                    .map(|clip| clip.wall_span_ms(end)),
            );
        }
        assert_eq!(spans.len(), 1);
        let actual = expected[0].wall_span_ms(3300);
        assert!(actual.0.abs_diff(spans[0].0) <= 1 && actual.1.abs_diff(spans[0].1) <= 1);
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
        for digital in [
            pb::DemodMode::Aprs,
            pb::DemodMode::DigitalVoice,
            pb::DemodMode::Dmr,
            pb::DemodMode::P25,
            pb::DemodMode::Ysf,
            pb::DemodMode::Nxdn,
            pb::DemodMode::Ft8,
            pb::DemodMode::Ft4,
            pb::DemodMode::Wspr,
        ] {
            assert!(!is_voice(digital));
            assert!(SquelchTap::new(spec(CENTER, digital), CENTER, RATE).is_err());
            assert!(demodulate(&[], digital).is_err());
            assert!(VoiceTaps::new(&[spec(CENTER, digital)], CENTER, RATE).is_empty());
        }
        assert!(SquelchTap::new(spec(CENTER, pb::DemodMode::WfmMpx), CENTER, RATE).is_err());
    }

    #[test]
    fn ssb_and_cw_squelch_taps_cut_clips_through_the_shared_gate() {
        for (mode, tone_hz, audio_hz) in [
            (pb::DemodMode::Usb, 1_000.0, 1_000.0),
            (pb::DemodMode::Lsb, -1_000.0, 1_000.0),
            (pb::DemodMode::Cw, 700.0, 700.0),
        ] {
            assert!(is_voice(mode));
            let dial = CENTER + 100_000;
            let mut tap = SquelchTap::new(spec(dial, mode), CENTER, RATE).unwrap();
            assert_eq!(tap.channelizer.config().cutoff_hz, SSB_CHANNEL_BW_HZ / 2.0);
            let keyed = VirtualIq::new(RATE, 21)
                .noise_floor_dbfs(-55.0)
                .tone(100_000.0 + tone_hz, -25.0)
                .next_cu8(RATE as usize);
            let mut clips = tap.feed(&silence(20, 1.0));
            clips.extend(tap.feed(&keyed));
            clips.extend(tap.feed(&silence(22, 1.5)));
            clips.extend(tap.feed(&silence(23, 0.5)));
            assert_eq!(clips.len(), 1, "{mode:?}");
            let audio = &clips[0].audio;
            let level = |f: f64| {
                let w = std::f64::consts::TAU * f / 16_000.0;
                let (re, im) = audio
                    .iter()
                    .enumerate()
                    .fold((0.0, 0.0), |(re, im), (i, &x)| {
                        let x = f64::from(x);
                        (re + x * (w * i as f64).cos(), im + x * (w * i as f64).sin())
                    });
                (re * re + im * im).sqrt()
            };
            assert!(
                level(audio_hz) > 10.0 * level(audio_hz + 500.0),
                "{mode:?} clip carries the {audio_hz} Hz tone"
            );
        }
    }

    #[test]
    fn ssb_and_cw_clips_honor_the_tap_bandwidth() {
        let fs = f64::from(BASEBAND_RATE_HZ);
        let baseband: Vec<Complex32> = (0..BASEBAND_RATE_HZ as usize * 3 / 2)
            .map(|i| {
                [700.0, 1_150.0]
                    .iter()
                    .fold(Complex32::default(), |acc, f| {
                        let ph = std::f64::consts::TAU * f * i as f64 / fs;
                        acc + Complex32::new(0.05 * ph.cos() as f32, 0.05 * ph.sin() as f32)
                    })
            })
            .collect();
        let ratio = |bw_hz: u32| {
            let (audio, _) = demodulate_keyed(&baseband, pb::DemodMode::Cw, 0, bw_hz).unwrap();
            let audio = &audio[8_000..];
            let level = |f: f64| {
                let w = std::f64::consts::TAU * f / 16_000.0;
                let (re, im) = audio
                    .iter()
                    .enumerate()
                    .fold((0.0, 0.0), |(re, im), (i, &x)| {
                        let x = f64::from(x);
                        (re + x * (w * i as f64).cos(), im + x * (w * i as f64).sin())
                    });
                (re * re + im * im).sqrt()
            };
            level(700.0) / level(1_150.0)
        };
        assert!(ratio(1_000) < 2.0, "1 kHz CW passes both: {}", ratio(1_000));
        assert!(
            ratio(200) > 30.0,
            "200 Hz CW rejects +450 Hz: {}",
            ratio(200)
        );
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
        let (wav, ctcss) = channel_wav(&cu8, RATE, -150_000.0, pb::DemodMode::Am).unwrap();
        assert_eq!(ctcss, None);
        let reader = hound::WavReader::new(std::io::Cursor::new(wav)).unwrap();
        assert_eq!(reader.spec().sample_rate, 16_000);
        let samples: Vec<i16> = reader.into_samples().map(Result::unwrap).collect();
        assert!(samples.len() > 7_000);
        assert!(samples.iter().any(|s| s.unsigned_abs() > 10_000));
    }

    fn two_channel_burst(seed: u64, secs: f64) -> Vec<u8> {
        VirtualIq::new(RATE, seed)
            .noise_floor_dbfs(-55.0)
            .nfm(100_000.0, -25.0, 3_000.0, AudioSource::VoiceLike)
            .nfm(-200_000.0, -27.0, 3_000.0, AudioSource::VoiceLike)
            .next_cu8((f64::from(RATE) * secs) as usize)
    }

    fn tap(id: &str, freq_hz: u64) -> pb::TapSpec {
        pb::TapSpec {
            tap_id: id.into(),
            ..spec(freq_hz, pb::DemodMode::Nfm)
        }
    }

    #[test]
    fn bank_cuts_clips_on_every_channel_from_one_fft() {
        let taps = [
            tap("hi", CENTER + 100_000),
            tap("lo", CENTER - 200_000),
            tap("idle", CENTER + 300_000),
        ];
        let mut voice = VoiceTaps::new(&taps, CENTER, RATE);
        assert!(voice.uses_bank());
        assert_eq!(voice.channel_count(), 3);

        let mut clips = voice.feed(&silence(1, 1.0), 1_000);
        clips.extend(voice.feed(&two_channel_burst(2, 0.8), 1_800));
        clips.extend(voice.feed(&silence(3, 1.5), 3_300));
        clips.extend(voice.feed(&silence(4, 0.5), 3_800));
        let mut ids: Vec<_> = clips.iter().map(|c| c.spec.tap_id.as_str()).collect();
        ids.sort_unstable();
        assert_eq!(ids, ["hi", "lo"], "{clips:?}");
        for c in &clips {
            assert!(c.clip.peak_snr_db > 15.0, "{}", c.clip.peak_snr_db);
            assert!(c.clip.audio.iter().any(|s| s.abs() > 0.05));
            let (start, end) = c.wall_span_ms(3_800);
            assert!(end <= 3_800 && start < end && start >= 0, "{start}..{end}");
        }

        let single = VoiceTaps::new(&taps[..1], CENTER, RATE);
        assert!(!single.uses_bank() && single.channel_count() == 1);
        let none = VoiceTaps::new(&[spec(CENTER, pb::DemodMode::RawIq)], CENTER, RATE);
        assert!(none.is_empty() && none.channel_count() == 0);
    }

    #[test]
    fn bank_flush_closes_an_open_clip() {
        let mut bank = SquelchBank::new(
            vec![tap("a", CENTER + 100_000), tap("b", CENTER - 200_000)],
            CENTER,
            RATE,
        )
        .unwrap();
        assert_eq!(bank.len(), 2);
        assert!(bank.feed(&silence(1, 1.0)).is_empty());
        assert!(bank.feed(&two_channel_burst(2, 1.0)).is_empty());
        assert_eq!(bank.flush().len(), 2);
        assert!(SquelchBank::new(vec![spec(CENTER, pb::DemodMode::Am)], CENTER, 1_000).is_err());
    }

    fn template() -> pb::TapSpec {
        pb::TapSpec {
            tap_id: "watch-2m:0".into(),
            watch_id: "watch-2m".into(),
            mode: pb::DemodMode::Nfm as i32,
            bw_hz: 12_500,
            label: "2m".into(),
            dynamic_energy: true,
            subband_start_hz: CENTER - 100_000,
            subband_end_hz: CENTER + 350_000,
            ..Default::default()
        }
    }

    fn spectrum(cu8: &[u8]) -> (Vec<f32>, f32) {
        let s = sparks_dsp::compute_psd_tile(cu8, RATE, CENTER, 30.0);
        (s.spectrum_dbfs, s.noise_floor_dbfs)
    }

    #[test]
    fn dynamic_energy_spawns_taps_inside_the_subband_and_prunes_idle_ones() {
        let mut voice = VoiceTaps::new(&[template()], CENTER, RATE);
        assert!(voice.wants_spectrum() && !voice.is_empty());
        assert_eq!(voice.channel_count(), 0);

        let busy = VirtualIq::new(RATE, 7)
            .noise_floor_dbfs(-55.0)
            .nfm(
                100_000.0,
                -25.0,
                3_000.0,
                AudioSource::Tone { freq_hz: 1_000.0 },
            )
            .nfm(
                -300_000.0,
                -25.0,
                3_000.0,
                AudioSource::Tone { freq_hz: 1_000.0 },
            )
            .next_cu8(RATE as usize / 2);
        let (spec_db, floor) = spectrum(&busy);
        assert!(voice.observe_spectrum(&spec_db, floor, 0));
        let dynamic: Vec<_> = voice.dynamic_specs().cloned().collect();
        assert_eq!(dynamic.len(), 1, "{dynamic:?}");
        let d = &dynamic[0];
        assert!(
            d.freq_hz.abs_diff(CENTER + 100_000) <= 5_000,
            "{}",
            d.freq_hz
        );
        assert_eq!(d.freq_hz % DYNAMIC_RASTER_HZ, 0);
        assert!(!d.dynamic_energy && d.watch_id == "watch-2m");
        assert!(d.tap_id.starts_with("watch-2m:0:dyn:"));
        assert!(voice.uses_bank());

        assert!(
            !voice.observe_spectrum(&spec_db, floor, 10_000),
            "re-detect keeps the tap"
        );
        let (quiet_db, quiet_floor) = spectrum(&silence(8, 0.5));
        assert!(!voice.observe_spectrum(&quiet_db, quiet_floor, 50_000));
        assert!(voice.observe_spectrum(&quiet_db, quiet_floor, 70_001));
        assert_eq!(voice.dynamic_specs().count(), 0);
        assert_eq!(voice.channel_count(), 0);
    }

    #[test]
    fn dynamic_taps_are_capped_and_feed_clips() {
        let mut iq = VirtualIq::new(RATE, 9).noise_floor_dbfs(-55.0);
        for k in 0..6 {
            iq = iq.nfm(
                -50_000.0 + 60_000.0 * f64::from(k),
                -25.0,
                3_000.0,
                AudioSource::VoiceLike,
            );
        }
        let busy = iq.next_cu8(RATE as usize / 2);
        let (spec_db, floor) = spectrum(&busy);
        let mut voice = VoiceTaps::new(&[template()], CENTER, RATE);
        voice.observe_spectrum(&spec_db, floor, 0);
        assert_eq!(voice.dynamic_specs().count(), MAX_DYNAMIC_TAPS);

        let mut voice = VoiceTaps::new(&[template()], CENTER, RATE);
        let (one_db, one_floor) = spectrum(&burst(10, 0.5));
        assert!(voice.observe_spectrum(&one_db, one_floor, 0));
        let mut clips = voice.feed(&silence(11, 1.0), 1_000);
        clips.extend(voice.feed(&burst(12, 0.8), 1_800));
        clips.extend(voice.feed(&silence(13, 2.0), 3_800));
        assert_eq!(clips.len(), 1, "{clips:?}");
        assert!(clips[0].spec.tap_id.contains(":dyn:"));
        let (quiet_db, quiet_floor) = spectrum(&silence(14, 0.5));
        assert!(!voice.observe_spectrum(&quiet_db, quiet_floor, 55_000));
        let freqs: Vec<_> = voice.dynamic_specs().map(|d| d.freq_hz).collect();
        assert_eq!(freqs.len(), 1, "clip activity refreshed the tap: {freqs:?}");
    }

    fn birdie(freq_hz: u64) -> pb::BirdieMask {
        pb::BirdieMask {
            freq_hz,
            half_bw_hz: 15_000,
        }
    }

    fn with_birdie(iq: VirtualIq) -> VirtualIq {
        iq.noise_floor_dbfs(-55.0).tone(100_000.0, -20.0)
    }

    #[test]
    fn birdie_mask_suppresses_dynamic_tap_while_neighbor_still_cuts_a_clip() {
        let neighbor = |seed, secs: f64| {
            with_birdie(VirtualIq::new(RATE, seed))
                .nfm(150_000.0, -25.0, 3_000.0, AudioSource::VoiceLike)
                .next_cu8((f64::from(RATE) * secs) as usize)
        };
        let carrier_only = |seed, secs: f64| {
            with_birdie(VirtualIq::new(RATE, seed)).next_cu8((f64::from(RATE) * secs) as usize)
        };
        let (spec_db, floor) = spectrum(&neighbor(40, 0.5));

        let mut unmasked = VoiceTaps::new(&[template()], CENTER, RATE);
        assert!(unmasked.observe_spectrum(&spec_db, floor, 0));
        let near = |f: u64, target: u64| f.abs_diff(target) <= 5_000;
        assert!(
            unmasked
                .dynamic_specs()
                .any(|d| near(d.freq_hz, CENTER + 100_000)),
            "without a mask the birdie opens a tap"
        );

        let mut voice = VoiceTaps::new(&[template()], CENTER, RATE)
            .with_birdie_masks(&[birdie(CENTER + 100_000)]);
        assert!(voice.observe_spectrum(&spec_db, floor, 0));
        let freqs: Vec<u64> = voice.dynamic_specs().map(|d| d.freq_hz).collect();
        assert_eq!(freqs.len(), 1, "{freqs:?}");
        assert!(near(freqs[0], CENTER + 150_000), "{freqs:?}");

        let mut clips = voice.feed(&carrier_only(41, 1.0), 1_000);
        clips.extend(voice.feed(&neighbor(42, 0.8), 1_800));
        clips.extend(voice.feed(&carrier_only(43, 2.0), 3_800));
        assert_eq!(clips.len(), 1, "{clips:?}");
        assert!(near(clips[0].spec.freq_hz, CENTER + 150_000));
        assert!(clips[0].spec.tap_id.contains(":dyn:"));
        assert!(clips[0].clip.audio.iter().any(|s| s.abs() > 0.05));

        assert!(!voice.observe_spectrum(&spec_db, floor, 10_000));
        assert_eq!(
            voice.dynamic_specs().count(),
            1,
            "re-scan never adds the birdie"
        );
    }

    #[test]
    fn wide_birdie_skirt_spawns_no_shoulder_tap_and_spares_its_neighbor() {
        let spur = 146_101_250u64;
        let neighbor = spur + 15_000;
        let mask = pb::BirdieMask {
            freq_hz: spur,
            half_bw_hz: 5_000,
        };
        let n = sparks_dsp::PSD_FFT_LEN;
        let floor = -90.0f64;
        let spec_db: Vec<f32> = (0..n)
            .map(|i| {
                let f = CENTER as f64 + (i as f64 - (n / 2) as f64) * f64::from(RATE) / n as f64;
                let skirt = -10.0 - 3.0 * (f - spur as f64).abs() / 1_000.0;
                let channel = -35.0 - 12.0 * ((f - neighbor as f64) / 4_000.0).powi(2);
                let power: f64 = [floor, skirt, channel]
                    .iter()
                    .map(|db| 10f64.powf(db / 10.0))
                    .sum();
                (10.0 * power.log10()) as f32
            })
            .collect();
        let shoulder =
            |f: u64| f.abs_diff(spur) > u64::from(mask.half_bw_hz) && f.abs_diff(spur) <= 10_000;

        let bin_hz = f64::from(RATE) / n as f64;
        let cliff: Vec<f32> = spec_db
            .iter()
            .enumerate()
            .map(|(i, &p)| {
                let f = CENTER as f64 + (i as f64 - (n / 2) as f64) * bin_hz;
                if (f - spur as f64).abs() <= f64::from(mask.half_bw_hz) {
                    f32::NEG_INFINITY
                } else {
                    p
                }
            })
            .collect();
        let blanked =
            sparks_dsp::detect_energy_peaks(&cliff, RATE, CENTER, floor as f32, 12.0, 12_500.0);
        assert!(
            blanked.iter().any(|p| shoulder(p.freq_hz)),
            "blanking the mask leaves cliff-edge maxima: {blanked:?}"
        );

        let mut voice = VoiceTaps::new(&[template()], CENTER, RATE).with_birdie_masks(&[mask]);
        assert!(voice.observe_spectrum(&spec_db, floor as f32, 0));
        let freqs: Vec<u64> = voice.dynamic_specs().map(|d| d.freq_hz).collect();
        assert!(!freqs.iter().any(|&f| shoulder(f)), "phantom: {freqs:?}");
        assert_eq!(freqs.len(), 1, "{freqs:?}");
        assert!(freqs[0].abs_diff(neighbor) <= 2_500, "{freqs:?}");

        let air = |seed, secs: f64, keyed: bool| {
            let mut iq = VirtualIq::new(RATE, seed)
                .noise_floor_dbfs(-55.0)
                .tone(spur as f64 - CENTER as f64, -30.0);
            if keyed {
                iq = iq.nfm(
                    neighbor as f64 - CENTER as f64,
                    -25.0,
                    3_000.0,
                    AudioSource::VoiceLike,
                );
            }
            iq.next_cu8((f64::from(RATE) * secs) as usize)
        };
        let mut clips = voice.feed(&air(91, 1.0, false), 1_000);
        clips.extend(voice.feed(&air(92, 0.8, true), 1_800));
        clips.extend(voice.feed(&air(93, 2.0, false), 3_800));
        assert_eq!(clips.len(), 1, "{clips:?}");
        assert_eq!(clips[0].spec.freq_hz, freqs[0]);
    }

    #[test]
    fn an_unconfirmed_steady_carrier_still_gets_a_dynamic_tap() {
        let carrier = CENTER + 150_000;
        let cu8 = VirtualIq::new(RATE, 70)
            .noise_floor_dbfs(-55.0)
            .tone(150_000.0, -30.0)
            .next_cu8(RATE as usize * 2);
        let mut builder = sparks_dsp::PsdTileBuilder::new(RATE, CENTER, 30.0);
        builder.push_cu8(&cu8);
        let summary = builder.finish();
        let hit = summary
            .rf_hits
            .iter()
            .find(|h| h.freq_hz.abs_diff(carrier) <= 2_000)
            .expect("the carrier is detected");
        assert!(hit.spur_candidate && !hit.is_static_spur, "{hit:?}");

        let mut voice = VoiceTaps::new(&[template()], CENTER, RATE);
        let spawned = voice.observe_psd(&summary, 0);
        assert!(
            spawned.iter().any(|t| t.freq_hz.abs_diff(carrier) <= 5_000),
            "{spawned:?}"
        );
    }

    #[test]
    fn pinned_tap_inside_a_birdie_mask_still_cuts_clips() {
        let pinned = tap("pinned", CENTER + 100_000);
        let mut voice = VoiceTaps::new(&[pinned, template()], CENTER, RATE)
            .with_birdie_masks(&[birdie(CENTER + 100_000)]);
        assert_eq!(voice.channel_count(), 1);
        let (spec_db, floor) = spectrum(&burst(50, 0.5));
        assert!(!voice.observe_spectrum(&spec_db, floor, 0));
        let mut clips = voice.feed(&silence(51, 1.0), 1_000);
        clips.extend(voice.feed(&burst(52, 0.8), 1_800));
        clips.extend(voice.feed(&silence(53, 2.0), 3_800));
        assert_eq!(clips.len(), 1, "{clips:?}");
        assert_eq!(clips[0].spec.tap_id, "pinned");
    }

    #[test]
    fn nfm_clip_carries_ctcss_measured_over_the_whole_clip() {
        let keyed = VirtualIq::new(RATE, 60)
            .noise_floor_dbfs(-55.0)
            .nfm(
                100_000.0,
                -25.0,
                3_000.0,
                AudioSource::VoiceWithCtcss { ctcss_hz: 162.2 },
            )
            .next_cu8(RATE as usize * 3 / 2);
        let mut tap =
            SquelchTap::new(spec(CENTER + 100_000, pb::DemodMode::Nfm), CENTER, RATE).unwrap();
        let mut clips = tap.feed(&silence(61, 1.0));
        clips.extend(tap.feed(&keyed));
        clips.extend(tap.feed(&silence(62, 2.0)));
        assert_eq!(clips.len(), 1, "{clips:?}");
        let pl = clips[0].ctcss.expect("PL 162.2 detected");
        assert_eq!(pl.hz, 162.2);
        assert!(pl.confidence > 0.7, "{pl:?}");

        let mut plain =
            SquelchTap::new(spec(CENTER + 100_000, pb::DemodMode::Nfm), CENTER, RATE).unwrap();
        let mut clips = plain.feed(&silence(63, 1.0));
        clips.extend(plain.feed(&burst(64, 1.5)));
        clips.extend(plain.feed(&silence(65, 2.0)));
        assert_eq!(clips.len(), 1);
        assert_eq!(clips[0].ctcss, None);
    }

    #[test]
    fn nfm_bank_ignores_stale_low_seed_on_static_and_isolates_active_channel() {
        let center = 146_730_000;
        let specs = vec![
            pb::TapSpec {
                tap_id: "calling".into(),
                freq_hz: 146_520_000,
                bw_hz: 25_000,
                mode: pb::DemodMode::Nfm as i32,
                ..Default::default()
            },
            pb::TapSpec {
                tap_id: "w7ara".into(),
                freq_hz: 146_940_000,
                bw_hz: 25_000,
                mode: pb::DemodMode::Nfm as i32,
                ..Default::default()
            },
        ];
        let mut voice = VoiceTaps::new(&specs, center, RATE);
        // Simulate a stale Airband floor 15 dB lower than actual 2m static.
        voice.seed_floor(-75.0);

        let loud_2m_static = VirtualIq::new(RATE, 81)
            .noise_floor_dbfs(-45.0)
            .next_cu8(RATE as usize);
        let clips = voice.feed(&loud_2m_static, 1_000);
        assert!(
            clips.is_empty() && voice.open_spec().is_none(),
            "stale low seed must not open NFM taps on 2m static"
        );

        // Now key only W7ARA (+210 kHz from 146.730 MHz); 146.520 MHz stays quiet.
        let w7ara_keyed = VirtualIq::new(RATE, 82)
            .noise_floor_dbfs(-45.0)
            .nfm(210_000.0, -28.0, 4_500.0, AudioSource::VoiceLike)
            .next_cu8(RATE as usize);
        let after_quiet = VirtualIq::new(RATE, 83)
            .noise_floor_dbfs(-45.0)
            .next_cu8(RATE as usize);
        let mut emitted = voice.feed(&w7ara_keyed, 2_000);
        emitted.extend(voice.feed(&after_quiet, 3_000));
        assert_eq!(emitted.len(), 1, "{emitted:?}");
        assert_eq!(emitted[0].spec.tap_id, "w7ara");
    }
}
