pub mod adsb;
pub mod channelizer;
pub mod ctcss;
pub mod demod;
pub mod live;
pub mod psd;
pub mod resample;
pub mod ring;
pub mod spectrogram;
pub mod ssb;
pub mod survey;
pub mod virtual_iq;
pub mod wfm;

use serde::{Deserialize, Serialize};

pub use adsb::{AdsbDecoder, DecodedAdsbFrame, encode_modes_cu8, parse_modes_hex};
pub use channelizer::{ChannelSpec, OverlapSaveChannelizer};
pub use ctcss::{CTCSS_TONES_HZ, CtcssDetection, CtcssDetector, MAINS_HUM_HZ};

pub use demod::{
    AUDIO_RATE_HZ, BASEBAND_RATE_HZ, ChannelizerConfig, ClipSegment,
    FM_DISCRIMINATOR_FULL_SCALE_HZ, FmDiscriminator, MAX_WAV_BYTES, ModulationHint,
    NcoFirChannelizer, NfmDemodulator, RfFeatures, SquelchConfig, SquelchGate, SquelchMode,
    am_demod, decode_wav_pcm_mono, encode_wav_16k, extract_channel_rf_features,
    extract_rf_features, nfm_demod, supports_decimation_rate, upsample_8k_to_16k,
};
pub use live::{
    LIVE_FRAME_SAMPLES, LiveDemodConfig, LiveDemodulator, LiveFrame, LiveMode, LiveTelemetry,
    live_channel_cutoff_hz,
};
pub use psd::{
    DC_MASK_HALF_HZ, EnergyPeak, PSD_FFT_LEN, PSD_TILE_BINS, PsdSummary, PsdTileBuilder, RfHit,
    compute_psd_tile, dc_mask_half_hz, detect_burst_hits, detect_energy_peaks,
    detect_energy_peaks_where, detect_energy_peaks_with_floor, is_dc_bin_freq, noise_floor_dbfs,
    os_cfar_floor_dbfs, welch_psd_dbfs,
};
pub use resample::{RationalResampler, gcd_u32};
pub use ring::{DrainWindow, PreRoll, RewindResult, RingError, TuneEpochHeader, TuneEpochRing};
pub use rustfft::num_complex::Complex32;
pub use spectrogram::render_spectrogram_png;
pub use ssb::{
    CW_PITCH_HZ, DEFAULT_CW_BW_HZ, DEFAULT_SSB_BW_HZ, MIN_CW_BW_HZ, SSB_LOW_CUT_HZ,
    SsbCwDemodulator, SsbMode, WEAK_SIGNAL_AUDIO_HI_HZ, WEAK_SIGNAL_AUDIO_LO_HZ,
    WEAK_SIGNAL_RATE_HZ, encode_wav_12k, ssb_bw_hz, ssb_passband_hz,
};
pub use survey::{
    GainAction, GainLadderPoint, GainLadderResult, PpmEstimate, analyze_gain_ladder,
    confirm_spur_offset_retune, estimate_ppm_from_carrier, measure_gain_ladder_point,
    next_auto_gain,
};
pub use virtual_iq::{AudioSource, VirtualIq};
pub use wfm::{
    WFM_CHANNEL_HALF_WIDTH_HZ, WFM_DEEMPHASIS_TAU_S, WFM_MPX_RATE_HZ, WFM_MPX_SCALE,
    WfmMonoAudioDemodulator, WfmMpxDemodulator, mpx_to_s16le, pilot_19khz_snr_db,
};

/// Hardware tuning state; any change to it starts a new tune epoch.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct TuneParams {
    pub center_freq_hz: u64,
    pub sample_rate_hz: u32,
    pub gain_db: f32,
}

/// One block of raw interleaved `cu8` IQ as delivered by a receiver.
#[derive(Debug, Clone, PartialEq)]
pub struct IqChunk {
    pub tune: TuneParams,
    /// Wall-clock time of the first sample in the chunk.
    pub wall_unix_ms: i64,
    /// Samples the device reported lost immediately before this chunk.
    pub dropped_samples: u64,
    pub samples_cu8: Vec<u8>,
}

impl IqChunk {
    pub fn num_samples(&self) -> usize {
        self.samples_cu8.len() / 2
    }
}

pub trait ReceiverControl: Send {
    fn tune(&mut self, params: TuneParams) -> anyhow::Result<()>;
    fn tune_params(&self) -> TuneParams;
    fn read_chunk(&mut self) -> anyhow::Result<IqChunk>;
}

#[inline]
pub(crate) fn cu8_level(byte: u8) -> f32 {
    (f32::from(byte) - 127.5) / 127.5
}

pub fn cu8_to_complex(cu8: &[u8]) -> Vec<Complex32> {
    cu8.as_chunks::<2>()
        .0
        .iter()
        .map(|iq| Complex32::new(cu8_level(iq[0]), cu8_level(iq[1])))
        .collect()
}

pub fn complex_to_cu8(samples: &[Complex32]) -> Vec<u8> {
    let quantize = |x: f32| (x * 127.5 + 127.5).round().clamp(0.0, 255.0) as u8;
    samples
        .iter()
        .flat_map(|s| [quantize(s.re), quantize(s.im)])
        .collect()
}

/// Streaming complex IQ DC blocker. Seeds from the first block's complex mean so there is no
/// startup transient, then tracks slow ADC bias drift with a gentle single-pole EMA.
#[derive(Debug, Clone)]
pub struct DcBlocker {
    alpha: f32,
    mean: Complex32,
    seeded: bool,
}

impl Default for DcBlocker {
    fn default() -> Self {
        Self::new(1.0 / 512.0)
    }
}

impl DcBlocker {
    pub fn new(alpha: f32) -> Self {
        Self {
            alpha: alpha.clamp(1e-5, 0.5),
            mean: Complex32::default(),
            seeded: false,
        }
    }

    pub fn reset(&mut self) {
        self.mean = Complex32::default();
        self.seeded = false;
    }

    pub fn is_seeded(&self) -> bool {
        self.seeded
    }

    pub fn seed(&mut self, mean: Complex32) {
        self.mean = mean;
        self.seeded = true;
    }

    pub fn process_in_place(&mut self, samples: &mut [Complex32]) {
        if samples.is_empty() {
            return;
        }
        let a = self.alpha;
        self.seeded = true;
        for s in samples.iter_mut() {
            self.mean.re += a * (s.re - self.mean.re);
            self.mean.im += a * (s.im - self.mean.im);
            s.re -= self.mean.re;
            s.im -= self.mean.im;
        }
    }

    pub fn process_cu8(&mut self, cu8: &[u8]) -> Vec<Complex32> {
        let mut samples = cu8_to_complex(cu8);
        self.process_in_place(&mut samples);
        samples
    }
}

/// Removes the mean complex DC offset from a block of IQ samples in place.
pub fn remove_dc(samples: &mut [Complex32]) {
    if samples.is_empty() {
        return;
    }
    let (mut sum_re, mut sum_im) = (0.0f64, 0.0f64);
    for s in samples.iter() {
        sum_re += f64::from(s.re);
        sum_im += f64::from(s.im);
    }
    let n = samples.len() as f64;
    let mean = Complex32::new((sum_re / n) as f32, (sum_im / n) as f32);
    for s in samples.iter_mut() {
        *s -= mean;
    }
}

/// Per-epoch ADC quality telemetry computed over raw `cu8` IQ bytes.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct EpochQualityStats {
    pub sample_count: u64,
    pub adc_rail_count: u64,
    /// 99.9th-percentile headroom below full scale in dB (0.0 dB means clipping at rail).
    pub headroom_p999_db: f32,
}

/// Computes sample count, exact rail count (`0` or `255`), and 99.9th-percentile ADC headroom in dB
/// using an allocation-free 128-bin integer amplitude histogram.
pub fn compute_adc_quality(cu8: &[u8]) -> EpochQualityStats {
    if cu8.is_empty() {
        return EpochQualityStats::default();
    }
    let mut hist = [0u64; 129];
    let mut rails = 0u64;
    for &b in cu8 {
        if b == 0 || b == 255 {
            rails += 1;
        }
        let dev = if b >= 128 {
            usize::from(b - 128)
        } else {
            usize::from(127 - b)
        };
        hist[dev.min(128)] += 1;
    }
    let total = cu8.len() as u64;
    let target = ((total as f64) * 0.999).ceil() as u64;
    let mut acc = 0u64;
    let mut p999_dev = 0usize;
    for (dev, &count) in hist.iter().enumerate() {
        acc += count;
        if acc >= target {
            p999_dev = dev;
            break;
        }
    }
    // dev in 0..=127 maps to |byte - 127.5| = dev + 0.5; full scale is 127.5.
    let frac = ((p999_dev as f64) + 0.5) / 127.5;
    let headroom_p999_db = (-20.0 * frac.clamp(1e-6, 1.0).log10()).max(0.0) as f32;
    EpochQualityStats {
        sample_count: total / 2,
        adc_rail_count: rails,
        headroom_p999_db,
    }
}

/// Percentage of bytes pinned at either ADC rail.
pub fn adc_clip_pct(cu8: &[u8]) -> f32 {
    if cu8.is_empty() {
        return 0.0;
    }
    let clipped = cu8.iter().filter(|&&b| b == 0 || b == 255).count();
    clipped as f32 * 100.0 / cu8.len() as f32
}
