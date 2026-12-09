pub mod adsb;
pub mod channelizer;
pub mod ctcss;
pub mod demod;
pub mod live;
pub mod psd;
pub mod ring;
pub mod spectrogram;
pub mod ssb;
pub mod virtual_iq;
pub mod wfm;

use serde::{Deserialize, Serialize};

pub use adsb::{AdsbDecoder, DecodedAdsbFrame, encode_modes_cu8, parse_modes_hex};
pub use channelizer::{ChannelSpec, OverlapSaveChannelizer};
pub use ctcss::{CTCSS_TONES_HZ, CtcssDetection, CtcssDetector, MAINS_HUM_HZ};

pub use demod::{
    AUDIO_RATE_HZ, BASEBAND_RATE_HZ, ChannelizerConfig, ClipSegment,
    FM_DISCRIMINATOR_FULL_SCALE_HZ, FmDiscriminator, MAX_WAV_BYTES, ModulationHint,
    NcoFirChannelizer, NfmDemodulator, RfFeatures, SquelchConfig, SquelchGate, am_demod,
    decode_wav_pcm_mono, encode_wav_16k, extract_channel_rf_features, extract_rf_features,
    nfm_demod, upsample_8k_to_16k,
};
pub use live::{
    LIVE_FRAME_SAMPLES, LiveDemodConfig, LiveDemodulator, LiveFrame, LiveMode, LiveTelemetry,
    live_channel_cutoff_hz,
};
pub use psd::{
    EnergyPeak, PSD_FFT_LEN, PSD_TILE_BINS, PsdSummary, PsdTileBuilder, compute_psd_tile,
    detect_energy_peaks, detect_energy_peaks_where, noise_floor_dbfs, welch_psd_dbfs,
};
pub use ring::{DrainWindow, PreRoll, RewindResult, RingError, TuneEpochHeader, TuneEpochRing};
pub use rustfft::num_complex::Complex32;
pub use spectrogram::render_spectrogram_png;
pub use ssb::{
    CW_PITCH_HZ, DEFAULT_CW_BW_HZ, DEFAULT_SSB_BW_HZ, MIN_CW_BW_HZ, SSB_LOW_CUT_HZ,
    SsbCwDemodulator, SsbMode, WEAK_SIGNAL_AUDIO_HI_HZ, WEAK_SIGNAL_AUDIO_LO_HZ,
    WEAK_SIGNAL_RATE_HZ, encode_wav_12k, ssb_bw_hz, ssb_passband_hz,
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
fn cu8_level(byte: u8) -> f32 {
    (f32::from(byte) - 127.5) / 127.5
}

pub fn cu8_to_complex(cu8: &[u8]) -> Vec<Complex32> {
    cu8.chunks_exact(2)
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

/// Percentage of bytes pinned at either ADC rail.
pub fn adc_clip_pct(cu8: &[u8]) -> f32 {
    if cu8.is_empty() {
        return 0.0;
    }
    let clipped = cu8.iter().filter(|&&b| b == 0 || b == 255).count();
    clipped as f32 * 100.0 / cu8.len() as f32
}
