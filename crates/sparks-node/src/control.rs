use std::sync::Mutex;

use sparks_proto::{BLOG_V4_HF_CUTOFF_HZ, BLOG_V4_UPCONVERTER_OFFSET_HZ, BandPolicy, pb};

use crate::capture::CapturedIq;
use crate::live::LiveIqSource;
use crate::rtlsdr::BoardVariant;
use crate::uplink::Uplink;
use crate::util::{lock, now_unix_ms};

/// Default and fallback capture rate.
pub const SUPPORTED_SAMPLE_RATE_HZ: u32 = 2_400_000;
/// Supported RTL-SDR sample rates (rational resampler covers 2.0 and 2.048 MS/s in addition to
/// integer multiples of 48 kHz / 240 kHz).
pub const DEFAULT_SAMPLE_RATES_HZ: [u32; 5] = [
    240_000,
    960_000,
    2_000_000,
    2_048_000,
    SUPPORTED_SAMPLE_RATE_HZ,
];
pub const MAX_GAIN_DB: f32 = 49.6;
/// Mode S needs 2 MS/s to resolve its 1 µs chips.
const MIN_ADSB_SAMPLE_RATE_HZ: u32 = 2_000_000;

/// Guard band kept clear of the capture's anti-alias roll-off: 1/12 of the rate, capped at
/// 100 kHz (20 kHz at 240 kS/s, 80 kHz at 960 kS/s, 100 kHz at 2.4 MS/s).
pub fn edge_margin_hz(sample_rate_hz: u32) -> u64 {
    (u64::from(sample_rate_hz) / 12).min(100_000)
}

pub const HF_FRONTEND_DIRECT: &str = "direct";
pub const HF_FRONTEND_V4_UPCONVERTER: &str = "v4_upconverter";
pub const HF_FRONTEND_EXTERNAL_UPCONVERTER: &str = "external_upconverter";
pub const HF_FRONTEND_DIRECT_SAMPLING_I: &str = "direct_sampling_i";
pub const HF_FRONTEND_DIRECT_SAMPLING_Q: &str = "direct_sampling_q";

/// Maps a true RF frequency to `(hw_set_freq_hz, tuner_freq_hz, hf_frontend_mode)`: the value
/// handed to `rtlsdr_set_center_freq`, the tuner LO actually used, and the HF front-end path.
///
/// The `rtl-sdr-blog` librtlsdr adds the V4's 28.8 MHz upconversion itself, so below the cutoff
/// the V4 is still set to the RF frequency while its tuner runs 28.8 MHz higher.
pub fn resolve_hf_tuning(
    rf_freq_hz: u64,
    board_variant: BoardVariant,
    direct_sampling_mode: u32,
    upconverter_offset_hz: i64,
) -> anyhow::Result<(u64, u64, &'static str)> {
    if upconverter_offset_hz != 0 {
        let hw = i64::try_from(rf_freq_hz)
            .ok()
            .and_then(|rf| rf.checked_add(upconverter_offset_hz))
            .filter(|hw| *hw > 0 && *hw <= i64::from(u32::MAX))
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "RF {rf_freq_hz} Hz with upconverter offset {upconverter_offset_hz} Hz leaves the tuner range"
                )
            })? as u64;
        let tuner = if board_variant == BoardVariant::RtlSdrBlogV4
            && direct_sampling_mode == 0
            && hw < BLOG_V4_HF_CUTOFF_HZ
        {
            hw + BLOG_V4_UPCONVERTER_OFFSET_HZ
        } else {
            hw
        };
        return Ok((hw, tuner, HF_FRONTEND_EXTERNAL_UPCONVERTER));
    }
    anyhow::ensure!(
        rf_freq_hz <= u64::from(u32::MAX),
        "RF {rf_freq_hz} Hz exceeds the tuner range"
    );
    let hf = rf_freq_hz < BLOG_V4_HF_CUTOFF_HZ;
    Ok(match (board_variant, direct_sampling_mode) {
        (BoardVariant::RtlSdrBlogV4, 0) if hf => (
            rf_freq_hz,
            rf_freq_hz + BLOG_V4_UPCONVERTER_OFFSET_HZ,
            HF_FRONTEND_V4_UPCONVERTER,
        ),
        (_, 1) if hf => (rf_freq_hz, rf_freq_hz, HF_FRONTEND_DIRECT_SAMPLING_I),
        (_, 2) if hf => (rf_freq_hz, rf_freq_hz, HF_FRONTEND_DIRECT_SAMPLING_Q),
        _ => (rf_freq_hz, rf_freq_hz, HF_FRONTEND_DIRECT),
    })
}

/// The board a receiver's capabilities describe; virtual receivers have no HF front end.
pub fn board_for_caps(caps: &pb::ReceiverCapabilities) -> BoardVariant {
    if !caps.is_virtual && caps.tuner_model == PROFILE_BLOG_V4.tuner_model {
        BoardVariant::RtlSdrBlogV4
    } else {
        BoardVariant::Generic
    }
}

/// [`resolve_hf_tuning`] for a receiver described by `caps`.
pub fn resolve_caps_tuning(
    caps: &pb::ReceiverCapabilities,
    rf_freq_hz: u64,
) -> anyhow::Result<(u64, u64, &'static str)> {
    resolve_hf_tuning(
        rf_freq_hz,
        board_for_caps(caps),
        caps.direct_sampling_mode,
        caps.upconverter_offset_hz,
    )
}

/// Largest tap offset from center that stays clear of [`edge_margin_hz`].
pub fn usable_half_span_hz(sample_rate_hz: u32) -> u64 {
    (u64::from(sample_rate_hz) / 2).saturating_sub(edge_margin_hz(sample_rate_hz))
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Tuning {
    pub center_freq_hz: u64,
    pub sample_rate_hz: u32,
    pub gain_db: f32,
}

#[derive(Debug, Clone)]
pub struct ReceiverState {
    pub caps: pb::ReceiverCapabilities,
    pub default_tuning: Tuning,
    pub default_band: String,
    pub tuning: Tuning,
    pub band: String,
    pub generation: u64,
    pub tune_epoch_id: u64,
    pub allocation: Option<pb::AllocationSpec>,
    offline_lease_ms: i64,
    pub hold_id: String,
    pub settled: bool,
    pub hardware_failed: bool,
    pub noise_floor_dbfs: f32,
    pub adc_clip_pct: f32,
    pub epoch_sample_count: u64,
    pub epoch_adc_rail_count: u64,
    pub epoch_headroom_p999_db: f32,
    pub quality_epoch_id: u64,
    pub dropped_samples: u64,
    pub settle_ms: u32,
    /// Wall time and cell count of the last full node-local sweep cycle.
    pub sweep_cycle_ms: u32,
    pub sweep_cycle_cells: u32,
    /// Sweep cells completed under the current allocation; reset whenever the allocation changes.
    pub sweep_cells_completed: u64,
}

impl ReceiverState {
    pub fn new(
        caps: pb::ReceiverCapabilities,
        default_tuning: Tuning,
        default_band: impl Into<String>,
    ) -> Self {
        let default_band = default_band.into();
        Self {
            caps,
            default_tuning,
            tuning: default_tuning,
            band: default_band.clone(),
            default_band,
            generation: 1,
            tune_epoch_id: 0,
            allocation: None,
            offline_lease_ms: 0,
            hold_id: String::new(),
            settled: false,
            hardware_failed: false,
            noise_floor_dbfs: f32::NEG_INFINITY,
            adc_clip_pct: 0.0,
            epoch_sample_count: 0,
            epoch_adc_rail_count: 0,
            epoch_headroom_p999_db: 0.0,
            quality_epoch_id: 0,
            dropped_samples: 0,
            settle_ms: 0,
            sweep_cycle_ms: 0,
            sweep_cycle_cells: 0,
            sweep_cells_completed: 0,
        }
    }

    /// Resets per-epoch receiver quality metrics on a retune or USB fault so stale clip alarms
    /// never bleed into a quiet epoch.
    pub fn clear_epoch_quality(&mut self, epoch_id: u64) {
        self.noise_floor_dbfs = f32::NEG_INFINITY;
        self.adc_clip_pct = 0.0;
        self.epoch_sample_count = 0;
        self.epoch_adc_rail_count = 0;
        self.epoch_headroom_p999_db = 0.0;
        self.quality_epoch_id = epoch_id;
    }

    /// `(tuner_freq_hz, hf_frontend_mode)` behind the current RF center, if it is tunable.
    pub fn hf_frontend(&self) -> Option<(u64, &'static str)> {
        resolve_caps_tuning(&self.caps, self.tuning.center_freq_hz)
            .ok()
            .map(|(_, tuner, mode)| (tuner, mode))
    }

    pub fn status(&self) -> pb::ReceiverStatus {
        let frontend = self.hf_frontend();
        pb::ReceiverStatus {
            receiver_id: self.caps.receiver_id.clone(),
            receiver_generation: self.generation,
            tune_epoch_id: self.tune_epoch_id,
            active_allocation_id: self
                .allocation
                .as_ref()
                .map(|a| a.allocation_id.clone())
                .unwrap_or_default(),
            center_freq_hz: self.tuning.center_freq_hz,
            sample_rate_hz: self.tuning.sample_rate_hz,
            gain_db: self.tuning.gain_db,
            adc_clip_pct: self.adc_clip_pct,
            noise_floor_dbfs: if self.noise_floor_dbfs.is_finite() {
                self.noise_floor_dbfs
            } else {
                0.0
            },
            settled: self.settled,
            hold_id: self.hold_id.clone(),
            dropped_samples: self.dropped_samples,
            hardware_failed: self.hardware_failed,
            tuner_freq_hz: frontend.map(|(tuner, _)| tuner),
            hf_frontend_mode: frontend.map_or("", |(_, mode)| mode).to_string(),
            epoch_sample_count: self.epoch_sample_count,
            epoch_adc_rail_count: self.epoch_adc_rail_count,
            epoch_headroom_p999_db: self.epoch_headroom_p999_db,
            quality_epoch_id: self.quality_epoch_id,
            settle_ms: self.settle_ms,
            sweep_cycle_ms: self.sweep_cycle_ms,
            sweep_cycle_cells: self.sweep_cycle_cells,
            sweep_cells_completed: self.sweep_cells_completed,
        }
    }

    fn revert_to_default(&mut self) {
        self.tuning = self.default_tuning;
        self.band = self.default_band.clone();
        self.allocation = None;
        self.offline_lease_ms = 0;
        self.generation += 1;
        self.settled = false;
        self.sweep_cells_completed = 0;
    }

    fn hold_change(&self, hold_id: &str, active: bool) -> pb::HoldStateChange {
        pb::HoldStateChange {
            receiver_id: self.caps.receiver_id.clone(),
            receiver_generation: self.generation,
            hold_id: hold_id.to_string(),
            active,
            center_freq_hz: self.tuning.center_freq_hz,
            watch_id: self
                .allocation
                .as_ref()
                .and_then(|a| a.taps.first())
                .map(|t| t.watch_id.clone())
                .unwrap_or_default(),
            timestamp_unix_ms: now_unix_ms(),
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct ReceiverProfile {
    pub tuner_model: &'static str,
    pub freq_range_hz: (u64, u64),
    pub antenna_desc: &'static str,
    pub bands: &'static [&'static str],
    pub filters: &'static [&'static str],
    pub bias_t_allowed: bool,
    pub gains_db: &'static [(&'static str, f32)],
    pub band_merits: &'static [(&'static str, f32)],
}

#[derive(Debug, Clone)]
pub struct ReceiverIdentity {
    pub receiver_id: String,
    pub node_id: String,
    pub site_tag: String,
    pub serial: String,
    pub lat: f64,
    pub lon: f64,
    pub is_virtual: bool,
}

impl ReceiverProfile {
    pub fn capabilities(&self, id: &ReceiverIdentity) -> pb::ReceiverCapabilities {
        pb::ReceiverCapabilities {
            receiver_id: id.receiver_id.clone(),
            node_id: id.node_id.clone(),
            serial: id.serial.clone(),
            site_tag: id.site_tag.clone(),
            lat: id.lat,
            lon: id.lon,
            tuner_model: self.tuner_model.into(),
            freq_min_hz: self.freq_range_hz.0,
            freq_max_hz: self.freq_range_hz.1,
            usable_bw_hz: 2_000_000,
            dc_notch_hz: 10_000,
            antenna_desc: self.antenna_desc.into(),
            supported_bands: self.bands.iter().map(|s| (*s).into()).collect(),
            filters: self.filters.iter().map(|s| (*s).into()).collect(),
            bias_t_allowed: self.bias_t_allowed,
            ppm: 0,
            fixed_gain_table: self
                .gains_db
                .iter()
                .map(|(k, v)| ((*k).into(), *v))
                .collect(),
            is_virtual: id.is_virtual,
            bias_t_enabled: false,
            tuner_bw_hz: 0,
            rtl_agc_enabled: false,
            direct_sampling_mode: 0,
            upconverter_offset_hz: 0,
            supported_sample_rates_hz: if id.is_virtual {
                vec![SUPPORTED_SAMPLE_RATE_HZ]
            } else {
                DEFAULT_SAMPLE_RATES_HZ.to_vec()
            },
            antenna_band_gain_db: self
                .band_merits
                .iter()
                .map(|(k, v)| ((*k).into(), *v))
                .collect(),
            freq_gain_table: Vec::new(),
            freq_merit_table: Vec::new(),
            survey_revision: 0,
            survey_overload_cells: Vec::new(),
            steps_locally: false,
        }
    }
}

pub const PROFILE_BLOG_V4: ReceiverProfile = ReceiverProfile {
    tuner_model: "r828d_v4",
    freq_range_hz: (500_000, 1_766_000_000),
    antenna_desc: "Indoor vertical dipole (VHF/2m)",
    bands: &[
        "airband", "2m", "ham_2m", "noaa", "fm", "70cm", "ism433", "ism_433", "adsb", "hf",
    ],
    filters: &["am_notch", "fm_notch", "dab_notch"],
    bias_t_allowed: true,
    gains_db: &[
        ("airband", 29.7),
        ("2m", 32.8),
        ("ham_2m", 32.8),
        ("noaa", 29.7),
        ("fm", 19.7),
        ("70cm", 36.4),
        ("ism433", 32.8),
        ("ism_433", 32.8),
        ("adsb", 44.5),
        ("hf", 29.7),
    ],
    band_merits: &[
        ("2m", 3.0),
        ("noaa", 2.5),
        ("airband", 2.0),
        ("fm", 1.5),
        ("ism433", 0.5),
        ("adsb", -2.0),
    ],
};

pub const PROFILE_GENERIC_R820T2: ReceiverProfile = ReceiverProfile {
    tuner_model: "r820t2",
    freq_range_hz: (24_000_000, 1_766_000_000),
    antenna_desc: "Wideband Whip",
    bands: &[
        "airband", "2m", "ham_2m", "noaa", "marine", "70cm", "ism433", "ism_433", "ism915", "adsb",
    ],
    filters: &[],
    bias_t_allowed: false,
    gains_db: &[
        ("airband", 29.7),
        ("2m", 32.8),
        ("ham_2m", 32.8),
        ("noaa", 29.7),
        ("marine", 29.7),
        ("70cm", 36.4),
        ("ism433", 32.8),
        ("ism_433", 32.8),
        ("ism915", 36.4),
        ("adsb", 42.1),
    ],
    band_merits: &[],
};

/// Canonical band tags (matching Core's scheduler `NAMED_BANDS`) with their RF edges; nested
/// bands come before the band that contains them.
pub const CANONICAL_BANDS: &[(&str, u64, u64)] = sparks_proto::CANONICAL_BAND_EDGES;

const FM_BROADCAST_HZ: (u64, u64) = (87_500_000, 108_000_000);

/// Folds band aliases (`ham_2m`, `ham:2m`, `ism_433`, `ism:433`, ...) onto canonical tags.
pub fn normalize_band(band: &str) -> String {
    let lower = band.trim().to_ascii_lowercase();
    let squashed: String = lower
        .chars()
        .filter(|c| !matches!(c, '_' | ':' | '-' | ' '))
        .collect();
    match squashed.as_str() {
        "ham2m" | "2m" | "vhf2m" => "2m".into(),
        "ham70cm" | "70cm" | "uhf70cm" => "70cm".into(),
        "ism433" => "ism433".into(),
        "ism915" => "ism915".into(),
        "ads" | "adsb" | "1090" | "modes" => "adsb".into(),
        "fmbroadcast" | "wfm" | "fm" | "rds" => "fm".into(),
        "noaa" | "wx" | "noaawx" => "noaa".into(),
        "air" | "airband" => "airband".into(),
        _ => lower,
    }
}

pub fn infer_allocation_band(spec: &pb::AllocationSpec, fallback: &str) -> String {
    let sample_freq = spec
        .taps
        .iter()
        .map(|t| t.freq_hz)
        .find(|&f| f > 0)
        .unwrap_or(spec.center_freq_hz);
    let inferred = (sample_freq > 0)
        .then(|| band_for_freq(sample_freq))
        .flatten()
        .or_else(|| band_for_freq(spec.center_freq_hz));
    let given = spec.band.trim();
    if !given.is_empty() {
        if let Some(inferred_band) = inferred {
            let norm = normalize_band(given);
            if let Some(&(_, lo, hi)) = CANONICAL_BANDS.iter().find(|(tag, _, _)| *tag == norm)
                && sample_freq > 0
                && !(lo..=hi).contains(&sample_freq)
            {
                return inferred_band.to_string();
            }
        }
        return spec.band.clone();
    }
    if let Some(band) = inferred {
        return band.to_string();
    }
    fallback.to_string()
}

pub fn band_for_freq(freq_hz: u64) -> Option<&'static str> {
    sparks_proto::BandPlan::for_region(sparks_proto::ItuRegion::from_env())
        .band_for_freq(freq_hz)
        .map(|a| a.tag)
}

/// A receiver that supports `hf` also supports every HF amateur subband (`160m`..`10m`).
pub fn supports_band(supported: &[String], band: &str) -> bool {
    let want = normalize_band(band);
    let hf_subband = want != "hf" && sparks_proto::is_hf_band_tag(&want);
    supported.iter().any(|s| {
        let have = normalize_band(s);
        s == "*"
            || s.eq_ignore_ascii_case("wideband")
            || have == want
            || (hf_subband && have == "hf")
    })
}

#[cfg(test)]
pub fn is_ism_band(band: &str) -> bool {
    matches!(normalize_band(band).as_str(), "ism433" | "ism915")
}

#[derive(Debug, Clone)]
pub struct Applied {
    pub receiver_id: String,
    pub tuning: Tuning,
    pub generation: u64,
    pub hold_changes: Vec<pb::HoldStateChange>,
}

/// Inside the RTL2832U resampler range (the chip rejects the 300_001..=900_000 Hz gap) and
/// cleanly decimatable to the 48 kHz voice baseband (integer or low-order rational ratio).
pub fn is_valid_rtl_sample_rate(rate_hz: u32) -> bool {
    ((225_001..=300_000).contains(&rate_hz) || (900_001..=3_200_000).contains(&rate_hz))
        && sparks_dsp::supports_decimation_rate(rate_hz, sparks_dsp::BASEBAND_RATE_HZ)
}

fn supported_rates(caps: &pb::ReceiverCapabilities) -> &[u32] {
    if caps.supported_sample_rates_hz.is_empty() {
        &DEFAULT_SAMPLE_RATES_HZ
    } else {
        &caps.supported_sample_rates_hz
    }
}

/// The requested rate when this receiver supports it, otherwise its fastest supported rate.
pub fn effective_sample_rate(caps: &pb::ReceiverCapabilities, requested_hz: u32) -> u32 {
    let rates = supported_rates(caps);
    if is_valid_rtl_sample_rate(requested_hz) && rates.contains(&requested_hz) {
        return requested_hz;
    }
    let fallback = rates
        .iter()
        .copied()
        .max()
        .unwrap_or(SUPPORTED_SAMPLE_RATE_HZ);
    if requested_hz != 0 {
        tracing::warn!(
            receiver_id = caps.receiver_id,
            "sample rate {requested_hz} Hz unsupported (rates {rates:?}); using {fallback} Hz"
        );
    }
    fallback
}

/// Mirrors core's routing gate: `supported_bands` is a routing prior, so only a dedicated
/// receiver (a declared SAW filter, or an ADS-B-only band list) refuses in-range work.
fn dedicated_refuses(caps: &pb::ReceiverCapabilities, center_freq_hz: u64) -> bool {
    if crate::survey::saw_filter_blocks_freq(&caps.filters, center_freq_hz) {
        return true;
    }
    let adsb_only = !caps.supported_bands.is_empty()
        && caps
            .supported_bands
            .iter()
            .all(|b| normalize_band(b) == "adsb");
    adsb_only && !(1_089_000_000..=1_091_000_000).contains(&center_freq_hz)
}

pub fn validate_allocation(
    policy: &BandPolicy,
    caps: &pb::ReceiverCapabilities,
    spec: &pb::AllocationSpec,
) -> Result<(), String> {
    if !is_valid_rtl_sample_rate(spec.sample_rate_hz)
        || !supported_rates(caps).contains(&spec.sample_rate_hz)
    {
        return Err(format!(
            "unsupported sample rate {} Hz; receiver '{}' runs at {:?} Hz",
            spec.sample_rate_hz,
            caps.receiver_id,
            supported_rates(caps)
        ));
    }
    if !spec.fixed_gain_db.is_finite() || !(0.0..=MAX_GAIN_DB).contains(&spec.fixed_gain_db) {
        return Err(format!(
            "fixed gain {} dB outside 0..={MAX_GAIN_DB} dB",
            spec.fixed_gain_db
        ));
    }
    policy.check_span(spec.center_freq_hz, spec.sample_rate_hz)?;
    if !(caps.freq_min_hz..=caps.freq_max_hz).contains(&spec.center_freq_hz) {
        return Err(format!(
            "center {} Hz outside receiver range {}..={} Hz",
            spec.center_freq_hz, caps.freq_min_hz, caps.freq_max_hz
        ));
    }
    resolve_caps_tuning(caps, spec.center_freq_hz).map_err(|e| format!("{e:#}"))?;
    if dedicated_refuses(caps, spec.center_freq_hz) {
        return Err(format!(
            "receiver '{}' is dedicated to its filter passband; {} Hz is outside it",
            caps.receiver_id, spec.center_freq_hz
        ));
    }
    let needs_adsb =
        spec.band == "adsb" || spec.taps.iter().any(|t| t.mode() == pb::DemodMode::RawAdsb);
    if needs_adsb && spec.sample_rate_hz < MIN_ADSB_SAMPLE_RATE_HZ {
        return Err(format!(
            "ADS-B needs at least {MIN_ADSB_SAMPLE_RATE_HZ} Hz sampling; allocation runs at {} Hz",
            spec.sample_rate_hz
        ));
    }
    validate_taps(&spec.taps, spec.center_freq_hz, spec.sample_rate_hz)?;
    for (idx, cell) in spec.sweep_cells.iter().enumerate() {
        let rate = if cell.sample_rate_hz == 0 {
            spec.sample_rate_hz
        } else {
            cell.sample_rate_hz
        };
        if !is_valid_rtl_sample_rate(rate) || !supported_rates(caps).contains(&rate) {
            return Err(format!(
                "sweep cell {idx} sample rate {rate} Hz unsupported"
            ));
        }
        if !cell.fixed_gain_db.is_finite() || !(0.0..=50.0).contains(&cell.fixed_gain_db) {
            return Err(format!(
                "sweep cell {idx} gain {} dB outside 0..=50 dB",
                cell.fixed_gain_db
            ));
        }
        policy.check_span(cell.center_freq_hz, rate)?;
        if !(caps.freq_min_hz..=caps.freq_max_hz).contains(&cell.center_freq_hz) {
            return Err(format!(
                "sweep cell {idx} center {} Hz outside receiver range {}..={} Hz",
                cell.center_freq_hz, caps.freq_min_hz, caps.freq_max_hz
            ));
        }
        resolve_caps_tuning(caps, cell.center_freq_hz).map_err(|e| format!("{e:#}"))?;
        validate_taps(&cell.taps, cell.center_freq_hz, rate)
            .map_err(|e| format!("sweep cell {idx}: {e}"))?;
    }
    Ok(())
}

fn validate_taps(
    taps: &[pb::TapSpec],
    center_freq_hz: u64,
    sample_rate_hz: u32,
) -> Result<(), String> {
    let half_span = usable_half_span_hz(sample_rate_hz);
    for tap in taps {
        if tap.freq_hz.abs_diff(center_freq_hz) > half_span {
            return Err(format!(
                "tap '{}' at {} Hz lies outside the usable span around {} Hz",
                tap.tap_id, tap.freq_hz, center_freq_hz
            ));
        }
        let mode = tap.mode();
        let wfm_outside_broadcast = mode == pb::DemodMode::WfmMpx
            && !(FM_BROADCAST_HZ.0..=FM_BROADCAST_HZ.1).contains(&tap.freq_hz);
        if mode == pb::DemodMode::Unspecified || wfm_outside_broadcast {
            return Err(format!(
                "tap '{}' requests unsupported demod mode {} at {} Hz",
                tap.tap_id,
                mode.as_str_name(),
                tap.freq_hz
            ));
        }
        if mode == pb::DemodMode::WfmMpx {
            let offset = tap.freq_hz.abs_diff(center_freq_hz);
            let wfm_rate = sparks_dsp::WFM_MPX_RATE_HZ;
            if !sparks_dsp::supports_decimation_rate(sample_rate_hz, wfm_rate)
                || offset + u64::from(sparks_dsp::WFM_CHANNEL_HALF_WIDTH_HZ)
                    > u64::from(sample_rate_hz) / 2
            {
                return Err(format!(
                    "tap '{}' needs a multiple of {wfm_rate} Hz with ±{} Hz of room; \
                     {} Hz offset at {} Hz sampling has neither",
                    tap.tap_id,
                    sparks_dsp::WFM_CHANNEL_HALF_WIDTH_HZ,
                    offset,
                    sample_rate_hz
                ));
            }
        }
        if tap.dynamic_energy && tap.subband_end_hz < tap.subband_start_hz {
            return Err(format!(
                "tap '{}' has an inverted dynamic sub-band {}..{} Hz",
                tap.tap_id, tap.subband_start_hz, tap.subband_end_hz
            ));
        }
    }
    Ok(())
}

pub struct ControlPlane {
    node_id: String,
    site_tag: String,
    policy: BandPolicy,
    receivers: Vec<ReceiverState>,
    online: bool,
    offline_since_ms: Option<i64>,
}

impl ControlPlane {
    pub fn new(
        node_id: impl Into<String>,
        site_tag: impl Into<String>,
        receivers: Vec<ReceiverState>,
    ) -> Self {
        Self {
            node_id: node_id.into(),
            site_tag: site_tag.into(),
            policy: BandPolicy::default_rx_only(),
            receivers,
            online: false,
            offline_since_ms: None,
        }
    }

    pub fn receivers(&self) -> &[ReceiverState] {
        &self.receivers
    }

    pub fn add_receiver(&mut self, rx: ReceiverState) -> bool {
        if self
            .receivers
            .iter()
            .any(|r| r.caps.receiver_id == rx.caps.receiver_id)
        {
            return false;
        }
        self.receivers.push(rx);
        true
    }

    pub fn set_online(&mut self, online: bool, now_ms: i64) {
        if self.online != online {
            self.offline_since_ms = (!online).then_some(now_ms);
            self.online = online;
        }
    }

    /// Expires allocations whose offline lease has elapsed while disconnected from Core.
    /// Returns `(receiver_id, default_tuning)` pairs that the caller should realize on hardware.
    pub fn expire_offline_allocations(&mut self, now_ms: i64) -> Vec<(String, Tuning)> {
        let Some(since) = self.offline_since_ms else {
            return Vec::new();
        };
        let mut expired = Vec::new();
        for rx in &mut self.receivers {
            if rx.allocation.is_some() && now_ms >= since.saturating_add(rx.offline_lease_ms) {
                rx.hold_id.clear();
                rx.revert_to_default();
                expired.push((rx.caps.receiver_id.clone(), rx.tuning));
            }
        }
        expired
    }

    pub fn node_id(&self) -> &str {
        &self.node_id
    }

    pub fn site_tag(&self) -> &str {
        &self.site_tag
    }

    pub fn receiver(&self, receiver_id: &str) -> Option<&ReceiverState> {
        self.receivers
            .iter()
            .find(|r| r.caps.receiver_id == receiver_id)
    }

    pub fn receiver_mut(&mut self, receiver_id: &str) -> Option<&mut ReceiverState> {
        self.receivers
            .iter_mut()
            .find(|r| r.caps.receiver_id == receiver_id)
    }

    pub fn snapshot(&self, spool_evictions: u64) -> pb::ReceiverSnapshot {
        pb::ReceiverSnapshot {
            node_id: self.node_id.clone(),
            site_tag: self.site_tag.clone(),
            timestamp_unix_ms: now_unix_ms(),
            receivers: self.receivers.iter().map(|r| r.caps.clone()).collect(),
            statuses: self.statuses(),
            spool_evictions,
        }
    }

    pub fn statuses(&self) -> Vec<pb::ReceiverStatus> {
        self.receivers.iter().map(ReceiverState::status).collect()
    }

    fn target(&mut self, receiver_id: &str) -> Result<&mut ReceiverState, String> {
        self.receiver_mut(receiver_id)
            .ok_or_else(|| format!("unknown receiver '{receiver_id}'"))
    }

    pub fn apply(&mut self, cmd: &pb::ApplyAllocation) -> Result<Applied, String> {
        let spec = cmd
            .allocation
            .as_ref()
            .ok_or("apply_allocation carries no allocation")?;
        let policy = self.policy.clone();
        let rx = self.target(&spec.receiver_id)?;
        check_generation(rx, cmd.expected_generation)?;
        let spec = &pb::AllocationSpec {
            sample_rate_hz: effective_sample_rate(&rx.caps, spec.sample_rate_hz),
            ..spec.clone()
        };
        validate_allocation(&policy, &rx.caps, spec)?;

        let mut hold_changes = Vec::new();
        let released = (!rx.hold_id.is_empty() && rx.hold_id != spec.hold_id)
            .then(|| (rx.clone(), rx.hold_id.clone()));
        let tuning = Tuning {
            center_freq_hz: spec.center_freq_hz,
            sample_rate_hz: spec.sample_rate_hz,
            gain_db: spec.fixed_gain_db,
        };
        if tuning != rx.tuning {
            rx.settled = false;
        }
        rx.tuning = tuning;
        rx.band = infer_allocation_band(spec, &rx.default_band);
        rx.offline_lease_ms = spec
            .offline_deadline_unix_ms
            .saturating_sub(now_unix_ms())
            .max(0);
        rx.allocation = Some(spec.clone());
        rx.sweep_cells_completed = 0;
        rx.hold_id = spec.hold_id.clone();
        rx.generation += 1;
        if let Some((before, released_hold)) = released {
            let mut change = before.hold_change(&released_hold, false);
            change.receiver_generation = rx.generation;
            hold_changes.push(change);
        }
        if !rx.hold_id.is_empty() {
            hold_changes.push(rx.hold_change(&rx.hold_id.clone(), true));
        }
        Ok(applied(rx, hold_changes))
    }

    pub fn release(&mut self, cmd: &pb::ReleaseAllocation) -> Result<Applied, String> {
        let rx = self.target(&cmd.receiver_id)?;
        check_generation(rx, cmd.expected_generation)?;
        match &rx.allocation {
            Some(a) if a.allocation_id == cmd.allocation_id => {}
            Some(a) => {
                return Err(format!(
                    "allocation '{}' is not active; '{}' is",
                    cmd.allocation_id, a.allocation_id
                ));
            }
            None => return Err(format!("allocation '{}' is not active", cmd.allocation_id)),
        }
        let mut hold_changes = Vec::new();
        let released_hold = std::mem::take(&mut rx.hold_id);
        let before = rx.clone();
        rx.revert_to_default();
        if !released_hold.is_empty() {
            let mut change = before.hold_change(&released_hold, false);
            change.receiver_generation = rx.generation;
            hold_changes.push(change);
        }
        Ok(applied(rx, hold_changes))
    }

    pub fn revoke_hold(&mut self, cmd: &pb::RevokeHoldCover) -> Result<Applied, String> {
        let rx = self.target(&cmd.receiver_id)?;
        if rx.hold_id.is_empty() || rx.hold_id != cmd.hold_id {
            return Err(format!(
                "hold '{}' is not active on receiver '{}'",
                cmd.hold_id, cmd.receiver_id
            ));
        }
        let released_hold = std::mem::take(&mut rx.hold_id);
        let before = rx.clone();
        rx.revert_to_default();
        let mut change = before.hold_change(&released_hold, false);
        change.receiver_generation = rx.generation;
        Ok(applied(rx, vec![change]))
    }
}

fn check_generation(rx: &ReceiverState, expected: u64) -> Result<(), String> {
    if expected == rx.generation {
        Ok(())
    } else {
        Err(format!(
            "stale generation: command expected {expected}, receiver '{}' is at {}",
            rx.caps.receiver_id, rx.generation
        ))
    }
}

fn applied(rx: &ReceiverState, hold_changes: Vec<pb::HoldStateChange>) -> Applied {
    Applied {
        receiver_id: rx.caps.receiver_id.clone(),
        tuning: rx.tuning,
        generation: rx.generation,
        hold_changes,
    }
}

/// What a receiver backend must provide; everything else about the node is backend-agnostic.
pub trait Driver: Send + Sync + 'static {
    fn plane(&self) -> &Mutex<ControlPlane>;

    /// Moves the physical (or simulated) receiver to the tuning the plane has just committed.
    fn realize(&self, receiver_id: &str, tuning: &Tuning) -> anyhow::Result<()>;

    /// Applies default tuning after offline lease expiry; hardware drivers stage the tuning for
    /// reopen if the dongle is currently disconnected.
    fn realize_default(&self, receiver_id: &str, tuning: &Tuning) -> anyhow::Result<()> {
        self.realize(receiver_id, tuning)
    }

    fn capture(
        &self,
        request: &pb::CaptureRequest,
    ) -> impl Future<Output = anyhow::Result<CapturedIq>> + Send;

    /// Read-only IQ for a passive live audio session; `None` for an unknown receiver.
    fn live_source(&self, _receiver_id: &str) -> Option<Box<dyn LiveIqSource>> {
        None
    }

    /// Starts process-lifetime telemetry producers.
    fn start(self: &std::sync::Arc<Self>, uplink: Uplink);

    fn session_opened(&self) {}
}

pub struct Executed {
    pub result: pb::CommandResult,
    pub hold_changes: Vec<pb::HoldStateChange>,
}

fn target_receiver(payload: &pb::control_command::Payload) -> Option<&str> {
    use pb::control_command::Payload;
    match payload {
        Payload::ApplyAllocation(a) => a.allocation.as_ref().map(|s| s.receiver_id.as_str()),
        Payload::ReleaseAllocation(r) => Some(&r.receiver_id),
        Payload::RevokeHoldCover(r) => Some(&r.receiver_id),
        Payload::CaptureRequest(c) => Some(&c.receiver_id),
        Payload::LiveAudioStart(s) => Some(&s.receiver_id),
        Payload::LiveAudioStop(s) => Some(&s.receiver_id),
    }
}

pub fn receiver_generation<D: Driver>(driver: &D, receiver_id: &str) -> u64 {
    lock(driver.plane())
        .receiver(receiver_id)
        .map_or(0, |r| r.generation)
}

/// Runs an allocation-affecting command: validates, commits to the plane, realizes on the backend,
/// and rolls the plane back if the backend refuses.
pub fn execute<D: Driver>(driver: &D, command: &pb::ControlCommand) -> Executed {
    use pb::control_command::Payload;
    let reject = |error: String, generation: u64| Executed {
        result: pb::CommandResult {
            command_id: command.command_id.clone(),
            accepted: false,
            error,
            receiver_generation: generation,
        },
        hold_changes: Vec::new(),
    };
    let Some(payload) = &command.payload else {
        return reject("command carries no payload".into(), 0);
    };
    let receiver_id = target_receiver(payload).unwrap_or_default().to_string();

    let mut plane = lock(driver.plane());
    let backup = plane.receiver(&receiver_id).cloned();
    let outcome = match payload {
        Payload::ApplyAllocation(a) => plane.apply(a),
        Payload::ReleaseAllocation(r) => plane.release(r),
        Payload::RevokeHoldCover(r) => plane.revoke_hold(r),
        Payload::CaptureRequest(_) => Err("capture requests are not allocation commands".into()),
        Payload::LiveAudioStart(_) | Payload::LiveAudioStop(_) => {
            Err("live audio commands are not allocation commands".into())
        }
    };
    let generation_now =
        |plane: &ControlPlane| plane.receiver(&receiver_id).map_or(0, |r| r.generation);

    match outcome {
        Err(error) => {
            let generation = generation_now(&plane);
            reject(error, generation)
        }
        Ok(applied) => {
            drop(plane);
            let realized = match payload {
                Payload::ApplyAllocation(_) => {
                    driver.realize(&applied.receiver_id, &applied.tuning)
                }
                _ => driver.realize_default(&applied.receiver_id, &applied.tuning),
            };
            match realized {
                Ok(()) => Executed {
                    result: pb::CommandResult {
                        command_id: command.command_id.clone(),
                        accepted: true,
                        error: String::new(),
                        receiver_generation: applied.generation,
                    },
                    hold_changes: applied.hold_changes,
                },
                Err(error) => {
                    let mut plane = lock(driver.plane());
                    if let (Some(backup), Some(slot)) = (backup, plane.receiver_mut(&receiver_id))
                        && slot.generation == applied.generation
                    {
                        *slot = backup;
                    }
                    let generation = generation_now(&plane);
                    reject(format!("receiver refused tuning: {error:#}"), generation)
                }
            }
        }
    }
}

#[cfg(test)]
pub mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use super::*;

    pub const RX: &str = "phx-v4-01";

    pub fn caps() -> pb::ReceiverCapabilities {
        pb::ReceiverCapabilities {
            receiver_id: RX.into(),
            node_id: "node-test".into(),
            freq_min_hz: 500_000,
            freq_max_hz: 1_766_000_000,
            supported_bands: vec!["airband".into(), "ham_2m".into(), "noaa".into()],
            ..Default::default()
        }
    }

    pub fn state() -> ReceiverState {
        ReceiverState::new(
            caps(),
            Tuning {
                center_freq_hz: 162_475_000,
                sample_rate_hz: SUPPORTED_SAMPLE_RATE_HZ,
                gain_db: 29.7,
            },
            "noaa",
        )
    }

    pub fn spec(center_freq_hz: u64) -> pb::AllocationSpec {
        pb::AllocationSpec {
            allocation_id: "alloc-1".into(),
            receiver_id: RX.into(),
            receiver_generation: 1,
            center_freq_hz,
            sample_rate_hz: SUPPORTED_SAMPLE_RATE_HZ,
            fixed_gain_db: 29.7,
            band: "airband".into(),
            ..Default::default()
        }
    }

    pub fn apply(spec: pb::AllocationSpec, expected_generation: u64) -> pb::ApplyAllocation {
        pb::ApplyAllocation {
            allocation: Some(spec),
            expected_generation,
        }
    }

    pub fn command(payload: pb::control_command::Payload) -> pb::ControlCommand {
        pb::ControlCommand {
            command_id: "cmd-1".into(),
            payload: Some(payload),
        }
    }

    pub struct TestDriver {
        plane: Mutex<ControlPlane>,
        pub realized: AtomicUsize,
        pub refuse: AtomicBool,
        supersede: AtomicBool,
    }

    impl TestDriver {
        pub fn new() -> Self {
            Self {
                plane: Mutex::new(ControlPlane::new("node-test", "PHX", vec![state()])),
                realized: AtomicUsize::new(0),
                refuse: AtomicBool::new(false),
                supersede: AtomicBool::new(false),
            }
        }
    }

    impl Driver for TestDriver {
        fn plane(&self) -> &Mutex<ControlPlane> {
            &self.plane
        }

        fn realize(&self, _: &str, _: &Tuning) -> anyhow::Result<()> {
            let mut plane = self
                .plane
                .try_lock()
                .expect("plane locked during realization");
            if self.supersede.load(Ordering::SeqCst) {
                plane.receiver_mut(RX).unwrap().generation += 1;
            }
            self.realized.fetch_add(1, Ordering::SeqCst);
            if self.refuse.load(Ordering::SeqCst) {
                anyhow::bail!("usb stall");
            }
            Ok(())
        }

        fn realize_default(&self, _: &str, tuning: &Tuning) -> anyhow::Result<()> {
            assert_eq!(
                self.plane
                    .try_lock()
                    .unwrap()
                    .receiver(RX)
                    .unwrap()
                    .default_tuning,
                *tuning
            );
            Ok(())
        }

        async fn capture(&self, _: &pb::CaptureRequest) -> anyhow::Result<CapturedIq> {
            anyhow::bail!("not used")
        }

        fn start(self: &std::sync::Arc<Self>, _: Uplink) {}
    }

    #[test]
    fn whole_span_overlap_with_blocked_band_is_rejected() {
        let policy = BandPolicy::default_rx_only();
        let mut allocation = spec(928_200_000);
        allocation.band = String::new();
        let err = validate_allocation(&policy, &caps(), &allocation).unwrap_err();
        assert!(err.contains("pocsag_flex_929"), "{err}");

        let mut cellular = spec(850_000_000);
        cellular.band = String::new();
        assert!(validate_allocation(&policy, &caps(), &cellular).is_err());
        assert!(validate_allocation(&policy, &caps(), &spec(119_500_000)).is_ok());
    }

    #[test]
    fn rejects_bad_rate_gain_band_range_and_taps() {
        let policy = BandPolicy::default_rx_only();
        let mut a = spec(119_500_000);
        for good in [960_000, 2_000_000, 2_048_000, 2_400_000] {
            a.sample_rate_hz = good;
            assert!(validate_allocation(&policy, &caps(), &a).is_ok(), "{good}");
        }
        for bad in [0, 500_000, 999_999, 3_500_000] {
            a.sample_rate_hz = bad;
            assert!(
                validate_allocation(&policy, &caps(), &a)
                    .unwrap_err()
                    .contains("sample rate"),
                "{bad}"
            );
        }

        let mut a = spec(119_500_000);
        a.fixed_gain_db = 60.0;
        assert!(
            validate_allocation(&policy, &caps(), &a)
                .unwrap_err()
                .contains("gain")
        );

        let mut a = spec(119_500_000);
        a.band = "gmrs".into();
        assert!(
            validate_allocation(&policy, &caps(), &a).is_ok(),
            "supported_bands is a routing prior, not a node-side gate"
        );
        let mut saw = caps();
        saw.filters = vec!["saw_1090".into()];
        assert!(
            validate_allocation(&policy, &saw, &spec(119_500_000))
                .unwrap_err()
                .contains("dedicated")
        );

        let a = spec(100_000);
        assert!(
            validate_allocation(&policy, &caps(), &a)
                .unwrap_err()
                .contains("range")
        );

        let mut a = spec(119_500_000);
        a.taps.push(pb::TapSpec {
            tap_id: "far".into(),
            freq_hz: 121_000_000,
            mode: pb::DemodMode::Am as i32,
            ..Default::default()
        });
        assert!(
            validate_allocation(&policy, &caps(), &a)
                .unwrap_err()
                .contains("outside")
        );

        a.taps[0].freq_hz = 119_700_000;
        a.taps[0].mode = pb::DemodMode::WfmMpx as i32;
        assert!(
            validate_allocation(&policy, &caps(), &a)
                .unwrap_err()
                .contains("demod")
        );

        a.taps[0].mode = pb::DemodMode::Am as i32;
        assert!(validate_allocation(&policy, &caps(), &a).is_ok());

        let cell = |center_freq_hz, tap_hz| pb::SweepCellSpec {
            center_freq_hz,
            fixed_gain_db: 29.7,
            dwell_ms: 5_000,
            taps: vec![pb::TapSpec {
                tap_id: "hop".into(),
                freq_hz: tap_hz,
                mode: pb::DemodMode::Am as i32,
                ..Default::default()
            }],
            ..Default::default()
        };
        a.sweep_cells = vec![
            cell(119_500_000, 119_700_000),
            cell(126_500_000, 126_300_000),
        ];
        assert!(validate_allocation(&policy, &caps(), &a).is_ok());
        a.sweep_cells[1].taps[0].freq_hz = 119_700_000;
        assert!(
            validate_allocation(&policy, &caps(), &a)
                .unwrap_err()
                .contains("sweep cell 1: tap 'hop'")
        );
    }

    #[test]
    fn apply_bumps_generation_and_checks_expectation() {
        let mut plane = ControlPlane::new("n", "PHX", vec![state()]);
        let err = plane.apply(&apply(spec(119_500_000), 7)).unwrap_err();
        assert!(err.contains("stale generation"), "{err}");

        let applied = plane.apply(&apply(spec(119_500_000), 1)).unwrap();
        assert_eq!(applied.generation, 2);
        assert_eq!(applied.tuning.center_freq_hz, 119_500_000);
        let rx = plane.receiver(RX).unwrap();
        assert_eq!(rx.band, "airband");
        assert!(!rx.settled);
        assert_eq!(rx.status().active_allocation_id, "alloc-1");
    }

    #[test]
    fn allocation_sample_rate_is_honored_or_falls_back_to_default() {
        let mut plane = ControlPlane::new("n", "PHX", vec![state()]);
        let mut generation = 1;
        for (requested, actual) in [
            (240_000, 240_000),
            (960_000, 960_000),
            (0, SUPPORTED_SAMPLE_RATE_HZ),
            (500_000, SUPPORTED_SAMPLE_RATE_HZ),
            (1_024_000, SUPPORTED_SAMPLE_RATE_HZ),
            (1_920_000, SUPPORTED_SAMPLE_RATE_HZ),
            (2_400_000, 2_400_000),
        ] {
            let mut s = spec(119_500_000);
            s.sample_rate_hz = requested;
            let applied = plane.apply(&apply(s, generation)).unwrap();
            generation = applied.generation;
            assert_eq!(applied.tuning.sample_rate_hz, actual, "{requested}");
            let rx = plane.receiver(RX).unwrap();
            assert_eq!(rx.status().sample_rate_hz, actual);
            assert_eq!(rx.allocation.as_ref().unwrap().sample_rate_hz, actual);
        }

        let mut wide = state();
        wide.caps.supported_sample_rates_hz = vec![1_920_000, 2_400_000];
        let mut plane = ControlPlane::new("n", "PHX", vec![wide]);
        let mut s = spec(119_500_000);
        s.sample_rate_hz = 1_920_000;
        assert_eq!(
            plane.apply(&apply(s, 1)).unwrap().tuning.sample_rate_hz,
            1_920_000
        );

        let mut narrow = spec(146_520_000);
        narrow.band = "ham_2m".into();
        narrow.sample_rate_hz = 240_000;
        narrow.taps = vec![pb::TapSpec {
            tap_id: "far".into(),
            freq_hz: 146_640_000,
            mode: pb::DemodMode::Nfm as i32,
            ..Default::default()
        }];
        let mut plane = ControlPlane::new("n", "PHX", vec![state()]);
        let err = plane.apply(&apply(narrow, 1)).unwrap_err();
        assert!(err.contains("usable span"), "{err}");
    }

    #[test]
    fn edge_margin_scales_with_sample_rate() {
        for (rate, margin, half_span) in [
            (240_000, 20_000, 100_000),
            (960_000, 80_000, 400_000),
            (2_400_000, 100_000, 1_100_000),
        ] {
            assert_eq!(edge_margin_hz(rate), margin, "{rate}");
            assert_eq!(usable_half_span_hz(rate), half_span, "{rate}");
        }

        let policy = BandPolicy::default_rx_only();
        let mut narrow = spec(146_520_000);
        narrow.band = "ham_2m".into();
        narrow.sample_rate_hz = 240_000;
        for (offset, ok) in [(60_000, true), (100_000, true), (100_001, false)] {
            narrow.taps = vec![pb::TapSpec {
                tap_id: "t".into(),
                freq_hz: 146_520_000 + offset,
                mode: pb::DemodMode::Nfm as i32,
                ..Default::default()
            }];
            assert_eq!(
                validate_allocation(&policy, &caps(), &narrow).is_ok(),
                ok,
                "{offset}"
            );
        }
    }

    #[test]
    fn adsb_and_wfm_need_compatible_sample_rates() {
        let policy = BandPolicy::default_rx_only();
        let mut adsb_caps = caps();
        adsb_caps.supported_bands.push("adsb".into());
        let mut adsb = spec(1_090_000_000);
        adsb.band = "adsb".into();
        for (rate, ok) in [(240_000, false), (960_000, false), (2_400_000, true)] {
            adsb.sample_rate_hz = rate;
            let res = validate_allocation(&policy, &adsb_caps, &adsb);
            assert_eq!(res.is_ok(), ok, "{rate}: {res:?}");
        }
        let mut raw = spec(1_090_000_000);
        raw.band = String::new();
        raw.sample_rate_hz = 960_000;
        raw.taps = vec![pb::TapSpec {
            tap_id: "es".into(),
            freq_hz: 1_090_000_000,
            mode: pb::DemodMode::RawAdsb as i32,
            ..Default::default()
        }];
        assert!(
            validate_allocation(&policy, &caps(), &raw)
                .unwrap_err()
                .contains("ADS-B")
        );

        let mut fm_caps = caps();
        fm_caps.supported_bands.push("fm".into());
        let mut fm = spec(98_000_000);
        fm.band = "fm".into();
        let wfm = |offset: i64| pb::TapSpec {
            tap_id: "kjzz".into(),
            freq_hz: (98_000_000 + offset) as u64,
            mode: pb::DemodMode::WfmMpx as i32,
            ..Default::default()
        };
        for (rate, offset, ok) in [
            (2_400_000, 0, true),
            (2_400_000, 1_000_000, true),
            (2_400_000, 1_075_001, false),
            (960_000, 355_000, true),
            (960_000, -355_001, false),
            (240_000, 0, false),
        ] {
            fm.sample_rate_hz = rate;
            fm.taps = vec![wfm(offset)];
            let res = validate_allocation(&policy, &fm_caps, &fm);
            assert_eq!(res.is_ok(), ok, "{rate} {offset}: {res:?}");
        }
        let mut odd_caps = fm_caps.clone();
        odd_caps.supported_sample_rates_hz = vec![1_200_000, 1_920_000];
        fm.sample_rate_hz = 1_920_000;
        fm.taps = vec![wfm(0)];
        assert!(validate_allocation(&policy, &odd_caps, &fm).is_ok());
        odd_caps.supported_sample_rates_hz = vec![999_999];
        fm.sample_rate_hz = 999_999;
        assert!(validate_allocation(&policy, &odd_caps, &fm).is_err());
    }

    #[test]
    fn tuning_preserving_update_keeps_settled() {
        let mut plane = ControlPlane::new("n", "PHX", vec![state()]);
        let first = plane.apply(&apply(spec(119_500_000), 1)).unwrap();
        plane.receiver_mut(RX).unwrap().settled = true;
        let mut masked = spec(119_500_000);
        masked.birdie_masks = vec![pb::BirdieMask {
            freq_hz: 119_600_000,
            half_bw_hz: 5_000,
        }];
        let second = plane.apply(&apply(masked, first.generation)).unwrap();
        assert_eq!(second.generation, first.generation + 1);
        assert!(plane.receiver(RX).unwrap().settled);

        let moved = plane
            .apply(&apply(spec(119_600_000), second.generation))
            .unwrap();
        assert_eq!(moved.tuning.center_freq_hz, 119_600_000);
        assert!(!plane.receiver(RX).unwrap().settled);
    }

    #[test]
    fn release_reverts_to_default_tuning() {
        let mut plane = ControlPlane::new("n", "PHX", vec![state()]);
        plane.apply(&apply(spec(119_500_000), 1)).unwrap();

        let wrong = pb::ReleaseAllocation {
            receiver_id: RX.into(),
            allocation_id: "other".into(),
            expected_generation: 2,
        };
        assert!(plane.release(&wrong).is_err());

        let release = pb::ReleaseAllocation {
            allocation_id: "alloc-1".into(),
            ..wrong
        };
        let applied = plane.release(&release).unwrap();
        assert_eq!(applied.generation, 3);
        assert_eq!(applied.tuning.center_freq_hz, 162_475_000);
        assert!(plane.receiver(RX).unwrap().allocation.is_none());
    }

    #[test]
    fn hold_cover_lifecycle_emits_state_changes() {
        let mut plane = ControlPlane::new("n", "PHX", vec![state()]);
        let mut cover = spec(119_500_000);
        cover.hold_id = "hold-9".into();
        cover.taps.push(pb::TapSpec {
            tap_id: "t".into(),
            watch_id: "watch-2m".into(),
            freq_hz: 119_500_000,
            mode: pb::DemodMode::Am as i32,
            ..Default::default()
        });
        let applied = plane.apply(&apply(cover, 1)).unwrap();
        assert_eq!(applied.hold_changes.len(), 1);
        let on = &applied.hold_changes[0];
        assert!(on.active && on.hold_id == "hold-9" && on.watch_id == "watch-2m");
        assert_eq!(plane.receiver(RX).unwrap().status().hold_id, "hold-9");

        let wrong = pb::RevokeHoldCover {
            receiver_id: RX.into(),
            hold_id: "nope".into(),
        };
        assert!(plane.revoke_hold(&wrong).is_err());

        let revoked = plane
            .revoke_hold(&pb::RevokeHoldCover {
                hold_id: "hold-9".into(),
                ..wrong
            })
            .unwrap();
        assert!(!revoked.hold_changes[0].active);
        assert_eq!(revoked.generation, 3);
        assert_eq!(revoked.tuning.center_freq_hz, 162_475_000);
        assert!(plane.receiver(RX).unwrap().hold_id.is_empty());
    }

    #[test]
    fn execute_reports_accept_and_reject_results() {
        let driver = TestDriver::new();

        let ok = execute(
            &driver,
            &command(pb::control_command::Payload::ApplyAllocation(apply(
                spec(119_500_000),
                1,
            ))),
        );
        assert!(ok.result.accepted, "{:?}", ok.result);
        assert_eq!(ok.result.command_id, "cmd-1");
        assert_eq!(ok.result.receiver_generation, 2);
        assert_eq!(driver.realized.load(Ordering::SeqCst), 1);

        let blocked = execute(
            &driver,
            &command(pb::control_command::Payload::ApplyAllocation(apply(
                spec(930_000_000),
                2,
            ))),
        );
        assert!(!blocked.result.accepted);
        assert!(
            blocked.result.error.contains("blocked band"),
            "{:?}",
            blocked.result
        );
        assert_eq!(blocked.result.receiver_generation, 2);
        assert_eq!(driver.realized.load(Ordering::SeqCst), 1);

        let empty = execute(&driver, &pb::ControlCommand::default());
        assert!(!empty.result.accepted);
    }

    #[test]
    fn disconnected_release_and_revoke_stage_defaults() {
        use pb::control_command::Payload;
        for revoke in [false, true] {
            let d = TestDriver::new();
            let mut alloc = spec(119_500_000);
            alloc.hold_id = "hold".into();
            let accepted = execute(&d, &command(Payload::ApplyAllocation(apply(alloc, 1))));
            assert!(accepted.result.accepted);
            d.refuse.store(true, Ordering::SeqCst);
            let cmd = if revoke {
                Payload::RevokeHoldCover(pb::RevokeHoldCover {
                    receiver_id: RX.into(),
                    hold_id: "hold".into(),
                })
            } else {
                Payload::ReleaseAllocation(pb::ReleaseAllocation {
                    receiver_id: RX.into(),
                    allocation_id: "alloc-1".into(),
                    expected_generation: 2,
                })
            };
            assert!(execute(&d, &command(cmd)).result.accepted);
            assert!(lock(d.plane()).receiver(RX).unwrap().allocation.is_none());
        }
    }

    #[test]
    fn failed_realization_preserves_newer_generation() {
        let d = TestDriver::new();
        d.refuse.store(true, Ordering::SeqCst);
        d.supersede.store(true, Ordering::SeqCst);
        let result = execute(
            &d,
            &command(pb::control_command::Payload::ApplyAllocation(apply(
                spec(119_500_000),
                1,
            ))),
        );
        assert!(!result.result.accepted);
        assert_eq!(result.result.receiver_generation, 3);
    }

    #[test]
    fn execute_rolls_back_when_backend_refuses() {
        let driver = TestDriver::new();
        driver.refuse.store(true, Ordering::SeqCst);
        let refused = execute(
            &driver,
            &command(pb::control_command::Payload::ApplyAllocation(apply(
                spec(119_500_000),
                1,
            ))),
        );
        assert!(!refused.result.accepted);
        assert!(refused.result.error.contains("usb stall"));
        let plane = lock(driver.plane());
        let rx = plane.receiver(RX).unwrap();
        assert_eq!(rx.generation, 1);
        assert_eq!(rx.tuning.center_freq_hz, 162_475_000);
        assert!(rx.allocation.is_none());
    }

    #[test]
    fn band_aliases_normalize_to_canonical_tags() {
        for (alias, canon) in [
            ("ham_2m", "2m"),
            ("ham:2m", "2m"),
            ("2m", "2m"),
            ("ism_433", "ism433"),
            ("ism:433", "ism433"),
            ("ISM433", "ism433"),
            ("ham:70cm", "70cm"),
            ("airband", "airband"),
            ("weird", "weird"),
        ] {
            assert_eq!(normalize_band(alias), canon, "{alias}");
        }
        let legacy = vec!["ham_2m".to_string(), "ism_433".to_string()];
        assert!(supports_band(&legacy, "2m") && supports_band(&legacy, "ism433"));
        let canonical = vec!["2m".to_string()];
        assert!(supports_band(&canonical, "ham_2m"));
        assert!(!supports_band(&canonical, "airband"));
        assert!(supports_band(&["*".to_string()], "adsb"));
        assert!(supports_band(&["Wideband".to_string()], "fm"));
        assert_eq!(band_for_freq(146_520_000), Some("2m"));
        assert_eq!(band_for_freq(162_475_000), Some("noaa"));
        assert_eq!(band_for_freq(98_700_000), Some("fm"));
        assert_eq!(band_for_freq(50_000_000), None);
        assert_eq!(band_for_freq(433_920_000), Some("ism433"));
        assert_eq!(band_for_freq(446_000_000), Some("70cm"));
        assert_eq!(band_for_freq(14_074_000), Some("20m"));
        assert_eq!(band_for_freq(9_000_000), Some("hf"));
        assert_eq!(band_for_freq(87_500_000), Some("fm"));
        assert!(is_ism_band("ism_433") && is_ism_band("ism915") && !is_ism_band("fm"));
    }

    #[test]
    fn band_table_agrees_with_proto_every_25khz_and_at_every_edge() {
        let edges = CANONICAL_BANDS
            .iter()
            .flat_map(|&(_, lo, hi)| [lo.saturating_sub(1), lo, lo + 1, hi - 1, hi, hi + 1]);
        let sweep = (500_000u64..=1_766_000_000).step_by(25_000);
        let mut checked = 0;
        for f in sweep.chain(edges) {
            assert_eq!(
                band_for_freq(f),
                sparks_proto::canonical_band_for_freq(f),
                "{f} Hz"
            );
            checked += 1;
        }
        assert!(checked > 70_000, "{checked}");
        assert!(CANONICAL_BANDS.contains(&("hf", 500_000, 30_000_000)));
        assert!(CANONICAL_BANDS.contains(&("fm", 87_500_000, 108_000_000)));
        for (f, band) in [
            (1_840_000, "160m"),
            (3_573_000, "80m"),
            (5_357_000, "60m"),
            (7_074_000, "40m"),
            (10_136_000, "30m"),
            (14_074_000, "20m"),
            (18_100_000, "17m"),
            (21_074_000, "15m"),
            (24_915_000, "12m"),
            (28_074_000, "10m"),
            (29_700_000, "10m"),
            (29_700_001, "hf"),
            (9_000_000, "hf"),
        ] {
            assert_eq!(band_for_freq(f), Some(band), "{f} Hz");
        }
    }

    #[test]
    fn hf_receivers_support_every_amateur_subband() {
        let hf = vec!["hf".to_string()];
        for band in [
            "160m", "80m", "60m", "40m", "30m", "20m", "17m", "15m", "12m", "10m",
        ] {
            assert!(sparks_proto::is_hf_band_tag(band));
            assert!(supports_band(&hf, band), "{band}");
            assert!(!supports_band(&["2m".to_string()], band), "{band}");
        }
        assert!(supports_band(&hf, "hf"));
        assert!(!supports_band(&hf, "2m"));
        assert!(!supports_band(&["20m".to_string()], "hf"));
        assert!(supports_band(&["20m".to_string()], "20m"));
        assert!(!supports_band(&["20m".to_string()], "40m"));

        let mut caps = PROFILE_BLOG_V4.capabilities(&ReceiverIdentity {
            receiver_id: RX.into(),
            node_id: "n".into(),
            site_tag: "PHX".into(),
            serial: "S".into(),
            lat: 0.0,
            lon: 0.0,
            is_virtual: false,
        });
        caps.supported_sample_rates_hz = vec![SUPPORTED_SAMPLE_RATE_HZ];
        let mut ft8 = spec(14_074_000);
        ft8.band = "20m".into();
        ft8.taps.push(pb::TapSpec {
            tap_id: "ft8".into(),
            freq_hz: 14_074_000,
            mode: pb::DemodMode::Ft8 as i32,
            ..Default::default()
        });
        validate_allocation(&BandPolicy::default_rx_only(), &caps, &ft8).unwrap();
    }

    #[test]
    fn hf_tuning_separates_rf_from_tuner() {
        let v4 = BoardVariant::RtlSdrBlogV4;
        let generic = BoardVariant::Generic;
        assert_eq!(
            resolve_hf_tuning(14_074_000, v4, 0, 0).unwrap(),
            (14_074_000, 42_874_000, HF_FRONTEND_V4_UPCONVERTER),
            "librtlsdr adds 28.8 MHz itself: never double-add"
        );
        assert_eq!(
            resolve_hf_tuning(28_799_999, v4, 0, 0).unwrap(),
            (28_799_999, 57_599_999, HF_FRONTEND_V4_UPCONVERTER)
        );
        assert_eq!(
            resolve_hf_tuning(28_800_000, v4, 0, 0).unwrap(),
            (28_800_000, 28_800_000, HF_FRONTEND_DIRECT)
        );
        assert_eq!(
            resolve_hf_tuning(146_520_000, v4, 0, 0).unwrap(),
            (146_520_000, 146_520_000, HF_FRONTEND_DIRECT)
        );
        assert_eq!(
            resolve_hf_tuning(7_074_000, generic, 2, 0).unwrap(),
            (7_074_000, 7_074_000, HF_FRONTEND_DIRECT_SAMPLING_Q)
        );
        assert_eq!(
            resolve_hf_tuning(7_074_000, v4, 1, 0).unwrap(),
            (7_074_000, 7_074_000, HF_FRONTEND_DIRECT_SAMPLING_I)
        );
        assert_eq!(
            resolve_hf_tuning(50_313_000, generic, 2, 0).unwrap(),
            (50_313_000, 50_313_000, HF_FRONTEND_DIRECT)
        );
        assert_eq!(
            resolve_hf_tuning(14_074_000, generic, 0, 125_000_000).unwrap(),
            (139_074_000, 139_074_000, HF_FRONTEND_EXTERNAL_UPCONVERTER)
        );
        assert_eq!(
            resolve_hf_tuning(14_074_000, v4, 0, 125_000_000).unwrap(),
            (139_074_000, 139_074_000, HF_FRONTEND_EXTERNAL_UPCONVERTER),
            "an external converter overrides the V4's internal one"
        );
        assert_eq!(
            resolve_hf_tuning(220_000_000, v4, 0, -200_000_000).unwrap(),
            (20_000_000, 48_800_000, HF_FRONTEND_EXTERNAL_UPCONVERTER),
            "a downconverter landing below 28.8 MHz still rides the V4's own upconverter"
        );
        assert_eq!(
            resolve_hf_tuning(220_000_000, generic, 0, -200_000_000).unwrap(),
            (20_000_000, 20_000_000, HF_FRONTEND_EXTERNAL_UPCONVERTER)
        );
        assert_eq!(
            resolve_hf_tuning(220_000_000, v4, 1, -200_000_000).unwrap(),
            (20_000_000, 20_000_000, HF_FRONTEND_EXTERNAL_UPCONVERTER)
        );
        assert!(resolve_hf_tuning(14_074_000, generic, 0, -14_074_000).is_err());
        assert!(resolve_hf_tuning(4_294_000_000, generic, 0, 1_000_000).is_err());
        assert!(resolve_hf_tuning(5_000_000_000, generic, 0, 0).is_err());
    }

    #[test]
    fn blog_v4_status_reports_rf_center_and_tuner_lo() {
        let identity = ReceiverIdentity {
            receiver_id: RX.into(),
            node_id: "n".into(),
            site_tag: "PHX".into(),
            serial: "S".into(),
            lat: 0.0,
            lon: 0.0,
            is_virtual: false,
        };
        let tuning = |center_freq_hz| Tuning {
            center_freq_hz,
            sample_rate_hz: SUPPORTED_SAMPLE_RATE_HZ,
            gain_db: 29.7,
        };
        let v4 = ReceiverState::new(
            PROFILE_BLOG_V4.capabilities(&identity),
            tuning(14_100_000),
            "hf",
        );
        let status = v4.status();
        assert_eq!(status.center_freq_hz, 14_100_000, "status carries true RF");
        assert_eq!(status.tuner_freq_hz, Some(42_900_000));
        assert_eq!(status.hf_frontend_mode, HF_FRONTEND_V4_UPCONVERTER);

        let mut vhf = v4.clone();
        vhf.tuning = tuning(146_520_000);
        assert_eq!(vhf.status().tuner_freq_hz, Some(146_520_000));
        assert_eq!(vhf.status().hf_frontend_mode, HF_FRONTEND_DIRECT);

        let generic = ReceiverState::new(
            PROFILE_GENERIC_R820T2.capabilities(&identity),
            tuning(14_100_000),
            "hf",
        );
        assert_eq!(generic.status().tuner_freq_hz, Some(14_100_000));
        assert_eq!(generic.status().hf_frontend_mode, HF_FRONTEND_DIRECT);

        let mut sim = PROFILE_BLOG_V4.capabilities(&identity);
        sim.is_virtual = true;
        let sim = ReceiverState::new(sim, tuning(14_100_000), "hf");
        assert_eq!(sim.status().hf_frontend_mode, HF_FRONTEND_DIRECT);
    }

    #[test]
    fn validation_accepts_aliases_wildcards_and_fm_wfm_taps() {
        let policy = BandPolicy::default_rx_only();
        let mut a = spec(146_520_000);
        a.band = "2m".into();
        assert!(
            validate_allocation(&policy, &caps(), &a).is_ok(),
            "2m vs ham_2m caps"
        );

        let mut wide = caps();
        wide.supported_bands = vec!["wideband".into()];
        let mut fm = spec(98_700_000);
        fm.band = "fm".into();
        fm.taps.push(pb::TapSpec {
            tap_id: "rds".into(),
            freq_hz: 98_700_000,
            mode: pb::DemodMode::WfmMpx as i32,
            ..Default::default()
        });
        assert!(validate_allocation(&policy, &wide, &fm).is_ok());

        let mut v4 = PROFILE_BLOG_V4.capabilities(&ReceiverIdentity {
            receiver_id: RX.into(),
            node_id: "n".into(),
            site_tag: "PHX".into(),
            serial: "1".into(),
            lat: 0.0,
            lon: 0.0,
            is_virtual: false,
        });
        assert!(validate_allocation(&policy, &v4, &fm).is_ok());
        let mut ism = spec(433_920_000);
        ism.band = "ism_433".into();
        assert!(validate_allocation(&policy, &v4, &ism).is_ok());
        v4.supported_bands = vec!["ism433".into()];
        assert!(validate_allocation(&policy, &v4, &ism).is_ok());

        let mut inverted = spec(146_520_000);
        inverted.band = "2m".into();
        inverted.taps.push(pb::TapSpec {
            tap_id: "dyn".into(),
            freq_hz: 146_520_000,
            mode: pb::DemodMode::Nfm as i32,
            dynamic_energy: true,
            subband_start_hz: 146_600_000,
            subband_end_hz: 146_400_000,
            ..Default::default()
        });
        assert!(
            validate_allocation(&policy, &caps(), &inverted)
                .unwrap_err()
                .contains("inverted")
        );
    }

    #[test]
    fn infer_allocation_band_prefers_frequency_on_cross_band_conflict() {
        let mut s = spec(146_730_000);
        s.band = "airband".into();
        s.taps.clear();
        assert_eq!(infer_allocation_band(&s, ""), "2m");
        s.band = "ham_2m".into();
        assert_eq!(infer_allocation_band(&s, ""), "ham_2m");
        let mut ism = spec(433_920_000);
        ism.taps.clear();
        ism.band = "70cm".into();
        assert_eq!(infer_allocation_band(&ism, ""), "70cm");
        ism.band = "ism433".into();
        assert_eq!(infer_allocation_band(&ism, ""), "ism433");
    }

    #[test]
    fn offline_lease_expires_only_when_disconnected() {
        let mut p = ControlPlane::new("node-test", "PHX", vec![state()]);
        let now = now_unix_ms();
        let mut s = spec(119_200_000);
        s.band = "airband".into();
        s.offline_deadline_unix_ms = now + 15_000;
        p.apply(&pb::ApplyAllocation {
            allocation: Some(s),
            expected_generation: 1,
        })
        .unwrap();

        let lease = p.receiver(RX).unwrap().offline_lease_ms;
        assert!(lease > 3_000 && lease <= 15_000);
        let disconnect_at = now + 20 * 60_000;
        p.set_online(false, now);
        assert!(p.expire_offline_allocations(disconnect_at).is_empty());
        p.set_online(true, now);
        assert!(p.expire_offline_allocations(disconnect_at).is_empty());
        assert!(p.receiver(RX).unwrap().allocation.is_some());

        p.set_online(false, disconnect_at);
        assert!(
            p.expire_offline_allocations(disconnect_at + 3_000)
                .is_empty()
        );
        p.set_online(true, disconnect_at + 3_000);
        let next_disconnect = disconnect_at + 60_000;
        assert!(p.expire_offline_allocations(next_disconnect).is_empty());
        p.set_online(false, next_disconnect);
        p.set_online(false, next_disconnect + 3_000);
        assert!(
            p.expire_offline_allocations(next_disconnect + lease - 1)
                .is_empty()
        );
        let expired = p.expire_offline_allocations(next_disconnect + lease);
        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0].0, RX);
        let rx = p.receiver(RX).unwrap();
        assert!(rx.allocation.is_none());
        assert_eq!(rx.tuning, rx.default_tuning);
        assert_eq!(rx.generation, 3);
    }

    #[test]
    fn hotplug_add_receiver_updates_snapshot_without_duplicates() {
        let mut p = ControlPlane::new("n", "PHX", vec![]);
        let initial_count = p.snapshot(0).receivers.len();
        let id = ReceiverIdentity {
            receiver_id: "rx-hotplug-1".into(),
            node_id: "n".into(),
            site_tag: "PHX".into(),
            serial: "HOT001".into(),
            lat: 0.0,
            lon: 0.0,
            is_virtual: false,
        };
        let caps = PROFILE_GENERIC_R820T2.capabilities(&id);
        let state = ReceiverState::new(
            caps,
            Tuning {
                center_freq_hz: 146_000_000,
                sample_rate_hz: 2_400_000,
                gain_db: 29.7,
            },
            "2m",
        );
        assert!(p.add_receiver(state.clone()));
        assert!(!p.add_receiver(state), "duplicate receiver_id rejected");
        let snap = p.snapshot(0);
        assert_eq!(snap.receivers.len(), initial_count + 1);
        assert!(
            snap.receivers
                .iter()
                .any(|r| r.receiver_id == "rx-hotplug-1")
        );
    }

    #[test]
    fn apply_replacing_hold_stamps_new_generation_on_released_hold_change() {
        let mut p = ControlPlane::new("n", "PHX", vec![state()]);
        let cover = pb::AllocationSpec {
            allocation_id: "cover-1".into(),
            receiver_id: RX.into(),
            center_freq_hz: 120_675_000,
            sample_rate_hz: 2_400_000,
            fixed_gain_db: 38.6,
            band: "airband".into(),
            hold_id: "hold-air-1".into(),
            ..Default::default()
        };
        let applied_cover = p
            .apply(&pb::ApplyAllocation {
                allocation: Some(cover),
                expected_generation: 1,
            })
            .unwrap();
        assert_eq!(applied_cover.generation, 2);

        let restore = pb::AllocationSpec {
            allocation_id: "uhf-1".into(),
            receiver_id: RX.into(),
            center_freq_hz: 449_312_500,
            sample_rate_hz: 2_400_000,
            fixed_gain_db: 25.4,
            band: "70cm".into(),
            hold_id: String::new(),
            ..Default::default()
        };
        let applied_restore = p
            .apply(&pb::ApplyAllocation {
                allocation: Some(restore),
                expected_generation: 2,
            })
            .unwrap();
        assert_eq!(applied_restore.generation, 3);
        assert_eq!(applied_restore.hold_changes.len(), 1);
        let released = &applied_restore.hold_changes[0];
        assert!(!released.active);
        assert_eq!(released.hold_id, "hold-air-1");
        assert_eq!(released.receiver_generation, 3);
    }
}
