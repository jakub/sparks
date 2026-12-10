//! First-attach receiver capability survey: sweeps frequency cells respecting 4D's HF frontend
//! boundaries (`resolve_hf_tuning`), runs the 3-step gain-ladder floor test where tuner gain is
//! available, confirms static spurs by offset-retuning `tuner_freq_hz`, and outputs measured
//! `FreqRangeValue` merit/gain tables and learned birdie masks.

use anyhow::Context;
use serde::{Deserialize, Serialize};
use sparks_dsp::survey::{
    MIN_NOAA_SNR_DB, combine_ppm_estimates, estimate_ppm_from_pilot, find_fm_stations,
    noaa_ppm_estimates,
};
use sparks_dsp::{
    GainLadderPoint, GainLadderResult, PpmEstimate, analyze_gain_ladder,
    confirm_spur_offset_retune, measure_gain_ladder_point,
};
use sparks_proto::{BandPolicy, pb};
use tracing::{info, warn};

use crate::config::{MAX_PPM, RtlSettings};
use crate::control::{
    HF_FRONTEND_DIRECT_SAMPLING_I, HF_FRONTEND_DIRECT_SAMPLING_Q, resolve_caps_tuning,
    resolve_hf_tuning,
};
use crate::hardware::SdrIo;
use crate::rtlsdr::BoardVariant;

/// One frequency cell scheduled for a first-attach site survey.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SurveyCell {
    pub start_hz: u64,
    pub end_hz: u64,
    pub center_hz: u64,
    pub tuner_freq_hz: u64,
    pub hf_frontend_mode: String,
    pub has_tuner_gain: bool,
}

/// Learned birdie confirmed by offset-retuning `tuner_freq_hz`, scoped by `hf_frontend_mode`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LearnedBirdie {
    pub freq_hz: u64,
    pub half_bw_hz: u32,
    pub hf_frontend_mode: String,
}

/// Completed first-attach survey output ready to publish to Core.
#[derive(Debug, Clone, Default)]
pub struct SurveyReport {
    pub receiver_id: String,
    pub cells_swept: usize,
    pub freq_gain_table: Vec<pb::FreqRangeValue>,
    pub freq_merit_table: Vec<pb::FreqRangeValue>,
    pub overload_cells: Vec<pb::FreqRangeValue>,
    pub learned_birdies: Vec<LearnedBirdie>,
    /// The clock error the references agreed on, read with the correction then applied.
    pub ppm_estimate: Option<PpmEstimate>,
    /// The librtlsdr correction the survey applied: positive for a fast crystal, so it is the
    /// applied correction minus the error the references read.
    pub ppm_correction: Option<i32>,
    /// Unique per survey run (completion time in Unix milliseconds); 0 until the run completes.
    pub revision: u64,
}

/// Merit prior for a frequency a configured narrow SAW filter blocks.
pub const SAW_STOPBAND_PRIOR_DB: f32 = -4.0;
/// Uncertainty carried by any merit prior that has no measured samples.
pub const PRIOR_UNCERTAINTY_DB: f32 = 6.0;

fn survey_revision_now() -> u64 {
    u64::try_from(chrono::Utc::now().timestamp_millis())
        .unwrap_or(1)
        .max(1)
}

impl SurveyReport {
    /// Records one measured cell. A cell whose merit is unknown (overloaded at every step, or a
    /// single direct-sampling point) gets a gain entry but no merit entry, so Core keeps its prior.
    /// Any overloaded gain step also reports the cell as overloaded with its fallback gain.
    fn record_cell(&mut self, cell: &SurveyCell, result: &GainLadderResult, points: usize) {
        self.cells_swept += 1;
        self.freq_gain_table.push(pb::FreqRangeValue {
            start_hz: cell.start_hz,
            end_hz: cell.end_hz,
            value_db: result.recommended_gain_db,
            uncertainty_db: 0.0,
            sample_count: points as u32,
        });
        if let Some(merit_db) = result.merit_db {
            self.freq_merit_table.push(pb::FreqRangeValue {
                start_hz: cell.start_hz,
                end_hz: cell.end_hz,
                value_db: merit_db,
                uncertainty_db: result.uncertainty_db,
                sample_count: points as u32,
            });
        }
        if result.overload_detected {
            self.overload_cells.push(pb::FreqRangeValue {
                start_hz: cell.start_hz,
                end_hz: cell.end_hz,
                value_db: result.recommended_gain_db,
                uncertainty_db: 0.0,
                sample_count: points as u32,
            });
        }
    }

    /// Merges measured gain, merit, and the applied clock correction onto a receiver's capability
    /// descriptor without touching operator-authoritative fields (bias-T, pins, band policy).
    pub fn apply_to_caps(&self, caps: &mut pb::ReceiverCapabilities) {
        if !self.receiver_id.is_empty() && caps.receiver_id != self.receiver_id {
            return;
        }
        if !self.freq_gain_table.is_empty() {
            caps.freq_gain_table = self.freq_gain_table.clone();
        }
        if !self.freq_merit_table.is_empty() {
            caps.freq_merit_table = self.freq_merit_table.clone();
        }
        if self.revision != 0 {
            caps.survey_revision = self.revision;
            caps.survey_overload_cells = self.overload_cells.clone();
        }
        if let Some(ppm) = self.ppm_correction {
            caps.ppm = ppm;
        }
    }
}

/// Plans the full-range sweep cells for `caps`, skipping any span that overlaps `policy`'s blocked
/// bands and tagging each cell with its `resolve_caps_tuning` `tuner_freq_hz` and
/// `hf_frontend_mode` (crossing the Blog V4 28.8 MHz upconverter boundary and flagging
/// direct-sampling cells where no tuner gain ladder exists).
#[allow(dead_code)]
pub fn plan_survey_cells(
    caps: &pb::ReceiverCapabilities,
    policy: &BandPolicy,
    sample_rate_hz: u32,
) -> Vec<SurveyCell> {
    let step = u64::from(caps.usable_bw_hz.max(200_000));
    let mut cells = Vec::new();
    let mut lo = caps.freq_min_hz;
    while lo < caps.freq_max_hz {
        let hi = lo.saturating_add(step).min(caps.freq_max_hz);
        let center = lo + (hi - lo) / 2;
        if policy.check_span(center, sample_rate_hz).is_ok()
            && let Ok((_, tuner_freq_hz, mode)) = resolve_caps_tuning(caps, center)
        {
            let has_tuner_gain =
                mode != HF_FRONTEND_DIRECT_SAMPLING_I && mode != HF_FRONTEND_DIRECT_SAMPLING_Q;
            cells.push(SurveyCell {
                start_hz: lo,
                end_hz: hi,
                center_hz: center,
                tuner_freq_hz,
                hf_frontend_mode: mode.to_string(),
                has_tuner_gain,
            });
        }
        lo = hi;
    }
    cells
}

/// Default 3-step gain ladder probe points for R82xx tuners (low, mid, high).
pub const DEFAULT_LADDER_GAINS_DB: [f32; 3] = [12.5, 25.4, 38.6];

/// Key reference bands probed during fast startup commissioning (~8–12 s per dongle).
const COMMISSIONING_BANDS: &[(&str, u64, u64, u64)] = &[
    ("40m", 7_000_000, 7_300_000, 7_074_000),
    ("20m", 14_000_000, 14_350_000, 14_074_000),
    ("fm", 87_500_000, 108_000_000, 98_000_000),
    ("airband", 108_000_000, 137_000_000, 119_500_000),
    ("2m", 144_000_000, 148_000_000, 146_500_000),
    ("noaa", 162_400_000, 162_550_000, 162_450_000),
    ("ism315", 314_000_000, 316_000_000, 315_000_000),
    ("ism433", 433_050_000, 434_790_000, 433_920_000),
    ("70cm", 420_000_000, 450_000_000, 446_000_000),
    ("gmrs", 462_500_000, 467_750_000, 462_650_000),
    ("ism915", 902_000_000, 928_000_000, 915_000_000),
    ("adsb", 1_089_000_000, 1_091_000_000, 1_090_000_000),
];

/// Returns true when `caps.filters` declares a narrow bandpass SAW filter (e.g. `saw_1090` on a
/// FlightAware Pro Stick Plus) whose stopband blocks `freq_hz`. An inline LNA behind a SAW filter
/// still raises internal noise with tuner gain out-of-band, which would otherwise fool the
/// gain-ladder slope into reporting positive merit on stopband frequencies.
pub fn saw_filter_blocks_freq(filters: &[String], freq_hz: u64) -> bool {
    let mut passbands: Vec<(u64, u64)> = Vec::new();
    for raw in filters {
        let f = raw.trim().to_ascii_lowercase();
        if f.contains("saw_1090") || f == "adsb_saw" || f == "1090_saw" {
            passbands.push((1_085_000_000, 1_095_000_000));
        } else if f.contains("saw_978") || f == "uat_saw" || f == "978_saw" {
            passbands.push((973_000_000, 983_000_000));
        }
    }
    if passbands.is_empty() {
        return false;
    }
    !passbands
        .iter()
        .any(|&(lo, hi)| (lo..=hi).contains(&freq_hz))
}

/// A configured filter exclusion is a prior, not a measurement: it carries no samples and the
/// wide prior uncertainty, so Core never counts it as evidence.
fn saw_stopband_prior(cell: &SurveyCell) -> pb::FreqRangeValue {
    pb::FreqRangeValue {
        start_hz: cell.start_hz,
        end_hz: cell.end_hz,
        value_db: SAW_STOPBAND_PRIOR_DB,
        uncertainty_db: PRIOR_UNCERTAINTY_DB,
        sample_count: 0,
    }
}

/// Plans fast commissioning band probes covering every legal band inside `caps`'s range.
pub fn plan_commissioning_probes(
    caps: &pb::ReceiverCapabilities,
    policy: &BandPolicy,
    sample_rate_hz: u32,
) -> Vec<(&'static str, SurveyCell)> {
    let mut out = Vec::new();
    for &(label, start_hz, end_hz, center_hz) in COMMISSIONING_BANDS {
        if !(caps.freq_min_hz..=caps.freq_max_hz).contains(&center_hz) {
            continue;
        }
        if policy.check_span(center_hz, sample_rate_hz).is_err() {
            continue;
        }
        if let Ok((_, tuner_freq_hz, mode)) = resolve_caps_tuning(caps, center_hz) {
            let has_tuner_gain =
                mode != HF_FRONTEND_DIRECT_SAMPLING_I && mode != HF_FRONTEND_DIRECT_SAMPLING_Q;
            out.push((
                label,
                SurveyCell {
                    start_hz,
                    end_hz,
                    center_hz,
                    tuner_freq_hz,
                    hf_frontend_mode: mode.to_string(),
                    has_tuner_gain,
                },
            ));
        }
    }
    out
}

/// NOAA reference capture center: 100–250 kHz below all seven channels, clear of the DC spike.
const NOAA_REFERENCE_CENTER_HZ: u64 = 162_300_000;
/// FM reference capture centers, each seeing about 2 MHz of the broadcast band.
const FM_REFERENCE_CENTERS_HZ: [u64; 5] =
    [89_000_000, 93_000_000, 97_000_000, 101_000_000, 105_000_000];
/// Stations whose pilots are read per FM capture, and the pilots that end the FM search.
const PILOTS_PER_CAPTURE: usize = 2;
const PILOTS_WANTED: usize = 3;
const NOAA_CAPTURE_MS: usize = 600;
const PILOT_CAPTURE_MS: usize = 1_000;
const REFERENCE_DEFAULT_GAIN_DB: f32 = 25.4;
const READ_CHUNK_BYTES: usize = 262_144;
/// librtlsdr's transfer granularity: a whole number of 512-byte high-speed USB packets. A bulk
/// read that ends partway through a packet overflows and loses the whole transfer.
const USB_READ_ALIGN_BYTES: usize = 16_384;

/// `bytes` rounded up to whole USB transfers.
fn usb_read_len(bytes: usize) -> usize {
    bytes.div_ceil(USB_READ_ALIGN_BYTES).max(1) * USB_READ_ALIGN_BYTES
}

/// Fills `buf` from the dongle, failing as soon as a read fails or returns nothing, which ends the
/// survey rather than letting a wedged dongle hold the reader thread.
fn read_full<S: SdrIo>(sdr: &mut S, buf: &mut [u8]) -> anyhow::Result<()> {
    let mut filled = 0;
    while filled < buf.len() {
        let end = (filled + READ_CHUNK_BYTES).min(buf.len());
        match sdr.read_sync(&mut buf[filled..end]) {
            Ok(0) => anyhow::bail!("read returned no samples after {filled} bytes"),
            Ok(n) => filled += n,
            Err(err) => return Err(err.context(format!("read failed after {filled} bytes"))),
        }
    }
    Ok(())
}

/// Survey-time sample rate: the fastest the receiver supports.
fn survey_rate(caps: &pb::ReceiverCapabilities) -> u32 {
    caps.supported_sample_rates_hz
        .iter()
        .copied()
        .max()
        .unwrap_or(2_400_000)
}

/// The gain the ladder recommended for `freq_hz`, else a mid-scale default.
fn reference_gain(report: &SurveyReport, freq_hz: u64) -> f32 {
    report
        .freq_gain_table
        .iter()
        .find(|c| (c.start_hz..=c.end_hz).contains(&freq_hz))
        .map_or(REFERENCE_DEFAULT_GAIN_DB, |c| c.value_db)
}

/// Tunes to RF `center_hz` and captures `ms` of IQ after discarding a settle block. `None`, with
/// the reason logged, when the receiver cannot tune there, the policy forbids it, or the dongle
/// stops delivering.
fn reference_capture<S: SdrIo>(
    sdr: &mut S,
    caps: &pb::ReceiverCapabilities,
    settings: &RtlSettings,
    board: BoardVariant,
    policy: &BandPolicy,
    (center_hz, gain_db, ms): (u64, f32, usize),
) -> Option<Vec<u8>> {
    let receiver_id = caps.receiver_id.as_str();
    let center_mhz = format_args!("{:.3}", center_hz as f64 / 1e6);
    let rate = survey_rate(caps);
    if !(caps.freq_min_hz..=caps.freq_max_hz).contains(&center_hz) {
        info!(%receiver_id, %center_mhz, "clock reference outside the tuning range; skipped");
        return None;
    }
    if let Err(err) = policy.check_span(center_hz, rate) {
        info!(%receiver_id, %center_mhz, "clock reference blocked by band policy: {err}");
        return None;
    }
    let (hw_freq, _, mode) = match resolve_hf_tuning(
        center_hz,
        board,
        settings.direct_sampling_mode,
        settings.upconverter_offset_hz,
    ) {
        Ok(tuning) => tuning,
        Err(err) => {
            warn!(%receiver_id, %center_mhz, "clock reference cannot be tuned: {err:#}");
            return None;
        }
    };
    let _ = sdr.reset_buffer();
    if settings.direct_sampling_mode != 0 {
        let ds = match mode {
            HF_FRONTEND_DIRECT_SAMPLING_I => 1,
            HF_FRONTEND_DIRECT_SAMPLING_Q => 2,
            _ => 0,
        };
        if let Err(err) = sdr.set_direct_sampling(ds) {
            warn!(%receiver_id, %center_mhz, "clock reference direct sampling failed: {err:#}");
            return None;
        }
    }
    let tuned = u32::try_from(hw_freq)
        .map_err(anyhow::Error::from)
        .and_then(|hz| sdr.set_center_freq(hz));
    if let Err(err) = tuned {
        warn!(%receiver_id, %center_mhz, "clock reference retune failed: {err:#}");
        return None;
    }
    let _ = sdr.set_gain_manual((gain_db * 10.0).round() as i32);
    let _ = sdr.reset_buffer();
    let mut settle = vec![0u8; usb_read_len(rate as usize * 2 / 8)];
    let mut capture = vec![0u8; usb_read_len(rate as usize * 2 * ms / 1000)];
    let read = read_full(sdr, &mut settle)
        .context("settle")
        .and_then(|()| read_full(sdr, &mut capture).context("capture"));
    match read {
        Ok(()) => Some(capture),
        Err(err) => {
            warn!(%receiver_id, %center_mhz, "clock reference capture lost: {err:#}");
            None
        }
    }
}

/// Reads the clock error against every NOAA channel and up to [`PILOTS_WANTED`] FM pilots,
/// logging each capture that yields nothing.
fn reference_estimates<S: SdrIo>(
    sdr: &mut S,
    caps: &pb::ReceiverCapabilities,
    settings: &RtlSettings,
    board: BoardVariant,
    policy: &BandPolicy,
    report: &SurveyReport,
) -> Vec<PpmEstimate> {
    let receiver_id = caps.receiver_id.as_str();
    let rate = survey_rate(caps);
    let mut estimates = Vec::new();
    let gain = reference_gain(report, NOAA_REFERENCE_CENTER_HZ);
    if let Some(iq) = reference_capture(
        sdr,
        caps,
        settings,
        board,
        policy,
        (NOAA_REFERENCE_CENTER_HZ, gain, NOAA_CAPTURE_MS),
    ) {
        let noaa = noaa_ppm_estimates(&iq, rate, NOAA_REFERENCE_CENTER_HZ);
        if noaa.is_empty() {
            info!(
                %receiver_id,
                gain_db = gain,
                min_snr_db = MIN_NOAA_SNR_DB,
                "no NOAA carrier heard clearly enough to read the clock"
            );
        }
        estimates.extend(noaa);
    }
    let mut pilots = 0;
    for center in FM_REFERENCE_CENTERS_HZ {
        if pilots >= PILOTS_WANTED {
            break;
        }
        let gain = reference_gain(report, center);
        let Some(iq) = reference_capture(
            sdr,
            caps,
            settings,
            board,
            policy,
            (center, gain, PILOT_CAPTURE_MS),
        ) else {
            continue;
        };
        let center_mhz = format_args!("{:.3}", center as f64 / 1e6);
        let stations = find_fm_stations(&iq, rate, center);
        if stations.is_empty() {
            info!(%receiver_id, %center_mhz, gain_db = gain, "no FM station heard for a pilot");
        }
        for station in stations.into_iter().take(PILOTS_PER_CAPTURE) {
            match estimate_ppm_from_pilot(&iq, rate, center, station) {
                Some(est) => {
                    pilots += 1;
                    estimates.push(est);
                }
                None => info!(
                    %receiver_id,
                    station_mhz = format_args!("{:.1}", station as f64 / 1e6),
                    "FM station has no usable stereo pilot"
                ),
            }
        }
    }
    for est in &estimates {
        info!(
            %receiver_id,
            reference_mhz = format_args!("{:.3}", est.nominal_freq_hz as f64 / 1e6),
            measured_ppm = format_args!("{:+.2}", est.ppm),
            uncertainty_ppm = format_args!("{:.2}", est.uncertainty_ppm),
            snr_db = format_args!("{:.1}", est.snr_db),
            "survey clock reference"
        );
    }
    estimates
}

/// Runs a live fast commissioning survey on a freshly opened RTL-SDR: measures the 3-step
/// gain-ladder floor slope and merit per band, picks the gain per frequency range, then reads the
/// clock error against every NOAA channel and FM pilot it hears and applies the correction they
/// agree on. A dongle that stops delivering samples ends the survey early.
pub(crate) fn run_live_rtl_survey<S: SdrIo>(
    sdr: &mut S,
    caps: &pb::ReceiverCapabilities,
    settings: &RtlSettings,
    board: BoardVariant,
    policy: &BandPolicy,
) -> SurveyReport {
    let sample_rate_hz = survey_rate(caps);
    let probes = plan_commissioning_probes(caps, policy, sample_rate_hz);
    let mut report = SurveyReport {
        receiver_id: caps.receiver_id.clone(),
        ..Default::default()
    };
    if probes.is_empty() {
        return report;
    }
    let _ = sdr.reset_buffer();
    if let Err(err) = sdr.set_sample_rate(sample_rate_hz) {
        warn!(receiver_id = %caps.receiver_id, "startup survey set_sample_rate failed: {err:#}");
        return report;
    }
    info!(
        receiver_id = %caps.receiver_id,
        probes = probes.len(),
        sample_rate_hz,
        "starting live hardware commissioning survey"
    );

    let settle_len = (sample_rate_hz as usize * 2 * 120 / 1000).max(65_536) & !16_383;
    let measure_len = 131_072usize; // ~27 ms at 2.4 MS/s
    let mut settle_buf = vec![0u8; settle_len.min(524_288)];
    let mut meas_buf = vec![0u8; measure_len];
    let mut last_ds = u32::MAX;

    for (label, cell) in &probes {
        if saw_filter_blocks_freq(&caps.filters, cell.center_hz) {
            info!(
                receiver_id = %caps.receiver_id,
                band = label,
                center_mhz = format_args!("{:.3}", cell.center_hz as f64 / 1e6),
                filters = ?caps.filters,
                "survey cell in narrow SAW filter stopband; recording a zero-sample prior"
            );
            report.freq_merit_table.push(saw_stopband_prior(cell));
            continue;
        }
        let Ok((hw_freq, _, mode)) = resolve_hf_tuning(
            cell.center_hz,
            board,
            settings.direct_sampling_mode,
            settings.upconverter_offset_hz,
        ) else {
            continue;
        };
        let ds_reg = match mode {
            HF_FRONTEND_DIRECT_SAMPLING_I => 1,
            HF_FRONTEND_DIRECT_SAMPLING_Q => 2,
            _ => 0,
        };
        let _ = sdr.reset_buffer();
        if settings.direct_sampling_mode != 0 && ds_reg != last_ds {
            let _ = sdr.set_direct_sampling(ds_reg);
            last_ds = ds_reg;
        }
        if let Err(err) = sdr.set_center_freq(hw_freq as u32) {
            warn!(receiver_id = %caps.receiver_id, band = label, "survey retune failed: {err:#}");
            continue;
        }

        let gains: &[f32] = if cell.has_tuner_gain {
            &DEFAULT_LADDER_GAINS_DB
        } else {
            &[0.0]
        };
        let mut points = Vec::with_capacity(gains.len());
        for &g in gains {
            let actual_gain_db = if cell.has_tuner_gain {
                match sdr.set_gain_manual((g * 10.0).round() as i32) {
                    Ok(actual) => actual as f32 / 10.0,
                    Err(_) => g,
                }
            } else {
                0.0
            };
            let _ = sdr.reset_buffer();
            let read = read_full(sdr, &mut settle_buf)
                .context("settle")
                .and_then(|()| read_full(sdr, &mut meas_buf).context("measure"));
            if let Err(err) = read {
                warn!(
                    receiver_id = %caps.receiver_id,
                    band = label,
                    "dongle stopped delivering samples; survey abandoned: {err:#}"
                );
                return report;
            }
            points.push(measure_gain_ladder_point(
                &meas_buf,
                sample_rate_hz,
                cell.center_hz,
                actual_gain_db,
            ));
        }
        if points.is_empty() {
            continue;
        }
        let result = analyze_gain_ladder(&points);
        if result.merit_db.is_none() && result.overload_detected {
            warn!(
                receiver_id = %caps.receiver_id,
                band = label,
                center_mhz = format_args!("{:.3}", cell.center_hz as f64 / 1e6),
                rec_gain_db = format_args!("{:.1}", result.recommended_gain_db),
                "survey cell overloaded at every gain step; merit unknown"
            );
        } else {
            info!(
                receiver_id = %caps.receiver_id,
                band = label,
                center_mhz = format_args!("{:.3}", cell.center_hz as f64 / 1e6),
                mode = %cell.hf_frontend_mode,
                merit_db = ?result.merit_db,
                uncertainty_db = format_args!("{:.1}", result.uncertainty_db),
                slope = ?result.floor_slope,
                overload = result.overload_detected,
                rec_gain_db = format_args!("{:.1}", result.recommended_gain_db),
                "survey cell measured"
            );
        }
        report.record_cell(cell, &result, points.len());
    }

    let estimates = reference_estimates(sdr, caps, settings, board, policy, &report);
    match combine_ppm_estimates(&estimates) {
        Some(est) => {
            let correction = (f64::from(settings.ppm) - est.ppm).round() as i32;
            if (-MAX_PPM..=MAX_PPM).contains(&correction) {
                let _ = sdr.reset_buffer();
                match sdr.set_freq_correction(correction) {
                    Ok(()) => {
                        info!(
                            receiver_id = %caps.receiver_id,
                            measured_ppm = format_args!("{:+.2}", est.ppm),
                            references = estimates.len(),
                            ppm = correction,
                            "applied measured crystal correction"
                        );
                        report.ppm_correction = Some(correction);
                    }
                    Err(err) => warn!(
                        receiver_id = %caps.receiver_id,
                        ppm = correction,
                        "failed applying measured crystal correction: {err:#}"
                    ),
                }
            }
            report.ppm_estimate = Some(est);
        }
        None if estimates.is_empty() => info!(
            receiver_id = %caps.receiver_id,
            "no clock reference heard; keeping the configured correction"
        ),
        None => warn!(
            receiver_id = %caps.receiver_id,
            readings = ?estimates.iter().map(|e| (e.nominal_freq_hz, e.ppm)).collect::<Vec<_>>(),
            "clock references name no agreed clock error; keeping the configured correction"
        ),
    }
    report.revision = survey_revision_now();
    info!(
        receiver_id = %caps.receiver_id,
        revision = report.revision,
        cells = report.cells_swept,
        ppm = ?report.ppm_correction,
        "live hardware commissioning survey complete"
    );
    report
}

/// Runs a first-attach survey over `cells` using caller-supplied probe closures (allowing both
/// real SDR hardware and deterministic unit-test harnesses to share the exact survey state
/// machine).
#[allow(dead_code)]
pub fn run_survey_with<F, S>(
    receiver_id: &str,
    cells: &[SurveyCell],
    mut probe_cell: F,
    mut confirm_spur_peaks: S,
) -> SurveyReport
where
    F: FnMut(&SurveyCell, &[f32]) -> (Vec<GainLadderPoint>, Vec<u64>),
    S: FnMut(&SurveyCell, u64, i64) -> Vec<u64>,
{
    let mut report = SurveyReport {
        receiver_id: receiver_id.to_string(),
        ..Default::default()
    };

    for cell in cells {
        let gains: &[f32] = if cell.has_tuner_gain {
            &DEFAULT_LADDER_GAINS_DB
        } else {
            &[0.0]
        };
        let (points, spur_candidates) = probe_cell(cell, gains);
        let result: GainLadderResult = analyze_gain_ladder(&points);
        report.record_cell(cell, &result, points.len());

        let retune_delta_hz = 50_000i64;
        for cand in spur_candidates {
            let peaks_after = confirm_spur_peaks(cell, cand, retune_delta_hz);
            if confirm_spur_offset_retune(cand, retune_delta_hz, &peaks_after, 2_000) {
                report.learned_birdies.push(LearnedBirdie {
                    freq_hz: cand,
                    half_bw_hz: 2_500,
                    hf_frontend_mode: cell.hf_frontend_mode.clone(),
                });
            }
        }
    }

    report.revision = survey_revision_now();
    report
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control::{
        HF_FRONTEND_DIRECT, HF_FRONTEND_V4_UPCONVERTER, PROFILE_BLOG_V4, PROFILE_GENERIC_R820T2,
        ReceiverIdentity,
    };

    #[test]
    fn blog_v4_survey_crosses_28_8_mhz_upconverter_boundary_cleanly() {
        let id = ReceiverIdentity {
            receiver_id: "phx-v4".into(),
            node_id: "n".into(),
            site_tag: "PHX".into(),
            serial: "0001".into(),
            lat: 0.0,
            lon: 0.0,
            is_virtual: false,
        };
        let caps = PROFILE_BLOG_V4.capabilities(&id);
        let policy = BandPolicy::default_rx_only();
        let cells = plan_survey_cells(&caps, &policy, 2_400_000);
        // Must include HF cells below 28.8 MHz (upconverted) and VHF/UHF cells above 28.8 MHz.
        let hf_cells: Vec<_> = cells
            .iter()
            .filter(|c| c.hf_frontend_mode == HF_FRONTEND_V4_UPCONVERTER)
            .collect();
        let vhf_cells: Vec<_> = cells
            .iter()
            .filter(|c| c.hf_frontend_mode == HF_FRONTEND_DIRECT)
            .collect();
        assert!(
            !hf_cells.is_empty(),
            "V4 must survey HF cells below 28.8 MHz"
        );
        assert!(
            !vhf_cells.is_empty(),
            "V4 must survey VHF/UHF cells above 28.8 MHz"
        );
        // Verify tuner LO is shifted +28.8 MHz on HF cells and equal on VHF/UHF cells.
        for c in &hf_cells {
            assert_eq!(c.tuner_freq_hz, c.center_hz + 28_800_000);
            assert!(c.has_tuner_gain);
        }
        // Verify ECPA blocked cellular spans (824-849, 869-894, 929-932 MHz) were skipped.
        assert!(
            cells
                .iter()
                .all(|c| policy.check_span(c.center_hz, 2_400_000).is_ok())
        );
    }

    #[test]
    fn direct_sampling_receiver_completes_survey_without_gain_ladder_failure() {
        let id = ReceiverIdentity {
            receiver_id: "hf-ds".into(),
            node_id: "n".into(),
            site_tag: "PHX".into(),
            serial: "0002".into(),
            lat: 0.0,
            lon: 0.0,
            is_virtual: false,
        };
        let mut caps = PROFILE_GENERIC_R820T2.capabilities(&id);
        caps.freq_min_hz = 500_000;
        caps.freq_max_hz = 32_000_000;
        caps.direct_sampling_mode = 2; // Q-branch direct sampling below 28.8 MHz
        let cells = plan_survey_cells(&caps, &BandPolicy::default_rx_only(), 2_400_000);
        let ds_cells = cells.iter().filter(|c| !c.has_tuner_gain).count();
        assert!(
            ds_cells > 0,
            "expected direct-sampling cells below 28.8 MHz"
        );

        let report = run_survey_with(
            "hf-ds",
            &cells,
            |cell, gains| {
                if !cell.has_tuner_gain {
                    assert_eq!(gains, &[0.0]);
                }
                let pts = gains
                    .iter()
                    .map(|&g| GainLadderPoint {
                        gain_db: g,
                        floor_dbfs: -75.0 + 0.8 * g,
                        headroom_p999_db: 20.0,
                        adc_clip_pct: 0.0,
                    })
                    .collect();
                (pts, vec![])
            },
            |_, _, _| vec![],
        );
        assert_eq!(report.cells_swept, cells.len());
        assert_eq!(report.freq_gain_table.len(), cells.len());
        // A single direct-sampling point has no slope, so those cells carry no merit claim.
        assert_eq!(report.freq_merit_table.len(), cells.len() - ds_cells);
    }

    #[test]
    fn overloaded_fm_cell_reports_no_merit_instead_of_deaf() {
        let cell = SurveyCell {
            start_hz: 87_500_000,
            end_hz: 108_000_000,
            center_hz: 98_000_000,
            tuner_freq_hz: 98_000_000,
            hf_frontend_mode: HF_FRONTEND_DIRECT.into(),
            has_tuner_gain: true,
        };
        let report = run_survey_with(
            "phx-v4-01",
            &[cell],
            |_, gains| {
                let pts = gains
                    .iter()
                    .map(|&g| GainLadderPoint {
                        gain_db: g,
                        floor_dbfs: -70.0 + 0.9 * g,
                        headroom_p999_db: 14.0 - 0.4 * g,
                        adc_clip_pct: if g > 30.0 { 0.2 } else { 0.0 },
                    })
                    .collect();
                (pts, vec![])
            },
            |_, _, _| vec![],
        );
        assert_eq!(report.cells_swept, 1);
        assert_eq!(report.freq_gain_table.len(), 1);
        assert_eq!(
            report.freq_gain_table[0].value_db,
            DEFAULT_LADDER_GAINS_DB[0]
        );
        assert!(
            report.freq_merit_table.is_empty(),
            "overload must not become a -4 dB deaf cell: {:?}",
            report.freq_merit_table
        );
    }

    #[test]
    fn survey_learns_lo_birdies_and_spares_real_stations() {
        let cell = SurveyCell {
            start_hz: 119_000_000,
            end_hz: 121_000_000,
            center_hz: 120_000_000,
            tuner_freq_hz: 120_000_000,
            hf_frontend_mode: HF_FRONTEND_DIRECT.into(),
            has_tuner_gain: true,
        };
        let report = run_survey_with(
            "rx-1",
            &[cell],
            |_, gains| {
                let pts = gains
                    .iter()
                    .map(|&g| GainLadderPoint {
                        gain_db: g,
                        floor_dbfs: -80.0 + 0.9 * g,
                        headroom_p999_db: 18.0,
                        adc_clip_pct: 0.0,
                    })
                    .collect();
                (pts, vec![120_000_000, 119_200_000])
            },
            |_, cand, delta| {
                if cand == 120_000_000 {
                    vec![(cand as i64 + delta) as u64] // LO spur shifts with retune
                } else {
                    vec![cand] // real station stays put
                }
            },
        );
        assert_eq!(report.learned_birdies.len(), 1);
        assert_eq!(report.learned_birdies[0].freq_hz, 120_000_000);
        assert_eq!(
            report.learned_birdies[0].hf_frontend_mode,
            HF_FRONTEND_DIRECT
        );
    }

    #[test]
    fn apply_to_caps_updates_merit_gain_and_ppm_without_enabling_bias_t() {
        let id = ReceiverIdentity {
            receiver_id: "rx-1".into(),
            node_id: "n".into(),
            site_tag: "PHX".into(),
            serial: "0001".into(),
            lat: 0.0,
            lon: 0.0,
            is_virtual: false,
        };
        let mut caps = PROFILE_GENERIC_R820T2.capabilities(&id);
        caps.bias_t_allowed = false;
        caps.bias_t_enabled = false;
        let report = SurveyReport {
            receiver_id: "rx-1".into(),
            cells_swept: 1,
            freq_gain_table: vec![pb::FreqRangeValue {
                start_hz: 144_000_000,
                end_hz: 148_000_000,
                value_db: 32.8,
                uncertainty_db: 0.0,
                sample_count: 3,
            }],
            freq_merit_table: vec![pb::FreqRangeValue {
                start_hz: 144_000_000,
                end_hz: 148_000_000,
                value_db: 5.2,
                uncertainty_db: 1.5,
                sample_count: 3,
            }],
            overload_cells: vec![pb::FreqRangeValue {
                start_hz: 87_500_000,
                end_hz: 108_000_000,
                value_db: 12.5,
                uncertainty_db: 0.0,
                sample_count: 3,
            }],
            learned_birdies: vec![],
            ppm_estimate: Some(PpmEstimate {
                nominal_freq_hz: 162_550_000,
                measured_freq_hz: 162_549_800.0,
                offset_hz: -200.0,
                ppm: -1.23,
                snr_db: 28.0,
                uncertainty_ppm: 0.2,
            }),
            ppm_correction: Some(1),
            revision: 7,
        };
        report.apply_to_caps(&mut caps);
        assert_eq!(caps.ppm, 1);
        assert_eq!(caps.freq_gain_table.len(), 1);
        assert_eq!(caps.freq_merit_table.len(), 1);
        assert_eq!(caps.survey_revision, 7);
        assert_eq!(caps.survey_overload_cells.len(), 1);
        assert_eq!(caps.survey_overload_cells[0].start_hz, 87_500_000);
        assert!(!caps.bias_t_allowed);
        assert!(!caps.bias_t_enabled);
    }

    #[test]
    fn saw_stopband_is_a_zero_sample_prior_not_a_measurement() {
        let cell = SurveyCell {
            start_hz: 144_000_000,
            end_hz: 148_000_000,
            center_hz: 146_500_000,
            tuner_freq_hz: 146_500_000,
            hf_frontend_mode: HF_FRONTEND_DIRECT.into(),
            has_tuner_gain: true,
        };
        let prior = saw_stopband_prior(&cell);
        assert_eq!(prior.sample_count, 0);
        assert!(prior.uncertainty_db >= PRIOR_UNCERTAINTY_DB);
        assert_eq!((prior.start_hz, prior.end_hz), (cell.start_hz, cell.end_hz));
    }

    #[test]
    fn each_survey_run_gets_a_nonzero_revision_that_rides_on_caps() {
        let cell = SurveyCell {
            start_hz: 144_000_000,
            end_hz: 148_000_000,
            center_hz: 146_500_000,
            tuner_freq_hz: 146_500_000,
            hf_frontend_mode: HF_FRONTEND_DIRECT.into(),
            has_tuner_gain: true,
        };
        let probe = |_: &SurveyCell, gains: &[f32]| {
            let pts = gains
                .iter()
                .map(|&g| GainLadderPoint {
                    gain_db: g,
                    floor_dbfs: -80.0 + 0.8 * g,
                    headroom_p999_db: 20.0,
                    adc_clip_pct: 0.0,
                })
                .collect();
            (pts, vec![])
        };
        let first = run_survey_with("rx-1", std::slice::from_ref(&cell), probe, |_, _, _| vec![]);
        std::thread::sleep(std::time::Duration::from_millis(2));
        let second = run_survey_with("rx-1", std::slice::from_ref(&cell), probe, |_, _, _| vec![]);
        assert_ne!(first.revision, 0);
        assert!(second.revision > first.revision);

        let mut caps = pb::ReceiverCapabilities {
            receiver_id: "rx-1".into(),
            ..Default::default()
        };
        first.apply_to_caps(&mut caps);
        assert_eq!(caps.survey_revision, first.revision);
        assert_eq!(caps.freq_merit_table, first.freq_merit_table);
    }

    #[test]
    fn a_partially_overloaded_ladder_reports_merit_and_overload() {
        let cell = SurveyCell {
            start_hz: 87_500_000,
            end_hz: 108_000_000,
            center_hz: 97_750_000,
            tuner_freq_hz: 97_750_000,
            hf_frontend_mode: HF_FRONTEND_DIRECT.into(),
            has_tuner_gain: true,
        };
        let probe = |_: &SurveyCell, gains: &[f32]| {
            let top = gains.iter().copied().fold(f32::MIN, f32::max);
            let pts = gains
                .iter()
                .map(|&g| GainLadderPoint {
                    gain_db: g,
                    floor_dbfs: -80.0 + 0.9 * g,
                    headroom_p999_db: if g >= top { 2.0 } else { 20.0 },
                    adc_clip_pct: 0.0,
                })
                .collect();
            (pts, vec![])
        };
        let report = run_survey_with(
            "phx-v4-01",
            std::slice::from_ref(&cell),
            probe,
            |_, _, _| vec![],
        );
        assert_eq!(report.freq_merit_table.len(), 1, "{report:?}");
        assert_eq!(report.overload_cells.len(), 1, "{report:?}");
        let overload = &report.overload_cells[0];
        assert_eq!(
            (overload.start_hz, overload.end_hz),
            (cell.start_hz, cell.end_hz)
        );
        assert_eq!(overload.value_db, report.freq_gain_table[0].value_db);
        assert!(
            overload.value_db
                < DEFAULT_LADDER_GAINS_DB
                    .iter()
                    .copied()
                    .fold(f32::MIN, f32::max)
        );
    }

    /// A dongle behind high-speed USB: every bulk read must hold whole 512-byte packets, or the
    /// last packet overflows the transfer. It hears one NOAA carrier through a crystal
    /// `clock_ppm` fast, and noise everywhere else.
    struct UsbDongle {
        rate: u32,
        center_hz: u32,
        clock_ppm: f64,
        sample: u64,
        seed: u64,
        reads: usize,
    }

    const NOAA_CARRIER_HZ: u64 = 162_550_000;

    impl UsbDongle {
        fn new(clock_ppm: f64) -> Self {
            Self {
                rate: 0,
                center_hz: 0,
                clock_ppm,
                sample: 0,
                seed: 0x2545_F491_4F6C_DD1D,
                reads: 0,
            }
        }

        fn noise(&mut self) -> f64 {
            self.seed ^= self.seed << 13;
            self.seed ^= self.seed >> 7;
            self.seed ^= self.seed << 17;
            ((self.seed >> 11) as f64 / (1u64 << 53) as f64 - 0.5) * 0.02
        }
    }

    impl SdrIo for UsbDongle {
        fn nearest_gain(&self, tenths: i32) -> i32 {
            tenths
        }
        fn set_sample_rate(&mut self, rate_hz: u32) -> anyhow::Result<()> {
            self.rate = rate_hz;
            Ok(())
        }
        fn set_direct_sampling(&mut self, _mode: u32) -> anyhow::Result<()> {
            Ok(())
        }
        fn set_center_freq(&mut self, freq_hz: u32) -> anyhow::Result<()> {
            self.center_hz = freq_hz;
            Ok(())
        }
        fn set_gain_manual(&mut self, gain_tenth_db: i32) -> anyhow::Result<i32> {
            Ok(gain_tenth_db)
        }
        fn set_freq_correction(&mut self, _ppm: i32) -> anyhow::Result<()> {
            Ok(())
        }
        fn set_tuner_bandwidth(&mut self, _bw_hz: u32) -> anyhow::Result<()> {
            Ok(())
        }
        fn set_agc_mode(&mut self, _enabled: bool) -> anyhow::Result<()> {
            Ok(())
        }
        fn set_bias_tee(&mut self, _enabled: bool) -> anyhow::Result<()> {
            Ok(())
        }
        fn reset_buffer(&mut self) -> anyhow::Result<()> {
            Ok(())
        }
        fn read_sync(&mut self, buf: &mut [u8]) -> anyhow::Result<usize> {
            use std::f64::consts::TAU;
            self.reads += 1;
            if !buf.len().is_multiple_of(512) {
                anyhow::bail!("USB bulk read failed with code -8");
            }
            let k = 1.0 + self.clock_ppm * 1e-6;
            let fs = f64::from(self.rate) * k;
            let lo = f64::from(self.center_hz) * k;
            let offset = NOAA_CARRIER_HZ as f64 - lo;
            let audible = offset.abs() < fs / 2.0;
            let amplitude = 10f64.powf(-20.0 / 20.0);
            for pair in buf.as_chunks_mut::<2>().0 {
                let (mut re, mut im) = (self.noise(), self.noise());
                if audible {
                    let ph = TAU * offset * (self.sample as f64 / fs);
                    re += amplitude * ph.cos();
                    im += amplitude * ph.sin();
                }
                self.sample += 1;
                pair[0] = (re * 127.5 + 127.5).round().clamp(0.0, 255.0) as u8;
                pair[1] = (im * 127.5 + 127.5).round().clamp(0.0, 255.0) as u8;
            }
            Ok(buf.len())
        }
    }

    fn stock_rtl_caps() -> pb::ReceiverCapabilities {
        PROFILE_GENERIC_R820T2.capabilities(&ReceiverIdentity {
            receiver_id: "phx-rtl".into(),
            node_id: "n".into(),
            site_tag: "PHX".into(),
            serial: "00000001".into(),
            lat: 0.0,
            lon: 0.0,
            is_virtual: false,
        })
    }

    #[test]
    fn a_stock_dongle_reads_its_clock_error_off_a_noaa_carrier_over_usb() {
        let caps = stock_rtl_caps();
        assert_eq!(survey_rate(&caps), 2_400_000);
        let mut dongle = UsbDongle::new(2.0);
        let report = run_live_rtl_survey(
            &mut dongle,
            &caps,
            &RtlSettings::default(),
            BoardVariant::Generic,
            &BandPolicy::default_rx_only(),
        );
        let est = report
            .ppm_estimate
            .expect("the NOAA carrier gave no clock reference");
        assert_eq!(est.nominal_freq_hz, NOAA_CARRIER_HZ);
        assert!((est.ppm + 2.0).abs() < 0.2, "{est:?}");
        assert_eq!(report.ppm_correction, Some(2));
    }

    #[test]
    fn saw_filter_blocks_out_of_band_frequencies_only() {
        let saw_1090 = vec!["saw_1090".to_string()];
        assert!(!saw_filter_blocks_freq(&saw_1090, 1_090_000_000));
        assert!(saw_filter_blocks_freq(&saw_1090, 146_500_000));
        assert!(saw_filter_blocks_freq(&saw_1090, 446_000_000));
        assert!(saw_filter_blocks_freq(&saw_1090, 978_000_000));

        // Notch filters are not narrow bandpass SAW filters and must not block other bands.
        let notches = vec!["am_notch".to_string(), "fm_notch".to_string()];
        assert!(!saw_filter_blocks_freq(&notches, 146_500_000));
        assert!(!saw_filter_blocks_freq(&[], 146_500_000));
    }
}
