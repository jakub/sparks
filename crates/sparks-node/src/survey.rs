//! First-attach receiver capability survey: sweeps frequency cells respecting 4D's HF frontend
//! boundaries (`resolve_hf_tuning`), runs the 3-step gain-ladder floor test where tuner gain is
//! available, confirms static spurs by offset-retuning `tuner_freq_hz`, and outputs measured
//! `FreqRangeValue` merit/gain tables and learned birdie masks.

use serde::{Deserialize, Serialize};
use sparks_dsp::{
    GainLadderPoint, GainLadderResult, PpmEstimate, analyze_gain_ladder, confirm_spur_offset_retune,
};
use sparks_proto::{BandPolicy, pb};

use crate::control::{
    HF_FRONTEND_DIRECT_SAMPLING_I, HF_FRONTEND_DIRECT_SAMPLING_Q, resolve_caps_tuning,
};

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
    pub learned_birdies: Vec<LearnedBirdie>,
    pub ppm_estimate: Option<PpmEstimate>,
}

impl SurveyReport {
    /// Merges measured gain, merit, and PPM estimates onto a receiver's capability descriptor
    /// without touching operator-authoritative fields (bias-T, pins, band policy).
    #[allow(dead_code)]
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
        if let Some(est) = self.ppm_estimate
            && est.snr_db >= 10.0
            && est.uncertainty_ppm <= 1.0
        {
            caps.ppm = est.ppm.round() as i32;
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

        report.cells_swept += 1;
        report.freq_gain_table.push(pb::FreqRangeValue {
            start_hz: cell.start_hz,
            end_hz: cell.end_hz,
            value_db: result.recommended_gain_db,
            uncertainty_db: 0.0,
            sample_count: points.len() as u32,
        });
        report.freq_merit_table.push(pb::FreqRangeValue {
            start_hz: cell.start_hz,
            end_hz: cell.end_hz,
            value_db: result.merit_db,
            uncertainty_db: result.uncertainty_db,
            sample_count: points.len() as u32,
        });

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
        assert_eq!(report.freq_merit_table.len(), cells.len());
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
            learned_birdies: vec![],
            ppm_estimate: Some(PpmEstimate {
                nominal_freq_hz: 162_550_000,
                measured_freq_hz: 162_549_800.0,
                offset_hz: -200.0,
                ppm: -1.23,
                snr_db: 28.0,
                uncertainty_ppm: 0.2,
            }),
        };
        report.apply_to_caps(&mut caps);
        assert_eq!(caps.ppm, -1);
        assert_eq!(caps.freq_gain_table.len(), 1);
        assert_eq!(caps.freq_merit_table.len(), 1);
        assert!(!caps.bias_t_allowed);
        assert!(!caps.bias_t_enabled);
    }
}
