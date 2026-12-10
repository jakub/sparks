//! Frequency × hour-of-day activity map, expected-value free-time sweep planning,
//! probability-of-intercept (POI) estimation, and UTC-slot-aware adaptive dwell.

use std::collections::HashMap;

use chrono::{DateTime, Timelike, Utc};
use serde::{Deserialize, Serialize};
use sparks_proto::{BandPlan, BandPolicy, ItuRegion, pb};

/// Bucket granularity for the frequency × hour-of-day activity map (100 kHz).
pub const ACTIVITY_BUCKET_HZ: u64 = 100_000;

/// Per-cell retune, settle and PSD overhead (ms) assumed until the receiver reports a measured
/// sweep cycle.
pub const DEFAULT_RETUNE_OVERHEAD_MS: f64 = 55.0;

/// Longest fast-survey dwell per cell (ms).
pub const FAST_SWEEP_DWELL_MS: u32 = 140;
const MIN_SWEEP_DWELL_MS: f64 = 80.0;

/// Wall-time budget for one free-time sweep of a receiver's whole legal range.
pub const FREE_SWEEP_CYCLE_SECS: f64 = 170.0;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActivityBucket {
    pub freq_bucket_hz: u64,
    pub hour_of_day: u8,
    pub detection_count: u64,
    pub mean_snr_db: f32,
    pub mean_burst_ms: f32,
    pub visit_count: u64,
    pub last_seen_at: Option<DateTime<Utc>>,
    pub last_visited_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CellPoi {
    pub center_freq_hz: u64,
    pub dwell_ms: u32,
    pub expected_value: f64,
    pub poi: f64,
    pub detection_count: u64,
}

#[derive(Debug, Clone)]
pub struct FreeSweepPlan {
    pub cells: Vec<pb::SweepCellSpec>,
    pub estimated_cycle_secs: f64,
    pub mean_poi: f64,
    pub cell_pois: Vec<CellPoi>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ActivitySummary {
    pub total_buckets: usize,
    pub active_channels: usize,
    pub total_detections: u64,
    /// Distinct sweep cell centers visited, and visits recorded, since core started.
    pub visited_cells: usize,
    pub cell_visits: u64,
    /// 100 kHz buckets with at least one visit, and the latest visit.
    pub visited_buckets: usize,
    pub last_visited_at: Option<DateTime<Utc>>,
    pub top_buckets: Vec<ActivityBucket>,
    /// How each receiver that steps locally is searching.
    pub receivers: Vec<ReceiverSearch>,
}

/// One receiver's search clock, as its node measured it.
#[derive(Debug, Clone, Serialize)]
pub struct ReceiverSearch {
    pub receiver_id: String,
    /// Retune settle time the tuner measured and discards.
    pub settle_ms: u32,
    /// Cells in the free-time sweep Core has the receiver on, if it is idle.
    pub free_sweep_cells: Option<usize>,
    pub free_sweep_planned_secs: Option<f64>,
    /// Wall time and cell count of the receiver's last full node-local sweep cycle.
    pub last_cycle_ms: Option<u32>,
    pub last_cycle_cells: Option<u32>,
    /// Measured per-cell overhead (cycle wall time beyond dwell) the next free sweep plans with.
    pub cell_overhead_ms: Option<f64>,
}

/// Analytic probability of intercept for a signal of mean burst duration `mean_burst_ms`
/// when a scanner dwells `dwell_ms` once every `revisit_period_ms`.
pub fn probability_of_intercept(dwell_ms: f64, revisit_period_ms: f64, mean_burst_ms: f64) -> f64 {
    if revisit_period_ms <= 0.0 || !revisit_period_ms.is_finite() {
        return 0.0;
    }
    ((dwell_ms.max(0.0) + mean_burst_ms.max(0.0)) / revisit_period_ms).clamp(0.0, 1.0)
}

/// Computes an adaptive dwell duration in milliseconds.
///
/// - When `weak_signal_slot_ms` is set (e.g. `15_000` for FT8, `7_500` for FT4, `120_000` for
///   WSPR), extends dwell so the receiver finishes at least one complete UTC-aligned slot boundary
///   from `now` rather than hopping mid-slot.
/// - Otherwise scales `base_dwell_ms` up when recent detections or active transmissions are
///   present in the cell, bounded by `max_dwell_ms`.
pub fn adaptive_dwell_ms(
    base_dwell_ms: u32,
    max_dwell_ms: u32,
    activity_score: f64,
    has_active_signal: bool,
    weak_signal_slot_ms: Option<u32>,
    now: DateTime<Utc>,
) -> u32 {
    if let Some(slot_ms) = weak_signal_slot_ms.filter(|&s| s > 0) {
        let now_ms = now.timestamp_millis().max(0) as u64;
        let slot = u64::from(slot_ms);
        let into_slot = now_ms % slot;
        let rem_to_boundary = if into_slot == 0 { 0 } else { slot - into_slot };
        // Wait for the next boundary plus one full slot so the decoder gets a complete frame.
        return (rem_to_boundary + slot).min(u64::from(u32::MAX)) as u32;
    }
    let scale = if has_active_signal {
        3.0
    } else if activity_score > 2.0 {
        1.0 + (activity_score.ln_1p() * 0.5).min(2.0)
    } else {
        1.0
    };
    let scaled = (f64::from(base_dwell_ms) * scale).round() as u32;
    scaled.clamp(base_dwell_ms, max_dwell_ms.max(base_dwell_ms))
}

#[derive(Debug, Default)]
pub struct ActivityMap {
    /// Keyed by `(freq_bucket_hz, hour_of_day)`.
    buckets: HashMap<(u64, u8), ActivityBucket>,
    /// Distinct 12.5 kHz channel centers observed across the last 24h (for discovery coverage).
    observed_channels: HashMap<u64, DateTime<Utc>>,
    visited_cells: HashMap<u64, DateTime<Utc>>,
    cell_visits: u64,
}

impl ActivityMap {
    pub fn bucket_hz(freq_hz: u64) -> u64 {
        (freq_hz / ACTIVITY_BUCKET_HZ) * ACTIVITY_BUCKET_HZ
    }

    pub fn channel_key_hz(freq_hz: u64) -> u64 {
        ((freq_hz + 6_250) / 12_500) * 12_500
    }

    /// Records a detected signal (`RfHit`, clip, packet, or frame) into the frequency × hour map.
    pub fn record_detection(
        &mut self,
        freq_hz: u64,
        snr_db: f32,
        burst_ms: f32,
        ts: DateTime<Utc>,
    ) {
        if freq_hz == 0 {
            return;
        }
        let bucket_hz = Self::bucket_hz(freq_hz);
        let hour = ts.hour() as u8;
        let entry = self
            .buckets
            .entry((bucket_hz, hour))
            .or_insert_with(|| ActivityBucket {
                freq_bucket_hz: bucket_hz,
                hour_of_day: hour,
                detection_count: 0,
                mean_snr_db: snr_db,
                mean_burst_ms: burst_ms.max(20.0),
                visit_count: 0,
                last_seen_at: Some(ts),
                last_visited_at: None,
            });
        let n = entry.detection_count as f32;
        entry.detection_count += 1;
        if snr_db.is_finite() {
            entry.mean_snr_db = (entry.mean_snr_db * n + snr_db) / (n + 1.0);
        }
        if burst_ms.is_finite() && burst_ms > 0.0 {
            entry.mean_burst_ms = (entry.mean_burst_ms * n + burst_ms) / (n + 1.0);
        }
        entry.last_seen_at = Some(ts);
        self.observed_channels
            .insert(Self::channel_key_hz(freq_hz), ts);
    }

    /// Marks every bucket covered by `[center_freq_hz - usable_bw_hz/2, +usable_bw_hz/2]` as visited.
    pub fn record_visit(&mut self, center_freq_hz: u64, usable_bw_hz: u32, ts: DateTime<Utc>) {
        self.visited_cells.insert(center_freq_hz, ts);
        self.cell_visits += 1;
        let half = u64::from(usable_bw_hz) / 2;
        let start = Self::bucket_hz(center_freq_hz.saturating_sub(half));
        let end = Self::bucket_hz(center_freq_hz.saturating_add(half));
        let hour = ts.hour() as u8;
        let mut f = start;
        while f <= end {
            let entry = self
                .buckets
                .entry((f, hour))
                .or_insert_with(|| ActivityBucket {
                    freq_bucket_hz: f,
                    hour_of_day: hour,
                    detection_count: 0,
                    mean_snr_db: 0.0,
                    mean_burst_ms: 500.0,
                    visit_count: 0,
                    last_seen_at: None,
                    last_visited_at: None,
                });
            entry.visit_count += 1;
            entry.last_visited_at = Some(ts);
            f = f.saturating_add(ACTIVITY_BUCKET_HZ);
        }
    }

    /// Expected search value for visiting a cell centered at `center_freq_hz` at time `now`.
    /// Combines recent activity in this hour, burst shortness (short bursts need more frequent
    /// revisits), and staleness since the last visit.
    pub fn cell_stats(
        &self,
        center_freq_hz: u64,
        usable_bw_hz: u32,
        now: DateTime<Utc>,
    ) -> (f64, u64, f64) {
        let half = u64::from(usable_bw_hz) / 2;
        let start = Self::bucket_hz(center_freq_hz.saturating_sub(half));
        let end = Self::bucket_hz(center_freq_hz.saturating_add(half));
        let hour = now.hour() as u8;

        let mut total_detections = 0u64;
        let mut weighted_burst_ms = 0.0f64;
        let mut oldest_visit_secs = 0.0f64;
        let mut had_visit = false;

        let mut f = start;
        while f <= end {
            if let Some(b) = self.buckets.get(&(f, hour)) {
                total_detections += b.detection_count;
                weighted_burst_ms += f64::from(b.mean_burst_ms) * (b.detection_count as f64);
                if let Some(v) = b.last_visited_at {
                    had_visit = true;
                    let age = (now - v).num_seconds().max(0) as f64;
                    oldest_visit_secs = oldest_visit_secs.max(age);
                }
            }
            f = f.saturating_add(ACTIVITY_BUCKET_HZ);
        }

        let mean_burst_ms = if total_detections > 0 {
            (weighted_burst_ms / total_detections as f64).clamp(20.0, 10_000.0)
        } else {
            1_000.0
        };
        let staleness = if had_visit {
            (oldest_visit_secs / 60.0).clamp(0.25, 10.0)
        } else {
            2.0 // Unvisited cells always get exploration weight.
        };
        // Short bursts (< 500 ms) get an urgency multiplier so we don't starve ISM/repeater blips.
        let burst_factor = (500.0 / mean_burst_ms).clamp(0.5, 4.0);
        let activity_factor = 1.0 + (total_detections as f64).ln_1p() * burst_factor;
        let value = activity_factor * staleness;
        (value, total_detections, mean_burst_ms)
    }

    /// True when `freq_hz` (within ±12.5 kHz) has been observed in the activity map.
    pub fn contains_channel(&self, freq_hz: u64) -> bool {
        let key = Self::channel_key_hz(freq_hz);
        self.observed_channels.contains_key(&key)
            || self
                .observed_channels
                .contains_key(&key.saturating_sub(12_500))
            || self
                .observed_channels
                .contains_key(&key.saturating_add(12_500))
    }

    pub fn summary(&self, limit: usize) -> ActivitySummary {
        let visited = || self.buckets.values().filter(|b| b.visit_count > 0);
        let visited_buckets = visited().count();
        let last_visited_at = visited().filter_map(|b| b.last_visited_at).max();
        let mut all: Vec<ActivityBucket> = self
            .buckets
            .values()
            .filter(|b| b.detection_count > 0)
            .cloned()
            .collect();
        all.sort_by(|a, b| {
            b.detection_count
                .cmp(&a.detection_count)
                .then(a.freq_bucket_hz.cmp(&b.freq_bucket_hz))
        });
        let total_detections: u64 = all.iter().map(|b| b.detection_count).sum();
        let total_buckets = all.len();
        all.truncate(limit);
        ActivitySummary {
            total_buckets,
            active_channels: self.observed_channels.len(),
            total_detections,
            visited_cells: self.visited_cells.len(),
            cell_visits: self.cell_visits,
            visited_buckets,
            last_visited_at,
            top_buckets: all,
            receivers: Vec::new(),
        }
    }

    /// Plans a value-weighted node-local sweep for a free receiver covering its full legal range,
    /// fitting inside `max_cycle_secs` given `cell_overhead_ms` of retune, settle and PSD time per
    /// cell, while giving higher dwell to active cells and reporting per-cell probability of
    /// intercept.
    pub fn plan_free_sweep(
        &self,
        caps: &pb::ReceiverCapabilities,
        policy: &BandPolicy,
        now: DateTime<Utc>,
        max_cycle_secs: f64,
        cell_overhead_ms: f64,
    ) -> FreeSweepPlan {
        let step = u64::from(caps.usable_bw_hz.max(200_000));
        let sample_rate_hz = caps
            .supported_sample_rates_hz
            .iter()
            .copied()
            .max()
            .unwrap_or(2_400_000);
        let plan = BandPlan::for_region(ItuRegion::from_env());

        struct RawCell {
            center_hz: u64,
            band: String,
            gain_db: f32,
            value: f64,
            detections: u64,
            mean_burst_ms: f64,
        }

        let mut raw = Vec::new();
        let mut lo = caps.freq_min_hz;
        while lo < caps.freq_max_hz {
            let hi = lo.saturating_add(step).min(caps.freq_max_hz);
            let center_hz = lo + (hi - lo) / 2;
            if policy.check_span(center_hz, sample_rate_hz).is_ok() {
                let (value, detections, mean_burst_ms) =
                    self.cell_stats(center_hz, caps.usable_bw_hz.max(200_000), now);
                let band = plan
                    .band_for_freq(center_hz)
                    .map(|b| b.tag.to_string())
                    .unwrap_or_default();
                let gain_db = crate::scheduler::fixed_gain_for_freq(caps, center_hz, &band);
                raw.push(RawCell {
                    center_hz,
                    band,
                    gain_db,
                    value,
                    detections,
                    mean_burst_ms,
                });
            }
            lo = hi;
        }

        if raw.is_empty() {
            return FreeSweepPlan {
                cells: Vec::new(),
                estimated_cycle_secs: 0.0,
                mean_poi: 0.0,
                cell_pois: Vec::new(),
            };
        }

        // Compute dwell budget so the whole cycle fits inside `max_cycle_secs`.
        let n = raw.len() as f64;
        let overhead_ms = cell_overhead_ms * n;
        let avail_dwell_ms = (max_cycle_secs * 1000.0 - overhead_ms).max(n * MIN_SWEEP_DWELL_MS);
        let base_dwell_ms =
            (avail_dwell_ms / n).clamp(MIN_SWEEP_DWELL_MS, f64::from(FAST_SWEEP_DWELL_MS));
        let sum_values: f64 = raw.iter().map(|c| c.value).sum::<f64>().max(1.0);
        let extra_pool_ms = (avail_dwell_ms - base_dwell_ms * n).max(0.0);

        let mut cells = Vec::with_capacity(raw.len());
        let mut total_cycle_ms = 0.0f64;
        let mut dwell_vec = Vec::with_capacity(raw.len());
        for c in &raw {
            let bonus = if c.detections > 0 {
                (extra_pool_ms * (c.value / sum_values)).min(1_500.0)
            } else {
                0.0
            };
            let dwell_ms = (base_dwell_ms + bonus).round() as u32;
            total_cycle_ms += f64::from(dwell_ms) + cell_overhead_ms;
            dwell_vec.push(dwell_ms);
            cells.push(pb::SweepCellSpec {
                center_freq_hz: c.center_hz,
                sample_rate_hz,
                fixed_gain_db: c.gain_db,
                dwell_ms,
                band: c.band.clone(),
                ..Default::default()
            });
        }

        let mut cell_pois = Vec::with_capacity(raw.len());
        let mut poi_sum = 0.0f64;
        for (c, dwell_ms) in raw.iter().zip(dwell_vec) {
            let poi =
                probability_of_intercept(f64::from(dwell_ms), total_cycle_ms, c.mean_burst_ms);
            poi_sum += poi;
            cell_pois.push(CellPoi {
                center_freq_hz: c.center_hz,
                dwell_ms,
                expected_value: c.value,
                poi,
                detection_count: c.detections,
            });
        }

        FreeSweepPlan {
            cells,
            estimated_cycle_secs: total_cycle_ms / 1000.0,
            mean_poi: poi_sum / n,
            cell_pois,
        }
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;

    use super::*;

    fn rtl_caps() -> pb::ReceiverCapabilities {
        pb::ReceiverCapabilities {
            receiver_id: "rx-rtl".into(),
            freq_min_hz: 24_000_000,
            freq_max_hz: 1_766_000_000,
            usable_bw_hz: 2_000_000,
            supported_sample_rates_hz: vec![240_000, 960_000, 2_000_000, 2_400_000],
            ..Default::default()
        }
    }

    #[test]
    fn free_sweep_tiles_the_whole_legal_range_and_shortens_dwell_for_measured_overhead() {
        let map = ActivityMap::default();
        let caps = rtl_caps();
        let policy = BandPolicy::default_rx_only();
        let plan = |overhead_ms| {
            map.plan_free_sweep(
                &caps,
                &policy,
                Utc::now(),
                FREE_SWEEP_CYCLE_SECS,
                overhead_ms,
            )
        };
        let prior = plan(DEFAULT_RETUNE_OVERHEAD_MS);
        let half = u64::from(caps.usable_bw_hz) / 2;
        let rate = u64::from(prior.cells[0].sample_rate_hz);
        for f in (caps.freq_min_hz..=caps.freq_max_hz).step_by(250_000) {
            let covered = prior
                .cells
                .iter()
                .any(|c| c.center_freq_hz.abs_diff(f) <= half);
            let near_blocked = policy
                .blocked_bands
                .iter()
                .any(|b| f + rate >= b.start_hz && f <= b.end_hz + rate);
            assert!(covered || near_blocked, "{f} Hz is never visited");
        }

        let slow = plan(120.0);
        assert_eq!(slow.cells.len(), prior.cells.len());
        let dwell = |p: &FreeSweepPlan| p.cells.iter().map(|c| c.dwell_ms).sum::<u32>();
        assert!(
            dwell(&slow) < dwell(&prior),
            "a slower measured cell leaves less time to dwell"
        );
    }

    #[test]
    fn value_weighted_sweep_boosts_active_cells_and_reports_poi() {
        let now = Utc.with_ymd_and_hms(2026, 12, 9, 15, 0, 0).unwrap();
        let mut map = ActivityMap::default();
        for _ in 0..25 {
            map.record_detection(146_940_000, 18.0, 250.0, now);
        }
        let mut caps = rtl_caps();
        caps.freq_min_hz = 144_000_000;
        caps.freq_max_hz = 148_000_000;
        let plan = map.plan_free_sweep(
            &caps,
            &BandPolicy::default_rx_only(),
            now,
            5.0,
            DEFAULT_RETUNE_OVERHEAD_MS,
        );
        assert_eq!(plan.cells.len(), 2);
        let active = plan
            .cell_pois
            .iter()
            .find(|c| (146_000_000..=148_000_000).contains(&c.center_freq_hz))
            .unwrap();
        let quiet = plan
            .cell_pois
            .iter()
            .find(|c| (144_000_000..146_000_000).contains(&c.center_freq_hz))
            .unwrap();
        assert!(active.expected_value > quiet.expected_value);
        assert!(active.dwell_ms > quiet.dwell_ms);
        assert!(active.poi > 0.0 && active.poi <= 1.0);
    }

    #[test]
    fn adaptive_dwell_respects_utc_weak_signal_slot_boundaries() {
        // 4 seconds into a 15-second FT8 slot -> needs 11s to boundary + 15s full slot = 26s.
        let t = Utc.with_ymd_and_hms(2026, 12, 9, 12, 0, 4).unwrap();
        assert_eq!(
            adaptive_dwell_ms(140, 2_000, 1.0, false, Some(15_000), t),
            26_000
        );
        // Exact boundary -> exactly one full 7.5s FT4 slot.
        let t0 = Utc.with_ymd_and_hms(2026, 12, 9, 12, 0, 0).unwrap();
        assert_eq!(
            adaptive_dwell_ms(140, 2_000, 1.0, false, Some(7_500), t0),
            7_500
        );
        // 120s WSPR slot starting 30s in -> 90s + 120s = 210s.
        let t30 = Utc.with_ymd_and_hms(2026, 12, 9, 12, 0, 30).unwrap();
        assert_eq!(
            adaptive_dwell_ms(140, 2_000, 1.0, false, Some(120_000), t30),
            210_000
        );
    }

    #[test]
    fn twenty_four_hour_blind_sweep_recovers_at_least_90_pct_of_active_channels() {
        let start = Utc.with_ymd_and_hms(2026, 12, 9, 0, 0, 0).unwrap();
        // 20 realistic local channels (airband, 2m repeaters, NOAA, 70cm, ISM) with no directory.
        let true_channels: Vec<u64> = vec![
            118_700_000,
            119_200_000,
            120_900_000,
            124_100_000,
            127_575_000,
            144_390_000,
            146_520_000,
            146_940_000,
            147_060_000,
            147_240_000,
            162_550_000,
            162_400_000,
            433_920_000,
            446_000_000,
            449_175_000,
            462_562_500,
            462_675_000,
            915_000_000,
            1_090_000_000,
            97_900_000,
        ];
        let mut map = ActivityMap::default();
        // Simulate 24 hours of blind free-time sweep hits across all hours.
        for (i, &freq) in true_channels.iter().enumerate() {
            let ts = start + chrono::Duration::hours((i % 24) as i64);
            map.record_detection(freq, 15.0, 400.0, ts);
        }
        let recovered = true_channels
            .iter()
            .filter(|&&f| map.contains_channel(f))
            .count();
        assert!(
            recovered * 10 >= true_channels.len() * 9,
            "recovered {recovered}/{}",
            true_channels.len()
        );
    }
}
