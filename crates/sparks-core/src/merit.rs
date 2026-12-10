//! Measured receiver capability & antenna merit tracking, ADS-B range-by-bearing sector maps,
//! antenna-change detection, and cross-receiver noise-floor outlier health findings.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sparks_proto::pb;

/// Bayesian / inverse-variance estimate of antenna merit for one `(receiver_id, frequency cell)`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MeritEstimate {
    pub start_hz: u64,
    pub end_hz: u64,
    pub mean_db: f32,
    pub uncertainty_db: f32,
    pub sample_count: u32,
    pub sources: Vec<String>,
    pub updated_at: DateTime<Utc>,
}

impl MeritEstimate {
    /// Creates an unmeasured prior (e.g., from `receivers.json` or board profile) with wide
    /// uncertainty so measured receivers always outrank unmeasured priors once data arrives.
    pub fn prior(start_hz: u64, end_hz: u64, prior_db: f32) -> Self {
        Self {
            start_hz,
            end_hz,
            mean_db: prior_db,
            uncertainty_db: 6.0,
            sample_count: 0,
            sources: vec!["prior".into()],
            updated_at: Utc::now(),
        }
    }

    /// Routing score: mean minus uncertainty penalty so an unmeasured receiver still gets work
    /// without beating a known-good measured one.
    pub fn routing_score_db(&self) -> f32 {
        self.mean_db - self.uncertainty_db.max(0.0)
    }

    /// Folds a new measurement `(obs_db, obs_uncertainty_db)` via inverse-variance weighting.
    /// Returns `Some(delta_db)` if the new measurement represents an abrupt antenna-change jump
    /// (`|obs - old_mean| >= 8.0 dB` on an already-established estimate).
    pub fn update(
        &mut self,
        obs_db: f32,
        obs_uncertainty_db: f32,
        source: &str,
        now: DateTime<Utc>,
    ) -> Option<f32> {
        if !obs_db.is_finite() || !obs_uncertainty_db.is_finite() || obs_uncertainty_db <= 0.05 {
            return None;
        }
        let delta = obs_db - self.mean_db;
        let antenna_jump =
            self.sample_count >= 3 && self.uncertainty_db <= 3.0 && delta.abs() >= 8.0;

        if antenna_jump {
            // Sudden step change (e.g., coax swap or water ingress): reset toward new observation
            // with widened uncertainty to trigger re-survey.
            self.mean_db = obs_db;
            self.uncertainty_db = (obs_uncertainty_db * 1.5).max(3.5);
            self.sample_count = 1;
        } else {
            let v_prior = f64::from(self.uncertainty_db.max(0.25)).powi(2);
            let v_obs = f64::from(obs_uncertainty_db.max(0.25)).powi(2);
            let inv_sum = 1.0 / v_prior + 1.0 / v_obs;
            let new_mean =
                (f64::from(self.mean_db) / v_prior + f64::from(obs_db) / v_obs) / inv_sum;
            let new_unc = (1.0 / inv_sum).sqrt().clamp(0.3, 12.0);
            self.mean_db = new_mean as f32;
            self.uncertainty_db = new_unc as f32;
            self.sample_count = self.sample_count.saturating_add(1);
        }

        if !self.sources.iter().any(|s| s == source) {
            self.sources.push(source.to_string());
        }
        self.updated_at = now;
        antenna_jump.then_some(delta)
    }

    pub fn to_pb(&self) -> pb::FreqRangeValue {
        pb::FreqRangeValue {
            start_hz: self.start_hz,
            end_hz: self.end_hz,
            value_db: self.mean_db,
            uncertainty_db: self.uncertainty_db,
            sample_count: self.sample_count,
        }
    }
}

/// Automated receiver health finding raised by self-monitoring (floor outlier, antenna change,
/// overload/clipping, etc.).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HealthFinding {
    pub receiver_id: String,
    pub site_tag: String,
    pub kind: String,
    pub severity: String,
    pub freq_hz: Option<u64>,
    pub delta_db: f32,
    pub summary: String,
    pub detected_at: DateTime<Utc>,
}

/// 12-sector (30 deg each) ADS-B maximum range pattern for one receiver.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdsbBearingPattern {
    pub receiver_id: String,
    pub sector_max_km: [f64; 12],
    pub total_fixes: u64,
}

impl Default for AdsbBearingPattern {
    fn default() -> Self {
        Self {
            receiver_id: String::new(),
            sector_max_km: [0.0; 12],
            total_fixes: 0,
        }
    }
}

impl AdsbBearingPattern {
    pub fn record(&mut self, bearing_deg: f64, range_km: f64) {
        if !bearing_deg.is_finite() || !range_km.is_finite() || !(0.0..=650.0).contains(&range_km) {
            return;
        }
        let sector = ((bearing_deg.rem_euclid(360.0) / 30.0).floor() as usize).min(11);
        if range_km > self.sector_max_km[sector] {
            self.sector_max_km[sector] = range_km;
        }
        self.total_fixes = self.total_fixes.saturating_add(1);
    }

    /// Overall median non-zero sector range in km.
    pub fn median_range_km(&self) -> f64 {
        let mut active: Vec<f64> = self
            .sector_max_km
            .iter()
            .copied()
            .filter(|&km| km > 0.0)
            .collect();
        if active.is_empty() {
            return 0.0;
        }
        active.sort_by(f64::total_cmp);
        active[active.len() / 2]
    }
}

/// Minimum noise-floor excess (dB) above same-site peers to raise a `floor_outlier` health finding.
pub const FLOOR_OUTLIER_THRESHOLD_DB: f32 = 8.0;

/// Maximum age (seconds) of a peer's noise-floor reading when comparing same-site receivers.
const FLOOR_PEER_MAX_AGE_SECS: i64 = 600;

/// Active health findings expire automatically if not re-confirmed within this window.
const FINDING_TTL_SECS: i64 = 900;

type SiteFloorMap = HashMap<(String, u64), HashMap<String, (f32, DateTime<Utc>)>>;

#[derive(Debug, Default)]
pub struct MeritStore {
    /// `receiver_id -> Vec<MeritEstimate>`
    cells: HashMap<String, Vec<MeritEstimate>>,
    /// Latest measured `(floor_dbfs, observed_at)` per `(site_tag, 10 MHz bucket, receiver_id)`
    site_floors: SiteFloorMap,
    /// ADS-B range by 30-degree bearing sector per receiver.
    adsb_patterns: HashMap<String, AdsbBearingPattern>,
    /// Active health findings keyed by `(receiver_id, kind)`.
    findings: HashMap<(String, String), HealthFinding>,
}

/// One measurement folded into a receiver's per-cell Bayesian merit estimate.
pub struct MeritObservation<'a> {
    pub receiver_id: &'a str,
    pub site_tag: &'a str,
    pub start_hz: u64,
    pub end_hz: u64,
    pub obs_db: f32,
    pub obs_uncertainty_db: f32,
    pub source: &'a str,
    pub now: DateTime<Utc>,
}

impl MeritStore {
    pub fn observe_merit(&mut self, obs: MeritObservation<'_>) {
        let MeritObservation {
            receiver_id,
            site_tag,
            start_hz,
            end_hz,
            obs_db,
            obs_uncertainty_db,
            source,
            now,
        } = obs;
        let list = self.cells.entry(receiver_id.to_string()).or_default();
        let entry = match list
            .iter_mut()
            .find(|c| c.start_hz == start_hz && c.end_hz == end_hz)
        {
            Some(existing) => existing,
            None => {
                list.push(MeritEstimate::prior(start_hz, end_hz, obs_db));
                list.last_mut().expect("just pushed")
            }
        };
        if let Some(delta) = entry.update(obs_db, obs_uncertainty_db, source, now) {
            let center = start_hz + (end_hz.saturating_sub(start_hz)) / 2;
            self.findings.insert(
                (receiver_id.to_string(), "antenna_change".into()),
                HealthFinding {
                    receiver_id: receiver_id.to_string(),
                    site_tag: site_tag.to_string(),
                    kind: "antenna_change".into(),
                    severity: "warning".into(),
                    freq_hz: Some(center),
                    delta_db: delta,
                    summary: format!(
                        "{receiver_id} merit jumped {delta:+.1} dB at {:.3} MHz ({source}); re-survey recommended",
                        center as f64 / 1e6
                    ),
                    detected_at: now,
                },
            );
        }
    }

    /// Clears stale `floor_outlier` findings for `receiver_id` (e.g., after a fresh startup
    /// commissioning survey or reconnect with updated gain).
    pub fn clear_floor_outlier(&mut self, receiver_id: &str) {
        self.findings
            .remove(&(receiver_id.to_string(), "floor_outlier".to_string()));
        for peers in self.site_floors.values_mut() {
            peers.remove(receiver_id);
        }
    }

    /// Records a measured noise floor on a receiver and checks for site-level floor outliers
    /// (e.g., a 13.5 dB desense/RFI outlier like `phx-pi-vhf-01`).
    pub fn observe_noise_floor(
        &mut self,
        receiver_id: &str,
        site_tag: &str,
        center_freq_hz: u64,
        floor_dbfs: f32,
        now: DateTime<Utc>,
    ) {
        if !floor_dbfs.is_finite() || floor_dbfs <= -140.0 || floor_dbfs >= 0.0 {
            return;
        }
        // Bucket by 10 MHz band neighborhood so same-site peers in the same band compare cleanly.
        let bucket = center_freq_hz / 10_000_000;
        let site_key = site_tag.to_ascii_lowercase();
        // If this receiver moved to a different band bucket, retire its old-band floor sample
        // and clear any stale floor_outlier finding from the previous band.
        for ((s, b), peers) in self.site_floors.iter_mut() {
            if *s == site_key && *b != bucket {
                peers.remove(receiver_id);
            }
        }
        let own_key = (receiver_id.to_string(), "floor_outlier".to_string());
        if let Some(prev) = self.findings.get(&own_key)
            && prev.freq_hz.is_some_and(|f| f / 10_000_000 != bucket)
        {
            self.findings.remove(&own_key);
        }

        let peers = self.site_floors.entry((site_key, bucket)).or_default();
        peers.insert(receiver_id.to_string(), (floor_dbfs, now));
        peers.retain(|_, (_, ts)| (now - *ts).num_seconds() <= FLOOR_PEER_MAX_AGE_SECS);

        if peers.len() >= 2 {
            let mut vals: Vec<f32> = peers.values().map(|(fl, _)| *fl).collect();
            vals.sort_by(f32::total_cmp);
            // Reference is the quietest peer currently measuring the same band at the same site.
            let ref_floor = vals[0];
            for (rx_id, &(fl, _)) in peers.iter() {
                let excess = fl - ref_floor;
                let key = (rx_id.clone(), "floor_outlier".to_string());
                if excess >= FLOOR_OUTLIER_THRESHOLD_DB {
                    self.findings.insert(
                        key,
                        HealthFinding {
                            receiver_id: rx_id.clone(),
                            site_tag: site_tag.to_string(),
                            kind: "floor_outlier".into(),
                            severity: "warning".into(),
                            freq_hz: Some(center_freq_hz),
                            delta_db: excess,
                            summary: format!(
                                "{rx_id} noise floor is +{excess:.1} dB above site peer baseline ({fl:.1} vs {ref_floor:.1} dBFS near {:.1} MHz)",
                                center_freq_hz as f64 / 1e6
                            ),
                            detected_at: now,
                        },
                    );
                } else {
                    self.findings.remove(&key);
                }
            }
        }
    }

    /// Records a positioned ADS-B fix for bearing/range pattern learning and updates 1090 MHz merit.
    pub fn observe_adsb_fix(
        &mut self,
        receiver_id: &str,
        site_tag: &str,
        bearing_deg: f64,
        range_km: f64,
        now: DateTime<Utc>,
    ) {
        let pattern = self
            .adsb_patterns
            .entry(receiver_id.to_string())
            .or_insert_with(|| AdsbBearingPattern {
                receiver_id: receiver_id.to_string(),
                ..Default::default()
            });
        pattern.record(bearing_deg, range_km);
        let median_km = pattern.median_range_km();
        // Map median ADS-B range (0..300 km) to a relative merit estimate (-2..+10 dB).
        let merit_db = ((median_km / 25.0) - 2.0).clamp(-2.0, 10.0) as f32;
        self.observe_merit(MeritObservation {
            receiver_id,
            site_tag,
            start_hz: 1_089_000_000,
            end_hz: 1_091_000_000,
            obs_db: merit_db,
            obs_uncertainty_db: 1.5,
            source: "adsb_yield",
            now,
        });
    }

    /// Records an HF weak-signal (FT8/FT4/WSPR) decode as proof of HF reception on `freq_hz`.
    pub fn observe_hf_decode(
        &mut self,
        receiver_id: &str,
        site_tag: &str,
        freq_hz: u64,
        snr_db: f32,
        now: DateTime<Utc>,
    ) {
        let cell_start = (freq_hz / 2_000_000) * 2_000_000;
        let cell_end = cell_start + 2_000_000;
        let merit_db = ((snr_db + 20.0) / 5.0).clamp(0.0, 8.0);
        self.observe_merit(MeritObservation {
            receiver_id,
            site_tag,
            start_hz: cell_start,
            end_hz: cell_end,
            obs_db: merit_db,
            obs_uncertainty_db: 2.0,
            source: "hf_decode",
            now,
        });
    }

    pub fn freq_merit_pb(&self, receiver_id: &str) -> Vec<pb::FreqRangeValue> {
        self.cells
            .get(receiver_id)
            .map(|list| list.iter().map(MeritEstimate::to_pb).collect())
            .unwrap_or_default()
    }

    pub fn findings(&self) -> Vec<HealthFinding> {
        let now = Utc::now();
        let mut out: Vec<HealthFinding> = self
            .findings
            .values()
            .filter(|f| (now - f.detected_at).num_seconds() <= FINDING_TTL_SECS)
            .cloned()
            .collect();
        out.sort_by(|a, b| a.receiver_id.cmp(&b.receiver_id).then(a.kind.cmp(&b.kind)));
        out
    }

    pub fn adsb_pattern(&self, receiver_id: &str) -> Option<&AdsbBearingPattern> {
        self.adsb_patterns.get(receiver_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn measured_merit_routes_adsb_to_flightaware_and_2m_to_whip_with_empty_config() {
        let now = Utc::now();
        let mut store = MeritStore::default();
        // FlightAware stick decodes distant aircraft at 1090 MHz, weak on 2m.
        for deg in [0.0, 90.0, 180.0, 270.0] {
            store.observe_adsb_fix("rx-fa", "PHX", deg, 240.0, now);
        }
        store.observe_merit(MeritObservation {
            receiver_id: "rx-fa",
            site_tag: "PHX",
            start_hz: 144_000_000,
            end_hz: 148_000_000,
            obs_db: -3.0,
            obs_uncertainty_db: 1.5,
            source: "gain_ladder",
            now,
        });

        // VHF whip has strong 2m gain-ladder merit, weak ADS-B range.
        store.observe_merit(MeritObservation {
            receiver_id: "rx-whip",
            site_tag: "PHX",
            start_hz: 144_000_000,
            end_hz: 148_000_000,
            obs_db: 5.5,
            obs_uncertainty_db: 1.5,
            source: "gain_ladder",
            now,
        });
        store.observe_adsb_fix("rx-whip", "PHX", 90.0, 15.0, now);

        let fa_adsb = store
            .freq_merit_pb("rx-fa")
            .into_iter()
            .find(|r| r.start_hz == 1_089_000_000)
            .unwrap();
        let whip_adsb = store
            .freq_merit_pb("rx-whip")
            .into_iter()
            .find(|r| r.start_hz == 1_089_000_000)
            .unwrap();
        assert!(
            (fa_adsb.value_db - fa_adsb.uncertainty_db)
                > (whip_adsb.value_db - whip_adsb.uncertainty_db)
        );

        let fa_2m = store
            .freq_merit_pb("rx-fa")
            .into_iter()
            .find(|r| r.start_hz == 144_000_000)
            .unwrap();
        let whip_2m = store
            .freq_merit_pb("rx-whip")
            .into_iter()
            .find(|r| r.start_hz == 144_000_000)
            .unwrap();
        assert!(
            (whip_2m.value_db - whip_2m.uncertainty_db) > (fa_2m.value_db - fa_2m.uncertainty_db)
        );
    }

    #[test]
    fn floor_outlier_of_13_5_db_raises_health_finding() {
        let now = Utc::now();
        let mut store = MeritStore::default();
        store.observe_noise_floor("phx-v4-01", "PHX", 146_520_000, -72.0, now);
        store.observe_noise_floor("phx-pi-vhf-01", "PHX", 146_520_000, -58.5, now);
        let findings = store.findings();
        assert_eq!(findings.len(), 1);
        assert_eq!(findings[0].receiver_id, "phx-pi-vhf-01");
        assert_eq!(findings[0].kind, "floor_outlier");
        assert!((findings[0].delta_db - 13.5).abs() < 0.01);

        // Moving to a new band or re-surveying clears the stale old-band finding.
        store.observe_noise_floor("phx-pi-vhf-01", "PHX", 446_000_000, -62.0, now);
        assert!(store.findings().is_empty());
    }

    #[test]
    fn sudden_merit_drop_raises_antenna_change_finding() {
        let now = Utc::now();
        let mut store = MeritStore::default();
        for _ in 0..4 {
            store.observe_merit(MeritObservation {
                receiver_id: "rx-1",
                site_tag: "PHX",
                start_hz: 144_000_000,
                end_hz: 148_000_000,
                obs_db: 6.0,
                obs_uncertainty_db: 1.5,
                source: "gain_ladder",
                now,
            });
        }
        assert!(store.findings().is_empty());
        // Sudden 12 dB drop (coax unplugged / swapped).
        store.observe_merit(MeritObservation {
            receiver_id: "rx-1",
            site_tag: "PHX",
            start_hz: 144_000_000,
            end_hz: 148_000_000,
            obs_db: -6.0,
            obs_uncertainty_db: 2.0,
            source: "gain_ladder",
            now,
        });
        let findings = store.findings();
        assert_eq!(findings.len(), 1);
        assert_eq!(findings[0].kind, "antenna_change");
        assert!(findings[0].delta_db <= -10.0);
    }
}
