//! Measured receiver capability & antenna merit tracking, ADS-B range-by-bearing sector maps,
//! antenna-change detection, and cross-receiver noise-floor outlier health findings.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sparks_proto::pb;

/// Uncertainty of a merit prior that has no measured samples (unmeasured cell, configured filter
/// exclusion). Routing subtracts it, so any receiver with real evidence outranks a bare prior.
pub const PRIOR_UNCERTAINTY_DB: f32 = 6.0;

/// Minimum spacing between two folds of the same per-frame source (ADS-B fixes, HF decodes)
/// into one cell, so a frame stream cannot collapse the estimate's uncertainty.
pub const STREAM_FOLD_INTERVAL_SECS: i64 = 300;

/// Per-frame merit sources that fold at most once per [`STREAM_FOLD_INTERVAL_SECS`].
const STREAM_SOURCES: [&str; 2] = ["adsb_yield", "hf_decode"];

/// Finding kinds raised by [`MeritStore`]; persistence owns exactly these rows.
pub const MERIT_FINDING_KINDS: [&str; 2] = ["antenna_change", "floor_outlier"];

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
            uncertainty_db: PRIOR_UNCERTAINTY_DB,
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
pub const FINDING_TTL_SECS: i64 = 900;

type SiteFloorMap = HashMap<(String, u64), HashMap<String, (f32, DateTime<Utc>)>>;
type StreamFoldKey = (String, u64, u64, String);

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
    /// Last node survey revision folded per receiver.
    survey_revisions: HashMap<String, u64>,
    /// Last fold time per `(receiver_id, start_hz, end_hz, source)` for per-frame sources.
    stream_folds: HashMap<StreamFoldKey, DateTime<Utc>>,
    /// Latest decoded position per aircraft, per receiver that has no configured site.
    adsb_positions: HashMap<String, SitePositions>,
}

/// The most recently heard [`SITE_MAX_AIRCRAFT`] aircraft of one receiver, each at its latest
/// position.
#[derive(Debug, Default)]
struct SitePositions {
    heard: u64,
    /// `icao -> (lat, lon, heard)`
    by_icao: HashMap<String, (f64, f64, u64)>,
}

impl SitePositions {
    fn record(&mut self, icao_hex: &str, lat: f64, lon: f64) {
        self.heard += 1;
        if self.by_icao.len() >= SITE_MAX_AIRCRAFT
            && !self.by_icao.contains_key(icao_hex)
            && let Some(oldest) = self
                .by_icao
                .iter()
                .min_by_key(|(_, p)| p.2)
                .map(|(k, _)| k.clone())
        {
            self.by_icao.remove(&oldest);
        }
        self.by_icao
            .insert(icao_hex.to_string(), (lat, lon, self.heard));
    }
}

/// Distinct aircraft a receiver must have positioned before its site is inferred from them.
pub const SITE_MIN_AIRCRAFT: usize = 8;
/// Most recently heard aircraft kept per receiver for site inference.
const SITE_MAX_AIRCRAFT: usize = 512;

/// A receiver's site from the aircraft it decoded: the median latitude and longitude of the
/// latest position of each aircraft, which sits inside the receiver's coverage and moves little
/// as aircraft come and go. Longitudes are unwrapped around their circular mean first, so a site
/// astride the date line stays there.
fn median_site(positions: &SitePositions) -> Option<(f64, f64)> {
    let points = &positions.by_icao;
    if points.len() < SITE_MIN_AIRCRAFT {
        return None;
    }
    let median = |mut v: Vec<f64>| {
        v.sort_by(f64::total_cmp);
        let n = v.len();
        if n % 2 == 1 {
            v[n / 2]
        } else {
            (v[n / 2 - 1] + v[n / 2]) / 2.0
        }
    };
    let wrap = |deg: f64| (deg + 180.0).rem_euclid(360.0) - 180.0;
    let (sin, cos) = points.values().fold((0.0, 0.0), |(s, c), p| {
        let r = p.1.to_radians();
        (s + r.sin(), c + r.cos())
    });
    let reference = sin.atan2(cos).to_degrees();
    let lon = median(
        points
            .values()
            .map(|p| reference + wrap(p.1 - reference))
            .collect(),
    );
    Some((median(points.values().map(|p| p.0).collect()), wrap(lon)))
}

/// Persistable state of a [`MeritStore`]: estimates, live findings and folded survey revisions.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct MeritSnapshot {
    pub estimates: Vec<(String, MeritEstimate)>,
    pub findings: Vec<HealthFinding>,
    pub survey_revisions: Vec<(String, u64)>,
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
    /// Folds one node survey into the store. A receiver's revisions fold in increasing order; a
    /// repeat or older snapshot, or a receiver with no survey (`revision == 0`), changes nothing. Cells with zero samples are priors (e.g. a SAW filter exclusion), never evidence.
    /// Returns true when the survey was folded.
    pub fn fold_survey(
        &mut self,
        receiver_id: &str,
        site_tag: &str,
        revision: u64,
        cells: &[pb::FreqRangeValue],
        now: DateTime<Utc>,
    ) -> bool {
        if revision == 0
            || self
                .survey_revisions
                .get(receiver_id)
                .is_some_and(|&last| revision <= last)
        {
            return false;
        }
        self.survey_revisions
            .insert(receiver_id.to_string(), revision);
        if cells.iter().any(|c| c.sample_count > 0) {
            self.clear_floor_outlier(receiver_id);
        }
        for cell in cells {
            if cell.sample_count == 0 {
                self.seed_prior(
                    receiver_id,
                    cell.start_hz,
                    cell.end_hz,
                    cell.value_db,
                    cell.uncertainty_db.max(PRIOR_UNCERTAINTY_DB),
                    now,
                );
            } else {
                self.observe_merit(MeritObservation {
                    receiver_id,
                    site_tag,
                    start_hz: cell.start_hz,
                    end_hz: cell.end_hz,
                    obs_db: cell.value_db,
                    obs_uncertainty_db: cell.uncertainty_db.max(1.5),
                    source: "startup_survey",
                    now,
                });
            }
        }
        true
    }

    /// Sets a zero-sample prior on a cell. A cell that already holds measurements keeps them.
    fn seed_prior(
        &mut self,
        receiver_id: &str,
        start_hz: u64,
        end_hz: u64,
        prior_db: f32,
        uncertainty_db: f32,
        now: DateTime<Utc>,
    ) {
        if !prior_db.is_finite() || !uncertainty_db.is_finite() {
            return;
        }
        let list = self.cells.entry(receiver_id.to_string()).or_default();
        let mut prior = MeritEstimate::prior(start_hz, end_hz, prior_db);
        prior.uncertainty_db = uncertainty_db;
        prior.updated_at = now;
        match list
            .iter_mut()
            .find(|c| c.start_hz == start_hz && c.end_hz == end_hz)
        {
            Some(existing) if existing.sample_count == 0 => *existing = prior,
            Some(_) => {}
            None => list.push(prior),
        }
    }

    /// Folds a per-frame observation at most once per [`STREAM_FOLD_INTERVAL_SECS`] per cell and
    /// source.
    fn observe_stream_merit(&mut self, obs: MeritObservation<'_>) {
        let key = (
            obs.receiver_id.to_string(),
            obs.start_hz,
            obs.end_hz,
            obs.source.to_string(),
        );
        if self
            .stream_folds
            .get(&key)
            .is_some_and(|last| (obs.now - *last).num_seconds() < STREAM_FOLD_INTERVAL_SECS)
        {
            return;
        }
        self.stream_folds.insert(key, obs.now);
        self.observe_merit(obs);
    }

    pub fn snapshot(&self) -> MeritSnapshot {
        let mut estimates: Vec<(String, MeritEstimate)> = self
            .cells
            .iter()
            .flat_map(|(rx, list)| list.iter().map(move |c| (rx.clone(), c.clone())))
            .collect();
        estimates.sort_by(|a, b| {
            a.0.cmp(&b.0)
                .then(a.1.start_hz.cmp(&b.1.start_hz))
                .then(a.1.end_hz.cmp(&b.1.end_hz))
        });
        let mut survey_revisions: Vec<(String, u64)> = self
            .survey_revisions
            .iter()
            .map(|(rx, rev)| (rx.clone(), *rev))
            .collect();
        survey_revisions.sort();
        MeritSnapshot {
            estimates,
            findings: self.findings(),
            survey_revisions,
        }
    }

    /// Replaces the store's estimates, findings and survey revisions with `snap`. A cell that a
    /// per-frame source has updated keeps its fold interval from the cell's last update.
    pub fn restore(&mut self, snap: MeritSnapshot) {
        self.cells.clear();
        self.stream_folds.clear();
        for (rx, est) in snap.estimates {
            for source in STREAM_SOURCES {
                if est.sources.iter().any(|s| s == source) {
                    self.stream_folds.insert(
                        (rx.clone(), est.start_hz, est.end_hz, source.to_string()),
                        est.updated_at,
                    );
                }
            }
            self.cells.entry(rx).or_default().push(est);
        }
        self.findings = snap
            .findings
            .into_iter()
            .map(|f| ((f.receiver_id.clone(), f.kind.clone()), f))
            .collect();
        self.survey_revisions = snap.survey_revisions.into_iter().collect();
    }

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
        self.observe_stream_merit(MeritObservation {
            receiver_id,
            site_tag,
            start_hz: 1_089_000_000,
            end_hz: 1_091_000_000,
            obs_db: merit_db,
            obs_uncertainty_db: 1.5,
            source: STREAM_SOURCES[0],
            now,
        });
    }

    /// Records an aircraft position decoded by a receiver with no configured site and returns the
    /// site inferred so far, once [`SITE_MIN_AIRCRAFT`] distinct aircraft have been positioned.
    pub fn observe_adsb_position(
        &mut self,
        receiver_id: &str,
        icao_hex: &str,
        lat: f64,
        lon: f64,
    ) -> Option<(f64, f64)> {
        let positions = self
            .adsb_positions
            .entry(receiver_id.to_string())
            .or_default();
        let valid = lat.is_finite()
            && lon.is_finite()
            && lat.abs() <= 90.0
            && lon.abs() <= 180.0
            && (lat != 0.0 || lon != 0.0);
        if valid {
            positions.record(icao_hex, lat, lon);
        }
        median_site(positions)
    }

    /// The site inferred from a receiver's ADS-B positions, if it has heard enough aircraft.
    pub fn inferred_site(&self, receiver_id: &str) -> Option<(f64, f64)> {
        median_site(self.adsb_positions.get(receiver_id)?)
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
        self.observe_stream_merit(MeritObservation {
            receiver_id,
            site_tag,
            start_hz: cell_start,
            end_hz: cell_end,
            obs_db: merit_db,
            obs_uncertainty_db: 2.0,
            source: STREAM_SOURCES[1],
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

    fn survey_cells() -> Vec<pb::FreqRangeValue> {
        vec![
            pb::FreqRangeValue {
                start_hz: 144_000_000,
                end_hz: 148_000_000,
                value_db: 4.6,
                uncertainty_db: 2.0,
                sample_count: 3,
            },
            pb::FreqRangeValue {
                start_hz: 462_500_000,
                end_hz: 467_750_000,
                value_db: 1.8,
                uncertainty_db: 2.0,
                sample_count: 3,
            },
            pb::FreqRangeValue {
                start_hz: 1_089_000_000,
                end_hz: 1_091_000_000,
                value_db: -4.0,
                uncertainty_db: PRIOR_UNCERTAINTY_DB,
                sample_count: 0,
            },
        ]
    }

    #[test]
    fn replaying_one_survey_revision_100_times_changes_nothing() {
        let now = Utc::now();
        let mut store = MeritStore::default();
        store.observe_noise_floor("phx-v4-01", "PHX", 146_520_000, -72.0, now);
        assert!(store.fold_survey("phx-pi-vhf-01", "PHX", 41, &survey_cells(), now));
        store.observe_noise_floor("phx-pi-vhf-01", "PHX", 146_520_000, -58.5, now);
        let cells_once = store.freq_merit_pb("phx-pi-vhf-01");
        let findings_once = store.findings();
        assert_eq!(findings_once.len(), 1, "{findings_once:?}");

        for _ in 0..100 {
            assert!(!store.fold_survey("phx-pi-vhf-01", "PHX", 41, &survey_cells(), now));
        }
        assert_eq!(store.freq_merit_pb("phx-pi-vhf-01"), cells_once);
        assert_eq!(store.findings(), findings_once);

        // A new survey run folds exactly once more.
        assert!(store.fold_survey("phx-pi-vhf-01", "PHX", 42, &survey_cells(), now));
        let vhf = store
            .freq_merit_pb("phx-pi-vhf-01")
            .into_iter()
            .find(|c| c.start_hz == 144_000_000)
            .unwrap();
        let vhf_once = cells_once
            .iter()
            .find(|c| c.start_hz == 144_000_000)
            .unwrap();
        assert_eq!(vhf.sample_count, vhf_once.sample_count + 1);
        assert!(vhf.uncertainty_db < vhf_once.uncertainty_db);
    }

    #[test]
    fn receiver_without_a_survey_revision_folds_nothing() {
        let mut store = MeritStore::default();
        assert!(!store.fold_survey("rx-1", "PHX", 0, &survey_cells(), Utc::now()));
        assert!(store.freq_merit_pb("rx-1").is_empty());
    }

    #[test]
    fn filter_exclusion_is_a_zero_sample_prior_and_never_overrides_measurement() {
        let now = Utc::now();
        let mut store = MeritStore::default();
        store.fold_survey("phx-pi-fa-01", "PHX", 1, &survey_cells(), now);
        let adsb = store
            .freq_merit_pb("phx-pi-fa-01")
            .into_iter()
            .find(|c| c.start_hz == 1_089_000_000)
            .unwrap();
        assert_eq!(adsb.sample_count, 0);
        assert!(adsb.uncertainty_db >= PRIOR_UNCERTAINTY_DB);

        // A measurement on that cell becomes evidence; a later survey's prior leaves it alone.
        store.observe_merit(MeritObservation {
            receiver_id: "phx-pi-fa-01",
            site_tag: "PHX",
            start_hz: 1_089_000_000,
            end_hz: 1_091_000_000,
            obs_db: 7.0,
            obs_uncertainty_db: 1.5,
            source: "gain_ladder",
            now,
        });
        let measured = store
            .freq_merit_pb("phx-pi-fa-01")
            .into_iter()
            .find(|c| c.start_hz == 1_089_000_000)
            .unwrap();
        store.fold_survey("phx-pi-fa-01", "PHX", 2, &survey_cells()[2..], now);
        let after = store
            .freq_merit_pb("phx-pi-fa-01")
            .into_iter()
            .find(|c| c.start_hz == 1_089_000_000)
            .unwrap();
        assert_eq!(measured.sample_count, 1);
        assert_eq!(after, measured);
    }

    #[test]
    fn adsb_frame_stream_folds_merit_at_a_bounded_rate() {
        let start = Utc::now();
        let mut store = MeritStore::default();
        for i in 0..1_000 {
            let now = start + chrono::Duration::milliseconds(i * 50);
            store.observe_adsb_fix("phx-pi-fa-01", "PHX", f64::from(i as i32 % 360), 180.0, now);
        }
        let cell = |store: &MeritStore| {
            store
                .freq_merit_pb("phx-pi-fa-01")
                .into_iter()
                .find(|c| c.start_hz == 1_089_000_000)
                .unwrap()
        };
        let burst = cell(&store);
        assert_eq!(burst.sample_count, 1, "{burst:?}");
        assert!(burst.uncertainty_db > 1.0, "{burst:?}");
        assert_eq!(
            store.adsb_pattern("phx-pi-fa-01").unwrap().total_fixes,
            1_000
        );

        let later = start + chrono::Duration::seconds(STREAM_FOLD_INTERVAL_SECS);
        store.observe_adsb_fix("phx-pi-fa-01", "PHX", 45.0, 180.0, later);
        assert_eq!(cell(&store).sample_count, 2);
    }

    fn vhf_samples(store: &MeritStore) -> u32 {
        store
            .freq_merit_pb("phx-pi-vhf-01")
            .into_iter()
            .find(|c| c.start_hz == 144_000_000)
            .map_or(0, |c| c.sample_count)
    }

    #[test]
    fn an_older_survey_revision_replayed_after_a_newer_one_folds_nothing() {
        let now = Utc::now();
        let mut in_order = MeritStore::default();
        in_order.fold_survey("phx-pi-vhf-01", "PHX", 41, &survey_cells(), now);
        in_order.fold_survey("phx-pi-vhf-01", "PHX", 42, &survey_cells(), now);

        let mut replayed = MeritStore::default();
        let folded: Vec<bool> = [41, 42, 41, 42]
            .into_iter()
            .map(|rev| replayed.fold_survey("phx-pi-vhf-01", "PHX", rev, &survey_cells(), now))
            .collect();
        assert_eq!(folded, [true, true, false, false]);
        assert_eq!(vhf_samples(&replayed), vhf_samples(&in_order));
        assert_eq!(
            replayed.snapshot().survey_revisions,
            [("phx-pi-vhf-01".into(), 42)]
        );

        // The stale replay did not rewind the revision, so the current one stays folded.
        assert!(!replayed.fold_survey("phx-pi-vhf-01", "PHX", 42, &survey_cells(), now));
        assert_eq!(vhf_samples(&replayed), vhf_samples(&in_order));
    }

    #[test]
    fn a_survey_of_only_filter_priors_keeps_a_measured_floor_outlier() {
        let now = Utc::now();
        let mut store = MeritStore::default();
        store.observe_noise_floor("phx-pi-uat-01", "PHX", 978_000_000, -58.0, now);
        store.observe_noise_floor("phx-v4-01", "PHX", 978_000_000, -72.0, now);
        let raised = store.findings();
        assert_eq!(raised.len(), 1, "{raised:?}");
        assert_eq!(raised[0].receiver_id, "phx-pi-uat-01");

        assert!(store.fold_survey("phx-pi-uat-01", "PHX", 5, &survey_cells()[2..], now));
        assert_eq!(store.findings(), raised);

        // A survey with real measurements is fresh evidence and clears it.
        assert!(store.fold_survey("phx-pi-uat-01", "PHX", 6, &survey_cells(), now));
        assert!(store.findings().is_empty());
    }

    #[test]
    fn a_restart_keeps_the_stream_fold_interval() {
        let start = Utc::now();
        let mut uninterrupted = MeritStore::default();
        uninterrupted.observe_adsb_fix("phx-pi-fa-01", "PHX", 90.0, 180.0, start);
        let mut restarted = MeritStore::default();
        restarted.observe_adsb_fix("phx-pi-fa-01", "PHX", 90.0, 180.0, start);
        let mut after_restart = MeritStore::default();
        after_restart.restore(restarted.snapshot());

        let next = start + chrono::Duration::seconds(1);
        uninterrupted.observe_adsb_fix("phx-pi-fa-01", "PHX", 180.0, 180.0, next);
        after_restart.observe_adsb_fix("phx-pi-fa-01", "PHX", 180.0, 180.0, next);
        let adsb = |s: &MeritStore| {
            s.freq_merit_pb("phx-pi-fa-01")
                .into_iter()
                .find(|c| c.start_hz == 1_089_000_000)
                .map(|c| c.sample_count)
        };
        assert_eq!(adsb(&after_restart), adsb(&uninterrupted));

        let later = start + chrono::Duration::seconds(STREAM_FOLD_INTERVAL_SECS);
        uninterrupted.observe_adsb_fix("phx-pi-fa-01", "PHX", 45.0, 180.0, later);
        after_restart.observe_adsb_fix("phx-pi-fa-01", "PHX", 45.0, 180.0, later);
        assert_eq!(adsb(&after_restart), adsb(&uninterrupted));
        assert_eq!(adsb(&uninterrupted), Some(2));
    }

    #[test]
    fn snapshot_restores_estimates_findings_and_revisions() {
        let now = Utc::now();
        let mut store = MeritStore::default();
        store.fold_survey("phx-pi-vhf-01", "PHX", 9, &survey_cells(), now);
        store.observe_noise_floor("phx-v4-01", "PHX", 146_520_000, -72.0, now);
        store.observe_noise_floor("phx-pi-vhf-01", "PHX", 146_520_000, -58.5, now);
        let snap = store.snapshot();
        assert!(!snap.findings.is_empty());

        let mut restored = MeritStore::default();
        restored.restore(snap.clone());
        assert_eq!(restored.snapshot(), snap);
        assert!(!restored.fold_survey("phx-pi-vhf-01", "PHX", 9, &survey_cells(), now));
        assert_eq!(restored.snapshot(), snap);
    }

    #[test]
    fn a_site_astride_the_date_line_stays_at_the_date_line() {
        let mut store = MeritStore::default();
        for i in 0..8 {
            let lon = if i % 2 == 0 { 179.9 } else { -179.9 };
            store.observe_adsb_position("rx-1", &format!("a{i:05x}"), -17.0 + i as f64 * 0.01, lon);
        }
        let (lat, lon) = store
            .inferred_site("rx-1")
            .expect("eight aircraft locate the site");
        assert!((lat + 16.965).abs() < 0.01, "{lat}");
        assert!(lon.abs() > 179.8, "{lon}");
    }

    #[test]
    fn a_relocated_receiver_learns_its_new_site_from_new_aircraft() {
        let mut store = MeritStore::default();
        for i in 0..SITE_MAX_AIRCRAFT {
            store.observe_adsb_position("rx-1", &format!("o{i:05x}"), 30.0, -112.0);
        }
        let (lat, _) = store.inferred_site("rx-1").unwrap();
        assert!((lat - 30.0).abs() < 1e-9);
        for i in 0..600 {
            store.observe_adsb_position("rx-1", &format!("n{i:05x}"), 50.0, 8.0);
        }
        let (lat, lon) = store.inferred_site("rx-1").unwrap();
        assert!((lat - 50.0).abs() < 1e-9, "{lat}");
        assert!((lon - 8.0).abs() < 1e-9, "{lon}");
    }
}
