//! Emissions ledger, SigMF unknowns queue, recurring-emitter clustering, identity priors,
//! and cross-receiver power calibration with drift detection.

use std::collections::{HashMap, VecDeque};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sparks_proto::{BandPlan, ItuRegion};
use uuid::Uuid;

use crate::merit::HealthFinding;

/// Frequency proximity within which detections are grouped into one emission/emitter cluster.
pub const EMISSION_MERGE_HZ: u64 = 5_000;

/// Maximum time gap (ms) for two receivers at the same site to be considered hearing the same
/// shared emitter for cross-receiver power calibration.
const SHARED_EMITTER_WINDOW_MS: i64 = 5_000;

/// Relative power offset jump (dB) that raises a `power_drift` health finding.
pub const POWER_DRIFT_THRESHOLD_DB: f32 = 6.0;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EmissionStatus {
    Identified,
    Unknown,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EmissionRecord {
    pub id: Uuid,
    pub site_tag: String,
    pub receiver_id: String,
    pub freq_hz: u64,
    pub bw_hz: u32,
    pub band: String,
    pub modulation_hint: String,
    pub confidence: f32,
    pub symbol_rate_sps: Option<f32>,
    pub deviation_hz: Option<f32>,
    pub ctcss_hz: Option<f32>,
    pub burst_duration_ms: Option<f32>,
    pub burst_interval_s: Option<f32>,
    pub snr_db: f32,
    pub peak_power_dbfs: f32,
    pub status: EmissionStatus,
    pub identity_label: String,
    pub identity_source: String,
    pub cluster_id: Option<Uuid>,
    pub sigmf_meta: Option<Value>,
    pub observation_ids: Vec<Uuid>,
    pub hit_count: u64,
    pub first_seen_at: DateTime<Utc>,
    pub last_seen_at: DateTime<Utc>,
    #[serde(skip)]
    hit_times_ms: VecDeque<i64>,
}

/// One incoming RF observation (clip, packet, ADS-B frame, or `rf_hit`) folded into `EmissionStore`.
#[derive(Debug, Clone)]
pub struct EmissionInput {
    pub observation_id: Uuid,
    pub site_tag: String,
    pub receiver_id: String,
    pub freq_hz: u64,
    pub bw_hz: u32,
    pub band: String,
    pub modulation_hint: String,
    pub confidence: f32,
    pub symbol_rate_sps: Option<f32>,
    pub deviation_hz: Option<f32>,
    pub ctcss_hz: Option<f32>,
    pub burst_duration_ms: Option<f32>,
    pub snr_db: f32,
    pub peak_power_dbfs: f32,
    /// Active receiver tuner gain (dB) when known, used to normalize cross-receiver power comparisons.
    pub gain_db: Option<f32>,
    /// Whether the receiver was settled (not mid-retune or mid-survey) when this hit was recorded.
    pub receiver_settled: bool,
    /// Optional decoded identity (from decoder, ham directory, or FCC ULS prior).
    pub identity_label: Option<String>,
    pub identity_source: Option<String>,
    pub ts: DateTime<Utc>,
}

/// A recurring unknown emitter cluster surfaced in the unknowns triage queue.
#[derive(Debug, Clone, Serialize)]
pub struct UnknownCluster {
    pub cluster_id: Uuid,
    pub site_tag: String,
    pub center_freq_hz: u64,
    pub bw_hz: u32,
    pub band: String,
    pub modulation_hint: String,
    pub hit_count: u64,
    pub median_interval_s: Option<f32>,
    pub mean_duration_ms: Option<f32>,
    pub emission_ids: Vec<Uuid>,
    pub sigmf_meta: Value,
    pub last_seen_at: DateTime<Utc>,
}

/// Pairwise relative power calibration between two co-sited receivers hearing shared emitters.
#[derive(Debug, Clone, Serialize)]
pub struct PowerCalibration {
    pub site_tag: String,
    pub receiver_a: String,
    pub receiver_b: String,
    /// Mean `(power_a - power_b)` in dB.
    pub offset_db: f32,
    pub sample_count: u64,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
struct RecentSighting {
    site_tag: String,
    receiver_id: String,
    freq_hz: u64,
    rel_power_db: f32,
    gain_normalized: bool,
    ts_ms: i64,
}

/// Builds a SigMF-compliant metadata object (`core:datatype`, `core:frequency`, `core:datetime`,
/// plus a SPARKS annotation) for an unidentified emission snippet.
pub fn build_sigmf_meta(
    freq_hz: u64,
    bw_hz: u32,
    sample_rate_hz: u32,
    ts: DateTime<Utc>,
    receiver_id: &str,
    modulation_hint: &str,
    burst_interval_s: Option<f32>,
) -> Value {
    json!({
        "global": {
            "core:datatype": "cu8",
            "core:sample_rate": sample_rate_hz,
            "core:version": "1.2.0",
            "core:recorder": "sparks",
            "core:hw": receiver_id,
        },
        "captures": [
            {
                "core:sample_start": 0,
                "core:frequency": freq_hz,
                "core:datetime": ts.to_rfc3339(),
            }
        ],
        "annotations": [
            {
                "core:sample_start": 0,
                "core:freq_lower_edge": freq_hz.saturating_sub(u64::from(bw_hz) / 2),
                "core:freq_upper_edge": freq_hz.saturating_add(u64::from(bw_hz) / 2),
                "core:label": if modulation_hint.is_empty() { "unknown" } else { modulation_hint },
                "sparks:burst_interval_s": burst_interval_s,
            }
        ]
    })
}

fn median_interval_s(times_ms: &VecDeque<i64>) -> Option<f32> {
    if times_ms.len() < 2 {
        return None;
    }
    let mut sorted: Vec<i64> = times_ms.iter().copied().collect();
    sorted.sort_unstable();
    let mut diffs: Vec<f32> = sorted
        .windows(2)
        .filter_map(|w| {
            let dt = w[1] - w[0];
            (dt >= 50).then_some(dt as f32 / 1000.0)
        })
        .collect();
    if diffs.is_empty() {
        return None;
    }
    diffs.sort_by(f32::total_cmp);
    Some(diffs[diffs.len() / 2])
}

#[derive(Debug, Default)]
pub struct EmissionStore {
    emissions: Vec<EmissionRecord>,
    /// Recent per-receiver power sightings used to discover shared emitters at a site.
    recent_power: VecDeque<RecentSighting>,
    /// Keyed by `(site_tag, receiver_a, receiver_b)` with `receiver_a < receiver_b`.
    calibrations: HashMap<(String, String, String), PowerCalibration>,
    /// Active power-drift findings keyed by `(receiver_id, "power_drift")`.
    drift_findings: HashMap<(String, String), HealthFinding>,
}

/// Known dedicated single-protocol RF anchors that identify bursts automatically even when
/// no directory entry exists (keeping `/api/v1/emissions/unknowns` focused on real unknowns).
pub fn protocol_identity_prior(freq_hz: u64, region: ItuRegion) -> Option<&'static str> {
    if (1_089_000_000..=1_091_000_000).contains(&freq_hz) {
        return Some("ADS-B 1090ES");
    }
    if (977_500_000..=978_500_000).contains(&freq_hz) {
        return Some("UAT 978 MHz");
    }
    let aprs_hz = match region {
        ItuRegion::Region1 => sparks_proto::APRS_REGION1_FREQ_HZ,
        ItuRegion::Region2 => sparks_proto::APRS_REGION2_FREQ_HZ,
        ItuRegion::Region3 => sparks_proto::APRS_REGION3_FREQ_HZ,
    };
    if freq_hz.abs_diff(aprs_hz) <= 10_000 {
        return Some("APRS Packet");
    }
    const NOAA_CHANNELS_HZ: [u64; 7] = [
        162_400_000,
        162_425_000,
        162_450_000,
        162_475_000,
        162_500_000,
        162_525_000,
        162_550_000,
    ];
    if NOAA_CHANNELS_HZ
        .iter()
        .any(|&c| freq_hz.abs_diff(c) <= 5_000)
    {
        return Some("NOAA Weather Radio");
    }
    None
}

impl EmissionStore {
    /// Records an incoming RF observation into the emissions ledger, computing recurring burst
    /// intervals, clustering unknowns with SigMF metadata, and updating cross-receiver power
    /// calibration when multiple receivers at one site hear the same emitter.
    pub fn record(&mut self, input: EmissionInput) -> Uuid {
        let ts_ms = input.ts.timestamp_millis();
        if input.receiver_settled
            && input.peak_power_dbfs.is_finite()
            && input.peak_power_dbfs > -140.0
            && input.peak_power_dbfs < 0.0
            && !input.receiver_id.is_empty()
        {
            let gain = input.gain_db.filter(|g| g.is_finite() && *g > 0.0);
            let rel_power_db = match gain {
                Some(g) => input.peak_power_dbfs - g,
                None => input.peak_power_dbfs,
            };
            self.observe_shared_power(
                &input.site_tag,
                &input.receiver_id,
                input.freq_hz,
                rel_power_db,
                gain.is_some(),
                input.ts,
            );
        }

        let region = ItuRegion::from_env();
        let plan = BandPlan::for_region(region);
        let band = if !input.band.is_empty() {
            input.band.clone()
        } else {
            plan.band_for_freq(input.freq_hz)
                .map(|b| b.tag.to_string())
                .unwrap_or_default()
        };
        let resolved_identity: Option<(String, String)> = input
            .identity_label
            .filter(|s| !s.trim().is_empty())
            .map(|label| {
                (
                    label,
                    input.identity_source.unwrap_or_else(|| "prior".into()),
                )
            })
            .or_else(|| {
                protocol_identity_prior(input.freq_hz, region)
                    .map(|label| (label.to_string(), "protocol_prior".to_string()))
            });

        // Check if this hit merges into an existing emission at the same site within ±5 kHz.
        if let Some(existing) = self.emissions.iter_mut().find(|e| {
            e.site_tag == input.site_tag && e.freq_hz.abs_diff(input.freq_hz) <= EMISSION_MERGE_HZ
        }) {
            let n = existing.hit_count as f32;
            existing.hit_count += 1;
            existing.last_seen_at = existing.last_seen_at.max(input.ts);
            if !existing.observation_ids.contains(&input.observation_id) {
                if existing.observation_ids.len() >= 128 {
                    existing.observation_ids.remove(0);
                }
                existing.observation_ids.push(input.observation_id);
            }
            if input.snr_db.is_finite() {
                existing.snr_db = (existing.snr_db * n + input.snr_db) / (n + 1.0);
            }
            if input.peak_power_dbfs.is_finite() {
                existing.peak_power_dbfs =
                    (existing.peak_power_dbfs * n + input.peak_power_dbfs) / (n + 1.0);
            }
            if let Some(dur) = input
                .burst_duration_ms
                .filter(|d| d.is_finite() && *d > 0.0)
            {
                existing.burst_duration_ms = Some(match existing.burst_duration_ms {
                    Some(prev) => (prev * n + dur) / (n + 1.0),
                    None => dur,
                });
            }
            if let Some(ctcss) = input.ctcss_hz {
                existing.ctcss_hz = Some(ctcss);
            }
            if let Some(sr) = input.symbol_rate_sps {
                existing.symbol_rate_sps = Some(sr);
            }
            if let Some(dev) = input.deviation_hz {
                existing.deviation_hz = Some(dev);
            }
            if input.confidence > existing.confidence && !input.modulation_hint.is_empty() {
                existing.modulation_hint = input.modulation_hint;
                existing.confidence = input.confidence;
            }
            existing.hit_times_ms.push_back(ts_ms);
            while existing.hit_times_ms.len() > 64 {
                existing.hit_times_ms.pop_front();
            }
            existing.burst_interval_s = median_interval_s(&existing.hit_times_ms);
            if let Some((label, source)) = resolved_identity {
                existing.status = EmissionStatus::Identified;
                existing.identity_label = label;
                existing.identity_source = source;
            } else if existing.status == EmissionStatus::Unknown {
                if existing.cluster_id.is_none() {
                    existing.cluster_id = Some(sparks_proto::new_uuid_v7());
                }
                existing.sigmf_meta = Some(build_sigmf_meta(
                    existing.freq_hz,
                    existing.bw_hz,
                    2_400_000,
                    existing.last_seen_at,
                    &existing.receiver_id,
                    &existing.modulation_hint,
                    existing.burst_interval_s,
                ));
            }
            return existing.id;
        }

        let id = sparks_proto::new_uuid_v7();
        let (status, identity_label, identity_source, cluster_id, sigmf_meta) =
            if let Some((label, source)) = resolved_identity {
                (EmissionStatus::Identified, label, source, None, None)
            } else {
                let cid = sparks_proto::new_uuid_v7();
                let meta = build_sigmf_meta(
                    input.freq_hz,
                    input.bw_hz,
                    2_400_000,
                    input.ts,
                    &input.receiver_id,
                    &input.modulation_hint,
                    None,
                );
                (
                    EmissionStatus::Unknown,
                    String::new(),
                    String::new(),
                    Some(cid),
                    Some(meta),
                )
            };

        let mut hit_times_ms = VecDeque::with_capacity(16);
        hit_times_ms.push_back(ts_ms);
        self.emissions.push(EmissionRecord {
            id,
            site_tag: input.site_tag,
            receiver_id: input.receiver_id,
            freq_hz: input.freq_hz,
            bw_hz: input.bw_hz,
            band,
            modulation_hint: if input.modulation_hint.is_empty() {
                "unknown".into()
            } else {
                input.modulation_hint
            },
            confidence: input.confidence,
            symbol_rate_sps: input.symbol_rate_sps,
            deviation_hz: input.deviation_hz,
            ctcss_hz: input.ctcss_hz,
            burst_duration_ms: input.burst_duration_ms,
            burst_interval_s: None,
            snr_db: input.snr_db,
            peak_power_dbfs: input.peak_power_dbfs,
            status,
            identity_label,
            identity_source,
            cluster_id,
            sigmf_meta,
            observation_ids: vec![input.observation_id],
            hit_count: 1,
            first_seen_at: input.ts,
            last_seen_at: input.ts,
            hit_times_ms,
        });
        if self.emissions.len() > 2_048 {
            self.emissions.remove(0);
        }
        id
    }

    /// Authoritative write path (`record_judgment`) promoting an unknown emission or cluster to
    /// `Identified` with operator/agent provenance.
    pub fn apply_judgment(&mut self, emission_id: Uuid, label: &str) -> bool {
        let Some(rec) = self.emissions.iter_mut().find(|e| e.id == emission_id) else {
            return false;
        };
        rec.status = EmissionStatus::Identified;
        rec.identity_label = label.to_string();
        rec.identity_source = "judgment".into();
        true
    }

    fn observe_shared_power(
        &mut self,
        site_tag: &str,
        receiver_id: &str,
        freq_hz: u64,
        rel_power_db: f32,
        gain_normalized: bool,
        now: DateTime<Utc>,
    ) {
        let now_ms = now.timestamp_millis();
        while self
            .recent_power
            .front()
            .is_some_and(|s| now_ms - s.ts_ms > SHARED_EMITTER_WINDOW_MS)
        {
            self.recent_power.pop_front();
        }
        for peer in &self.recent_power {
            if peer.site_tag != site_tag
                || peer.receiver_id == receiver_id
                || peer.gain_normalized != gain_normalized
                || peer.freq_hz.abs_diff(freq_hz) > EMISSION_MERGE_HZ
            {
                continue;
            }
            let (rx_a, p_a, rx_b, p_b) = if receiver_id < peer.receiver_id.as_str() {
                (
                    receiver_id.to_string(),
                    rel_power_db,
                    peer.receiver_id.clone(),
                    peer.rel_power_db,
                )
            } else {
                (
                    peer.receiver_id.clone(),
                    peer.rel_power_db,
                    receiver_id.to_string(),
                    rel_power_db,
                )
            };
            let obs_offset = p_a - p_b;
            let key = (site_tag.to_string(), rx_a.clone(), rx_b.clone());
            let entry = self
                .calibrations
                .entry(key)
                .or_insert_with(|| PowerCalibration {
                    site_tag: site_tag.to_string(),
                    receiver_a: rx_a.clone(),
                    receiver_b: rx_b.clone(),
                    offset_db: obs_offset,
                    sample_count: 0,
                    updated_at: now,
                });
            if entry.sample_count >= 3 {
                let drift = obs_offset - entry.offset_db;
                if drift.abs() >= POWER_DRIFT_THRESHOLD_DB {
                    self.drift_findings.insert(
                        (receiver_id.to_string(), "power_drift".into()),
                        HealthFinding {
                            receiver_id: receiver_id.to_string(),
                            site_tag: site_tag.to_string(),
                            kind: "power_drift".into(),
                            severity: "warning".into(),
                            freq_hz: Some(freq_hz),
                            delta_db: drift,
                            summary: format!(
                                "cross-receiver power offset between {rx_a} and {rx_b} drifted {drift:+.1} dB at {:.3} MHz",
                                freq_hz as f64 / 1e6
                            ),
                            detected_at: now,
                        },
                    );
                } else if drift.abs() < POWER_DRIFT_THRESHOLD_DB * 0.5 {
                    self.drift_findings
                        .remove(&(receiver_id.to_string(), "power_drift".into()));
                }
            }
            let n = entry.sample_count as f32;
            entry.offset_db = (entry.offset_db * n + obs_offset) / (n + 1.0);
            entry.sample_count += 1;
            entry.updated_at = now;
        }
        self.recent_power.push_back(RecentSighting {
            site_tag: site_tag.to_string(),
            receiver_id: receiver_id.to_string(),
            freq_hz,
            rel_power_db,
            gain_normalized,
            ts_ms: now_ms,
        });
        while self.recent_power.len() > 256 {
            self.recent_power.pop_front();
        }
    }

    pub fn list(&self, limit: usize) -> Vec<EmissionRecord> {
        let mut out = self.emissions.clone();
        out.sort_by_key(|e| std::cmp::Reverse(e.last_seen_at));
        out.truncate(limit);
        out
    }

    /// Returns clustered unknown emissions ready for operator/agent triage.
    pub fn unknown_clusters(&self, limit: usize) -> Vec<UnknownCluster> {
        let mut out: Vec<UnknownCluster> = self
            .emissions
            .iter()
            .filter(|e| e.status == EmissionStatus::Unknown)
            .map(|e| UnknownCluster {
                cluster_id: e.cluster_id.unwrap_or(e.id),
                site_tag: e.site_tag.clone(),
                center_freq_hz: e.freq_hz,
                bw_hz: e.bw_hz,
                band: e.band.clone(),
                modulation_hint: e.modulation_hint.clone(),
                hit_count: e.hit_count,
                median_interval_s: e.burst_interval_s,
                mean_duration_ms: e.burst_duration_ms,
                emission_ids: vec![e.id],
                sigmf_meta: e.sigmf_meta.clone().unwrap_or_else(|| {
                    build_sigmf_meta(
                        e.freq_hz,
                        e.bw_hz,
                        2_400_000,
                        e.last_seen_at,
                        &e.receiver_id,
                        &e.modulation_hint,
                        e.burst_interval_s,
                    )
                }),
                last_seen_at: e.last_seen_at,
            })
            .collect();
        out.sort_by(|a, b| {
            b.hit_count
                .cmp(&a.hit_count)
                .then(b.last_seen_at.cmp(&a.last_seen_at))
        });
        out.truncate(limit);
        out
    }

    pub fn calibrations(&self) -> Vec<PowerCalibration> {
        let mut out: Vec<PowerCalibration> = self.calibrations.values().cloned().collect();
        out.sort_by(|a, b| {
            a.site_tag
                .cmp(&b.site_tag)
                .then(a.receiver_a.cmp(&b.receiver_a))
                .then(a.receiver_b.cmp(&b.receiver_b))
        });
        out
    }

    pub fn drift_findings(&self) -> Vec<HealthFinding> {
        self.drift_findings.values().cloned().collect()
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;

    use super::*;

    fn hit(freq_hz: u64, rx: &str, pwr: f32, ts: DateTime<Utc>) -> EmissionInput {
        EmissionInput {
            observation_id: sparks_proto::new_uuid_v7(),
            site_tag: "PHX".into(),
            receiver_id: rx.into(),
            freq_hz,
            bw_hz: 12_500,
            band: String::new(),
            modulation_hint: "unknown".into(),
            confidence: 0.2,
            symbol_rate_sps: None,
            deviation_hz: None,
            ctcss_hz: None,
            burst_duration_ms: Some(120.0),
            snr_db: 16.5,
            peak_power_dbfs: pwr,
            gain_db: None,
            receiver_settled: true,
            identity_label: None,
            identity_source: None,
            ts,
        }
    }

    #[test]
    fn recurring_162_719_mhz_bursts_cluster_into_one_emitter_with_1s_interval() {
        let base = Utc.with_ymd_and_hms(2026, 12, 9, 12, 0, 0).unwrap();
        let mut store = EmissionStore::default();
        for i in 0..8 {
            let ts = base + chrono::Duration::milliseconds(i * 1_000);
            store.record(hit(162_719_500 + (i as u64 % 2) * 300, "rx-1", -42.0, ts));
        }
        let clusters = store.unknown_clusters(10);
        assert_eq!(clusters.len(), 1);
        assert_eq!(clusters[0].hit_count, 8);
        let interval = clusters[0].median_interval_s.expect("interval measured");
        assert!(
            (interval - 1.0).abs() < 0.05,
            "expected ~1.0s interval, got {interval}"
        );
        assert_eq!(clusters[0].sigmf_meta["global"]["core:datatype"], "cu8");

        // record_judgment write path identifies the cluster and removes it from unknowns.
        assert!(store.apply_judgment(clusters[0].emission_ids[0], "Telemetry beacon"));
        assert!(store.unknown_clusters(10).is_empty());
        assert_eq!(store.list(10)[0].identity_source, "judgment");

        // 1090 MHz ADS-B bursts are identified automatically via protocol_prior (never flood unknowns).
        store.record(hit(1_090_027_500, "phx-pi-fa-01", -35.0, base));
        assert!(store.unknown_clusters(10).is_empty());
        let adsb = store
            .list(10)
            .into_iter()
            .find(|e| e.freq_hz == 1_090_027_500)
            .unwrap();
        assert_eq!(adsb.status, EmissionStatus::Identified);
        assert_eq!(adsb.identity_label, "ADS-B 1090ES");
        assert_eq!(adsb.identity_source, "protocol_prior");
    }

    #[test]
    fn cross_receiver_power_calibration_learns_offset_and_alerts_on_drift() {
        let base = Utc.with_ymd_and_hms(2026, 12, 9, 12, 0, 0).unwrap();
        let mut store = EmissionStore::default();
        // Establish +4.0 dB baseline: rx-a hears 162.550 MHz 4 dB stronger than rx-b.
        for i in 0..4 {
            let ts = base + chrono::Duration::seconds(i * 10);
            store.record(hit(162_550_000, "rx-a", -30.0, ts));
            store.record(hit(
                162_550_000,
                "rx-b",
                -34.0,
                ts + chrono::Duration::milliseconds(200),
            ));
        }
        let cals = store.calibrations();
        assert_eq!(cals.len(), 1);
        assert!((cals[0].offset_db - 4.0).abs() < 0.05);
        assert!(store.drift_findings().is_empty());

        // Sudden 10 dB drop on rx-a -> offset shifts from +4 to -6 dB -> raises power_drift finding!
        let ts_drift = base + chrono::Duration::seconds(60);
        store.record(hit(162_550_000, "rx-b", -34.0, ts_drift));
        store.record(hit(
            162_550_000,
            "rx-a",
            -40.0,
            ts_drift + chrono::Duration::milliseconds(200),
        ));
        let findings = store.drift_findings();
        assert_eq!(findings.len(), 1);
        assert_eq!(findings[0].kind, "power_drift");
        assert!(findings[0].delta_db.abs() >= POWER_DRIFT_THRESHOLD_DB);
    }

    #[test]
    fn power_drift_is_invariant_to_gain_changes_and_skips_unsettled() {
        let base = Utc.with_ymd_and_hms(2026, 12, 9, 12, 0, 0).unwrap();
        let mut store = EmissionStore::default();
        for i in 0..4 {
            let ts = base + chrono::Duration::seconds(i * 10);
            let mut a = hit(162_550_000, "rx-a", -30.0, ts);
            a.gain_db = Some(38.6);
            let mut b = hit(162_550_000, "rx-b", -45.0, ts + chrono::Duration::milliseconds(200));
            b.gain_db = Some(25.4);
            store.record(a);
            store.record(b);
        }
        assert!(store.drift_findings().is_empty());

        // Auto-gain steps rx-a down by 13.2 dB (38.6 -> 25.4), so raw dBFS drops -30 -> -43.2,
        // while input-referred power stays -68.6 -> zero false power_drift!
        let ts_gain = base + chrono::Duration::seconds(60);
        let mut b2 = hit(162_550_000, "rx-b", -45.0, ts_gain);
        b2.gain_db = Some(25.4);
        let mut a2 = hit(162_550_000, "rx-a", -43.2, ts_gain + chrono::Duration::milliseconds(200));
        a2.gain_db = Some(25.4);
        store.record(b2);
        store.record(a2);
        assert!(store.drift_findings().is_empty());

        // Unsettled frame with wild power does not raise false drift either.
        let ts_unset = base + chrono::Duration::seconds(70);
        let mut b3 = hit(162_550_000, "rx-b", -45.0, ts_unset);
        b3.gain_db = Some(25.4);
        let mut a3 = hit(162_550_000, "rx-a", -70.0, ts_unset + chrono::Duration::milliseconds(200));
        a3.gain_db = Some(25.4);
        a3.receiver_settled = false;
        store.record(b3);
        store.record(a3);
        assert!(store.drift_findings().is_empty());
    }
}
