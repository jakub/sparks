//! Emissions ledger, SigMF unknowns queue, recurring-emitter clustering, identity priors,
//! and cross-receiver power calibration with drift detection.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sparks_proto::{BandPlan, ItuRegion, pb};
use uuid::Uuid;

use crate::cascade::{IDENTITY_SOURCE_BAND_PLAN, IDENTITY_SOURCE_DECODER, band_plan_identity};
use crate::merit::HealthFinding;
use crate::storage::SourceClass;

/// Frequency proximity within which detections are grouped into one emission/emitter cluster.
/// Wider emissions merge within half their bandwidth.
pub const EMISSION_MERGE_HZ: u64 = 5_000;

/// HD Radio (IBOC) hybrid sidebands occupy 101.7 to 198.4 kHz either side of the analog carrier.
const FM_IBOC_INNER_HZ: u64 = 100_000;
const FM_IBOC_OUTER_HZ: u64 = 200_000;
/// An analog broadcast carrier that can host sidebands is at least this wide.
const FM_HOST_MIN_BW_HZ: u32 = 100_000;
/// A digital sideband is at least this much weaker than its analog host.
const FM_SIDEBAND_MIN_DROP_DB: f32 = 10.0;

/// Interference family search: tooth spacing range, how many teeth, and how alike they must be.
const FAMILY_MIN_SPACING_HZ: f64 = 50_000.0;
const FAMILY_MAX_SPACING_HZ: f64 = 5_000_000.0;
const FAMILY_MAX_HARMONIC: i64 = 16;
const FAMILY_MIN_TEETH: usize = 3;
/// Bursts each tooth needs before its timing counts as evidence. A steady hit carries only its
/// capture window's start time, which every signal in that window shares.
const FAMILY_MIN_BURSTS: usize = 2;
const FAMILY_MAX_BW_RATIO: f32 = 2.5;
const FAMILY_MAX_POWER_SPREAD_DB: f32 = 15.0;
/// Teeth of one source switch together: this share of each tooth's bursts must start within
/// [`FAMILY_COTIME_MS`] of another tooth's burst.
const FAMILY_MIN_COTIMED: f32 = 0.5;
const FAMILY_COTIME_MS: i64 = 100;

/// Emissions the ledger holds per source class.
const MAX_EMISSIONS: usize = 2_048;
const MAX_BURST_TIMES: usize = 64;
const MAX_OBSERVATION_IDS: usize = 128;

pub const IDENTITY_SOURCE_JUDGMENT: &str = "judgment";
/// The node's hint for an unmodulated carrier. No protocol prior fits one.
const CARRIER_HINT: &str = "CW/Carrier";
pub const IDENTITY_SOURCE_PROTOCOL: &str = "protocol_prior";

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
    /// Physical, simulated and replayed hits keep separate emissions.
    pub source: SourceClass,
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
    /// Hits that measured the peak power, SNR and burst duration their means average. A decoded
    /// packet carries none of them.
    #[serde(skip)]
    pub(crate) power_samples: u64,
    #[serde(skip)]
    pub(crate) snr_samples: u64,
    #[serde(skip)]
    pub(crate) duration_samples: u64,
    pub status: EmissionStatus,
    pub identity_label: String,
    pub identity_source: String,
    /// For an interference family member, the family's id; otherwise a per-emission cluster id.
    pub cluster_id: Option<Uuid>,
    /// Tooth spacing of the interference family this emission belongs to.
    pub family_spacing_hz: Option<u64>,
    pub sigmf_meta: Option<Value>,
    pub observation_ids: Vec<Uuid>,
    pub hit_count: u64,
    pub first_seen_at: DateTime<Utc>,
    pub last_seen_at: DateTime<Utc>,
    /// Store-wide change counter at this record's last change, persisted with the record.
    #[serde(skip)]
    pub revision: u64,
    /// Emissions merged into this one, whose persisted rows this record replaces.
    #[serde(skip)]
    pub absorbed_ids: Vec<Uuid>,
    /// Timestamp of each entry in `observation_ids`, which its observation link carries.
    #[serde(skip)]
    pub(crate) observation_ts: Vec<DateTime<Utc>>,
    /// Observations this record counts that no committed save has linked yet, listed or not.
    /// Every save links them, so a count never reaches Postgres without its links however
    /// many hits arrive while saves fail.
    #[serde(skip)]
    pub(crate) unsaved: Vec<(Uuid, DateTime<Utc>)>,
    /// What committed saves of any copy of this record wrote. Clones share it, so a save of a
    /// snapshot reaches the ledger's record, which drops their ids from `unsaved` on its next hit.
    #[serde(skip)]
    pub(crate) saved: Arc<Mutex<SaveState>>,
    /// Ids a committed save linked that the record no longer lists or holds unsaved, newest
    /// last: a retry that checked for its link before that save committed still counts once.
    #[serde(skip)]
    pub(crate) linked: VecDeque<Uuid>,
    #[serde(skip)]
    pub(crate) burst_times_ms: VecDeque<i64>,
    /// Per modulation hint: summed confidence and hit count. The hint with the most summed
    /// confidence wins, so one confident outlier cannot relabel an emission.
    #[serde(skip)]
    pub(crate) hint_votes: Vec<(String, f32, u32)>,
}

/// The links committed saves wrote and the newest revision they saved.
#[derive(Debug, Default)]
pub(crate) struct SaveState {
    linked: HashSet<Uuid>,
    revision: u64,
}

impl SaveState {
    /// The state of a record Postgres holds at `revision`.
    pub(crate) fn committed(revision: u64) -> Arc<Mutex<Self>> {
        Arc::new(Mutex::new(Self {
            linked: HashSet::new(),
            revision,
        }))
    }
}

impl EmissionRecord {
    pub fn is_family_member(&self) -> bool {
        self.family_spacing_hz.is_some()
    }

    fn judged(&self) -> bool {
        self.identity_source == IDENTITY_SOURCE_JUDGMENT
    }

    /// The observations this record counts that it still lists, with their timestamps.
    pub fn observations(&self) -> impl Iterator<Item = (Uuid, DateTime<Utc>)> + '_ {
        self.observation_ids
            .iter()
            .copied()
            .zip(self.observation_ts.iter().copied())
    }

    /// Every observation a save of this snapshot must link: the listed ones and every counted
    /// one no save has linked yet.
    pub fn links(&self) -> impl Iterator<Item = (Uuid, DateTime<Utc>)> + '_ {
        self.observations().chain(self.unsaved.iter().copied())
    }

    /// Records that a save of this snapshot committed its links and its revision.
    pub fn mark_saved(&self) {
        let mut saved = self.saved.lock().unwrap_or_else(|e| e.into_inner());
        saved.linked.extend(self.unsaved.iter().map(|&(id, _)| id));
        saved.revision = saved.revision.max(self.revision);
    }

    /// Whether the record changed since its newest committed save.
    fn dirty(&self) -> bool {
        self.revision
            > self
                .saved
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .revision
    }

    fn prune_saved(&mut self) {
        let saved =
            std::mem::take(&mut self.saved.lock().unwrap_or_else(|e| e.into_inner()).linked);
        if saved.is_empty() {
            return;
        }
        self.unsaved.retain(|(id, _)| !saved.contains(id));
        for id in saved {
            if !self.observation_ids.contains(&id) && !self.linked.contains(&id) {
                if self.linked.len() >= MAX_OBSERVATION_IDS {
                    self.linked.pop_front();
                }
                self.linked.push_back(id);
            }
        }
    }

    fn counts(&self, id: Uuid) -> bool {
        self.observation_ids.contains(&id)
            || self.unsaved.iter().any(|&(u, _)| u == id)
            || self.linked.contains(&id)
    }

    fn count_observation(&mut self, id: Uuid, ts: DateTime<Utc>) {
        self.list_observation(id, ts);
        self.unsaved.push((id, ts));
    }

    fn list_observation(&mut self, id: Uuid, ts: DateTime<Utc>) {
        if self.observation_ids.contains(&id) {
            return;
        }
        if self.observation_ids.len() >= MAX_OBSERVATION_IDS {
            self.observation_ids.remove(0);
            self.observation_ts.remove(0);
        }
        self.observation_ids.push(id);
        self.observation_ts.push(ts);
    }

    fn vote_hint(&mut self, hint: &str, confidence: f32) {
        if hint.is_empty() || !confidence.is_finite() {
            return;
        }
        if self.hint_votes.is_empty() && self.modulation_hint != "unknown" {
            self.hint_votes
                .push((self.modulation_hint.clone(), self.confidence, 1));
        }
        match self.hint_votes.iter_mut().find(|v| v.0 == hint) {
            Some(v) => {
                v.1 += confidence;
                v.2 += 1;
            }
            None => self.hint_votes.push((hint.to_owned(), confidence, 1)),
        }
        if let Some((hint, sum, count)) = self.hint_votes.iter().max_by(|a, b| a.1.total_cmp(&b.1))
        {
            self.modulation_hint = hint.clone();
            self.confidence = sum / *count as f32;
        }
    }

    fn footprint_half_hz(&self) -> u64 {
        u64::from(self.bw_hz / 2).max(EMISSION_MERGE_HZ)
    }
}

/// One incoming RF observation (clip, packet, ADS-B frame, or `rf_hit`) folded into `EmissionStore`.
#[derive(Debug, Clone)]
pub struct EmissionInput {
    pub observation_id: Uuid,
    pub source: SourceClass,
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
    /// A short event rather than a steady signal; only bursts feed the recurrence interval.
    pub is_burst: bool,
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

impl EmissionInput {
    /// The ledger input for one node RF hit, before any identity prior is attached.
    pub fn from_rf_hit(
        h: &pb::RfHitEvent,
        observation_id: Uuid,
        source: SourceClass,
        band: String,
        ts: DateTime<Utc>,
    ) -> Self {
        Self {
            observation_id,
            source,
            site_tag: h.site_tag.clone(),
            receiver_id: h.receiver_id.clone(),
            freq_hz: h.freq_hz,
            bw_hz: h.bw_hz,
            band,
            modulation_hint: h.modulation_hint.clone(),
            confidence: h.confidence,
            symbol_rate_sps: None,
            deviation_hz: None,
            ctcss_hz: None,
            burst_duration_ms: (h.duration_ms > 0).then_some(h.duration_ms as f32),
            is_burst: h.is_burst,
            snr_db: h.snr_db,
            peak_power_dbfs: h.peak_power_dbfs,
            gain_db: None,
            receiver_settled: true,
            identity_label: None,
            identity_source: None,
            ts,
        }
    }
}

/// A recurring unknown emitter cluster surfaced in the unknowns triage queue.
#[derive(Debug, Clone, Serialize)]
pub struct UnknownCluster {
    pub cluster_id: Uuid,
    pub source: SourceClass,
    pub site_tag: String,
    pub center_freq_hz: u64,
    pub bw_hz: u32,
    pub band: String,
    pub modulation_hint: String,
    pub hit_count: u64,
    pub median_interval_s: Option<f32>,
    pub mean_duration_ms: Option<f32>,
    pub emission_ids: Vec<Uuid>,
    /// Tooth spacing when the cluster is an interference family of equally spaced teeth.
    pub family_spacing_hz: Option<u64>,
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
    revision: u64,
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
    protocol_channel(freq_hz, region).map(|(label, _)| label)
}

/// The protocol label for `freq_hz` and the centre of the protocol channel it falls on.
fn protocol_channel(freq_hz: u64, region: ItuRegion) -> Option<(&'static str, u64)> {
    if (1_089_000_000..=1_091_000_000).contains(&freq_hz) {
        return Some(("ADS-B 1090ES", 1_090_000_000));
    }
    if (977_500_000..=978_500_000).contains(&freq_hz) {
        return Some(("UAT 978 MHz", 978_000_000));
    }
    let aprs_hz = match region {
        ItuRegion::Region1 => sparks_proto::APRS_REGION1_FREQ_HZ,
        ItuRegion::Region2 => sparks_proto::APRS_REGION2_FREQ_HZ,
        ItuRegion::Region3 => sparks_proto::APRS_REGION3_FREQ_HZ,
    };
    if freq_hz.abs_diff(aprs_hz) <= 10_000 {
        return Some(("APRS Packet", aprs_hz));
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
    NOAA_CHANNELS_HZ
        .into_iter()
        .find(|&c| freq_hz.abs_diff(c) <= 5_000)
        .map(|c| ("NOAA Weather Radio", c))
}

fn sigmf_for(e: &EmissionRecord) -> Value {
    build_sigmf_meta(
        e.freq_hz,
        e.bw_hz,
        2_400_000,
        e.last_seen_at,
        &e.receiver_id,
        &e.modulation_hint,
        e.burst_interval_s,
    )
}

/// Folds `sample` into `mean` of `n` measured samples. A missing sample leaves both alone.
fn running_mean(mean: &mut f32, n: &mut u64, sample: f32) {
    if !sample.is_finite() {
        return;
    }
    *mean = if mean.is_finite() && *n > 0 {
        (*mean * *n as f32 + sample) / (*n + 1) as f32
    } else {
        sample
    };
    *n += 1;
}

fn push_capped(times: &mut VecDeque<i64>, ts_ms: i64) {
    times.push_back(ts_ms);
    while times.len() > MAX_BURST_TIMES {
        times.pop_front();
    }
}

fn is_fm_broadcast(band: &str) -> bool {
    band == "fm"
}

/// Whether a detection of `side_bw_hz` at `side_freq_hz` and `side_power_dbfs` has the shape of
/// an HD Radio sideband of the broadcast host: wholly inside one IBOC sideband partition and much
/// weaker than a host wide enough to be an analog station.
fn is_iboc_sideband(
    host: &EmissionRecord,
    side_freq_hz: u64,
    side_bw_hz: u32,
    side_power_dbfs: f32,
) -> bool {
    let offset = host.freq_hz.abs_diff(side_freq_hz);
    let half = u64::from(side_bw_hz / 2);
    is_fm_broadcast(&host.band)
        && host.bw_hz >= FM_HOST_MIN_BW_HZ
        && offset.saturating_sub(half) >= FM_IBOC_INNER_HZ
        && offset + half <= FM_IBOC_OUTER_HZ
        && host.peak_power_dbfs >= side_power_dbfs + FM_SIDEBAND_MIN_DROP_DB
}

/// Share of `own` burst times that fall within [`FAMILY_COTIME_MS`] of any time in `others`.
fn cotimed_share(own: &VecDeque<i64>, others: &[&VecDeque<i64>]) -> f32 {
    if own.is_empty() {
        return 0.0;
    }
    let matched = own
        .iter()
        .filter(|&&t| {
            others
                .iter()
                .any(|o| o.iter().any(|&u| (t - u).abs() <= FAMILY_COTIME_MS))
        })
        .count();
    matched as f32 / own.len() as f32
}

impl EmissionStore {
    fn bump(&mut self, idx: usize) {
        self.revision += 1;
        self.emissions[idx].revision = self.revision;
    }

    /// Bumps every other tooth of `idx`'s interference family, then `idx` itself. Ingest saves a
    /// family whole, so any change to one tooth brings every tooth to the top of [`Self::list`].
    fn bump_family(&mut self, idx: usize) {
        let anchor = &self.emissions[idx];
        if anchor.is_family_member() {
            let (id, cluster) = (anchor.id, anchor.cluster_id);
            let siblings: Vec<usize> = (0..self.emissions.len())
                .filter(|&i| {
                    let e = &self.emissions[i];
                    e.id != id && e.is_family_member() && e.cluster_id == cluster
                })
                .collect();
            for i in siblings {
                self.bump(i);
            }
        }
        self.bump(idx);
    }

    /// Index of the emission an input belongs to: one whose footprint holds it, else the
    /// emission already carrying the same protocol identity on the same protocol channel, else
    /// the broadcast carrier of an FM sideband.
    fn merge_target(
        &self,
        input: &EmissionInput,
        band: &str,
        protocol: Option<(&str, u64)>,
        region: ItuRegion,
    ) -> Option<usize> {
        let site = |e: &&EmissionRecord| e.source == input.source && e.site_tag == input.site_tag;
        let footprint = self
            .emissions
            .iter()
            .enumerate()
            .filter(|(_, e)| site(e))
            .filter(|(_, e)| {
                let half = e.footprint_half_hz().max(u64::from(input.bw_hz / 2));
                e.freq_hz.abs_diff(input.freq_hz) <= half
            })
            .min_by_key(|(_, e)| e.freq_hz.abs_diff(input.freq_hz))
            .map(|(i, _)| i);
        if footprint.is_some() {
            return footprint;
        }
        if let Some((label, channel)) = protocol {
            let same = self.emissions.iter().position(|e| {
                site(&e)
                    && e.identity_source == IDENTITY_SOURCE_PROTOCOL
                    && e.identity_label == label
                    && protocol_channel(e.freq_hz, region) == Some((label, channel))
            });
            if same.is_some() {
                return same;
            }
        }
        if is_fm_broadcast(band) {
            return self
                .emissions
                .iter()
                .enumerate()
                .filter(|(_, e)| {
                    site(e)
                        && is_iboc_sideband(e, input.freq_hz, input.bw_hz, input.peak_power_dbfs)
                })
                .max_by(|a, b| a.1.peak_power_dbfs.total_cmp(&b.1.peak_power_dbfs))
                .map(|(i, _)| i);
        }
        None
    }

    /// Records an incoming RF observation into the emissions ledger, computing recurring burst
    /// intervals, clustering unknowns with SigMF metadata, and updating cross-receiver power
    /// calibration when multiple receivers at one site hear the same emitter.
    pub fn record(&mut self, input: EmissionInput) -> Uuid {
        let ts_ms = input.ts.timestamp_millis();
        let region = ItuRegion::from_env();
        let plan = BandPlan::for_region(region);
        let band = if !input.band.is_empty() {
            input.band.clone()
        } else {
            plan.band_for_freq(input.freq_hz)
                .map(|b| b.tag.to_string())
                .unwrap_or_default()
        };
        let carrier = input.modulation_hint == CARRIER_HINT;
        let protocol = protocol_channel(input.freq_hz, region).filter(|_| !carrier);
        let target = self.merge_target(&input, &band, protocol, region);
        if let Some(idx) = target {
            self.emissions[idx].prune_saved();
        }
        if let Some(idx) = target
            && self.emissions[idx].counts(input.observation_id)
        {
            // A retried observation the ledger already holds: surface it, and every tooth of its
            // family, for saving, and count nothing.
            self.bump_family(idx);
            return self.emissions[idx].id;
        }

        if input.source == SourceClass::Physical
            && input.receiver_settled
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

        let prior: Option<(String, String)> = input
            .identity_label
            .clone()
            .filter(|s| !s.trim().is_empty())
            .map(|label| {
                (
                    label,
                    input
                        .identity_source
                        .clone()
                        .unwrap_or_else(|| "prior".into()),
                )
            })
            .or_else(|| {
                protocol.map(|(label, _)| (label.to_string(), IDENTITY_SOURCE_PROTOCOL.into()))
            });

        let idx = match target {
            Some(idx) => {
                self.merge_into(idx, &input, ts_ms);
                idx
            }
            None => self.insert(input, band, ts_ms),
        };
        self.apply_prior(idx, prior);
        self.detect_family(idx);
        let idx = self.absorb_fm_sidebands(idx);
        self.apply_band_plan(idx, &plan);
        self.refresh_sigmf(idx);
        self.bump_family(idx);
        let id = self.emissions[idx].id;
        self.evict(Some(id));
        id
    }

    fn merge_into(&mut self, idx: usize, input: &EmissionInput, ts_ms: i64) {
        let existing = &mut self.emissions[idx];
        existing.hit_count += 1;
        existing.last_seen_at = existing.last_seen_at.max(input.ts);
        existing.first_seen_at = existing.first_seen_at.min(input.ts);
        existing.count_observation(input.observation_id, input.ts);
        running_mean(
            &mut existing.snr_db,
            &mut existing.snr_samples,
            input.snr_db,
        );
        running_mean(
            &mut existing.peak_power_dbfs,
            &mut existing.power_samples,
            input.peak_power_dbfs,
        );
        if let Some(dur) = input.burst_duration_ms.filter(|d| *d > 0.0) {
            let mut mean = existing.burst_duration_ms.unwrap_or(f32::NAN);
            running_mean(&mut mean, &mut existing.duration_samples, dur);
            existing.burst_duration_ms = mean.is_finite().then_some(mean);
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
        existing.vote_hint(&input.modulation_hint, input.confidence);
        if input.bw_hz > existing.bw_hz {
            existing.bw_hz = input.bw_hz;
        }
        if input.is_burst {
            push_capped(&mut existing.burst_times_ms, ts_ms);
            if let Some(interval) = median_interval_s(&existing.burst_times_ms) {
                existing.burst_interval_s = Some(interval);
            }
        }
    }

    fn insert(&mut self, input: EmissionInput, band: String, ts_ms: i64) -> usize {
        let burst_times_ms = if input.is_burst {
            VecDeque::from([ts_ms])
        } else {
            VecDeque::new()
        };
        self.emissions.push(EmissionRecord {
            id: sparks_proto::new_uuid_v7(),
            source: input.source,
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
            burst_duration_ms: input
                .burst_duration_ms
                .filter(|d| d.is_finite() && *d > 0.0),
            burst_interval_s: None,
            snr_db: input.snr_db,
            peak_power_dbfs: input.peak_power_dbfs,
            power_samples: u64::from(input.peak_power_dbfs.is_finite()),
            snr_samples: u64::from(input.snr_db.is_finite()),
            duration_samples: u64::from(
                input
                    .burst_duration_ms
                    .is_some_and(|d| d.is_finite() && d > 0.0),
            ),
            status: EmissionStatus::Unknown,
            identity_label: String::new(),
            identity_source: String::new(),
            cluster_id: None,
            family_spacing_hz: None,
            sigmf_meta: None,
            observation_ids: vec![input.observation_id],
            observation_ts: vec![input.ts],
            unsaved: vec![(input.observation_id, input.ts)],
            saved: Arc::default(),
            linked: VecDeque::new(),
            hit_count: 1,
            first_seen_at: input.ts,
            last_seen_at: input.ts,
            revision: 0,
            absorbed_ids: Vec::new(),
            burst_times_ms,
            hint_votes: Vec::new(),
        });
        self.emissions.len() - 1
    }

    /// A decoder, directory or protocol prior identifies an emission only when no judgment is
    /// recorded and the emission is not a tooth of an interference family. Once a decoder has
    /// identified an emission, only another decoder relabels it.
    fn apply_prior(&mut self, idx: usize, prior: Option<(String, String)>) {
        let e = &mut self.emissions[idx];
        if e.judged() || e.is_family_member() {
            return;
        }
        if let Some((label, source)) = prior {
            if e.identity_source == IDENTITY_SOURCE_DECODER && source != IDENTITY_SOURCE_DECODER {
                return;
            }
            e.status = EmissionStatus::Identified;
            e.identity_label = label;
            e.identity_source = source;
        }
    }

    /// The cascade's band-plan stage, for an emission nothing better has identified: the band's
    /// service when the emission's measured modulation and width agree with it. A band-plan label
    /// follows the emission's features, so it goes when they stop agreeing.
    fn apply_band_plan(&mut self, idx: usize, plan: &BandPlan) {
        let e = &mut self.emissions[idx];
        let by_band_plan = e.identity_source == IDENTITY_SOURCE_BAND_PLAN;
        if e.is_family_member() || (e.status == EmissionStatus::Identified && !by_band_plan) {
            return;
        }
        match band_plan_identity(plan, e.freq_hz, &e.modulation_hint, e.bw_hz) {
            Some(label) => {
                e.status = EmissionStatus::Identified;
                e.identity_label = label;
                e.identity_source = IDENTITY_SOURCE_BAND_PLAN.into();
            }
            None if by_band_plan => {
                e.status = EmissionStatus::Unknown;
                e.identity_label.clear();
                e.identity_source.clear();
            }
            None => {}
        }
    }

    fn refresh_sigmf(&mut self, idx: usize) {
        let e = &mut self.emissions[idx];
        if e.status == EmissionStatus::Unknown {
            if e.cluster_id.is_none() {
                e.cluster_id = Some(sparks_proto::new_uuid_v7());
            }
            e.sigmf_meta = Some(sigmf_for(e));
        }
    }

    fn family_compatible(a: &EmissionRecord, b: &EmissionRecord) -> bool {
        let (lo, hi) = (a.bw_hz.min(b.bw_hz).max(1), a.bw_hz.max(b.bw_hz));
        a.source == b.source
            && a.site_tag == b.site_tag
            && !is_fm_broadcast(&b.band)
            && b.burst_times_ms.len() >= FAMILY_MIN_BURSTS
            && !b.judged()
            && hi as f32 / lo as f32 <= FAMILY_MAX_BW_RATIO
            && (a.peak_power_dbfs - b.peak_power_dbfs).abs() <= FAMILY_MAX_POWER_SPREAD_DB
    }

    /// Finds equally spaced, alike emissions around `idx` whose bursts start together and marks
    /// them one interference family. Members lose any identity a frequency prior gave them.
    fn detect_family(&mut self, idx: usize) {
        let anchor = &self.emissions[idx];
        if anchor.is_family_member()
            || anchor.judged()
            || anchor.burst_times_ms.len() < FAMILY_MIN_BURSTS
            || is_fm_broadcast(&anchor.band)
        {
            return;
        }
        let peers: Vec<usize> = (0..self.emissions.len())
            .filter(|&i| i != idx && Self::family_compatible(anchor, &self.emissions[i]))
            .collect();
        let f0 = anchor.freq_hz as f64;
        let mut best: Option<(f64, Vec<(usize, i64)>)> = None;
        for &p in &peers {
            let span = (self.emissions[p].freq_hz as f64 - f0).abs();
            for step in 1..=2 {
                let spacing = span / f64::from(step);
                if !(FAMILY_MIN_SPACING_HZ..=FAMILY_MAX_SPACING_HZ).contains(&spacing) {
                    continue;
                }
                let tolerance = (spacing * 0.01).max(3_000.0);
                let mut teeth: Vec<(usize, i64)> = vec![(idx, 0)];
                for &q in &peers {
                    let offset = self.emissions[q].freq_hz as f64 - f0;
                    let n = (offset / spacing).round() as i64;
                    if n != 0
                        && n.abs() <= FAMILY_MAX_HARMONIC
                        && (offset - n as f64 * spacing).abs() <= tolerance
                        && teeth.iter().all(|&(_, m)| m != n)
                    {
                        teeth.push((q, n));
                    }
                }
                teeth.sort_by_key(|&(_, n)| n);
                let contiguous = teeth.windows(2).all(|w| w[1].1 - w[0].1 <= 2);
                if teeth.len() >= FAMILY_MIN_TEETH
                    && contiguous
                    && best.as_ref().is_none_or(|(_, b)| teeth.len() > b.len())
                {
                    best = Some((spacing, teeth));
                }
            }
        }
        let Some((_, teeth)) = best else {
            return;
        };
        let cotimed = teeth.iter().all(|&(i, _)| {
            let others: Vec<&VecDeque<i64>> = teeth
                .iter()
                .filter(|&&(j, _)| j != i)
                .map(|&(j, _)| &self.emissions[j].burst_times_ms)
                .collect();
            cotimed_share(&self.emissions[i].burst_times_ms, &others) >= FAMILY_MIN_COTIMED
        });
        if !cotimed {
            return;
        }
        let (n_sum, f_sum, nn, nf, count) =
            teeth
                .iter()
                .fold((0.0, 0.0, 0.0, 0.0, 0.0), |(a, b, c, d, k), &(i, n)| {
                    let (n, f) = (n as f64, self.emissions[i].freq_hz as f64);
                    (a + n, b + f, c + n * n, d + n * f, k + 1.0)
                });
        let spacing = ((count * nf - n_sum * f_sum) / (count * nn - n_sum * n_sum))
            .abs()
            .round() as u64;
        let family = teeth
            .iter()
            .find_map(|&(i, _)| {
                self.emissions[i]
                    .cluster_id
                    .filter(|_| self.emissions[i].is_family_member())
            })
            .unwrap_or_else(sparks_proto::new_uuid_v7);
        for &(i, _) in &teeth {
            let e = &mut self.emissions[i];
            e.cluster_id = Some(family);
            e.family_spacing_hz = Some(spacing);
            e.status = EmissionStatus::Unknown;
            e.identity_label.clear();
            e.identity_source.clear();
            self.bump(i);
        }
    }

    /// A broadcast carrier that arrives after its own weaker hybrid sidebands absorbs them, so
    /// one station stays one emission. Returns the carrier's index after removals.
    fn absorb_fm_sidebands(&mut self, idx: usize) -> usize {
        let carrier = &self.emissions[idx];
        if !is_fm_broadcast(&carrier.band) {
            return idx;
        }
        let id = carrier.id;
        let sidebands: Vec<Uuid> = self
            .emissions
            .iter()
            .filter(|e| {
                e.id != id
                    && e.source == carrier.source
                    && e.site_tag == carrier.site_tag
                    && is_fm_broadcast(&e.band)
                    && !e.judged()
                    && is_iboc_sideband(carrier, e.freq_hz, e.bw_hz, e.peak_power_dbfs)
            })
            .map(|e| e.id)
            .collect();
        for sid in sidebands {
            let Some(pos) = self.emissions.iter().position(|e| e.id == sid) else {
                continue;
            };
            let mut side = self.emissions.remove(pos);
            side.prune_saved();
            let carrier = self
                .emissions
                .iter_mut()
                .find(|e| e.id == id)
                .expect("carrier is still stored");
            carrier.hit_count += side.hit_count;
            carrier.first_seen_at = carrier.first_seen_at.min(side.first_seen_at);
            carrier.last_seen_at = carrier.last_seen_at.max(side.last_seen_at);
            for (obs, ts) in side.observations() {
                if carrier.observation_ids.len() < MAX_OBSERVATION_IDS {
                    carrier.list_observation(obs, ts);
                }
            }
            carrier.unsaved.extend(side.unsaved);
            carrier.linked.extend(side.linked);
            while carrier.linked.len() > MAX_OBSERVATION_IDS {
                carrier.linked.pop_front();
            }
            carrier.absorbed_ids.push(side.id);
            carrier.absorbed_ids.extend(side.absorbed_ids);
        }
        self.emissions
            .iter()
            .position(|e| e.id == id)
            .expect("carrier is still stored")
    }

    /// Drops the least recently seen emissions beyond [`MAX_EMISSIONS`] of each source class,
    /// never `keep`: ingest persists the emission it just recorded after this returns. Saved
    /// emissions go first and an unsaved family tooth last, because a family is saved whole from
    /// the ledger and a tooth it no longer holds would keep its stale row. A replayed recording's
    /// old timestamps never push out physical evidence.
    fn evict(&mut self, keep: Option<Uuid>) {
        for source in SourceClass::ALL {
            while self.emissions.iter().filter(|e| e.source == source).count() > MAX_EMISSIONS {
                let oldest = self
                    .emissions
                    .iter()
                    .enumerate()
                    .filter(|(_, e)| e.source == source && Some(e.id) != keep)
                    .min_by_key(|(_, e)| {
                        let dirty = e.dirty();
                        (dirty && e.is_family_member(), dirty, e.last_seen_at)
                    })
                    .map(|(i, _)| i)
                    .expect("class is over its cap");
                self.emissions.remove(oldest);
            }
        }
    }

    /// Authoritative write path (`record_judgment`) promoting an unknown emission or cluster to
    /// `Identified` with operator/agent provenance. No later prior replaces it.
    pub fn apply_judgment(&mut self, emission_id: Uuid, label: &str) -> bool {
        let Some(idx) = self.emissions.iter().position(|e| e.id == emission_id) else {
            return false;
        };
        let rec = &mut self.emissions[idx];
        rec.status = EmissionStatus::Identified;
        rec.identity_label = label.to_string();
        rec.identity_source = IDENTITY_SOURCE_JUDGMENT.into();
        self.bump_family(idx);
        true
    }

    /// Replaces the ledger with persisted emissions, as on core start. The change counter
    /// continues past every restored revision so later saves still supersede the stored rows.
    pub fn restore(&mut self, records: Vec<EmissionRecord>) {
        self.revision = records.iter().map(|e| e.revision).max().unwrap_or(0);
        self.emissions = records;
        self.evict(None);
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

    /// Emissions, most recently changed first.
    pub fn list(&self, limit: usize) -> Vec<EmissionRecord> {
        let mut order: Vec<&EmissionRecord> = self.emissions.iter().collect();
        order.sort_by_key(|e| std::cmp::Reverse((e.revision, e.last_seen_at)));
        order.into_iter().take(limit).cloned().collect()
    }

    /// Returns clustered unknown emissions ready for operator/agent triage. Each interference
    /// family is one cluster.
    pub fn unknown_clusters(&self, limit: usize) -> Vec<UnknownCluster> {
        let mut out: Vec<UnknownCluster> = Vec::new();
        for e in self
            .emissions
            .iter()
            .filter(|e| e.status == EmissionStatus::Unknown)
        {
            let cluster_id = e.cluster_id.unwrap_or(e.id);
            if e.is_family_member()
                && let Some(c) = out.iter_mut().find(|c| c.cluster_id == cluster_id)
            {
                c.hit_count += e.hit_count;
                c.emission_ids.push(e.id);
                c.last_seen_at = c.last_seen_at.max(e.last_seen_at);
                c.center_freq_hz = c.center_freq_hz.min(e.freq_hz);
                continue;
            }
            out.push(UnknownCluster {
                cluster_id,
                source: e.source,
                site_tag: e.site_tag.clone(),
                center_freq_hz: e.freq_hz,
                bw_hz: e.bw_hz,
                band: e.band.clone(),
                modulation_hint: e.modulation_hint.clone(),
                hit_count: e.hit_count,
                median_interval_s: e.burst_interval_s,
                mean_duration_ms: e.burst_duration_ms,
                emission_ids: vec![e.id],
                family_spacing_hz: e.family_spacing_hz,
                sigmf_meta: e.sigmf_meta.clone().unwrap_or_else(|| sigmf_for(e)),
                last_seen_at: e.last_seen_at,
            });
        }
        out.sort_by(|a, b| {
            b.hit_count
                .cmp(&a.hit_count)
                .then(b.last_seen_at.cmp(&a.last_seen_at))
        });
        out.truncate(limit);
        out
    }

    pub fn restore_calibrations(&mut self, cals: Vec<PowerCalibration>) {
        for c in cals {
            let key = (
                c.site_tag.clone(),
                c.receiver_a.clone(),
                c.receiver_b.clone(),
            );
            self.calibrations.insert(key, c);
        }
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

    pub fn restore_drift_findings(&mut self, findings: Vec<HealthFinding>) {
        for f in findings {
            self.drift_findings
                .insert((f.receiver_id.clone(), f.kind.clone()), f);
        }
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
            source: SourceClass::Physical,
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
            is_burst: true,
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
            let mut b = hit(
                162_550_000,
                "rx-b",
                -45.0,
                ts + chrono::Duration::milliseconds(200),
            );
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
        let mut a2 = hit(
            162_550_000,
            "rx-a",
            -43.2,
            ts_gain + chrono::Duration::milliseconds(200),
        );
        a2.gain_db = Some(25.4);
        store.record(b2);
        store.record(a2);
        assert!(store.drift_findings().is_empty());

        // Unsettled frame with wild power does not raise false drift either.
        let ts_unset = base + chrono::Duration::seconds(70);
        let mut b3 = hit(162_550_000, "rx-b", -45.0, ts_unset);
        b3.gain_db = Some(25.4);
        let mut a3 = hit(
            162_550_000,
            "rx-a",
            -70.0,
            ts_unset + chrono::Duration::milliseconds(200),
        );
        a3.gain_db = Some(25.4);
        a3.receiver_settled = false;
        store.record(b3);
        store.record(a3);
        assert!(store.drift_findings().is_empty());
    }

    fn at(base: DateTime<Utc>, ms: i64) -> DateTime<Utc> {
        base + chrono::Duration::milliseconds(ms)
    }

    fn base() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 12, 9, 12, 0, 0).unwrap()
    }

    #[test]
    fn a_later_prior_never_overwrites_a_recorded_judgment() {
        let mut store = EmissionStore::default();
        let prior = |ts| {
            let mut h = hit(146_767_500, "phx-pi-vhf-01", -40.0, ts);
            h.identity_label = Some("W7ARA (Metrolink)".into());
            h.identity_source = Some("ham_directory".into());
            h
        };
        let id = store.record(prior(base()));
        assert_eq!(store.list(1)[0].identity_label, "W7ARA (Metrolink)");
        assert!(store.apply_judgment(id, "RFI comb harmonic, not the repeater"));
        store.record(prior(at(base(), 1_000)));
        let e = store.list(1).remove(0);
        assert_eq!(e.identity_label, "RFI comb harmonic, not the repeater");
        assert_eq!(e.identity_source, IDENTITY_SOURCE_JUDGMENT);
        assert_eq!(e.hit_count, 2);
    }

    const COMB_HZ: [u64; 5] = [
        145_385_000,
        145_847_000,
        146_305_000,
        146_768_000,
        147_226_000,
    ];

    fn comb_tooth(freq_hz: u64, ts: DateTime<Utc>) -> EmissionInput {
        let mut h = hit(freq_hz, "phx-pi-vhf-01", -38.0, ts);
        h.bw_hz = 25_000;
        if freq_hz == 146_768_000 {
            h.identity_label = Some("W7ARA (Metrolink)".into());
            h.identity_source = Some("ham_directory".into());
        }
        h
    }

    #[test]
    fn co_timed_equally_spaced_teeth_are_one_unlabelled_interference_family() {
        let mut store = EmissionStore::default();
        for pulse in 0..4 {
            for (k, &f) in COMB_HZ.iter().enumerate() {
                store.record(comb_tooth(f, at(base(), pulse * 210 + k as i64 * 3)));
            }
        }
        let rows = store.list(100);
        assert_eq!(rows.len(), COMB_HZ.len());
        assert!(rows.iter().all(|e| e.status == EmissionStatus::Unknown
            && e.identity_label.is_empty()
            && e.is_family_member()));
        let clusters = store.unknown_clusters(10);
        assert_eq!(clusters.len(), 1, "{clusters:?}");
        assert_eq!(clusters[0].emission_ids.len(), COMB_HZ.len());
        let spacing = clusters[0].family_spacing_hz.expect("family spacing");
        assert!(spacing.abs_diff(460_250) <= 1_500, "spacing {spacing}");

        // A later directory match still does not name a family member.
        store.record(comb_tooth(146_768_000, at(base(), 5_000)));
        let tooth = store
            .list(100)
            .into_iter()
            .find(|e| e.freq_hz == 146_768_000)
            .unwrap();
        assert!(tooth.identity_label.is_empty());
    }

    #[test]
    fn independently_keyed_repeaters_on_an_even_raster_are_not_a_family() {
        let mut store = EmissionStore::default();
        let repeaters = [146_760_000u64, 146_940_000, 147_120_000];
        for round in 0..4i64 {
            for (k, &f) in repeaters.iter().enumerate() {
                let mut h = hit(
                    f,
                    "rx-1",
                    -40.0,
                    at(base(), round * 9_000 + k as i64 * 2_700),
                );
                h.bw_hz = 12_000;
                h.identity_label = Some(format!("repeater {k}"));
                h.identity_source = Some("ham_directory".into());
                store.record(h);
            }
        }
        let rows = store.list(100);
        assert_eq!(rows.len(), 3);
        assert!(rows.iter().all(|e| !e.is_family_member()
            && e.status == EmissionStatus::Identified
            && e.identity_label.starts_with("repeater")));
    }

    #[test]
    fn steady_carriers_sharing_a_capture_window_are_not_a_family() {
        let mut store = EmissionStore::default();
        let tones = [146_050_000u64, 146_162_500, 146_275_000];
        for window in 0..2i64 {
            for (k, &f) in tones.iter().enumerate() {
                let mut h = hit(f, "rx-1", -40.0, at(base(), window * 5_000));
                h.bw_hz = 1_200;
                h.modulation_hint = "CW/Carrier".into();
                h.is_burst = false;
                h.burst_duration_ms = Some(5_000.0);
                h.identity_label = Some(format!("station {k}"));
                h.identity_source = Some("ham_directory".into());
                store.record(h);
            }
        }
        let rows = store.list(10);
        assert_eq!(rows.len(), 3);
        assert!(rows.iter().all(|e| !e.is_family_member()
            && e.status == EmissionStatus::Identified
            && e.identity_label.starts_with("station")));
    }

    #[test]
    fn a_full_ledger_keeps_a_backfilled_hit_until_the_next_record() {
        let mut store = EmissionStore::default();
        for k in 0..MAX_EMISSIONS as u64 {
            store.record(hit(
                400_000_000 + k * 50_000,
                "rx-1",
                -40.0,
                at(base(), 60_000),
            ));
        }
        let backfilled = store.record(hit(300_000_000, "rx-1", -40.0, base()));
        let newest = store.list(1).remove(0);
        assert_eq!(newest.id, backfilled);
        assert_eq!(store.list(usize::MAX).len(), MAX_EMISSIONS);

        store.record(hit(301_000_000, "rx-1", -40.0, at(base(), 60_000)));
        assert!(store.list(usize::MAX).iter().all(|e| e.id != backfilled));
    }

    #[test]
    fn an_older_replay_hit_never_evicts_physical_evidence() {
        let mut store = EmissionStore::default();
        for k in 0..MAX_EMISSIONS as u64 {
            store.record(hit(
                400_000_000 + k * 50_000,
                "rx-1",
                -40.0,
                at(base(), 60_000),
            ));
        }
        let mut replay = hit(300_000_000, "phx-archive-01", -40.0, base());
        replay.source = SourceClass::Replay;
        let replayed = store.record(replay);
        let all = store.list(usize::MAX);
        let physical = all
            .iter()
            .filter(|e| e.source == SourceClass::Physical)
            .count();
        assert_eq!(physical, MAX_EMISSIONS);
        assert!(all.iter().any(|e| e.id == replayed));
    }

    #[test]
    fn replayed_and_simulated_hits_never_join_a_physical_emission() {
        let mut store = EmissionStore::default();
        let physical = store.record(hit(162_400_000, "phx-pi-vhf-01", -45.0, base()));
        let mut replay = hit(162_400_000, "phx-corpus-01", -40.0, at(base(), 1_000));
        replay.source = SourceClass::Replay;
        let replayed = store.record(replay);
        let mut sim = hit(162_400_000, "sim-rx-01", -40.0, at(base(), 2_000));
        sim.source = SourceClass::Virtual;
        let simulated = store.record(sim);
        assert_ne!(physical, replayed);
        assert_ne!(physical, simulated);
        assert_ne!(replayed, simulated);
        let rows = store.list(10);
        let row = |id| rows.iter().find(|e| e.id == id).unwrap();
        assert_eq!(row(physical).hit_count, 1);
        assert_eq!(row(physical).source, SourceClass::Physical);
        assert_eq!(row(replayed).source, SourceClass::Replay);
        assert_eq!(row(simulated).source, SourceClass::Virtual);
        assert!(
            store.calibrations().is_empty(),
            "only physical receivers calibrate"
        );
    }

    #[test]
    fn recording_an_observation_again_counts_it_once() {
        let mut store = EmissionStore::default();
        let first = hit(162_719_900, "rx-1", -45.0, base());
        let id = store.record(first.clone());
        store.record(hit(162_719_900, "rx-1", -45.0, at(base(), 1_000)));
        let other = store.record(hit(146_520_000, "rx-1", -45.0, at(base(), 2_000)));
        assert_eq!(store.list(1)[0].id, other);
        assert_eq!(store.record(first), id);
        let e = store.list(1).remove(0);
        assert_eq!((e.id, e.hit_count, e.burst_times_ms.len()), (id, 2, 2));
    }

    #[test]
    fn an_unsaved_observation_outlives_the_list_until_a_save_links_it() {
        let mut store = EmissionStore::default();
        let hits: Vec<EmissionInput> = (0..130)
            .map(|k| hit(162_719_900, "rx-1", -45.0, at(base(), k * 1_000)))
            .collect();
        for h in &hits {
            store.record(h.clone());
        }
        let first = hits[0].observation_id;
        let unsaved = store.list(1).remove(0);
        assert!(!unsaved.observation_ids.contains(&first));
        assert!(unsaved.links().any(|(id, _)| id == first));
        store.record(hits[0].clone());
        assert_eq!(store.list(1)[0].hit_count, 130, "a retry was counted twice");

        unsaved.mark_saved();
        store.record(hit(162_719_900, "rx-1", -45.0, at(base(), 200_000)));
        let saved = store.list(1).remove(0);
        assert_eq!(saved.hit_count, 131);
        assert!(!saved.links().any(|(id, _)| id == first));
        assert_eq!(saved.links().count(), MAX_OBSERVATION_IDS + 1);
    }

    #[test]
    fn a_retry_counts_once_after_a_concurrent_save_linked_it() {
        let mut store = EmissionStore::default();
        let hits: Vec<EmissionInput> = (0..130)
            .map(|k| hit(162_719_900, "rx-1", -45.0, at(base(), k * 1_000)))
            .collect();
        for h in &hits {
            store.record(h.clone());
        }
        // Another receiver's hit saves the emission, linking every counted hit, the first too.
        store.list(1)[0].mark_saved();
        store.record(hits[0].clone());
        assert_eq!(store.list(1)[0].hit_count, 130);

        store.list(1)[0].mark_saved();
        store.record(hit(162_719_900, "rx-2", -45.0, at(base(), 200_000)));
        store.record(hits[0].clone());
        assert_eq!(store.list(1)[0].hit_count, 131);
    }

    #[test]
    fn an_unsaved_family_tooth_outlasts_newer_emissions_in_a_full_ledger() {
        let mut store = EmissionStore::default();
        let teeth = &COMB_HZ[..3];
        for pulse in 0..2 {
            for (k, &f) in teeth.iter().enumerate() {
                store.record(comb_tooth(f, at(base(), pulse * 210 + k as i64 * 3)));
            }
        }
        let family: Vec<Uuid> = store
            .list(usize::MAX)
            .iter()
            .filter(|e| e.is_family_member())
            .map(|e| e.id)
            .collect();
        assert_eq!(family.len(), 3);
        for k in 0..(MAX_EMISSIONS - 2) as u64 {
            store.record(hit(
                400_000_000 + k * 50_000,
                "rx-1",
                -40.0,
                at(base(), 60_000),
            ));
        }
        let held = store.list(usize::MAX);
        assert_eq!(held.len(), MAX_EMISSIONS);
        assert!(family.iter().all(|id| held.iter().any(|e| e.id == *id)));
    }

    #[test]
    fn unmeasured_decoder_packets_never_dilute_measured_power() {
        let mut store = EmissionStore::default();
        store.record(hit(433_920_000, "rx-1", -60.0, base()));
        for k in 1..=3 {
            let mut packet = hit(433_920_000, "rx-1", f32::NAN, at(base(), k * 100));
            packet.snr_db = f32::NAN;
            packet.burst_duration_ms = None;
            store.record(packet);
        }
        let mut loud = hit(433_920_000, "rx-1", -20.0, at(base(), 1_000));
        loud.snr_db = 36.5;
        loud.burst_duration_ms = Some(360.0);
        store.record(loud);
        let e = store.list(1).remove(0);
        assert_eq!(e.hit_count, 5);
        assert!(
            (e.peak_power_dbfs + 40.0).abs() < 1e-3,
            "{}",
            e.peak_power_dbfs
        );
        assert!((e.snr_db - 26.5).abs() < 1e-3, "{}", e.snr_db);
        assert_eq!(e.burst_duration_ms, Some(240.0));
    }

    #[test]
    fn an_absorbed_sideband_hands_its_unsaved_observations_to_its_station() {
        let mut store = EmissionStore::default();
        let side: Vec<EmissionInput> = (0..130)
            .map(|k| fm(97_720_900, 27_000, -52.0, at(base(), k * 1_000)))
            .collect();
        for h in &side {
            store.record(h.clone());
        }
        store.record(fm(97_902_500, 160_000, -34.0, at(base(), 200_000)));
        let station = store.list(1).remove(0);
        assert_eq!(station.hit_count, 131);
        let first = side[0].observation_id;
        assert!(!station.observation_ids.contains(&first));
        assert!(station.links().any(|(id, _)| id == first));
    }

    #[test]
    fn hits_merge_within_the_emission_footprint() {
        let mut store = EmissionStore::default();
        let mut wide = hit(150_000_000, "rx-1", -40.0, base());
        wide.bw_hz = 40_000;
        store.record(wide.clone());
        wide.freq_hz += 18_000;
        wide.observation_id = sparks_proto::new_uuid_v7();
        store.record(wide);
        assert_eq!(store.list(10).len(), 1);

        let mut a = hit(151_000_000, "rx-1", -40.0, base());
        a.bw_hz = 11_000;
        let mut b = hit(151_012_500, "rx-1", -40.0, base());
        b.bw_hz = 11_000;
        store.record(a);
        store.record(b);
        assert_eq!(
            store.list(10).len(),
            3,
            "adjacent 12.5 kHz channels stay apart"
        );
    }

    #[test]
    fn protocol_hits_join_one_emission_and_carriers_get_no_protocol_label() {
        let mut store = EmissionStore::default();
        for (k, f) in [1_089_984_000u64, 1_090_010_000, 1_089_960_000]
            .into_iter()
            .enumerate()
        {
            let mut h = hit(f, "phx-pi-fa-01", -35.0, at(base(), k as i64 * 400));
            h.modulation_hint = "OOK/ASK".into();
            store.record(h);
        }
        let mut spur = hit(1_090_150_000, "phx-pi-fa-01", -50.0, at(base(), 2_000));
        spur.bw_hz = 1_172;
        spur.modulation_hint = "CW/Carrier".into();
        spur.is_burst = false;
        store.record(spur);
        let rows = store.list(10);
        assert_eq!(rows.len(), 2, "{rows:?}");
        let adsb = rows
            .iter()
            .find(|e| e.identity_label == "ADS-B 1090ES")
            .unwrap();
        assert_eq!(adsb.hit_count, 3);
        let carrier = rows.iter().find(|e| e.freq_hz == 1_090_150_000).unwrap();
        assert_eq!(carrier.status, EmissionStatus::Unknown);
    }

    #[test]
    fn a_protocol_label_never_joins_two_weather_channels() {
        let mut store = EmissionStore::default();
        for (k, f) in [162_400_000u64, 162_550_000, 162_401_500]
            .into_iter()
            .enumerate()
        {
            let mut h = hit(f, "rx-1", -45.0, at(base(), k as i64 * 1_000));
            h.bw_hz = 12_000;
            h.modulation_hint = "FM".into();
            h.is_burst = false;
            store.record(h);
        }
        let mut rows = store.list(10);
        rows.sort_by_key(|e| e.freq_hz);
        let freqs: Vec<(u64, u64)> = rows.iter().map(|e| (e.freq_hz, e.hit_count)).collect();
        assert_eq!(freqs, [(162_400_000, 2), (162_550_000, 1)]);
        assert!(
            rows.iter()
                .all(|e| e.identity_label == "NOAA Weather Radio")
        );
    }

    fn fm(freq_hz: u64, bw_hz: u32, power: f32, ts: DateTime<Utc>) -> EmissionInput {
        let mut h = hit(freq_hz, "rx-1", power, ts);
        h.band = "fm".into();
        h.bw_hz = bw_hz;
        h.is_burst = false;
        h
    }

    #[test]
    fn an_fm_station_and_its_hybrid_sidebands_are_one_emission() {
        let mut store = EmissionStore::default();
        let side = store.record(fm(97_720_900, 27_000, -52.0, base()));
        let station = store.record(fm(97_902_500, 160_000, -34.0, base()));
        store.record(fm(98_076_000, 30_000, -53.0, base()));
        store.record(fm(98_319_100, 29_000, -50.0, base()));
        let rows = store.list(10);
        assert_eq!(rows.len(), 2, "{rows:?}");
        let kupd = rows.iter().find(|e| e.id == station).unwrap();
        assert_eq!(kupd.hit_count, 3);
        assert_eq!(kupd.absorbed_ids, vec![side]);
        assert!(rows.iter().any(|e| e.freq_hz == 98_319_100));
        assert!(rows.iter().all(|e| e.burst_interval_s.is_none()));
    }

    #[test]
    fn neighbouring_fm_stations_are_never_folded_as_sidebands() {
        let pairs = [
            (
                fm(98_700_000, 120_000, -50.0, base()),
                fm(98_800_000, 120_000, -38.0, base()),
            ),
            (
                fm(97_901_758, 150_000, -31.0, base()),
                fm(98_100_391, 40_000, -50.0, base()),
            ),
        ];
        for (a, b) in pairs {
            for (first, second) in [(a.clone(), b.clone()), (b.clone(), a.clone())] {
                let mut store = EmissionStore::default();
                store.record(first);
                store.record(second);
                let rows = store.list(10);
                assert_eq!(rows.len(), 2, "{rows:?}");
                assert!(
                    rows.iter()
                        .all(|e| e.hit_count == 1 && e.absorbed_ids.is_empty())
                );
            }
        }
    }

    #[test]
    fn the_emission_hint_follows_the_bulk_of_its_hits() {
        let mut store = EmissionStore::default();
        for (k, (hint, conf)) in [
            ("OOK/ASK", 0.4),
            ("CW/Carrier", 0.45),
            ("OOK/ASK", 0.4),
            ("OOK/ASK", 0.4),
        ]
        .into_iter()
        .enumerate()
        {
            let mut h = hit(433_892_000, "rx-1", -40.0, at(base(), k as i64 * 1_000));
            h.modulation_hint = hint.into();
            h.confidence = conf;
            store.record(h);
        }
        let e = store.list(1).remove(0);
        assert_eq!(e.modulation_hint, "OOK/ASK");
        assert!((e.confidence - 0.4).abs() < 1e-6);
    }

    fn voice(hint: &str, conf: f32, ms: i64) -> EmissionInput {
        let mut h = hit(147_289_336, "rx-1", -40.0, at(base(), ms));
        h.band = String::new();
        h.bw_hz = 21_094;
        h.modulation_hint = hint.into();
        h.confidence = conf;
        h.is_burst = false;
        h
    }

    #[test]
    fn the_band_plan_names_an_emission_while_its_features_agree_and_lets_go_when_they_stop() {
        let mut store = EmissionStore::default();
        store.record(voice("FM", 0.4, 0));
        let e = store.list(1).remove(0);
        assert_eq!(e.status, EmissionStatus::Identified);
        assert_eq!(e.identity_source, IDENTITY_SOURCE_BAND_PLAN);
        assert_eq!(e.identity_label, "Amateur FM voice");
        assert!(store.unknown_clusters(10).is_empty());

        store.record(voice("CW/Carrier", 0.9, 1_000));
        let e = store.list(1).remove(0);
        assert_eq!(e.modulation_hint, "CW/Carrier");
        assert_eq!(e.status, EmissionStatus::Unknown);
        assert!(e.identity_label.is_empty() && e.identity_source.is_empty());
        assert_eq!(store.unknown_clusters(10).len(), 1);
    }

    #[test]
    fn a_decoder_outranks_priors_and_the_band_plan_but_never_a_judgment() {
        let mut store = EmissionStore::default();
        let id = store.record(voice("FM", 0.4, 0));
        let mut directory = voice("FM", 0.4, 1_000);
        directory.identity_label = Some("W7XYZ (repeater)".into());
        directory.identity_source = Some("ham_directory".into());
        store.record(directory.clone());
        assert_eq!(store.list(1)[0].identity_label, "W7XYZ (repeater)");

        let mut decoded = voice("FM", 0.4, 2_000);
        decoded.identity_label = Some("Digital voice (dsd-fme)".into());
        decoded.identity_source = Some(IDENTITY_SOURCE_DECODER.into());
        assert_eq!(store.record(decoded.clone()), id);
        directory.ts = at(base(), 3_000);
        directory.observation_id = Uuid::now_v7();
        store.record(directory);
        let e = store.list(1).remove(0);
        assert_eq!(e.identity_label, "Digital voice (dsd-fme)");
        assert_eq!(e.identity_source, IDENTITY_SOURCE_DECODER);

        assert!(store.apply_judgment(id, "Club net control"));
        decoded.ts = at(base(), 4_000);
        decoded.observation_id = Uuid::now_v7();
        store.record(decoded);
        let e = store.list(1).remove(0);
        assert_eq!(e.identity_label, "Club net control");
        assert_eq!(e.identity_source, IDENTITY_SOURCE_JUDGMENT);
    }
}
