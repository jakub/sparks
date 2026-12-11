use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::RwLock;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sparks_proto::{BandPolicy, pb};
use tokio::sync::mpsc;
use uuid::Uuid;

pub const HOP_DWELL: Duration = Duration::from_secs(5);
pub const PREEMPT_COOLDOWN: Duration = Duration::from_secs(5);
pub const RECONCILE_BACKOFF: Duration = Duration::from_secs(5);
/// Total measured merit a periodic reassignment of equal-priority watches must gain.
pub const REOPTIMIZE_GAIN_DB: f32 = 3.0;
/// Shortest time between two periodic merit reassignments of one receiver.
pub const REOPTIMIZE_COOLDOWN: Duration = Duration::from_secs(10 * 60);
pub const CLIP_ALARM_PCT: f32 = 1.0;
const SEARCH_NODE_BUDGET: usize = 200_000;
const MAX_TARGETS: usize = 128;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum Priority {
    #[serde(rename = "P1", alias = "p1")]
    P1 = 1,
    #[serde(rename = "P2", alias = "p2")]
    P2 = 2,
    #[serde(rename = "P3", alias = "p3")]
    P3 = 3,
    #[serde(rename = "P4", alias = "p4")]
    P4 = 4,
}

impl Priority {
    pub fn from_i32(v: i32) -> Option<Self> {
        match v {
            1 => Some(Self::P1),
            2 => Some(Self::P2),
            3 => Some(Self::P3),
            4 => Some(Self::P4),
            _ => None,
        }
    }

    pub fn as_i32(self) -> i32 {
        self as i32
    }

    pub fn to_pb(self) -> pb::Priority {
        match self {
            Self::P1 => pb::Priority::P1Survey,
            Self::P2 => pb::Priority::P2Standing,
            Self::P3 => pb::Priority::P3Active,
            Self::P4 => pb::Priority::P4Urgent,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContentionPolicy {
    #[default]
    Fail,
    Hop,
    PreemptLower,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WatchKind {
    Pinned,
    Profile,
    BandWatch,
    Survey,
}

impl WatchKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pinned => "pinned",
            Self::Profile => "profile",
            Self::BandWatch => "band_watch",
            Self::Survey => "survey",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WatchStatus {
    Active,
    Paused,
    Stopped,
}

impl WatchStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Paused => "paused",
            Self::Stopped => "stopped",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "active" => Some(Self::Active),
            "paused" => Some(Self::Paused),
            "stopped" => Some(Self::Stopped),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TapMode {
    Am,
    Nfm,
    #[serde(alias = "wfm")]
    WfmMpx,
    RawAdsb,
    RawIq,
    Aprs,
    DigitalVoice,
    Dmr,
    P25,
    Ysf,
    Nxdn,
    Usb,
    Lsb,
    Cw,
    Ft8,
    Ft4,
    Wspr,
}

impl TapMode {
    pub fn parse(s: &str) -> Option<Self> {
        serde_json::from_value(serde_json::Value::String(s.trim().to_ascii_lowercase())).ok()
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Am => "am",
            Self::Nfm => "nfm",
            Self::WfmMpx => "wfm_mpx",
            Self::RawAdsb => "raw_adsb",
            Self::RawIq => "raw_iq",
            Self::Aprs => "aprs",
            Self::DigitalVoice => "digital_voice",
            Self::Dmr => "dmr",
            Self::P25 => "p25",
            Self::Ysf => "ysf",
            Self::Nxdn => "nxdn",
            Self::Usb => "usb",
            Self::Lsb => "lsb",
            Self::Cw => "cw",
            Self::Ft8 => "ft8",
            Self::Ft4 => "ft4",
            Self::Wspr => "wspr",
        }
    }

    pub fn to_pb(self) -> pb::DemodMode {
        match self {
            Self::Am => pb::DemodMode::Am,
            Self::Nfm => pb::DemodMode::Nfm,
            Self::WfmMpx => pb::DemodMode::WfmMpx,
            Self::RawAdsb => pb::DemodMode::RawAdsb,
            Self::RawIq => pb::DemodMode::RawIq,
            Self::Aprs => pb::DemodMode::Aprs,
            Self::DigitalVoice => pb::DemodMode::DigitalVoice,
            Self::Dmr => pb::DemodMode::Dmr,
            Self::P25 => pb::DemodMode::P25,
            Self::Ysf => pb::DemodMode::Ysf,
            Self::Nxdn => pb::DemodMode::Nxdn,
            Self::Usb => pb::DemodMode::Usb,
            Self::Lsb => pb::DemodMode::Lsb,
            Self::Cw => pb::DemodMode::Cw,
            Self::Ft8 => pb::DemodMode::Ft8,
            Self::Ft4 => pb::DemodMode::Ft4,
            Self::Wspr => pb::DemodMode::Wspr,
        }
    }

    pub fn from_pb(mode: pb::DemodMode) -> Self {
        match mode {
            pb::DemodMode::Am => Self::Am,
            pb::DemodMode::Nfm => Self::Nfm,
            pb::DemodMode::WfmMpx => Self::WfmMpx,
            pb::DemodMode::RawAdsb => Self::RawAdsb,
            pb::DemodMode::RawIq => Self::RawIq,
            pb::DemodMode::Aprs => Self::Aprs,
            pb::DemodMode::DigitalVoice => Self::DigitalVoice,
            pb::DemodMode::Dmr => Self::Dmr,
            pb::DemodMode::P25 => Self::P25,
            pb::DemodMode::Ysf => Self::Ysf,
            pb::DemodMode::Nxdn => Self::Nxdn,
            pb::DemodMode::Usb => Self::Usb,
            pb::DemodMode::Lsb => Self::Lsb,
            pb::DemodMode::Cw => Self::Cw,
            pb::DemodMode::Ft8 => Self::Ft8,
            pb::DemodMode::Ft4 => Self::Ft4,
            pb::DemodMode::Wspr => Self::Wspr,
            pb::DemodMode::Unspecified => Self::Nfm,
        }
    }

    pub fn is_digital_voice(self) -> bool {
        matches!(
            self,
            Self::DigitalVoice | Self::Dmr | Self::P25 | Self::Ysf | Self::Nxdn
        )
    }

    pub fn is_weak_signal(self) -> bool {
        matches!(self, Self::Ft8 | Self::Ft4 | Self::Wspr)
    }

    pub fn notch_tolerant(self) -> bool {
        matches!(self, Self::RawAdsb | Self::RawIq)
    }
}

#[derive(Debug, Clone, Copy, Serialize)]
pub struct NamedBand {
    pub name: &'static str,
    pub tag: &'static str,
    pub start_hz: u64,
    pub end_hz: u64,
    pub mode: TapMode,
    pub channel_bw_hz: u32,
}

impl From<&sparks_proto::BandAllocation> for NamedBand {
    fn from(a: &sparks_proto::BandAllocation) -> Self {
        Self {
            name: a.name,
            tag: a.tag,
            start_hz: a.start_hz,
            end_hz: a.end_hz,
            mode: TapMode::from_pb(a.default_mode),
            channel_bw_hz: a.channel_bw_hz,
        }
    }
}

pub fn active_band_plan() -> sparks_proto::BandPlan {
    sparks_proto::BandPlan::for_region(sparks_proto::ItuRegion::from_env())
}

pub const DEFAULT_FIXED_GAIN_DB: f32 = 29.7;

/// Resolves a band by its name or tag in `region`, ignoring case and `:`/`_`/`-`/space separators.
pub fn named_band_in_region(name: &str, region: sparks_proto::ItuRegion) -> Option<NamedBand> {
    sparks_proto::BandPlan::for_region(region)
        .named_band(name)
        .map(NamedBand::from)
}

/// Resolves a band by its name or tag in the active ITU region.
pub fn named_band(name: &str) -> Option<NamedBand> {
    active_band_plan().named_band(name).map(NamedBand::from)
}

pub fn canonicalize_band(raw: &str) -> Option<&'static str> {
    named_band(raw).map(|nb| nb.tag)
}

/// Every spelling a stored `band` column may hold for a canonical band (legacy rows kept aliases).
pub fn band_aliases(raw: &str) -> Option<Vec<String>> {
    let raw = raw.trim();
    if raw.is_empty() || raw.eq_ignore_ascii_case("all") {
        return None;
    }
    let Some(nb) = named_band(raw) else {
        return Some(vec![raw.to_string()]);
    };
    let mut out: Vec<String> = Vec::new();
    for v in [
        nb.tag.to_string(),
        nb.name.to_string(),
        nb.name.replace(':', "_"),
        nb.name.replace(':', ""),
        nb.name.replace(':', "-"),
    ] {
        if !out.contains(&v) {
            out.push(v);
        }
    }
    Some(out)
}

/// Stored `band` values a band filter matches: every alias of the band, and for `hf` every alias
/// of the HF amateur subbands nested inside it, so `band=hf` still finds rows tagged `20m`.
pub fn band_filter_values(raw: &str) -> Option<Vec<String>> {
    let mut out = band_aliases(raw)?;
    if canonicalize_band(raw) == Some("hf") {
        for nb in active_band_plan()
            .allocations
            .iter()
            .filter(|b| b.tag != "hf" && sparks_proto::is_hf_band_tag(b.tag))
        {
            for v in band_aliases(nb.tag).unwrap_or_default() {
                if !out.contains(&v) {
                    out.push(v);
                }
            }
        }
    }
    Some(out)
}

/// A node that configured no site tag is its own site.
fn node_site_tag(snapshot: &pb::ReceiverSnapshot) -> String {
    match snapshot.site_tag.trim() {
        "" => snapshot.node_id.clone(),
        tag => tag.to_string(),
    }
}

fn site_matches(caps: &pb::ReceiverCapabilities, site_tag: Option<&str>) -> bool {
    site_tag.is_none_or(|s| caps.site_tag.trim().eq_ignore_ascii_case(s.trim()))
}

fn looks_virtual(receiver_id: &str) -> bool {
    let id = receiver_id.to_ascii_lowercase();
    id.contains("-sim-") || id.contains("virtual")
}

/// Where `caps` tunes to dwell on a `tap_bw_hz` channel at `freq_hz`: just below or above it,
/// so the whole channel sits outside the DC notch and inside the tuning range and band policy.
fn cue_center(
    caps: &pb::ReceiverCapabilities,
    policy: &BandPolicy,
    freq_hz: u64,
    tap_bw_hz: u32,
    sample_rate_hz: u32,
) -> Option<u64> {
    let offset = if caps.dc_notch_hz == 0 {
        0
    } else {
        u64::from(caps.dc_notch_hz).div_ceil(2) + u64::from(tap_bw_hz).div_ceil(2)
    };
    [freq_hz.checked_sub(offset), freq_hz.checked_add(offset)]
        .into_iter()
        .flatten()
        .find(|&center| {
            (caps.freq_min_hz..=caps.freq_max_hz).contains(&center)
                && policy.check_span(center, sample_rate_hz).is_ok()
        })
}

fn fixed_gain_for(caps: &pb::ReceiverCapabilities, band: &str) -> f32 {
    let table = &caps.fixed_gain_table;
    let finite = |v: &f32| v.is_finite();
    let tag = canonicalize_band(band);
    if let Some(g) = tag
        .and_then(|tag| table.get(tag))
        .or_else(|| table.get(band))
        .or_else(|| {
            tag.filter(|t| sparks_proto::is_hf_band_tag(t))
                .and_then(|_| table.get("hf"))
        })
        .copied()
        .filter(finite)
    {
        return g;
    }
    if let Some(g) = table.get("airband").copied().filter(finite) {
        return g;
    }
    let mut gains: Vec<f32> = table.values().copied().filter(finite).collect();
    if gains.is_empty() {
        return DEFAULT_FIXED_GAIN_DB;
    }
    gains.sort_by(f32::total_cmp);
    gains[gains.len() / 2]
}

/// HF/VHF frontend boundary (Hz): direct sampling / Blog V4 upconverter sits below 28.8 MHz while
/// the R820T2/R828D tuner handles VHF/UHF above it, so gain lookups never bridge across it.
const HF_VHF_GAIN_BOUNDARY_HZ: u64 = 28_800_000;

pub fn fixed_gain_for_freq(caps: &pb::ReceiverCapabilities, freq_hz: u64, band: &str) -> f32 {
    if freq_hz > 0 {
        if let Some(entry) =
            sparks_proto::BandPlan::lookup_freq_range(&caps.freq_gain_table, freq_hz)
            && entry.value_db.is_finite()
        {
            return entry.value_db;
        }
        if let Some(gain) = nearest_or_interpolated_gain(&caps.freq_gain_table, freq_hz) {
            return gain;
        }
    }
    fixed_gain_for(caps, band)
}

fn nearest_or_interpolated_gain(table: &[pb::FreqRangeValue], freq_hz: u64) -> Option<f32> {
    let is_hf = freq_hz < HF_VHF_GAIN_BOUNDARY_HZ;
    let mut lower: Option<(u64, f32)> = None;
    let mut upper: Option<(u64, f32)> = None;
    for e in table {
        if !e.value_db.is_finite() || e.end_hz < e.start_hz {
            continue;
        }
        let e_hf = e.end_hz < HF_VHF_GAIN_BOUNDARY_HZ;
        let e_vhf = e.start_hz >= HF_VHF_GAIN_BOUNDARY_HZ;
        if (is_hf && !e_hf) || (!is_hf && !e_vhf) {
            continue;
        }
        if e.end_hz <= freq_hz {
            let gap = freq_hz - e.end_hz;
            if lower.is_none_or(|(best_gap, _)| gap < best_gap) {
                lower = Some((gap, e.value_db));
            }
        } else if e.start_hz >= freq_hz {
            let gap = e.start_hz - freq_hz;
            if upper.is_none_or(|(best_gap, _)| gap < best_gap) {
                upper = Some((gap, e.value_db));
            }
        }
    }
    match (lower, upper) {
        (Some((lo_gap, lo_db)), Some((hi_gap, hi_db))) => {
            let lo_edge = freq_hz - lo_gap;
            let hi_edge = freq_hz + hi_gap;
            if lo_edge > 0 && hi_edge <= lo_edge.saturating_mul(3) {
                let span = (lo_gap + hi_gap) as f64;
                let t = if span > 0.0 {
                    lo_gap as f64 / span
                } else {
                    0.0
                };
                return Some((f64::from(lo_db) * (1.0 - t) + f64::from(hi_db) * t) as f32);
            }
            let (best_db, best_edge) = if lo_gap <= hi_gap {
                (lo_db, lo_edge)
            } else {
                (hi_db, hi_edge)
            };
            (best_edge > 0
                && freq_hz <= best_edge.saturating_mul(2)
                && best_edge <= freq_hz.saturating_mul(2))
            .then_some(best_db)
        }
        (Some((gap, db)), None) => {
            let edge = freq_hz - gap;
            (edge > 0 && freq_hz <= edge.saturating_mul(2)).then_some(db)
        }
        (None, Some((gap, db))) => {
            let edge = freq_hz + gap;
            (edge <= freq_hz.saturating_mul(2)).then_some(db)
        }
        (None, None) => None,
    }
}

pub fn band_for_freq_in_region(freq_hz: u64, region: sparks_proto::ItuRegion) -> Option<NamedBand> {
    sparks_proto::BandPlan::for_region(region)
        .band_for_freq(freq_hz)
        .map(NamedBand::from)
}

pub fn band_for_freq(freq_hz: u64) -> Option<NamedBand> {
    active_band_plan()
        .band_for_freq(freq_hz)
        .map(NamedBand::from)
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Target {
    pub label: String,
    pub freq_hz: u64,
    pub bw_hz: u32,
    pub mode: TapMode,
    #[serde(default)]
    pub dynamic_energy: bool,
}

impl Target {
    pub fn lo(&self) -> i64 {
        self.freq_hz as i64 - i64::from(self.bw_hz / 2)
    }

    pub fn hi(&self) -> i64 {
        self.freq_hz as i64 + i64::from(self.bw_hz.div_ceil(2))
    }
}

pub fn span_targets(prefix: &str, start_hz: u64, end_hz: u64, mode: TapMode) -> Vec<Target> {
    if end_hz <= start_hz {
        return Vec::new();
    }
    let span = end_hz - start_hz;
    // Cap each slice to <= 900 kHz so every slice fits inside a single 2.0-2.4 MS/s receiver's
    // usable half-span even with a DC notch (removing the old 96-slice wide-span cliff).
    let slice = (span.div_ceil(96).div_ceil(25_000) * 25_000).clamp(25_000, 900_000);
    let mut out = Vec::new();
    let mut lo = start_hz;
    while lo < end_hz {
        let hi = (lo + slice).min(end_hz);
        out.push(Target {
            label: format!("{prefix} {:.3}-{:.3} MHz", lo as f64 / 1e6, hi as f64 / 1e6),
            freq_hz: (lo + hi) / 2,
            bw_hz: (hi - lo) as u32,
            mode,
            dynamic_energy: true,
        });
        lo = hi;
    }
    out
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WatchSpec {
    pub kind: WatchKind,
    #[serde(default)]
    pub band: Option<String>,
    #[serde(default)]
    pub profile: Option<String>,
    #[serde(default)]
    pub site_tag: Option<String>,
    pub targets: Vec<Target>,
    #[serde(default)]
    pub on_contention: ContentionPolicy,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Watch {
    pub id: Uuid,
    pub name: String,
    pub priority: Priority,
    pub status: WatchStatus,
    pub spec: WatchSpec,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct BusyInfo {
    pub watch_id: Uuid,
    pub priority: Priority,
    /// Highest priority of any watch on the receiver, including watches sharing its window.
    pub top_priority: Priority,
}

#[derive(Debug, Clone)]
pub struct ReceiverView {
    pub caps: pb::ReceiverCapabilities,
    pub connected: bool,
    pub generation: u64,
    pub busy: Option<BusyInfo>,
    /// Currently tuned `(center_freq_hz, sample_rate_hz)` when continuously assigned to one
    /// window without an active hold/cover, allowing compatible watches to share this receiver.
    pub active_window: Option<(u64, u32)>,
    /// The node holds this receiver on a transmission; its watch keeps it until the hold ends.
    pub on_hold: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Geometry {
    width: i64,
    notch: i64,
    freq_min: i64,
    freq_max: i64,
}

impl Geometry {
    fn from_caps(caps: &pb::ReceiverCapabilities) -> Option<Self> {
        let width = i64::from(caps.usable_bw_hz);
        if width <= 0 || caps.freq_max_hz <= caps.freq_min_hz {
            return None;
        }
        Some(Self {
            width,
            notch: i64::from(caps.dc_notch_hz).min(width),
            freq_min: caps.freq_min_hz as i64,
            freq_max: caps.freq_max_hz as i64,
        })
    }

    fn sub_width(&self) -> i64 {
        (self.width - self.notch) / 2
    }

    fn sample_rate_hz(&self) -> u32 {
        (self.width * 6 / 5).min(u32::MAX as i64) as u32
    }

    fn covers(&self, left: i64, t: &Target) -> bool {
        let (lo, hi) = (t.lo(), t.hi());
        let right = left + self.width;
        let center = left + self.width / 2;
        if lo < self.freq_min
            || hi > self.freq_max
            || center < self.freq_min
            || center > self.freq_max
        {
            return false;
        }
        if lo < left || hi > right {
            return false;
        }
        if self.notch == 0 || t.mode.notch_tolerant() {
            return true;
        }
        hi <= left + self.sub_width() || lo >= right - self.sub_width()
    }

    fn candidate_lefts(&self, t: &Target) -> Vec<i64> {
        let mut lefts = vec![
            t.lo(),
            t.hi() - self.width,
            self.freq_max - self.width / 2,
            self.freq_min - self.width / 2,
            t.freq_hz as i64 - self.width / 2,
        ];
        if self.notch > 0 {
            lefts.push(t.lo() - (self.width - self.sub_width()));
            lefts.push(t.hi() - self.sub_width());
        }
        lefts
    }
}

/// True when a receiver advertising band `supported` covers band `want`. Both are canonicalized,
/// and an `hf` receiver covers every HF amateur subband (`160m`..`10m`).
pub fn band_tag_covers(supported: &str, want: &str) -> bool {
    let norm = |b: &str| -> String { canonicalize_band(b).unwrap_or(b).to_string() };
    let (have, want) = (norm(supported), norm(want));
    have == want || (have == "hf" && sparks_proto::is_hf_band_tag(&want))
}

pub fn band_compatible(caps: &pb::ReceiverCapabilities, band: Option<&str>) -> bool {
    match band {
        None => true,
        Some(band) => {
            caps.supported_bands.is_empty()
                || caps
                    .supported_bands
                    .iter()
                    .any(|s| s == "wideband" || s == "*" || band_tag_covers(s, band))
        }
    }
}

/// Merit prior for a band that a receiver's `supported_bands` list leaves out. The list is a
/// prior, so the receiver stays eligible but ranks behind receivers that list or measured it.
pub const UNLISTED_BAND_PRIOR_DB: f32 = -3.0;

/// Passbands of narrow SAW filters declared in `filters` (e.g. `saw_1090` on a FlightAware stick).
fn saw_passbands(filters: &[String]) -> Vec<(u64, u64)> {
    let mut out = Vec::new();
    for raw in filters {
        let f = raw.trim().to_ascii_lowercase();
        if f.contains("saw_1090") || f == "adsb_saw" || f == "1090_saw" {
            out.push((1_085_000_000, 1_095_000_000));
        } else if f.contains("saw_978") || f == "uat_saw" || f == "978_saw" {
            out.push((973_000_000, 983_000_000));
        }
    }
    out
}

/// Frequency ranges a dedicated receiver may serve: its SAW filter passbands, or the ADS-B band
/// when its declared bands are ADS-B only. Empty for a general-purpose receiver.
pub fn dedicated_passbands(caps: &pb::ReceiverCapabilities) -> Vec<(u64, u64)> {
    let saw = saw_passbands(&caps.filters);
    if !saw.is_empty() {
        return saw;
    }
    let adsb_only = !caps.supported_bands.is_empty()
        && caps
            .supported_bands
            .iter()
            .all(|b| band_tag_covers(b, "adsb"));
    if adsb_only && let Some(nb) = named_band("adsb") {
        return vec![(nb.start_hz, nb.end_hz)];
    }
    Vec::new()
}

/// True when the node accepts a tuner center on this receiver. Mirrors the node's
/// `dedicated_refuses`: a SAW-filtered receiver tunes only inside its passband, and an
/// ADS-B-only receiver only inside the ADS-B band.
pub fn dedicated_allows_center(caps: &pb::ReceiverCapabilities, center_hz: u64) -> bool {
    let saw = saw_passbands(&caps.filters);
    if !saw.is_empty() && !saw.iter().any(|&(lo, hi)| (lo..=hi).contains(&center_hz)) {
        return false;
    }
    let adsb_only = !caps.supported_bands.is_empty()
        && caps
            .supported_bands
            .iter()
            .all(|b| band_tag_covers(b, "adsb"));
    !adsb_only
        || named_band("adsb").is_some_and(|nb| (nb.start_hz..=nb.end_hz).contains(&center_hz))
}

/// Hard routing gate for one frequency. Tuning range is checked by the planner's geometry; only
/// a dedicated filtered receiver refuses in-range work.
pub fn routing_allows_freq(caps: &pb::ReceiverCapabilities, freq_hz: u64) -> bool {
    let pass = dedicated_passbands(caps);
    pass.is_empty() || pass.iter().any(|&(lo, hi)| (lo..=hi).contains(&freq_hz))
}

/// Hard routing gate for a watch-level band: only a dedicated receiver refuses a band outside
/// its passband. `supported_bands` never gates a general-purpose receiver.
pub fn routing_allows_band(caps: &pb::ReceiverCapabilities, band: Option<&str>) -> bool {
    let Some(band) = band.map(str::trim).filter(|b| !b.is_empty()) else {
        return true;
    };
    let pass = dedicated_passbands(caps);
    if pass.is_empty() {
        return true;
    }
    named_band(band).is_some_and(|nb| {
        pass.iter()
            .any(|&(lo, hi)| nb.start_hz <= hi && nb.end_hz >= lo)
    })
}

fn configured_band_gain(caps: &pb::ReceiverCapabilities, band: &str) -> Option<f32> {
    let key = named_band(band).map_or(band, |nb| nb.tag);
    caps.antenna_band_gain_db
        .get(key)
        .or_else(|| caps.antenna_band_gain_db.get(band))
        .or_else(|| {
            sparks_proto::is_hf_band_tag(key)
                .then(|| caps.antenna_band_gain_db.get("hf"))
                .flatten()
        })
        .copied()
        .filter(|v| v.is_finite())
}

/// Prior (unmeasured) merit mean for `bands`: the configured `antenna_band_gain_db`, else 0 dB
/// for a listed band and [`UNLISTED_BAND_PRIOR_DB`] for a band `supported_bands` leaves out.
pub fn antenna_merit_db(caps: &pb::ReceiverCapabilities, bands: &[&str]) -> f32 {
    if bands.is_empty() {
        return 0.0;
    }
    let sum: f32 = bands
        .iter()
        .map(|b| {
            configured_band_gain(caps, b).unwrap_or(if band_compatible(caps, Some(b)) {
                0.0
            } else {
                UNLISTED_BAND_PRIOR_DB
            })
        })
        .sum();
    sum / bands.len() as f32
}

/// Routing merit for `freqs`: each measured `freq_merit_table` cell scores `value_db -
/// uncertainty_db`; a frequency with no cell scores its band prior minus the wide
/// [`crate::merit::PRIOR_UNCERTAINTY_DB`], never a bare 0 dB.
pub fn antenna_merit_for_freqs(
    caps: &pb::ReceiverCapabilities,
    freqs: &[u64],
    bands: &[&str],
) -> f32 {
    let prior = |bands: &[&str]| antenna_merit_db(caps, bands) - crate::merit::PRIOR_UNCERTAINTY_DB;
    if freqs.is_empty() {
        return prior(bands);
    }
    let sum: f32 = freqs
        .iter()
        .map(
            |&f| match sparks_proto::BandPlan::lookup_freq_range(&caps.freq_merit_table, f) {
                Some(entry) if entry.value_db.is_finite() => {
                    let penalty = if entry.uncertainty_db.is_finite() {
                        entry.uncertainty_db.max(0.0)
                    } else {
                        crate::merit::PRIOR_UNCERTAINTY_DB
                    };
                    entry.value_db - penalty
                }
                _ => match band_for_freq(f) {
                    Some(nb) => prior(&[nb.tag]),
                    None => prior(bands),
                },
            },
        )
        .sum();
    sum / freqs.len() as f32
}

fn merit_sort_key(gain_db: f32) -> i32 {
    if !gain_db.is_finite() {
        return 0;
    }
    -(gain_db.clamp(-50.0, 50.0) * 100.0).round() as i32
}

#[derive(Debug, Clone)]
struct Candidate {
    receiver: usize,
    left: i64,
    mask: u128,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PlannedWindow {
    pub receiver_id: String,
    pub center_freq_hz: u64,
    pub sample_rate_hz: u32,
    pub targets: Vec<usize>,
    pub target_labels: Vec<String>,
    pub dwell_fraction: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preempts_watch_id: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shared_with_watch_id: Option<Uuid>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct UncoveredTarget {
    pub label: String,
    pub freq_hz: u64,
    pub bw_hz: u32,
    pub reason: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct CoverageReport {
    pub continuous_pct: f64,
    pub scan_duty_cycle: f64,
    pub assigned_receivers: Vec<String>,
    pub uncovered_targets: Vec<UncoveredTarget>,
    pub min_windows: usize,
    pub exact: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PlanStatus {
    Ok,
    Degraded,
    Contention,
    Unsatisfiable,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Blocker {
    pub receiver_id: String,
    pub watch_id: Uuid,
    pub priority: Priority,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ContentionOption {
    pub on_contention: ContentionPolicy,
    pub available: bool,
    pub continuous_pct: f64,
    pub scan_duty_cycle: f64,
    pub preempts: Vec<Blocker>,
    pub description: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ContentionResult {
    pub status: String,
    pub reason: String,
    pub requested_policy: ContentionPolicy,
    pub blockers: Vec<Blocker>,
    pub options: Vec<ContentionOption>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CoveragePlan {
    pub status: PlanStatus,
    pub windows: Vec<PlannedWindow>,
    pub report: CoverageReport,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contention: Option<ContentionResult>,
}

impl CoveragePlan {
    pub fn empty(status: PlanStatus) -> Self {
        Self {
            status,
            windows: Vec::new(),
            report: CoverageReport::default(),
            contention: None,
        }
    }

    pub fn receiver_ids(&self) -> HashSet<&str> {
        self.windows
            .iter()
            .map(|w| w.receiver_id.as_str())
            .collect()
    }
}

pub struct PlanRequest<'a> {
    pub watch_id: Uuid,
    pub priority: Priority,
    pub band: Option<&'a str>,
    pub site_tag: Option<&'a str>,
    pub targets: &'a [Target],
    pub on_contention: ContentionPolicy,
}

struct CoverSearch {
    windows: Vec<usize>,
    exact: bool,
}

fn popcount(m: u128) -> usize {
    m.count_ones() as usize
}

fn greedy_cover(cands: &[Candidate], universe: u128, distinct: bool) -> Option<Vec<usize>> {
    let mut uncovered = universe;
    let mut used: HashSet<usize> = HashSet::new();
    let mut chosen = Vec::new();
    while uncovered != 0 {
        let p = 1u128 << uncovered.trailing_zeros();
        let best = cands
            .iter()
            .enumerate()
            .filter(|(_, c)| c.mask & p != 0 && !(distinct && used.contains(&c.receiver)))
            .max_by_key(|(i, c)| (popcount(c.mask & uncovered), std::cmp::Reverse(*i)))?;
        chosen.push(best.0);
        used.insert(best.1.receiver);
        uncovered &= !best.1.mask;
    }
    Some(chosen)
}

struct Dfs<'a> {
    cands: &'a [Candidate],
    distinct: bool,
    budget: usize,
    max_gain: usize,
}

impl Dfs<'_> {
    fn search(
        &mut self,
        uncovered: u128,
        depth: usize,
        used: &mut Vec<usize>,
        chosen: &mut Vec<usize>,
    ) -> Option<bool> {
        if uncovered == 0 {
            return Some(true);
        }
        if depth == 0 || depth * self.max_gain < popcount(uncovered) {
            return Some(false);
        }
        if self.budget == 0 {
            return None;
        }
        self.budget -= 1;
        let p = 1u128 << uncovered.trailing_zeros();
        let mut options: Vec<(usize, u128)> = Vec::new();
        let mut seen: HashSet<(u128, usize)> = HashSet::new();
        for (i, c) in self.cands.iter().enumerate() {
            if c.mask & p == 0 || (self.distinct && used.contains(&c.receiver)) {
                continue;
            }
            let gain = c.mask & uncovered;
            let key = (gain, if self.distinct { c.receiver } else { 0 });
            if seen.insert(key) {
                options.push((i, gain));
            }
        }
        if !self.distinct {
            let gains: Vec<u128> = options.iter().map(|o| o.1).collect();
            options.retain(|(_, g)| !gains.iter().any(|o| o != g && o & g == *g));
        }
        options.sort_by_key(|(_, g)| std::cmp::Reverse(popcount(*g)));
        for (i, gain) in options {
            used.push(self.cands[i].receiver);
            chosen.push(i);
            match self.search(uncovered & !gain, depth - 1, used, chosen) {
                Some(true) => return Some(true),
                None => return None,
                Some(false) => {}
            }
            used.pop();
            chosen.pop();
        }
        Some(false)
    }
}

fn min_cover(cands: &[Candidate], universe: u128, distinct: bool) -> Option<CoverSearch> {
    if universe == 0 {
        return Some(CoverSearch {
            windows: Vec::new(),
            exact: true,
        });
    }
    let greedy = greedy_cover(cands, universe, distinct);
    let max_gain = cands
        .iter()
        .map(|c| popcount(c.mask & universe))
        .max()
        .unwrap_or(0);
    if max_gain == 0 {
        return None;
    }
    let receivers: HashSet<usize> = cands.iter().map(|c| c.receiver).collect();
    let upper = match &greedy {
        Some(g) => g.len().saturating_sub(1),
        None if distinct => receivers.len(),
        None => popcount(universe),
    };
    let lower = popcount(universe).div_ceil(max_gain).max(1);
    let mut dfs = Dfs {
        cands,
        distinct,
        budget: SEARCH_NODE_BUDGET,
        max_gain,
    };
    for k in lower..=upper {
        let mut used = Vec::new();
        let mut chosen = Vec::new();
        match dfs.search(universe, k, &mut used, &mut chosen) {
            Some(true) => {
                return Some(CoverSearch {
                    windows: chosen,
                    exact: true,
                });
            }
            Some(false) => continue,
            None => {
                return greedy.map(|windows| CoverSearch {
                    windows,
                    exact: false,
                });
            }
        }
    }
    greedy.map(|windows| CoverSearch {
        windows,
        exact: true,
    })
}

fn span_ok(policy: &BandPolicy, caps: &pb::ReceiverCapabilities, g: &Geometry, left: i64) -> bool {
    let center = left + g.width / 2;
    center > 0
        && policy.check_span(center as u64, g.sample_rate_hz()).is_ok()
        && dedicated_allows_center(caps, center as u64)
}

/// Which of `spec`'s targets `view` can tune, one flag per target.
fn reaches(view: &ReceiverView, spec: &WatchSpec, policy: &BandPolicy) -> Vec<bool> {
    let usable = view.connected
        && routing_allows_band(&view.caps, spec.band.as_deref())
        && spec
            .site_tag
            .as_deref()
            .is_none_or(|s| view.caps.site_tag.eq_ignore_ascii_case(s));
    let geometry = Geometry::from_caps(&view.caps).filter(|_| usable);
    spec.targets
        .iter()
        .map(|t| {
            geometry.is_some_and(|g| {
                routing_allows_freq(&view.caps, t.freq_hz)
                    && g.candidate_lefts(t)
                        .into_iter()
                        .any(|left| g.covers(left, t) && span_ok(policy, &view.caps, &g, left))
            })
        })
        .collect()
}

fn spec_bands(spec: &WatchSpec) -> Vec<&str> {
    if let Some(b) = spec.band.as_deref().filter(|s| !s.trim().is_empty()) {
        return vec![b];
    }
    let mut bands: Vec<&str> = Vec::new();
    for t in &spec.targets {
        if let Some(nb) = band_for_freq(t.freq_hz)
            && !bands.contains(&nb.tag)
        {
            bands.push(nb.tag);
        }
    }
    bands
}

/// Keeps a virtual receiver behind any physical one that can serve the watch.
const FAIR_SHARE_VIRTUAL_PENALTY_DB: f64 = 100.0;
/// Bias toward a receiver the watch already holds, so equal merit never moves work.
const FAIR_SHARE_HOLD_BONUS_DB: f64 = 0.5;
/// Charged to a watch that already holds a receiver for taking one another watch of the same
/// priority holds, outside the periodic merit pass. It exceeds the whole clamped merit range, so
/// only that pass swaps placed watches for merit.
const FAIR_SHARE_SWAP_PENALTY_DB: f64 = 101.0;
/// Lowest merit term a pair can score: clamped merit less the virtual and swap penalties.
const FAIR_SHARE_MERIT_FLOOR_DB: f64 =
    -50.0 - FAIR_SHARE_VIRTUAL_PENALTY_DB - FAIR_SHARE_SWAP_PENALTY_DB;
/// Highest merit term, in centi-dB above the floor.
const FAIR_SHARE_MERIT_SPAN_CDB: i128 =
    ((50.0 + FAIR_SHARE_HOLD_BONUS_DB - FAIR_SHARE_MERIT_FLOOR_DB) * 100.0) as i128;

/// Who a receiver's fair share belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Claimant {
    Watch(Uuid, Priority),
    /// The idle survey (free-time sweep), below every watch.
    Survey,
}

impl Claimant {
    fn is_watch(self, id: Uuid) -> bool {
        matches!(self, Claimant::Watch(owner, _) if owner == id)
    }
}

/// True when `v` can run the idle survey on its own clock.
fn can_survey(v: &ReceiverView) -> bool {
    v.connected && v.caps.steps_locally && dedicated_passbands(&v.caps).is_empty()
}

/// True when `w`'s fair share may include `v`. A receiver held by a lower-priority watch is never
/// included, and one a higher-priority watch holds only when that watch is not on hold on it.
fn may_share(v: &ReceiverView, w: &Watch) -> bool {
    v.busy.as_ref().is_none_or(|b| {
        (b.priority == w.priority && b.top_priority == w.priority)
            || (b.priority > w.priority && !v.on_hold)
    }) && (!v.on_hold || v.busy.as_ref().is_some_and(|b| b.watch_id == w.id))
}

/// Each watch's fair share: per priority level, highest first, one receiver matched to each
/// watch, then the receivers it needs to reach targets its match cannot. The match maximizes,
/// in order, matched watches and matched incumbents (watches that already hold a receiver) at
/// that level, then the same at each lower level, then measured merit. A lower-priority watch's
/// coverage therefore outranks a higher one's merit, and a newcomer never leaves an
/// equal-priority incumbent without a receiver. A share receiver whose targets the rest of the
/// share also reaches only adds continuity, so the share drops it when a lower-priority watch
/// could use it. A watch on hold is matched to its held receiver.
/// Below every watch, the idle survey takes one receiver left over, the widest it can sweep,
/// and merit ties among watches leave that receiver to it. A receiver nobody's fair share
/// includes is free for continuity. Unless `merit_swaps`, merit never moves a placed watch onto
/// a receiver another placed watch of the same priority holds.
fn fair_share(
    views: &[ReceiverView],
    watches: &[&Watch],
    policy: &BandPolicy,
    merit_swaps: bool,
) -> HashMap<String, Claimant> {
    let mut reserved: HashMap<String, Claimant> = HashMap::new();
    let mut survey_order: Vec<usize> = (0..views.len())
        .filter(|&vi| can_survey(&views[vi]))
        .collect();
    survey_order.sort_by_key(|&vi| {
        let c = &views[vi].caps;
        (
            c.is_virtual,
            std::cmp::Reverse(c.freq_max_hz.saturating_sub(c.freq_min_hz)),
            c.receiver_id.clone(),
        )
    });
    let survey_rank = |vi: usize| {
        survey_order
            .iter()
            .position(|&s| s == vi)
            .unwrap_or(survey_order.len()) as i128
    };
    let mut watches: Vec<&Watch> = watches.to_vec();
    watches.sort_by(|a, b| {
        b.priority
            .cmp(&a.priority)
            .then(a.created_at.cmp(&b.created_at))
            .then(a.id.cmp(&b.id))
    });
    let mut levels: Vec<Priority> = watches.iter().map(|w| w.priority).collect();
    levels.dedup();
    let reach: Vec<Vec<Vec<bool>>> = watches
        .iter()
        .map(|w| views.iter().map(|v| reaches(v, &w.spec, policy)).collect())
        .collect();
    let serves = |wi: usize, vi: usize| reach[wi][vi].iter().any(|&r| r);
    let incumbent: Vec<bool> = watches
        .iter()
        .map(|w| {
            views
                .iter()
                .any(|v| v.busy.as_ref().is_some_and(|b| b.watch_id == w.id))
        })
        .collect();
    for (li, &level) in levels.iter().enumerate() {
        let pool: Vec<usize> = (0..views.len())
            .filter(|&vi| !reserved.contains_key(&views[vi].caps.receiver_id))
            .collect();
        let rows: Vec<usize> = (0..watches.len())
            .filter(|&wi| watches[wi].priority <= level)
            .collect();
        let eligible = |wi: usize, vi: usize| {
            let w = watches[wi];
            let holding = pool.iter().any(|&p| {
                views[p].on_hold && views[p].busy.as_ref().is_some_and(|b| b.watch_id == w.id)
            });
            may_share(&views[vi], w) && (views[vi].on_hold || !holding) && serves(wi, vi)
        };
        // Mixed-radix weight: most significant first, matched watches then matched incumbents
        // at each level from this one down, then this level's merit, then the survey tie-break.
        let lower = &levels[li..];
        let at = |p: Priority| rows.iter().filter(|&&wi| watches[wi].priority == p).count();
        let tie_radix = at(level) as i128 * (survey_order.len() as i128 + 1) + 1;
        let merit_radix = at(level) as i128 * FAIR_SHARE_MERIT_SPAN_CDB + 1;
        let mut place = merit_radix * tie_radix;
        let mut places: Vec<(Priority, i128, i128)> = Vec::new();
        for &p in lower.iter().rev() {
            let radix = at(p) as i128 + 1;
            let incumbent_place = place;
            place *= radix;
            places.push((p, place, incumbent_place));
            place *= radix;
        }
        let weights: Vec<Vec<Option<i128>>> = rows
            .iter()
            .map(|&wi| {
                let w = watches[wi];
                let (_, count_place, incumbent_place) = places
                    .iter()
                    .copied()
                    .find(|(p, _, _)| *p == w.priority)
                    .expect("every row's level has a place");
                let freqs: Vec<u64> = w.spec.targets.iter().map(|t| t.freq_hz).collect();
                let bands = spec_bands(&w.spec);
                pool.iter()
                    .map(|&vi| {
                        eligible(wi, vi).then(|| {
                            let v = &views[vi];
                            let merit = if w.priority == level {
                                let mine = v.busy.as_ref().is_some_and(|b| b.watch_id == w.id);
                                let swap = !merit_swaps
                                    && incumbent[wi]
                                    && v.busy.as_ref().is_some_and(|b| {
                                        b.watch_id != w.id && b.priority == w.priority
                                    });
                                let db =
                                    f64::from(antenna_merit_for_freqs(&v.caps, &freqs, &bands))
                                        .clamp(-50.0, 50.0)
                                        - if v.caps.is_virtual {
                                            FAIR_SHARE_VIRTUAL_PENALTY_DB
                                        } else {
                                            0.0
                                        }
                                        + if mine { FAIR_SHARE_HOLD_BONUS_DB } else { 0.0 }
                                        - if swap {
                                            FAIR_SHARE_SWAP_PENALTY_DB
                                        } else {
                                            0.0
                                        };
                                ((db - FAIR_SHARE_MERIT_FLOOR_DB) * 100.0).round() as i128
                                    * tie_radix
                                    + survey_rank(vi)
                            } else {
                                0
                            };
                            count_place + if incumbent[wi] { incumbent_place } else { 0 } + merit
                        })
                    })
                    .collect()
            })
            .collect();
        for (ri, col) in max_weight_assignment(&weights).into_iter().enumerate() {
            let wi = rows[ri];
            if let Some(c) = col
                && watches[wi].priority == level
            {
                reserved.insert(
                    views[pool[c]].caps.receiver_id.clone(),
                    Claimant::Watch(watches[wi].id, level),
                );
            }
        }
        // Reach: the fewest more receivers that tune the targets a watch's share cannot,
        // preferring ones fewer lower-priority watches could use.
        for &wi in rows.iter().filter(|&&wi| watches[wi].priority == level) {
            let w = watches[wi];
            let own: Vec<usize> = (0..views.len())
                .filter(|&vi| {
                    reserved
                        .get(&views[vi].caps.receiver_id)
                        .is_some_and(|c| c.is_watch(w.id))
                })
                .collect();
            if own.is_empty() {
                continue;
            }
            let mut missing: Vec<bool> = (0..w.spec.targets.len())
                .map(|t| !own.iter().any(|&vi| reach[wi][vi][t]))
                .collect();
            while missing.iter().any(|&m| m) {
                let best = (0..views.len())
                    .filter(|&vi| {
                        !reserved.contains_key(&views[vi].caps.receiver_id)
                            && may_share(&views[vi], w)
                    })
                    .map(|vi| {
                        let gain = (0..missing.len())
                            .filter(|&t| missing[t] && reach[wi][vi][t])
                            .count();
                        let demand = rows
                            .iter()
                            .filter(|&&lw| watches[lw].priority < level && eligible(lw, vi))
                            .count();
                        (vi, gain, demand)
                    })
                    .filter(|&(_, gain, _)| gain > 0)
                    .max_by(|a, b| {
                        a.1.cmp(&b.1).then(b.2.cmp(&a.2)).then(
                            views[b.0]
                                .caps
                                .receiver_id
                                .cmp(&views[a.0].caps.receiver_id),
                        )
                    });
                let Some((vi, _, _)) = best else {
                    break;
                };
                for (t, m) in missing.iter_mut().enumerate() {
                    *m &= !reach[wi][vi][t];
                }
                reserved.insert(
                    views[vi].caps.receiver_id.clone(),
                    Claimant::Watch(w.id, level),
                );
            }
            let mut own: Vec<usize> = (0..views.len())
                .filter(|&vi| {
                    reserved
                        .get(&views[vi].caps.receiver_id)
                        .is_some_and(|c| c.is_watch(w.id))
                })
                .collect();
            let demand = |vi: usize| {
                rows.iter()
                    .filter(|&&lw| watches[lw].priority < level && eligible(lw, vi))
                    .count()
            };
            let mut prunable: Vec<usize> = own
                .iter()
                .copied()
                .filter(|&vi| !views[vi].on_hold && demand(vi) > 0)
                .collect();
            prunable.sort_by_key(|&vi| (std::cmp::Reverse(demand(vi)), vi));
            for vi in prunable {
                let rest: Vec<usize> = own.iter().copied().filter(|&o| o != vi).collect();
                let redundant = !rest.is_empty()
                    && (0..w.spec.targets.len())
                        .all(|t| !reach[wi][vi][t] || rest.iter().any(|&o| reach[wi][o][t]));
                if redundant {
                    reserved.remove(&views[vi].caps.receiver_id);
                    own = rest;
                }
            }
        }
    }
    if let Some(&vi) = survey_order
        .iter()
        .find(|&&vi| !reserved.contains_key(&views[vi].caps.receiver_id) && !views[vi].on_hold)
    {
        reserved.insert(views[vi].caps.receiver_id.clone(), Claimant::Survey);
    }
    reserved
}

/// Maximum-weight one-to-one assignment of rows to columns (Hungarian method). `None` marks a
/// forbidden pair; a row may stay unassigned.
fn max_weight_assignment(weights: &[Vec<Option<i128>>]) -> Vec<Option<usize>> {
    let rows = weights.len();
    let cols = weights.first().map_or(0, Vec::len);
    let n = rows.max(cols);
    if rows == 0 || cols == 0 {
        return vec![None; rows];
    }
    let cost = |i: usize, j: usize| -> i128 {
        weights
            .get(i)
            .and_then(|r| r.get(j))
            .copied()
            .flatten()
            .map_or(0, |w| -w)
    };
    let (mut u, mut v) = (vec![0i128; n + 1], vec![0i128; n + 1]);
    let (mut p, mut way) = (vec![0usize; n + 1], vec![0usize; n + 1]);
    for i in 1..=n {
        p[0] = i;
        let mut j0 = 0usize;
        let mut minv = vec![i128::MAX; n + 1];
        let mut used = vec![false; n + 1];
        loop {
            used[j0] = true;
            let i0 = p[j0];
            let mut delta = i128::MAX;
            let mut j1 = 0usize;
            for j in 1..=n {
                if !used[j] {
                    let cur = cost(i0 - 1, j - 1) - u[i0] - v[j];
                    if cur < minv[j] {
                        minv[j] = cur;
                        way[j] = j0;
                    }
                    if minv[j] < delta {
                        delta = minv[j];
                        j1 = j;
                    }
                }
            }
            for j in 0..=n {
                if used[j] {
                    u[p[j]] += delta;
                    v[j] -= delta;
                } else {
                    minv[j] -= delta;
                }
            }
            j0 = j1;
            if p[j0] == 0 {
                break;
            }
        }
        loop {
            let j1 = way[j0];
            p[j0] = p[j1];
            j0 = j1;
            if j0 == 0 {
                break;
            }
        }
    }
    let mut out = vec![None; rows];
    for j in 1..=n {
        let i = p[j];
        if i >= 1 && i <= rows && j <= cols && weights[i - 1][j - 1].is_some() {
            out[i - 1] = Some(j - 1);
        }
    }
    out
}

struct Planner<'a> {
    req: &'a PlanRequest<'a>,
    receivers: &'a [ReceiverView],
    order: Vec<usize>,
    geoms: Vec<Option<Geometry>>,
    candidates: Vec<Candidate>,
    policy: &'a BandPolicy,
    /// Fair-share owner of each receiver and its priority, by index into `receivers`.
    reserved: Vec<Option<Claimant>>,
}

impl<'a> Planner<'a> {
    fn new(
        req: &'a PlanRequest<'a>,
        receivers: &'a [ReceiverView],
        policy: &'a BandPolicy,
        reserved: Vec<Option<Claimant>>,
    ) -> Self {
        let mut order: Vec<usize> = (0..req.targets.len().min(MAX_TARGETS)).collect();
        order.sort_by_key(|&i| (req.targets[i].lo(), req.targets[i].hi()));
        let geoms = receivers
            .iter()
            .map(|r| {
                let usable = r.connected
                    && routing_allows_band(&r.caps, req.band)
                    && req
                        .site_tag
                        .is_none_or(|s| r.caps.site_tag.eq_ignore_ascii_case(s));
                if usable {
                    Geometry::from_caps(&r.caps)
                } else {
                    None
                }
            })
            .collect();
        let mut planner = Self {
            req,
            receivers,
            order,
            geoms,
            candidates: Vec::new(),
            policy,
            reserved,
        };
        planner.build_candidates();
        planner
    }

    fn target(&self, bit: usize) -> &Target {
        &self.req.targets[self.order[bit]]
    }

    fn mask_for(&self, ri: usize, g: &Geometry, left: i64) -> u128 {
        let caps = &self.receivers[ri].caps;
        let mut mask = 0u128;
        for bit in 0..self.order.len() {
            let t = self.target(bit);
            if g.covers(left, t) && routing_allows_freq(caps, t.freq_hz) {
                mask |= 1 << bit;
            }
        }
        mask
    }

    fn span_allowed(&self, ri: usize, g: &Geometry, left: i64) -> bool {
        span_ok(self.policy, &self.receivers[ri].caps, g, left)
    }

    fn req_bands(&self) -> Vec<&str> {
        let mut req_bands: Vec<&str> = Vec::new();
        if let Some(b) = self.req.band.filter(|s| !s.trim().is_empty()) {
            req_bands.push(b);
        } else {
            for &ti in &self.order {
                if let Some(nb) = band_for_freq(self.req.targets[ti].freq_hz)
                    && !req_bands.contains(&nb.tag)
                {
                    req_bands.push(nb.tag);
                }
            }
        }
        req_bands
    }

    /// True when some usable physical receiver explicitly lists every requested band, which is
    /// the only case where a virtual receiver loses a merit tie to hardware.
    fn physical_explicitly_supports(&self, bands: &[&str]) -> bool {
        if bands.is_empty() {
            return false;
        }
        self.geoms.iter().enumerate().any(|(ri, g)| {
            let c = &self.receivers[ri].caps;
            g.is_some()
                && !c.is_virtual
                && bands
                    .iter()
                    .all(|b| c.supported_bands.iter().any(|s| band_tag_covers(s, b)))
        })
    }

    fn rx_merit_key(&self, ri: usize, freqs: &[u64], bands: &[&str]) -> (i32, bool, usize, bool) {
        let c = &self.receivers[ri].caps;
        let spec = if c.supported_bands.is_empty() {
            usize::MAX
        } else {
            c.supported_bands.len()
        };
        (
            merit_sort_key(antenna_merit_for_freqs(c, freqs, bands)),
            c.is_virtual && self.physical_explicitly_supports(bands),
            spec,
            c.is_virtual,
        )
    }

    fn build_candidates(&mut self) {
        let req_bands = self.req_bands();
        let req_freqs: Vec<u64> = self.req.targets.iter().map(|t| t.freq_hz).collect();
        let mut rx_order: Vec<usize> = (0..self.geoms.len())
            .filter(|&ri| self.geoms[ri].is_some())
            .collect();
        rx_order.sort_by(|&a, &b| {
            self.rx_merit_key(a, &req_freqs, &req_bands)
                .cmp(&self.rx_merit_key(b, &req_freqs, &req_bands))
                .then_with(|| {
                    self.receivers[a]
                        .caps
                        .receiver_id
                        .cmp(&self.receivers[b].caps.receiver_id)
                })
        });

        let mut seen: HashSet<(usize, u128)> = HashSet::new();
        let mut out = Vec::new();
        for ri in rx_order {
            let Some(g) = &self.geoms[ri] else { continue };
            for bit in 0..self.order.len() {
                for left in g.candidate_lefts(self.target(bit)) {
                    if !self.span_allowed(ri, g, left) {
                        continue;
                    }
                    let mask = self.mask_for(ri, g, left);
                    if mask != 0 && seen.insert((ri, mask)) {
                        out.push(Candidate {
                            receiver: ri,
                            left,
                            mask,
                        });
                    }
                }
            }
        }
        self.candidates = out;
    }

    /// A receiver this watch may take without contention: its own fair-share receiver (even from
    /// an equal-priority holder), or an idle one no other watch or the survey has a share in.
    fn is_free(&self, ri: usize) -> bool {
        match self.reserved.get(ri).copied().flatten() {
            Some(c) => c.is_watch(self.req.watch_id),
            None => self.is_idle(ri),
        }
    }

    /// No other watch holds it and no cue holds it at another frequency.
    fn is_idle(&self, ri: usize) -> bool {
        let r = &self.receivers[ri];
        match r.busy.as_ref() {
            Some(b) => b.watch_id == self.req.watch_id,
            None => !r.on_hold,
        }
    }

    /// An idle receiver reserved for a strictly lower-priority watch or the survey. A
    /// higher-priority watch may take it when its own free receivers fall short, so priority
    /// never inverts.
    fn is_claimable(&self, ri: usize) -> bool {
        let below = match self.reserved.get(ri).copied().flatten() {
            Some(Claimant::Watch(owner, p)) => owner != self.req.watch_id && p < self.req.priority,
            Some(Claimant::Survey) => true,
            None => false,
        };
        below && self.is_idle(ri)
    }

    fn is_open(&self, ri: usize) -> bool {
        self.is_free(ri) || self.is_claimable(ri)
    }

    /// The fewest claimable receivers that reach the targets this watch's free receivers cannot.
    /// A receiver a lower-priority watch needs is never claimed just to stop hopping.
    fn claimed_for_reach(&self, free_universe: u128, universe: u128) -> HashSet<usize> {
        let mut reach: Vec<(usize, u128)> = Vec::new();
        for c in self
            .candidates
            .iter()
            .filter(|c| self.is_claimable(c.receiver))
        {
            match reach.iter_mut().find(|(ri, _)| *ri == c.receiver) {
                Some((_, mask)) => *mask |= c.mask,
                None => reach.push((c.receiver, c.mask)),
            }
        }
        let mut claimed = HashSet::new();
        let mut missing = universe & !free_universe;
        while missing != 0 {
            let Some(&(ri, mask)) = reach
                .iter()
                .filter(|(ri, mask)| !claimed.contains(ri) && mask & missing != 0)
                .min_by_key(|(_, mask)| std::cmp::Reverse(popcount(mask & missing)))
            else {
                break;
            };
            claimed.insert(ri);
            missing &= !mask;
        }
        claimed
    }

    fn is_preemptible(&self, ri: usize) -> bool {
        !self.receivers[ri].on_hold
            && self.receivers[ri].busy.as_ref().is_some_and(|b| {
                b.watch_id != self.req.watch_id && b.top_priority < self.req.priority
            })
    }

    fn subset(&self, allow: impl Fn(usize) -> bool) -> (Vec<Candidate>, u128) {
        let cands: Vec<Candidate> = self
            .candidates
            .iter()
            .filter(|c| allow(c.receiver))
            .cloned()
            .collect();
        let universe = cands.iter().fold(0u128, |acc, c| acc | c.mask);
        (cands, universe)
    }

    fn universe(&self) -> u128 {
        self.candidates.iter().fold(0u128, |acc, c| acc | c.mask)
    }

    fn all_bits(&self) -> u128 {
        if self.order.len() == 128 {
            u128::MAX
        } else {
            (1u128 << self.order.len()) - 1
        }
    }

    /// Shifts a chosen window's `left` edge so the covered targets' `[min_lo, max_hi]` span sits
    /// away from the passband rolloff edges while preserving the exact `mask`, DC notch, and policy.
    fn center_window_left(&self, ri: usize, g: &Geometry, mask: u128, fallback_left: i64) -> i64 {
        let mut min_lo = i64::MAX;
        let mut max_hi = i64::MIN;
        for bit in 0..self.order.len() {
            if mask & (1 << bit) != 0 {
                let t = self.target(bit);
                min_lo = min_lo.min(t.lo());
                max_hi = max_hi.max(t.hi());
            }
        }
        if min_lo >= max_hi {
            return fallback_left;
        }
        let span_mid = min_lo + (max_hi - min_lo) / 2;
        let sub = g.sub_width();
        let nudge = g.notch.max(10_000) + 25_000;
        let candidates = if mask.count_ones() > 1 {
            [
                // 1. Symmetric center of the full usable span.
                span_mid - g.width / 2,
                // 2. Small nudges around symmetric center when a middle target lands on DC,
                //    keeping multi-channel clusters centered in their band and gain cell.
                span_mid - g.width / 2 - nudge,
                span_mid - g.width / 2 + nudge,
                span_mid - g.width / 2 - 2 * nudge,
                span_mid - g.width / 2 + 2 * nudge,
                // 3. Half-window shifts if small nudges also collide with DC or policy.
                span_mid - g.width + sub / 2,
                span_mid - sub / 2,
            ]
        } else {
            [
                // 1. Symmetric center (succeeds for notch-tolerant modes).
                span_mid - g.width / 2,
                // 2. Center of upper half-window (ideal for narrow single-channel targets avoiding DC notch).
                span_mid - g.width + sub / 2,
                // 3. Center of lower half-window (fallback if upper hits blocked band or freq_min).
                span_mid - sub / 2,
                // 4. Small nudges as final fallback.
                span_mid - g.width / 2 - nudge,
                span_mid - g.width / 2 + nudge,
                span_mid - g.width / 2 - 2 * nudge,
                span_mid - g.width / 2 + 2 * nudge,
            ]
        };
        for cand in candidates {
            if self.span_allowed(ri, g, cand) && (self.mask_for(ri, g, cand) & mask == mask) {
                return cand;
            }
        }
        fallback_left
    }

    fn window(&self, ri: usize, left: i64, mask: u128, dwell: f64) -> PlannedWindow {
        let g = self.geoms[ri].expect("candidate receivers have geometry");
        let left = self.center_window_left(ri, &g, mask, left);
        let mut targets = Vec::new();
        let mut labels = Vec::new();
        for bit in 0..self.order.len() {
            if mask & (1 << bit) != 0 {
                targets.push(self.order[bit]);
                labels.push(self.target(bit).label.clone());
            }
        }
        let preempts = self.receivers[ri]
            .busy
            .as_ref()
            .filter(|b| b.watch_id != self.req.watch_id)
            .map(|b| b.watch_id);
        PlannedWindow {
            receiver_id: self.receivers[ri].caps.receiver_id.clone(),
            center_freq_hz: (left + g.width / 2) as u64,
            sample_rate_hz: g.sample_rate_hz(),
            targets,
            target_labels: labels,
            dwell_fraction: dwell,
            preempts_watch_id: preempts,
            shared_with_watch_id: None,
        }
    }

    fn compatible_left(&self, ri: usize, center: i64, mask: u128) -> Option<i64> {
        let g = self.geoms[ri]?;
        let left = center - g.width / 2;
        (self.mask_for(ri, &g, left) & mask == mask && self.span_allowed(ri, &g, left))
            .then_some(left)
    }

    fn continuous_plan(
        &self,
        cands: &[Candidate],
        universe: u128,
        prefer_free: bool,
    ) -> Option<(Vec<PlannedWindow>, bool)> {
        let found = min_cover(cands, universe, true)?;
        let picked: Vec<&Candidate> = found.windows.iter().map(|&i| &cands[i]).collect();
        let mut assignment: Vec<(usize, i64, u128)> = picked
            .iter()
            .map(|c| (c.receiver, c.left, c.mask & universe))
            .collect();
        if prefer_free {
            let req_bands = self.req_bands();
            let req_freqs: Vec<u64> = self.req.targets.iter().map(|t| t.freq_hz).collect();
            let mut rank: Vec<usize> = (0..self.receivers.len())
                .filter(|&ri| self.geoms[ri].is_some())
                .collect();
            rank.sort_by_key(|&ri| {
                (
                    !self.is_free(ri),
                    !self.is_claimable(ri),
                    self.receivers[ri].busy.as_ref().map(|b| b.top_priority),
                    self.rx_merit_key(ri, &req_freqs, &req_bands),
                    ri,
                )
            });
            let mut used: HashSet<usize> = HashSet::new();
            let mut rematched = Vec::new();
            for c in &picked {
                let g = self.geoms[c.receiver].expect("geometry");
                let center = c.left + g.width / 2;
                let mask = c.mask & universe;
                let hit = rank.iter().find_map(|&ri| {
                    if used.contains(&ri) || !(self.is_open(ri) || self.is_preemptible(ri)) {
                        return None;
                    }
                    self.compatible_left(ri, center, mask)
                        .map(|left| (ri, left))
                });
                match hit {
                    Some((ri, left)) => {
                        used.insert(ri);
                        rematched.push((ri, left, mask));
                    }
                    None => {
                        rematched.clear();
                        break;
                    }
                }
            }
            if rematched.len() == picked.len() {
                assignment = rematched;
            }
        }
        let windows = assignment
            .into_iter()
            .map(|(ri, left, mask)| self.window(ri, left, mask, 1.0))
            .collect();
        Some((windows, found.exact))
    }

    fn hop_plan(&self, cands: &[Candidate], universe: u128) -> Option<(Vec<PlannedWindow>, bool)> {
        let found = min_cover(cands, universe, false)?;
        let mut free: Vec<usize> = cands.iter().map(|c| c.receiver).collect();
        free.sort_unstable();
        free.dedup();
        let mut groups: HashMap<usize, Vec<(i64, u128)>> = HashMap::new();
        let mut picked: Vec<&Candidate> = found.windows.iter().map(|&i| &cands[i]).collect();
        picked.sort_by_key(|c| {
            let g = self.geoms[c.receiver].expect("geometry");
            free.iter()
                .filter(|&&ri| {
                    self.compatible_left(ri, c.left + g.width / 2, c.mask & universe)
                        .is_some()
                })
                .count()
        });
        for c in picked {
            let g = self.geoms[c.receiver].expect("geometry");
            let center = c.left + g.width / 2;
            let mask = c.mask & universe;
            let win_bands: Vec<&str> = self
                .req
                .band
                .filter(|s| !s.trim().is_empty())
                .into_iter()
                .chain((0..self.order.len()).filter_map(|bit| {
                    if mask & (1u128 << bit) != 0 {
                        band_for_freq(self.target(bit).freq_hz).map(|b| b.tag)
                    } else {
                        None
                    }
                }))
                .collect();
            let win_freqs: Vec<u64> = (0..self.order.len())
                .filter(|&bit| mask & (1u128 << bit) != 0)
                .map(|bit| self.target(bit).freq_hz)
                .collect();
            let best = free
                .iter()
                .filter_map(|&ri| {
                    self.compatible_left(ri, center, mask)
                        .map(|left| (ri, left))
                })
                .min_by_key(|(ri, _)| {
                    (
                        groups.get(ri).map_or(0, Vec::len),
                        self.rx_merit_key(*ri, &win_freqs, &win_bands),
                        *ri,
                    )
                })
                .unwrap_or((c.receiver, c.left));
            groups.entry(best.0).or_default().push((best.1, mask));
        }
        let mut windows = Vec::new();
        let mut ris: Vec<usize> = groups.keys().copied().collect();
        ris.sort_unstable();
        for ri in ris {
            let group = &groups[&ri];
            let dwell = 1.0 / group.len() as f64;
            for &(left, mask) in group {
                windows.push(self.window(ri, left, mask, dwell));
            }
        }
        Some((windows, found.exact))
    }

    fn report(
        &self,
        windows: &[PlannedWindow],
        exact: bool,
        uncovered: Vec<UncoveredTarget>,
    ) -> CoverageReport {
        coverage_report(self.req.targets.len(), windows, exact, uncovered)
    }

    fn uncovered(&self, covered: u128, reason: &str) -> Vec<UncoveredTarget> {
        let mut out = Vec::new();
        for bit in 0..self.order.len() {
            if covered & (1 << bit) == 0 {
                let t = self.target(bit);
                out.push(UncoveredTarget {
                    label: t.label.clone(),
                    freq_hz: t.freq_hz,
                    bw_hz: t.bw_hz,
                    reason: reason.to_string(),
                });
            }
        }
        out
    }

    fn overflow(&self) -> Vec<UncoveredTarget> {
        self.req
            .targets
            .iter()
            .skip(MAX_TARGETS)
            .map(|t| UncoveredTarget {
                label: t.label.clone(),
                freq_hz: t.freq_hz,
                bw_hz: t.bw_hz,
                reason: format!("watch exceeds {MAX_TARGETS} targets"),
            })
            .collect()
    }

    fn hardware_reason(&self) -> String {
        if self.geoms.iter().all(Option::is_none) {
            format!(
                "no connected receiver has a compatible antenna/band profile{}",
                self.req
                    .band
                    .map(|b| format!(" for band '{b}'"))
                    .unwrap_or_default()
            )
        } else {
            "outside every capable receiver's tuning range, usable bandwidth/DC notch, or band policy".into()
        }
    }

    /// The window `ri` tunes to cover `t` in a wide sweep, as `(geometry, left, center)`.
    fn wide_window(&self, ri: usize, t: &Target) -> Option<(Geometry, i64, u64)> {
        let g = self.geoms[ri]?;
        if !routing_allows_freq(&self.receivers[ri].caps, t.freq_hz) {
            return None;
        }
        [t.lo(), t.freq_hz as i64 - g.width / 2]
            .into_iter()
            .map(|left| left.clamp(g.freq_min - g.width / 2, g.freq_max - g.width / 2))
            .find(|&left| g.covers(left, t) && self.span_allowed(ri, &g, left))
            .map(|left| (g, left, (left + g.width / 2) as u64))
    }

    /// Greedy wideband sweep planner for spans with more than `MAX_TARGETS` slices (such as
    /// full-spectrum 24..1766 MHz surveys), ensuring no in-range span ever returns `Unsatisfiable`.
    /// Unless it preempts, it uses its free receivers and claims others only for reach.
    fn wide_sweep_plan(&self) -> CoveragePlan {
        let preempt = self.req.on_contention == ContentionPolicy::PreemptLower;
        let mut eligible: Vec<usize> = (0..self.receivers.len())
            .filter(|&ri| {
                self.geoms[ri].is_some()
                    && (self.is_free(ri)
                        || (preempt && (self.is_claimable(ri) || self.is_preemptible(ri))))
            })
            .collect();
        if !preempt {
            let mut missing: Vec<bool> = self
                .req
                .targets
                .iter()
                .map(|t| !eligible.iter().any(|&ri| self.wide_window(ri, t).is_some()))
                .collect();
            let mut claimable: Vec<usize> = (0..self.receivers.len())
                .filter(|&ri| self.geoms[ri].is_some() && self.is_claimable(ri))
                .collect();
            while missing.iter().any(|&m| m) {
                let gains: Vec<(usize, usize)> = claimable
                    .iter()
                    .map(|&ri| {
                        let gain = self
                            .req
                            .targets
                            .iter()
                            .zip(&missing)
                            .filter(|(t, m)| **m && self.wide_window(ri, t).is_some())
                            .count();
                        (ri, gain)
                    })
                    .collect();
                let Some(&(ri, gain)) = gains
                    .iter()
                    .max_by_key(|(ri, gain)| (*gain, std::cmp::Reverse(*ri)))
                else {
                    break;
                };
                if gain == 0 {
                    break;
                }
                for (t, m) in self.req.targets.iter().zip(missing.iter_mut()) {
                    *m &= self.wide_window(ri, t).is_none();
                }
                claimable.retain(|&c| c != ri);
                eligible.push(ri);
            }
        }
        if eligible.is_empty() {
            let mut plan = CoveragePlan::empty(PlanStatus::Contention);
            plan.report = self.report(&[], false, Vec::new());
            return plan;
        }
        // Sort all targets by frequency and pack greedily into legal windows.
        let mut indices: Vec<usize> = (0..self.req.targets.len()).collect();
        indices.sort_by_key(|&i| self.req.targets[i].freq_hz);

        // Prefer the widest-range capable receiver(s).
        eligible.sort_by_key(|&ri| {
            let g = self.geoms[ri].unwrap();
            std::cmp::Reverse(g.width)
        });

        struct PackedWindow {
            center_hz: u64,
            rate_hz: u32,
            targets: Vec<usize>,
            labels: Vec<String>,
        }
        let mut uncovered = Vec::new();
        let mut per_rx: HashMap<usize, Vec<PackedWindow>> = HashMap::new();
        let mut idx = 0usize;
        let mut rr = 0usize;
        while idx < indices.len() {
            let ti = indices[idx];
            let t = &self.req.targets[ti];
            // Pick a receiver that can legally cover target `ti`.
            let chosen = (0..eligible.len()).find_map(|offset| {
                let ri = eligible[(rr + offset) % eligible.len()];
                self.wide_window(ri, t)
                    .map(|(g, left, center)| (ri, g, left, center))
            });
            let Some((ri, g, left, center)) = chosen else {
                uncovered.push(UncoveredTarget {
                    label: t.label.clone(),
                    freq_hz: t.freq_hz,
                    bw_hz: t.bw_hz,
                    reason: self.hardware_reason(),
                });
                idx += 1;
                continue;
            };
            let mut win_targets = vec![ti];
            let mut win_labels = vec![t.label.clone()];
            idx += 1;
            while idx < indices.len() {
                let nti = indices[idx];
                let nt = &self.req.targets[nti];
                if g.covers(left, nt) && routing_allows_freq(&self.receivers[ri].caps, nt.freq_hz) {
                    win_targets.push(nti);
                    win_labels.push(nt.label.clone());
                    idx += 1;
                } else {
                    break;
                }
            }
            per_rx.entry(ri).or_default().push(PackedWindow {
                center_hz: center,
                rate_hz: g.sample_rate_hz(),
                targets: win_targets,
                labels: win_labels,
            });
            rr = rr.wrapping_add(1);
        }

        if per_rx.is_empty() {
            let mut plan = CoveragePlan::empty(PlanStatus::Unsatisfiable);
            plan.report = self.report(&[], false, uncovered);
            return plan;
        }

        let mut windows = Vec::new();
        let mut ris: Vec<usize> = per_rx.keys().copied().collect();
        ris.sort_unstable();
        for ri in ris {
            let group = &per_rx[&ri];
            let dwell = 1.0 / group.len() as f64;
            let preempts = self.receivers[ri]
                .busy
                .as_ref()
                .filter(|b| b.watch_id != self.req.watch_id)
                .map(|b| b.watch_id);
            for pw in group {
                windows.push(PlannedWindow {
                    receiver_id: self.receivers[ri].caps.receiver_id.clone(),
                    center_freq_hz: pw.center_hz,
                    sample_rate_hz: pw.rate_hz,
                    targets: pw.targets.clone(),
                    target_labels: pw.labels.clone(),
                    dwell_fraction: dwell,
                    preempts_watch_id: preempts,
                    shared_with_watch_id: None,
                });
            }
        }
        let report = self.report(&windows, false, uncovered);
        let status = if report.continuous_pct >= 100.0 - 1e-9 && report.uncovered_targets.is_empty()
        {
            PlanStatus::Ok
        } else {
            PlanStatus::Degraded
        };
        CoveragePlan {
            status,
            windows,
            report,
            contention: None,
        }
    }

    /// Checks whether all coverable targets in `universe` fit inside one or more receivers'
    /// already-tuned continuous windows, allowing multi-watch receiver sharing without retuning.
    fn shared_window_plan(&self, universe: u128) -> Option<Vec<PlannedWindow>> {
        let mut remaining = universe;
        let mut windows = Vec::new();
        // Consider free receivers first, then busy receivers with an active single continuous window.
        for (ri, r) in self.receivers.iter().enumerate() {
            if remaining == 0 {
                break;
            }
            let Some(g) = self.geoms[ri] else {
                continue;
            };
            let Some((center, rate)) = r.active_window else {
                continue;
            };
            let Some(busy) = r.busy.as_ref() else {
                continue;
            };
            if busy.watch_id == self.req.watch_id {
                continue;
            }
            let left = center as i64 - g.width / 2;
            let mask = self.mask_for(ri, &g, left) & remaining;
            if mask == 0 || !self.span_allowed(ri, &g, left) {
                continue;
            }
            let mut targets = Vec::new();
            let mut labels = Vec::new();
            for bit in 0..self.order.len() {
                if mask & (1 << bit) != 0 {
                    targets.push(self.order[bit]);
                    labels.push(self.target(bit).label.clone());
                }
            }
            windows.push(PlannedWindow {
                receiver_id: r.caps.receiver_id.clone(),
                center_freq_hz: center,
                sample_rate_hz: rate,
                targets,
                target_labels: labels,
                dwell_fraction: 1.0,
                preempts_watch_id: None,
                shared_with_watch_id: Some(busy.watch_id),
            });
            remaining &= !mask;
        }
        (remaining == 0 && !windows.is_empty()).then_some(windows)
    }

    fn plan(&self) -> CoveragePlan {
        if self.req.targets.is_empty() {
            return CoveragePlan::empty(PlanStatus::Unsatisfiable);
        }
        if self.req.targets.len() > MAX_TARGETS {
            return self.wide_sweep_plan();
        }
        let universe = self.universe();
        let mut hw_uncovered = self.uncovered(universe, &self.hardware_reason());
        hw_uncovered.extend(self.overflow());
        if universe == 0 {
            let mut plan = CoveragePlan::empty(PlanStatus::Unsatisfiable);
            plan.report = self.report(&[], true, hw_uncovered);
            return plan;
        }
        let degrade = |hw: &Vec<UncoveredTarget>| {
            if hw.is_empty() {
                PlanStatus::Ok
            } else {
                PlanStatus::Degraded
            }
        };

        let (free_cands, free_universe) = self.subset(|ri| self.is_free(ri));
        if free_universe == universe
            && let Some((windows, exact)) = self.continuous_plan(&free_cands, universe, false)
        {
            return CoveragePlan {
                status: degrade(&hw_uncovered),
                report: self.report(&windows, exact, hw_uncovered.clone()),
                windows,
                contention: None,
            };
        }

        // Multi-watch sharing: if every target fits inside an already-tuned continuous receiver's
        // passband, share that receiver without retuning or contending.
        if let Some(windows) = self.shared_window_plan(universe) {
            return CoveragePlan {
                status: degrade(&hw_uncovered),
                report: self.report(&windows, true, hw_uncovered.clone()),
                windows,
                contention: None,
            };
        }

        let claimed = self.claimed_for_reach(free_universe, universe);
        let (open_cands, open_universe) =
            self.subset(|ri| self.is_free(ri) || claimed.contains(&ri));
        if open_universe == universe
            && open_cands.len() > free_cands.len()
            && let Some((windows, exact)) = self.continuous_plan(&open_cands, universe, false)
        {
            return CoveragePlan {
                status: degrade(&hw_uncovered),
                report: self.report(&windows, exact, hw_uncovered.clone()),
                windows,
                contention: None,
            };
        }

        let busy_reason = "only coverable by receivers held by equal/higher-priority watches";
        let hop = (open_universe != 0)
            .then(|| self.hop_plan(&open_cands, open_universe))
            .flatten()
            .map(|(windows, exact)| {
                let mut uncovered = hw_uncovered.clone();
                uncovered.extend(
                    self.uncovered(open_universe | (!universe & self.all_bits()), busy_reason),
                );
                let report = self.report(&windows, exact, uncovered);
                (windows, report)
            });

        let (pre_cands, pre_universe) =
            self.subset(|ri| self.is_open(ri) || self.is_preemptible(ri));
        let preempt = (pre_universe == universe)
            .then(|| self.continuous_plan(&pre_cands, universe, true))
            .flatten()
            .map(|(windows, exact)| {
                let report = self.report(&windows, exact, hw_uncovered.clone());
                (windows, report)
            });

        let blockers: Vec<Blocker> = self
            .receivers
            .iter()
            .enumerate()
            .filter(|(ri, _)| self.geoms[*ri].is_some() && !self.is_open(*ri))
            .filter_map(|(_, r)| {
                r.busy.as_ref().map(|b| Blocker {
                    receiver_id: r.caps.receiver_id.clone(),
                    watch_id: b.watch_id,
                    priority: b.priority,
                })
            })
            .collect();
        let preempted = |windows: &[PlannedWindow]| -> Vec<Blocker> {
            windows
                .iter()
                .filter_map(|w| {
                    let watch_id = w.preempts_watch_id?;
                    blockers
                        .iter()
                        .find(|b| b.receiver_id == w.receiver_id && b.watch_id == watch_id)
                        .cloned()
                })
                .collect()
        };
        let options = vec![
            ContentionOption {
                on_contention: ContentionPolicy::Fail,
                available: true,
                continuous_pct: 0.0,
                scan_duty_cycle: 0.0,
                preempts: Vec::new(),
                description: "reject the watch and change nothing".into(),
            },
            ContentionOption {
                on_contention: ContentionPolicy::Hop,
                available: hop.is_some(),
                continuous_pct: hop.as_ref().map_or(0.0, |h| h.1.continuous_pct),
                scan_duty_cycle: hop.as_ref().map_or(0.0, |h| h.1.scan_duty_cycle),
                preempts: Vec::new(),
                description: "time-share free compatible receivers across the required windows"
                    .into(),
            },
            ContentionOption {
                on_contention: ContentionPolicy::PreemptLower,
                available: preempt.is_some(),
                continuous_pct: preempt.as_ref().map_or(0.0, |p| p.1.continuous_pct),
                scan_duty_cycle: preempt.as_ref().map_or(0.0, |p| p.1.scan_duty_cycle),
                preempts: preempt
                    .as_ref()
                    .map(|p| preempted(&p.0))
                    .unwrap_or_default(),
                description:
                    "take receivers from strictly lower-priority watches for continuous coverage"
                        .into(),
            },
        ];
        let cued = self
            .receivers
            .iter()
            .enumerate()
            .filter(|(ri, r)| self.geoms[*ri].is_some() && r.busy.is_none() && r.on_hold)
            .count();
        let reason = if cued > 0 {
            format!(
                "{cued} compatible receiver(s) are held on a cue{}",
                if blockers.is_empty() {
                    String::new()
                } else {
                    format!(" and {} allocated to other watches", blockers.len())
                }
            )
        } else if blockers.is_empty() {
            "continuous coverage needs more compatible receivers than are connected (minimum windows exceed free receivers)".to_string()
        } else {
            format!(
                "{} compatible receiver(s) are allocated to other watches",
                blockers.len()
            )
        };
        let contention = ContentionResult {
            status: "contention".into(),
            reason,
            requested_policy: self.req.on_contention,
            blockers,
            options,
        };
        let chosen = match self.req.on_contention {
            ContentionPolicy::Fail => None,
            ContentionPolicy::Hop => hop,
            ContentionPolicy::PreemptLower => preempt,
        };
        match chosen {
            Some((windows, report)) => {
                let full = report.continuous_pct >= 100.0 - 1e-9;
                CoveragePlan {
                    status: if full {
                        PlanStatus::Ok
                    } else {
                        PlanStatus::Degraded
                    },
                    windows,
                    report,
                    contention: Some(contention),
                }
            }
            None => {
                let mut plan = CoveragePlan::empty(PlanStatus::Contention);
                plan.report =
                    self.report(&[], true, self.uncovered(0, "contention: not scheduled"));
                plan.contention = Some(contention);
                plan
            }
        }
    }
}

fn round2(v: f64) -> f64 {
    (v * 100.0).round() / 100.0
}

fn coverage_report(
    n_targets: usize,
    windows: &[PlannedWindow],
    exact: bool,
    uncovered: Vec<UncoveredTarget>,
) -> CoverageReport {
    let n = n_targets.max(1) as f64;
    let mut dwell = vec![0.0f64; n_targets];
    for w in windows {
        for &t in &w.targets {
            if let Some(d) = dwell.get_mut(t) {
                *d = d.max(w.dwell_fraction);
            }
        }
    }
    let continuous = dwell.iter().filter(|&&d| d >= 1.0 - 1e-9).count() as f64;
    let mut assigned: Vec<String> = windows.iter().map(|w| w.receiver_id.clone()).collect();
    assigned.sort();
    assigned.dedup();
    CoverageReport {
        continuous_pct: round2(100.0 * continuous / n),
        scan_duty_cycle: round2(dwell.iter().sum::<f64>() / n),
        assigned_receivers: assigned,
        uncovered_targets: uncovered,
        min_windows: windows.len(),
        exact,
    }
}

/// `plan` without its windows on `dropped` receivers, with coverage recomputed from what is left.
fn without_receivers(
    plan: CoveragePlan,
    targets: &[Target],
    dropped: &HashSet<String>,
    reason: &str,
) -> CoveragePlan {
    if dropped.is_empty() {
        return plan;
    }
    let (windows, lost): (Vec<PlannedWindow>, Vec<PlannedWindow>) = plan
        .windows
        .into_iter()
        .partition(|w| !dropped.contains(&w.receiver_id));
    let kept: HashSet<usize> = windows
        .iter()
        .flat_map(|w| w.targets.iter().copied())
        .collect();
    let mut uncovered = plan.report.uncovered_targets;
    let mut newly: Vec<usize> = lost
        .iter()
        .flat_map(|w| w.targets.iter().copied())
        .filter(|t| !kept.contains(t))
        .collect();
    newly.sort_unstable();
    newly.dedup();
    uncovered.extend(
        newly
            .into_iter()
            .filter_map(|i| targets.get(i))
            .map(|t| UncoveredTarget {
                label: t.label.clone(),
                freq_hz: t.freq_hz,
                bw_hz: t.bw_hz,
                reason: reason.to_string(),
            }),
    );
    let report = coverage_report(targets.len(), &windows, plan.report.exact, uncovered);
    CoveragePlan {
        status: if windows.is_empty() {
            PlanStatus::Contention
        } else {
            PlanStatus::Degraded
        },
        windows,
        report,
        contention: plan.contention,
    }
}

pub fn plan_coverage(
    req: &PlanRequest<'_>,
    receivers: &[ReceiverView],
    policy: &BandPolicy,
) -> CoveragePlan {
    Planner::new(req, receivers, policy, Vec::new()).plan()
}

pub type CommandTx = mpsc::Sender<pb::ControlCommand>;

#[derive(Debug, Clone)]
pub struct Outbound {
    pub node_id: String,
    pub tx: CommandTx,
    pub command: pb::ControlCommand,
}

/// The receiver an allocation command targets, its expected generation, and whether it applies.
fn allocation_target(cmd: &mut pb::ControlCommand) -> Option<(&str, &mut u64, bool)> {
    match cmd.payload.as_mut()? {
        pb::control_command::Payload::ApplyAllocation(a) => {
            let rid = a.allocation.as_ref()?.receiver_id.as_str();
            Some((rid, &mut a.expected_generation, true))
        }
        pb::control_command::Payload::ReleaseAllocation(r) => {
            Some((r.receiver_id.as_str(), &mut r.expected_generation, false))
        }
        _ => None,
    }
}

/// Core builds a batch's commands against each receiver's last reported generation, but the
/// node advances that generation on every allocation command it accepts. So a later apply to the
/// same receiver replaces any earlier allocation command in the batch, and the rest expect the
/// generation their predecessors leave behind.
fn sequence_allocations(mut outbound: Vec<Outbound>) -> Vec<Outbound> {
    let mut last_apply: HashMap<(String, String), usize> = HashMap::new();
    for (i, o) in outbound.iter_mut().enumerate() {
        if let Some((rid, _, true)) = allocation_target(&mut o.command) {
            last_apply.insert((o.node_id.clone(), rid.to_string()), i);
        }
    }
    let mut next: HashMap<(String, String), u64> = HashMap::new();
    let mut kept = Vec::with_capacity(outbound.len());
    for (i, mut o) in outbound.drain(..).enumerate() {
        if let Some((rid, expected, applies)) = allocation_target(&mut o.command) {
            let key = (o.node_id.clone(), rid.to_string());
            if last_apply.get(&key).is_some_and(|&last| last > i) {
                continue;
            }
            let generation = next.get(&key).map_or(*expected, |&g| g.max(*expected));
            *expected = generation;
            next.insert(key, generation + 1);
            if applies
                && let Some(pb::control_command::Payload::ApplyAllocation(a)) =
                    o.command.payload.as_mut()
                && let Some(spec) = a.allocation.as_mut()
            {
                spec.receiver_generation = generation;
            }
        }
        kept.push(o);
    }
    kept
}

pub async fn dispatch(outbound: Vec<Outbound>) {
    for o in sequence_allocations(outbound) {
        match o.tx.try_send(o.command) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(_)) => {
                tracing::warn!(node_id = %o.node_id, "control stream queue full; dropping command to avoid stalling fleet");
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                tracing::warn!(node_id = %o.node_id, "control stream closed before command delivery");
            }
        }
    }
}

/// Prefix of the hold id a cue puts on its receiver; the Unix ms the cue ends follows it.
const CUE_HOLD_PREFIX: &str = "cue-";

fn command_id() -> String {
    sparks_proto::new_uuid_v7().to_string()
}

#[derive(Debug, Clone)]
struct WindowAlloc {
    center_freq_hz: u64,
    sample_rate_hz: u32,
    targets: Vec<usize>,
}

#[derive(Debug, Clone)]
struct Assignment {
    watch_id: Uuid,
    priority: Priority,
    windows: Vec<WindowAlloc>,
    current: usize,
    allocation_id: String,
    dwell_started: Instant,
}

fn same_allocation(
    a: &Assignment,
    watch_id: Uuid,
    priority: Priority,
    windows: &[WindowAlloc],
) -> bool {
    a.watch_id == watch_id
        && a.priority == priority
        && a.windows.len() == windows.len()
        && a.windows.iter().zip(windows).all(|(x, y)| {
            x.center_freq_hz == y.center_freq_hz
                && x.sample_rate_hz == y.sample_rate_hz
                && x.targets == y.targets
        })
}

#[derive(Debug, Clone, Copy)]
struct Lease<'a> {
    watch_id: Uuid,
    priority: Priority,
    allocation_id: &'a str,
    hold_id: Option<&'a str>,
}

#[derive(Debug, Clone)]
struct CoverAssignment {
    hold_id: String,
    source_receiver_id: String,
    watch_id: Uuid,
    priority: Priority,
    window: WindowAlloc,
    allocation_id: String,
    /// Receiver generation the cover allocation was bound to.
    generation: u64,
}

#[derive(Debug, Clone)]
struct ReceiverEntry {
    caps: pb::ReceiverCapabilities,
    node_id: String,
    connected: bool,
    hardware_failed: bool,
    status: Option<pb::ReceiverStatus>,
    assignment: Option<Assignment>,
    /// Additional co-habiting watches sharing this receiver's currently tuned passband.
    shared_assignments: Vec<Assignment>,
    cover: Option<CoverAssignment>,
    hold_id: Option<String>,
    /// The free-time sweep an otherwise idle receiver runs.
    free_sweep: Option<FreeSweep>,
    /// `(allocation_id, sweep cells completed)` already recorded as visits.
    visited: (String, u64),
    /// Last full node-local sweep cycle `(wall ms, cells)` and the per-cell overhead it implies.
    last_cycle: Option<(u32, u32)>,
    cell_overhead_ms: Option<f64>,
    last_change: Option<Instant>,
    last_reconcile: Option<Instant>,
    /// When the periodic merit pass last moved a watch onto or off this receiver.
    last_reoptimized: Option<Instant>,
    /// Survey cells that clipped only at their top gain steps, so the node fell back to a lower
    /// gain. `caps.survey_overload_cells` keeps the overload cells the survey measured no merit for.
    survey_gain_capped_cells: Vec<pb::FreqRangeValue>,
    last_error: Option<String>,
}

/// A free-time sweep Core sent to an idle receiver.
#[derive(Debug, Clone)]
struct FreeSweep {
    allocation_id: String,
    /// `(center_freq_hz, sample_rate_hz)` of each cell, in the node's stepping order.
    cells: Vec<(u64, u32)>,
    dwell_ms_total: u64,
    planned_secs: f64,
    /// The node completed a full cycle, so the next plan can use what it measured.
    cycle_done: bool,
}

impl ReceiverEntry {
    /// Highest priority among the primary assignment and the watches sharing its window.
    fn top_priority(&self) -> Option<Priority> {
        self.assignment
            .iter()
            .chain(&self.shared_assignments)
            .map(|a| a.priority)
            .max()
    }

    fn generation(&self) -> u64 {
        self.status.as_ref().map_or(0, |s| s.receiver_generation)
    }

    fn is_available(&self) -> bool {
        self.connected && !self.hardware_failed
    }

    /// The allocation Core expects the node to run: the assignment's, else the free sweep's.
    fn expected_allocation_id(&self) -> &str {
        self.assignment
            .as_ref()
            .map(|a| a.allocation_id.as_str())
            .or(self.free_sweep.as_ref().map(|f| f.allocation_id.as_str()))
            .unwrap_or("")
    }

    /// Idle: no watch, cover or hold, and able to sweep on its own clock.
    fn can_free_sweep(&self) -> bool {
        self.is_available()
            && self.caps.steps_locally
            && self.assignment.is_none()
            && self.cover.is_none()
            && self.hold_id.is_none()
            && dedicated_passbands(&self.caps).is_empty()
    }
}

#[derive(Debug)]
struct NodeEntry {
    site_tag: String,
    conn_id: Uuid,
    tx: Option<CommandTx>,
    connected_at: DateTime<Utc>,
    last_seen: DateTime<Utc>,
    spool_evictions: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct WatchState {
    pub watch: Watch,
    pub plan: CoveragePlan,
}

#[derive(Debug, Clone)]
pub struct CaptureRecord {
    pub capture_id: String,
    pub receiver_id: String,
    pub site_tag: String,
    pub is_virtual: bool,
    pub freq_hz: u64,
    pub bw_hz: u32,
    pub band: String,
    pub t0: DateTime<Utc>,
    pub t1: DateTime<Utc>,
    pub include_iq: bool,
    pub include_spectrogram: bool,
    pub reflex_bundle_id: Option<Uuid>,
    pub requested_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CaptureCommandOutcome {
    pub capture_id: String,
    pub accepted: bool,
    pub error: String,
}

const MAX_PENDING_COMMANDS: usize = 1_024;

#[derive(Debug, Clone)]
struct PendingCommand {
    receiver_id: String,
    is_allocation: bool,
    capture_id: Option<String>,
}

#[derive(Default)]
struct FleetInner {
    /// Set while the periodic merit pass re-plans, the only time merit may swap watches.
    merit_pass: bool,
    nodes: HashMap<String, NodeEntry>,
    receivers: HashMap<String, ReceiverEntry>,
    watches: HashMap<Uuid, WatchState>,
    covers: HashMap<String, Vec<String>>,
    captures: HashMap<String, CaptureRecord>,
    pending_commands: HashMap<String, PendingCommand>,
    pending_command_order: VecDeque<String>,
    birdie_masks: HashMap<String, Vec<pb::BirdieMask>>,
    merit: crate::merit::MeritStore,
    activity: crate::activity::ActivityMap,
    emissions: crate::emissions::EmissionStore,
}

/// Masks of `receiver_id` overlapping the tuned span `center +/- rate/2`, sorted by frequency.
fn masks_in_span(
    masks: &HashMap<String, Vec<pb::BirdieMask>>,
    receiver_id: &str,
    center_freq_hz: u64,
    sample_rate_hz: u32,
) -> Vec<pb::BirdieMask> {
    let half_span = u64::from(sample_rate_hz / 2);
    let (lo, hi) = (
        center_freq_hz.saturating_sub(half_span),
        center_freq_hz.saturating_add(half_span),
    );
    let mut out: Vec<pb::BirdieMask> = masks
        .get(receiver_id)
        .map(|v| {
            v.iter()
                .filter(|m| {
                    let half = u64::from(m.half_bw_hz);
                    m.freq_hz.saturating_add(half) >= lo && m.freq_hz.saturating_sub(half) <= hi
                })
                .cloned()
                .collect()
        })
        .unwrap_or_default();
    out.sort_by_key(|m| (m.freq_hz, m.half_bw_hz));
    out
}

impl FleetInner {
    fn record_command(&mut self, cmd_id: &str, receiver_id: &str, is_allocation: bool) {
        self.record_command_for(cmd_id, receiver_id, is_allocation, None);
    }

    fn record_command_for(
        &mut self,
        cmd_id: &str,
        receiver_id: &str,
        is_allocation: bool,
        capture_id: Option<String>,
    ) {
        self.pending_commands.insert(
            cmd_id.to_string(),
            PendingCommand {
                receiver_id: receiver_id.to_string(),
                is_allocation,
                capture_id,
            },
        );
        self.pending_command_order.push_back(cmd_id.to_string());
        while self.pending_commands.len() > MAX_PENDING_COMMANDS {
            let Some(old) = self.pending_command_order.pop_front() else {
                break;
            };
            self.pending_commands.remove(&old);
        }
        while self.pending_command_order.len() > MAX_PENDING_COMMANDS * 2 {
            let Some(front) = self.pending_command_order.pop_front() else {
                break;
            };
            if self.pending_commands.contains_key(&front) {
                self.pending_command_order.push_back(front);
                break;
            }
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct FleetTiming {
    pub hop_dwell: Duration,
    pub preempt_cooldown: Duration,
}

impl Default for FleetTiming {
    fn default() -> Self {
        Self {
            hop_dwell: HOP_DWELL,
            preempt_cooldown: PREEMPT_COOLDOWN,
        }
    }
}

pub struct FleetState {
    inner: RwLock<FleetInner>,
    policy: BandPolicy,
    timing: FleetTiming,
}

#[derive(Debug, Clone, Serialize)]
pub struct StatusView {
    pub receiver_generation: u64,
    pub tune_epoch_id: u64,
    pub active_allocation_id: String,
    pub center_freq_hz: u64,
    pub sample_rate_hz: u32,
    pub gain_db: f32,
    pub adc_clip_pct: f32,
    pub noise_floor_dbfs: f32,
    pub settled: bool,
    pub hold_id: String,
    pub dropped_samples: u64,
    pub hardware_failed: bool,
    pub tuner_freq_hz: Option<u64>,
    pub hf_frontend_mode: Option<String>,
    pub epoch_sample_count: u64,
    pub epoch_adc_rail_count: u64,
    pub epoch_headroom_p999_db: f32,
    pub quality_epoch_id: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct AssignmentView {
    pub watch_id: Uuid,
    pub priority: Priority,
    pub mode: &'static str,
    pub current_center_freq_hz: u64,
    pub window_centers_hz: Vec<u64>,
    pub dwell_fraction: f64,
    pub allocation_id: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct CoverView {
    pub hold_id: String,
    pub source_receiver_id: String,
    pub watch_id: Uuid,
    pub priority: Priority,
    pub center_freq_hz: u64,
    pub allocation_id: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct FreqRangeView {
    pub start_hz: u64,
    pub end_hz: u64,
    pub value_db: f32,
    pub uncertainty_db: f32,
    pub sample_count: u32,
}

/// Whether a receiver's coordinates came from its node's configuration rather than from its own
/// ADS-B self-location; (0, 0) is no site at all.
fn site_configured(merit: &crate::merit::MeritStore, caps: &pb::ReceiverCapabilities) -> bool {
    (caps.lat != 0.0 || caps.lon != 0.0)
        && merit.inferred_site(&caps.receiver_id) != Some((caps.lat, caps.lon))
}

#[derive(Debug, Clone, Serialize)]
pub struct ReceiverInfo {
    pub receiver_id: String,
    pub node_id: String,
    pub serial: String,
    pub site_tag: String,
    pub lat: f64,
    pub lon: f64,
    pub tuner_model: String,
    pub ppm: i32,
    pub antenna_desc: String,
    pub antenna_band_gain_db: BTreeMap<String, f32>,
    pub freq_gain_table: Vec<FreqRangeView>,
    pub freq_merit_table: Vec<FreqRangeView>,
    pub survey_overload_cells: Vec<FreqRangeView>,
    pub supported_bands: Vec<String>,
    pub filters: Vec<String>,
    pub freq_min_hz: u64,
    pub freq_max_hz: u64,
    pub usable_bw_hz: u32,
    pub dc_notch_hz: u32,
    pub bias_t_allowed: bool,
    pub bias_t_enabled: bool,
    pub tuner_bw_hz: u32,
    pub rtl_agc_enabled: bool,
    pub direct_sampling_mode: u32,
    pub supported_sample_rates_hz: Vec<u32>,
    pub upconverter_offset_hz: i64,
    pub is_virtual: bool,
    pub connected: bool,
    pub state: &'static str,
    pub status: Option<StatusView>,
    pub assignment: Option<AssignmentView>,
    pub cover: Option<CoverView>,
    pub clip_alarm: bool,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveAudioTarget {
    pub node_id: String,
    /// The node's ControlStream connection when the target was resolved.
    pub conn_id: Uuid,
    pub available: bool,
    pub freq_min_hz: u64,
    pub freq_max_hz: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct NodeInfo {
    pub node_id: String,
    pub site_tag: String,
    pub connected: bool,
    pub connected_at: DateTime<Utc>,
    pub last_seen: DateTime<Utc>,
    pub spool_evictions: u64,
}

fn status_view(s: &pb::ReceiverStatus) -> StatusView {
    StatusView {
        receiver_generation: s.receiver_generation,
        tune_epoch_id: s.tune_epoch_id,
        active_allocation_id: s.active_allocation_id.clone(),
        center_freq_hz: s.center_freq_hz,
        sample_rate_hz: s.sample_rate_hz,
        gain_db: s.gain_db,
        adc_clip_pct: s.adc_clip_pct,
        noise_floor_dbfs: s.noise_floor_dbfs,
        settled: s.settled,
        hold_id: s.hold_id.clone(),
        dropped_samples: s.dropped_samples,
        hardware_failed: s.hardware_failed,
        tuner_freq_hz: s.tuner_freq_hz,
        hf_frontend_mode: crate::propagation::HF_FRONTEND_MODES
            .contains(&s.hf_frontend_mode.as_str())
            .then(|| s.hf_frontend_mode.clone()),
        epoch_sample_count: s.epoch_sample_count,
        epoch_adc_rail_count: s.epoch_adc_rail_count,
        epoch_headroom_p999_db: s.epoch_headroom_p999_db,
        quality_epoch_id: s.quality_epoch_id,
    }
}

fn offline_deadline_ms(priority: Priority, cover: bool) -> i64 {
    let secs = match (cover, priority) {
        (true, _) => 15,
        (false, Priority::P1) => 300,
        (false, _) => 900,
    };
    Utc::now().timestamp_millis() + secs * 1_000
}

fn window_band(spec_band: Option<&str>, window: &WindowAlloc, targets: &[Target]) -> String {
    let sample_freq = window
        .targets
        .iter()
        .filter_map(|&i| targets.get(i))
        .map(|t| t.freq_hz)
        .find(|&f| f > 0)
        .unwrap_or(window.center_freq_hz);
    let inferred = (sample_freq > 0)
        .then(|| band_for_freq(sample_freq))
        .flatten()
        .or_else(|| band_for_freq(window.center_freq_hz));
    let canonical = |b: &str| canonicalize_band(b).unwrap_or(b).to_string();
    match (spec_band.filter(|s| !s.trim().is_empty()), inferred) {
        (Some(given), Some(nb)) => {
            if let Some(given_nb) = named_band(given)
                && sample_freq > 0
                && !(given_nb.start_hz..=given_nb.end_hz).contains(&sample_freq)
            {
                nb.tag.to_string()
            } else {
                canonical(given)
            }
        }
        (Some(given), None) => {
            if let Some(given_nb) = named_band(given)
                && sample_freq > 0
                && !(given_nb.start_hz..=given_nb.end_hz).contains(&sample_freq)
            {
                String::new()
            } else {
                canonical(given)
            }
        }
        (None, Some(nb)) => nb.tag.to_string(),
        (None, None) => String::new(),
    }
}

impl FleetState {
    pub fn new(policy: BandPolicy) -> Self {
        Self::with_timing(policy, FleetTiming::default())
    }

    pub fn with_timing(policy: BandPolicy, timing: FleetTiming) -> Self {
        Self {
            inner: RwLock::new(FleetInner::default()),
            policy,
            timing,
        }
    }

    pub fn band_policy(&self) -> &BandPolicy {
        &self.policy
    }

    fn read(&self) -> std::sync::RwLockReadGuard<'_, FleetInner> {
        self.inner.read().unwrap_or_else(|e| e.into_inner())
    }

    fn write(&self) -> std::sync::RwLockWriteGuard<'_, FleetInner> {
        self.inner.write().unwrap_or_else(|e| e.into_inner())
    }

    fn apply_snapshot(
        &self,
        inner: &mut FleetInner,
        snapshot: &pb::ReceiverSnapshot,
        force_reconcile: bool,
        out: &mut Vec<Outbound>,
    ) {
        let present: HashSet<&str> = snapshot
            .receivers
            .iter()
            .map(|r| r.receiver_id.as_str())
            .collect();
        let mut gone: HashSet<String> = HashSet::new();
        let mut orphaned_holds: Vec<String> = Vec::new();
        let mut dropped_watches: HashSet<Uuid> = HashSet::new();
        for r in inner.receivers.values_mut() {
            if r.node_id == snapshot.node_id && !present.contains(r.caps.receiver_id.as_str()) {
                r.connected = false;
                r.cover = None;
                r.free_sweep = None;
                gone.insert(r.caps.receiver_id.clone());
                if let Some(a) = r.assignment.take() {
                    dropped_watches.insert(a.watch_id);
                }
                if let Some(hold) = r.hold_id.take() {
                    orphaned_holds.push(hold);
                }
            }
        }
        if !gone.is_empty() {
            for floats in inner.covers.values_mut() {
                floats.retain(|f| !gone.contains(f));
            }
            inner.covers.retain(|_, floats| !floats.is_empty());
        }
        for hold in orphaned_holds {
            out.extend(self.revoke_cover(inner, &hold));
        }
        for wid in dropped_watches {
            if let Some(ws) = inner.watches.get_mut(&wid) {
                ws.plan.status = PlanStatus::Degraded;
            }
        }
        let mut ignored: HashSet<String> = HashSet::new();
        for caps in &snapshot.receivers {
            if let Some(existing) = inner.receivers.get(&caps.receiver_id)
                && existing.connected
                && existing.node_id != snapshot.node_id
            {
                tracing::error!(
                    receiver_id = %caps.receiver_id,
                    active_node = %existing.node_id,
                    colliding_node = %snapshot.node_id,
                    "ignoring duplicate receiver_id advertised by a second connected node"
                );
                ignored.insert(caps.receiver_id.clone());
                continue;
            }
            let mut caps = caps.clone();
            caps.node_id = snapshot.node_id.clone();
            if caps.site_tag.trim().is_empty() {
                caps.site_tag = node_site_tag(snapshot);
            }
            let entry = inner
                .receivers
                .entry(caps.receiver_id.clone())
                .or_insert_with(|| ReceiverEntry {
                    caps: caps.clone(),
                    node_id: snapshot.node_id.clone(),
                    connected: true,
                    hardware_failed: false,
                    status: None,
                    assignment: None,
                    shared_assignments: Vec::new(),
                    cover: None,
                    hold_id: None,
                    free_sweep: None,
                    visited: (String::new(), 0),
                    last_cycle: None,
                    cell_overhead_ms: None,
                    last_change: None,
                    last_reconcile: None,
                    last_reoptimized: None,
                    survey_gain_capped_cells: Vec::new(),
                    last_error: None,
                });
            if caps.survey_revision < entry.caps.survey_revision {
                caps.survey_revision = entry.caps.survey_revision;
                caps.survey_overload_cells = entry.caps.survey_overload_cells.clone();
                caps.freq_gain_table = entry.caps.freq_gain_table.clone();
            } else {
                let (capped, overloaded) =
                    caps.survey_overload_cells.iter().cloned().partition(|c| {
                        caps.freq_merit_table.iter().any(|m| {
                            m.sample_count > 0 && m.start_hz == c.start_hz && m.end_hz == c.end_hz
                        })
                    });
                caps.survey_overload_cells = overloaded;
                entry.survey_gain_capped_cells = capped;
            }
            entry.caps = caps.clone();
            if caps.lat == 0.0
                && caps.lon == 0.0
                && let Some((lat, lon)) = inner.merit.inferred_site(&caps.receiver_id)
            {
                (entry.caps.lat, entry.caps.lon) = (lat, lon);
            }
            entry.node_id = snapshot.node_id.clone();
            entry.connected = true;
            if force_reconcile {
                entry.last_reconcile = None;
            }
            inner.merit.fold_survey(
                &caps.receiver_id,
                &caps.site_tag,
                caps.survey_revision,
                &caps.freq_merit_table,
                Utc::now(),
            );
            entry.caps.freq_merit_table = inner.merit.freq_merit_pb(&caps.receiver_id);
        }
        let mut faulted_holds: Vec<String> = Vec::new();
        let mut faulted_watches: HashSet<Uuid> = HashSet::new();
        let mut faulted_ids: HashSet<String> = HashSet::new();
        for status in &snapshot.statuses {
            if ignored.contains(&status.receiver_id) {
                continue;
            }
            if let Some(r) = inner.receivers.get_mut(&status.receiver_id)
                && r.node_id == snapshot.node_id
            {
                r.hardware_failed = status.hardware_failed;
                r.hold_id = (!status.hold_id.is_empty()).then(|| status.hold_id.clone());
                if r.expected_allocation_id() == status.active_allocation_id {
                    r.last_error = None;
                }
                if r.hardware_failed {
                    r.cover = None;
                    r.free_sweep = None;
                    if let Some(a) = r.assignment.take() {
                        faulted_watches.insert(a.watch_id);
                    }
                    if let Some(hold) = r.hold_id.take() {
                        faulted_holds.push(hold);
                    }
                    faulted_ids.insert(status.receiver_id.clone());
                }
                r.status = Some(status.clone());
                Self::sync_local_window(r, status);
                Self::observe_sweep_progress(r, &mut inner.activity);
            }
        }
        if !faulted_ids.is_empty() {
            for floats in inner.covers.values_mut() {
                floats.retain(|f| !faulted_ids.contains(f));
            }
            inner.covers.retain(|_, floats| !floats.is_empty());
        }
        for hold in faulted_holds {
            out.extend(self.revoke_cover(inner, &hold));
        }
        for wid in faulted_watches {
            if let Some(ws) = inner.watches.get_mut(&wid) {
                ws.plan.status = PlanStatus::Degraded;
            }
        }
        let ids: Vec<String> = snapshot
            .receivers
            .iter()
            .filter(|r| !ignored.contains(&r.receiver_id))
            .map(|r| r.receiver_id.clone())
            .collect();
        for id in ids {
            out.extend(self.resend_stale_cover(inner, &id));
            out.extend(self.reconcile_receiver(inner, &id, force_reconcile));
        }
    }

    pub fn connect_node(
        &self,
        snapshot: &pb::ReceiverSnapshot,
        tx: CommandTx,
    ) -> (Uuid, Vec<Outbound>) {
        let conn_id = sparks_proto::new_uuid_v7();
        let now = Utc::now();
        let mut out = Vec::new();
        {
            let mut inner = self.write();
            inner.nodes.insert(
                snapshot.node_id.clone(),
                NodeEntry {
                    site_tag: node_site_tag(snapshot),
                    conn_id,
                    tx: Some(tx),
                    connected_at: now,
                    last_seen: now,
                    spool_evictions: snapshot.spool_evictions,
                },
            );
            self.apply_snapshot(&mut inner, snapshot, true, &mut out);
        }
        out.extend(self.rebalance());
        (conn_id, out)
    }

    /// Refreshes receivers from an in-session snapshot without rotating `conn_id`, so a later
    /// `disconnect_node(&node_id, conn_id)` always matches and triggers failover.
    pub fn refresh_node(&self, snapshot: &pb::ReceiverSnapshot, conn_id: Uuid) -> Vec<Outbound> {
        let mut out = Vec::new();
        {
            let mut inner = self.write();
            let Some(node) = inner.nodes.get_mut(&snapshot.node_id) else {
                return out;
            };
            if node.conn_id != conn_id {
                return out;
            }
            node.site_tag = node_site_tag(snapshot);
            node.last_seen = Utc::now();
            node.spool_evictions = snapshot.spool_evictions;
            self.apply_snapshot(&mut inner, snapshot, false, &mut out);
        }
        out.extend(self.rebalance());
        out
    }

    pub fn disconnect_node(&self, node_id: &str, conn_id: Uuid) -> Vec<Outbound> {
        let mut out = Vec::new();
        {
            let mut inner = self.write();
            let matches = inner
                .nodes
                .get(node_id)
                .is_some_and(|n| n.conn_id == conn_id);
            if !matches {
                return out;
            }
            if let Some(node) = inner.nodes.get_mut(node_id) {
                node.tx = None;
                node.last_seen = Utc::now();
            }
            let mut gone: HashSet<String> = HashSet::new();
            let mut orphaned_holds: Vec<String> = Vec::new();
            let mut dropped_watches: HashSet<Uuid> = HashSet::new();
            for r in inner.receivers.values_mut() {
                if r.node_id == node_id {
                    r.connected = false;
                    r.cover = None;
                    r.free_sweep = None;
                    if let Some(a) = r.assignment.take() {
                        dropped_watches.insert(a.watch_id);
                    }
                    gone.insert(r.caps.receiver_id.clone());
                    if let Some(hold) = r.hold_id.take() {
                        orphaned_holds.push(hold);
                    }
                }
            }
            for wid in dropped_watches {
                if let Some(ws) = inner.watches.get_mut(&wid) {
                    ws.plan.status = PlanStatus::Degraded;
                }
            }
            for floats in inner.covers.values_mut() {
                floats.retain(|f| !gone.contains(f));
            }
            inner.covers.retain(|_, floats| !floats.is_empty());
            for hold in orphaned_holds {
                out.extend(self.revoke_cover(&mut inner, &hold));
            }
        }
        out.extend(self.rebalance());
        out
    }

    fn node_tx(inner: &FleetInner, node_id: &str) -> Option<CommandTx> {
        inner.nodes.get(node_id).and_then(|n| n.tx.clone())
    }

    fn apply_command(
        &self,
        inner: &mut FleetInner,
        receiver_id: &str,
        alloc: pb::AllocationSpec,
    ) -> Option<Outbound> {
        let node_id = inner.receivers.get(receiver_id)?.node_id.clone();
        let tx = Self::node_tx(inner, &node_id)?;
        let cmd_id = command_id();
        inner.record_command(&cmd_id, receiver_id, true);
        Some(Outbound {
            node_id,
            tx,
            command: pb::ControlCommand {
                command_id: cmd_id,
                payload: Some(pb::control_command::Payload::ApplyAllocation(
                    pb::ApplyAllocation {
                        expected_generation: alloc.receiver_generation,
                        allocation: Some(alloc),
                    },
                )),
            },
        })
    }

    fn release_command(
        &self,
        inner: &mut FleetInner,
        receiver_id: &str,
        allocation_id: &str,
    ) -> Option<Outbound> {
        let (node_id, expected_generation) = {
            let r = inner.receivers.get(receiver_id)?;
            (r.node_id.clone(), r.generation())
        };
        let tx = Self::node_tx(inner, &node_id)?;
        let cmd_id = command_id();
        inner.record_command(&cmd_id, receiver_id, true);
        Some(Outbound {
            node_id,
            tx,
            command: pb::ControlCommand {
                command_id: cmd_id,
                payload: Some(pb::control_command::Payload::ReleaseAllocation(
                    pb::ReleaseAllocation {
                        receiver_id: receiver_id.to_string(),
                        allocation_id: allocation_id.to_string(),
                        expected_generation,
                    },
                )),
            },
        })
    }

    fn tap_spec(watch_id: Uuid, i: usize, t: &Target) -> pb::TapSpec {
        pb::TapSpec {
            tap_id: format!("{watch_id}:{i}"),
            watch_id: watch_id.to_string(),
            freq_hz: t.freq_hz,
            bw_hz: t.bw_hz,
            mode: t.mode.to_pb() as i32,
            label: t.label.clone(),
            dynamic_energy: t.dynamic_energy,
            subband_start_hz: if t.dynamic_energy {
                t.lo().max(0) as u64
            } else {
                0
            },
            subband_end_hz: if t.dynamic_energy {
                t.hi().max(0) as u64
            } else {
                0
            },
            squelch_snr_db: 7.0,
            pre_roll_ms: 500,
            hang_time_ms: 1_200,
        }
    }

    /// Taps of `watch_id`'s targets in `window`, plus those of any co-habiting shared watch whose
    /// window is this exact span.
    fn window_taps(
        inner: &FleetInner,
        r: &ReceiverEntry,
        watch_id: Uuid,
        window: &WindowAlloc,
    ) -> Vec<pb::TapSpec> {
        let mut taps: Vec<pb::TapSpec> = inner
            .watches
            .get(&watch_id)
            .map(|ws| {
                window
                    .targets
                    .iter()
                    .filter_map(|&i| ws.watch.spec.targets.get(i).map(|t| (i, t)))
                    .map(|(i, t)| Self::tap_spec(watch_id, i, t))
                    .collect()
            })
            .unwrap_or_default();
        for shared in &r.shared_assignments {
            let Some(sws) = inner.watches.get(&shared.watch_id) else {
                continue;
            };
            let Some(sw) = shared.windows.first() else {
                continue;
            };
            if sw.center_freq_hz != window.center_freq_hz
                || sw.sample_rate_hz != window.sample_rate_hz
            {
                continue;
            }
            taps.extend(sw.targets.iter().filter_map(|&i| {
                sws.watch
                    .spec
                    .targets
                    .get(i)
                    .map(|t| Self::tap_spec(shared.watch_id, i, t))
            }));
        }
        taps
    }

    fn build_allocation(
        &self,
        inner: &FleetInner,
        receiver_id: &str,
        window: &WindowAlloc,
        lease: Lease<'_>,
    ) -> Option<pb::AllocationSpec> {
        let Lease {
            watch_id,
            priority,
            allocation_id,
            hold_id,
        } = lease;
        let r = inner.receivers.get(receiver_id)?;
        let ws = inner.watches.get(&watch_id)?;
        let band = window_band(
            ws.watch.spec.band.as_deref(),
            window,
            &ws.watch.spec.targets,
        );
        let taps = Self::window_taps(inner, r, watch_id, window);
        // A receiver that steps locally gets every window as a sweep cell with its own taps:
        // survey cells for wide sweeps, full hop dwells otherwise. Core never hops it.
        let sweep_cells = r
            .assignment
            .as_ref()
            .filter(|a| a.watch_id == watch_id && a.windows.len() > 1 && r.caps.steps_locally)
            .map(|a| {
                let dwell_ms = if a.windows.len() > 8 {
                    crate::activity::FAST_SWEEP_DWELL_MS
                } else {
                    u32::try_from(self.timing.hop_dwell.as_millis()).unwrap_or(u32::MAX)
                };
                a.windows
                    .iter()
                    .map(|w| {
                        let cell_band =
                            window_band(ws.watch.spec.band.as_deref(), w, &ws.watch.spec.targets);
                        pb::SweepCellSpec {
                            center_freq_hz: w.center_freq_hz,
                            sample_rate_hz: w.sample_rate_hz,
                            fixed_gain_db: fixed_gain_for_freq(
                                &r.caps,
                                w.center_freq_hz,
                                &cell_band,
                            ),
                            dwell_ms,
                            band: cell_band,
                            taps: Self::window_taps(inner, r, watch_id, w),
                            birdie_masks: masks_in_span(
                                &inner.birdie_masks,
                                receiver_id,
                                w.center_freq_hz,
                                w.sample_rate_hz,
                            ),
                        }
                    })
                    .collect()
            })
            .unwrap_or_default();
        Some(pb::AllocationSpec {
            allocation_id: allocation_id.to_string(),
            receiver_id: receiver_id.to_string(),
            receiver_generation: r.generation(),
            center_freq_hz: window.center_freq_hz,
            sample_rate_hz: window.sample_rate_hz,
            fixed_gain_db: fixed_gain_for_freq(&r.caps, window.center_freq_hz, &band),
            priority: priority.to_pb() as i32,
            offline_deadline_unix_ms: offline_deadline_ms(priority, hold_id.is_some()),
            hold_id: hold_id.unwrap_or_default().to_string(),
            taps,
            band,
            birdie_masks: masks_in_span(
                &inner.birdie_masks,
                receiver_id,
                window.center_freq_hz,
                window.sample_rate_hz,
            ),
            sweep_cells,
        })
    }

    /// Replaces the fleet's birdie masks (`receiver_id -> masks`) and re-dispatches the current
    /// allocation, under a fresh allocation id, to every assigned receiver whose in-span mask
    /// set changed. A receiver that steps locally holds every window's masks at once. A receiver
    /// on a hold or cover gets the new allocation id now and the allocation when it ends.
    pub fn set_birdie_masks(&self, masks: HashMap<String, Vec<pb::BirdieMask>>) -> Vec<Outbound> {
        let mut inner = self.write();
        let now = Instant::now();
        let masks_of = |inner: &FleetInner, id: &str| -> Option<Vec<Vec<pb::BirdieMask>>> {
            let r = inner.receivers.get(id)?;
            if !r.is_available() {
                return None;
            }
            let a = r.assignment.as_ref()?;
            let windows = if r.caps.steps_locally && a.windows.len() > 1 {
                &a.windows[..]
            } else {
                std::slice::from_ref(a.windows.get(a.current)?)
            };
            Some(
                windows
                    .iter()
                    .map(|w| {
                        masks_in_span(&inner.birdie_masks, id, w.center_freq_hz, w.sample_rate_hz)
                    })
                    .collect(),
            )
        };
        let ids: Vec<String> = inner.receivers.keys().cloned().collect();
        let before: HashMap<String, Vec<Vec<pb::BirdieMask>>> = ids
            .iter()
            .filter_map(|id| Some((id.clone(), masks_of(&inner, id)?)))
            .collect();
        inner.birdie_masks = masks;
        let mut out = Vec::new();
        for (id, old) in before {
            if masks_of(&inner, &id).is_none_or(|new| new == old) {
                continue;
            }
            let Some(r) = inner.receivers.get_mut(&id) else {
                continue;
            };
            if let Some(a) = r.assignment.as_mut() {
                a.allocation_id = command_id();
            }
            if r.cover.is_some() || r.hold_id.is_some() {
                r.last_reconcile = None;
                continue;
            }
            r.last_reconcile = Some(now);
            out.extend(self.current_apply(&mut inner, &id));
        }
        out
    }

    fn current_apply(&self, inner: &mut FleetInner, receiver_id: &str) -> Option<Outbound> {
        let alloc = {
            let r = inner.receivers.get(receiver_id)?;
            let a = r.assignment.as_ref()?;
            let window = a.windows.get(a.current)?;
            let lease = Lease {
                watch_id: a.watch_id,
                priority: a.priority,
                allocation_id: &a.allocation_id,
                hold_id: None,
            };
            self.build_allocation(inner, receiver_id, window, lease)?
        };
        self.apply_command(inner, receiver_id, alloc)
    }

    fn sync_local_window(r: &mut ReceiverEntry, status: &pb::ReceiverStatus) {
        if r.caps.steps_locally
            && let Some(a) = r.assignment.as_mut()
            && a.allocation_id == status.active_allocation_id
            && let Some(idx) = a
                .windows
                .iter()
                .position(|w| w.center_freq_hz == status.center_freq_hz)
        {
            a.current = idx;
        }
    }

    fn reconcile_receiver(
        &self,
        inner: &mut FleetInner,
        receiver_id: &str,
        force: bool,
    ) -> Vec<Outbound> {
        let now = Instant::now();
        let Some(r) = inner.receivers.get(receiver_id) else {
            return Vec::new();
        };
        let active = r
            .status
            .as_ref()
            .map(|s| s.active_allocation_id.clone())
            .unwrap_or_default();
        // A cover that finished revoking while its initial ApplyAllocation was still in flight
        // can leave the node holding an obsolete cover hold_id. Allow reconciliation to overwrite
        // it with the receiver's own assignment (a self-hold has active == a.allocation_id, and
        // a cue has r.assignment.is_none()).
        let orphaned_cover_hold = r.hold_id.as_deref().is_some_and(|hid| {
            r.cover.is_none()
                && !inner.covers.contains_key(hid)
                && r.assignment
                    .as_ref()
                    .is_some_and(|a| a.allocation_id != active)
        });
        if !r.is_available() || r.cover.is_some() || (r.hold_id.is_some() && !orphaned_cover_hold) {
            return Vec::new();
        }
        if !force
            && r.last_reconcile
                .is_some_and(|t| now.duration_since(t) < RECONCILE_BACKOFF)
        {
            return Vec::new();
        }
        let out = match (&r.assignment, &r.free_sweep) {
            (Some(a), _) if a.allocation_id != active => self.current_apply(inner, receiver_id),
            (None, Some(f)) if f.allocation_id == active => None,
            (None, _) if !active.is_empty() => {
                if let Some(r) = inner.receivers.get_mut(receiver_id) {
                    r.free_sweep = None;
                }
                self.release_command(inner, receiver_id, &active)
            }
            (None, Some(_)) => {
                if let Some(r) = inner.receivers.get_mut(receiver_id) {
                    r.free_sweep = None;
                }
                None
            }
            _ => None,
        };
        if out.is_some()
            && let Some(r) = inner.receivers.get_mut(receiver_id)
        {
            r.last_reconcile = Some(now);
        }
        out.into_iter().collect()
    }

    fn conn_is_current(inner: &FleetInner, node_id: &str, conn_id: Option<Uuid>) -> bool {
        match conn_id {
            None => true,
            Some(cid) => inner.nodes.get(node_id).is_some_and(|n| n.conn_id == cid),
        }
    }

    pub fn apply_status(&self, node_id: &str, status: pb::ReceiverStatus) -> Vec<Outbound> {
        self.apply_status_for_conn(node_id, None, status)
    }

    pub fn apply_status_for_conn(
        &self,
        node_id: &str,
        conn_id: Option<Uuid>,
        status: pb::ReceiverStatus,
    ) -> Vec<Outbound> {
        let mut out = Vec::new();
        let needs_rebalance = {
            let mut guard = self.write();
            let inner = &mut *guard;
            if !Self::conn_is_current(inner, node_id, conn_id) {
                return Vec::new();
            }
            if let Some(node) = inner.nodes.get_mut(node_id) {
                node.last_seen = Utc::now();
            }
            let id = status.receiver_id.clone();
            let Some(r) = inner.receivers.get_mut(&id) else {
                return Vec::new();
            };
            if r.node_id != node_id {
                return Vec::new();
            }
            if r.status
                .as_ref()
                .is_some_and(|s| s.receiver_generation > status.receiver_generation)
            {
                return Vec::new();
            }
            let prev_failed = r.hardware_failed;
            let failed = status.hardware_failed;
            r.hardware_failed = failed;
            r.hold_id = (!status.hold_id.is_empty()).then(|| status.hold_id.clone());
            if r.expected_allocation_id() == status.active_allocation_id {
                r.last_error = None;
            }
            let mut orphaned_hold = None;
            let mut dropped_watch = None;
            if failed {
                r.cover = None;
                r.free_sweep = None;
                if let Some(a) = r.assignment.take() {
                    dropped_watch = Some(a.watch_id);
                }
                if let Some(hold) = r.hold_id.take() {
                    orphaned_hold = Some(hold);
                }
            }
            Self::sync_local_window(r, &status);
            r.status = Some(status);
            Self::observe_sweep_progress(r, &mut inner.activity);
            if failed {
                for floats in inner.covers.values_mut() {
                    floats.retain(|f| f != &id);
                }
                inner.covers.retain(|_, floats| !floats.is_empty());
            }
            if let Some(wid) = dropped_watch
                && let Some(ws) = inner.watches.get_mut(&wid)
            {
                ws.plan.status = PlanStatus::Degraded;
            }
            if let Some(hold) = orphaned_hold {
                out.extend(self.revoke_cover(inner, &hold));
            }
            if prev_failed != failed {
                tracing::warn!(
                    %node_id,
                    receiver_id = %id,
                    hardware_failed = failed,
                    "receiver hardware availability changed; triggering rebalance"
                );
                true
            } else {
                out.extend(self.resend_stale_cover(inner, &id));
                out.extend(self.reconcile_receiver(inner, &id, false));
                false
            }
        };
        if needs_rebalance {
            out.extend(self.rebalance());
        }
        out
    }

    pub fn apply_command_result(
        &self,
        node_id: &str,
        result: &pb::CommandResult,
    ) -> Option<CaptureCommandOutcome> {
        self.apply_command_result_for_conn(node_id, None, result)
    }

    /// Returns the capture outcome when the acknowledged command was a CaptureRequest so the
    /// caller can persist the grant's lifecycle.
    pub fn apply_command_result_for_conn(
        &self,
        node_id: &str,
        conn_id: Option<Uuid>,
        result: &pb::CommandResult,
    ) -> Option<CaptureCommandOutcome> {
        let mut inner = self.write();
        if !Self::conn_is_current(&inner, node_id, conn_id) {
            return None;
        }
        let pending = inner.pending_commands.remove(&result.command_id);
        let capture = pending
            .as_ref()
            .and_then(|p| p.capture_id.clone())
            .map(|capture_id| CaptureCommandOutcome {
                capture_id,
                accepted: result.accepted,
                error: result.error.clone(),
            });
        if result.accepted {
            if let Some(p) = pending
                && p.is_allocation
                && let Some(r) = inner.receivers.get_mut(&p.receiver_id)
                && r.node_id == node_id
            {
                r.last_error = None;
                if result.receiver_generation > 0
                    && let Some(s) = r.status.as_mut()
                    && s.receiver_generation < result.receiver_generation
                {
                    s.receiver_generation = result.receiver_generation;
                }
            }
            return capture;
        }
        tracing::warn!(
            node_id,
            receiver_id = pending
                .as_ref()
                .map(|p| p.receiver_id.as_str())
                .unwrap_or("unknown"),
            command_id = %result.command_id,
            error = %result.error,
            "node rejected command"
        );
        if let Some(p) = pending
            && let Some(r) = inner.receivers.get_mut(&p.receiver_id)
            && r.node_id == node_id
        {
            r.last_error = Some(result.error.clone());
        }
        capture
    }

    pub fn receivers_view(&self) -> Vec<ReceiverView> {
        let inner = self.read();
        Self::views(&inner)
    }

    fn views(inner: &FleetInner) -> Vec<ReceiverView> {
        let mut v: Vec<ReceiverView> = inner
            .receivers
            .values()
            .map(|r| ReceiverView {
                caps: r.caps.clone(),
                connected: r.is_available(),
                generation: r.generation(),
                busy: r
                    .cover
                    .as_ref()
                    .map(|c| (c.watch_id, c.priority))
                    .or_else(|| r.assignment.as_ref().map(|a| (a.watch_id, a.priority)))
                    .map(|(watch_id, priority)| BusyInfo {
                        watch_id,
                        priority,
                        top_priority: r.top_priority().map_or(priority, |top| top.max(priority)),
                    }),
                on_hold: r.hold_id.is_some(),
                active_window: if r.cover.is_none() && r.hold_id.is_none() {
                    r.assignment
                        .as_ref()
                        .filter(|a| a.windows.len() == 1)
                        .and_then(|a| a.windows.first())
                        .map(|w| (w.center_freq_hz, w.sample_rate_hz))
                } else {
                    None
                },
            })
            .collect();
        let specialization = |r: &ReceiverView| {
            if r.caps.supported_bands.is_empty() {
                usize::MAX
            } else {
                r.caps.supported_bands.len()
            }
        };
        v.sort_by(|a, b| {
            specialization(a)
                .cmp(&specialization(b))
                .then_with(|| a.caps.receiver_id.cmp(&b.caps.receiver_id))
        });
        v
    }

    pub fn plan_watch(&self, watch: &Watch) -> CoveragePlan {
        let inner = self.read();
        Self::plan_with(&inner, watch, watch.spec.on_contention, &self.policy)
    }

    fn plan_with(
        inner: &FleetInner,
        watch: &Watch,
        policy: ContentionPolicy,
        band_policy: &BandPolicy,
    ) -> CoveragePlan {
        Self::plan_in(inner, Self::views(inner), watch, policy, band_policy)
    }

    fn plan_in(
        inner: &FleetInner,
        views: Vec<ReceiverView>,
        watch: &Watch,
        policy: ContentionPolicy,
        band_policy: &BandPolicy,
    ) -> CoveragePlan {
        let reserved = Self::fair_share_with(inner, &views, Some(watch), band_policy);
        let req = PlanRequest {
            watch_id: watch.id,
            priority: watch.priority,
            band: watch.spec.band.as_deref(),
            site_tag: watch.spec.site_tag.as_deref(),
            targets: &watch.spec.targets,
            on_contention: policy,
        };
        let reserved = views
            .iter()
            .map(|v| reserved.get(&v.caps.receiver_id).copied())
            .collect();
        Planner::new(&req, &views, band_policy, reserved).plan()
    }

    /// Plans `watch` around its receivers frozen on a hold: each keeps its windows as tuned, and
    /// the targets none of them tunes are planned on the rest of the fleet.
    fn plan_around_holds(
        inner: &FleetInner,
        watch: &Watch,
        frozen: &[(String, Vec<WindowAlloc>)],
        policy: ContentionPolicy,
        band_policy: &BandPolicy,
    ) -> CoveragePlan {
        let targets = &watch.spec.targets;
        let mut windows: Vec<PlannedWindow> = Vec::new();
        for (rid, allocs) in frozen {
            let shared_with = inner
                .receivers
                .get(rid)
                .and_then(|r| r.assignment.as_ref())
                .filter(|a| a.watch_id != watch.id)
                .map(|a| a.watch_id);
            let dwell = 1.0 / allocs.len().max(1) as f64;
            windows.extend(allocs.iter().map(|w| {
                PlannedWindow {
                    receiver_id: rid.clone(),
                    center_freq_hz: w.center_freq_hz,
                    sample_rate_hz: w.sample_rate_hz,
                    targets: w.targets.clone(),
                    target_labels: w
                        .targets
                        .iter()
                        .filter_map(|&i| targets.get(i).map(|t| t.label.clone()))
                        .collect(),
                    dwell_fraction: dwell,
                    preempts_watch_id: None,
                    shared_with_watch_id: shared_with,
                }
            }));
        }
        let tuned: HashSet<usize> = windows
            .iter()
            .flat_map(|w| w.targets.iter().copied())
            .collect();
        let rest: Vec<usize> = (0..targets.len()).filter(|i| !tuned.contains(i)).collect();
        let (mut exact, mut uncovered, mut contention) = (true, Vec::new(), None);
        if !rest.is_empty() {
            let mut sub = watch.clone();
            sub.spec.targets = rest.iter().map(|&i| targets[i].clone()).collect();
            let mut views = Self::views(inner);
            for v in &mut views {
                if frozen.iter().any(|(rid, _)| *rid == v.caps.receiver_id) {
                    v.connected = false;
                }
            }
            let plan = Self::plan_in(inner, views, &sub, policy, band_policy);
            exact = plan.report.exact;
            uncovered = plan.report.uncovered_targets;
            contention = plan.contention;
            windows.extend(plan.windows.into_iter().map(|mut w| {
                w.targets = w.targets.iter().map(|&i| rest[i]).collect();
                w
            }));
        }
        let report = coverage_report(targets.len(), &windows, exact, uncovered);
        CoveragePlan {
            status: if report.continuous_pct >= 100.0 - 1e-9 && report.uncovered_targets.is_empty()
            {
                PlanStatus::Ok
            } else {
                PlanStatus::Degraded
            },
            windows,
            report,
            contention,
        }
    }

    /// Fair-share receivers of the active watches, with `extra` planned as if active.
    fn fair_share_with(
        inner: &FleetInner,
        views: &[ReceiverView],
        extra: Option<&Watch>,
        band_policy: &BandPolicy,
    ) -> HashMap<String, Claimant> {
        let mut watches: Vec<&Watch> = inner
            .watches
            .values()
            .map(|w| &w.watch)
            .filter(|w| w.status == WatchStatus::Active && extra.is_none_or(|x| x.id != w.id))
            .collect();
        watches.extend(extra);
        fair_share(views, &watches, band_policy, inner.merit_pass)
    }

    fn release_watch_receivers(
        &self,
        inner: &mut FleetInner,
        watch_id: Uuid,
        keep: &HashSet<String>,
    ) -> Vec<Outbound> {
        let ids: Vec<String> = inner
            .receivers
            .iter()
            .filter(|(id, r)| {
                (r.assignment
                    .as_ref()
                    .is_some_and(|a| a.watch_id == watch_id)
                    || r.shared_assignments.iter().any(|a| a.watch_id == watch_id))
                    && !keep.contains(*id)
            })
            .map(|(id, _)| id.clone())
            .collect();
        let mut out = Vec::new();
        for id in ids {
            let mut needs_reapply = false;
            let mut release_alloc = None;
            if let Some(r) = inner.receivers.get_mut(&id) {
                let before_shared = r.shared_assignments.len();
                r.shared_assignments.retain(|a| a.watch_id != watch_id);
                if r.shared_assignments.len() != before_shared && r.assignment.is_some() {
                    needs_reapply = true;
                }
                if r.assignment
                    .as_ref()
                    .is_some_and(|a| a.watch_id == watch_id)
                {
                    let old = r.assignment.take();
                    if !r.shared_assignments.is_empty() {
                        // Promote the first co-habiting watch so the receiver keeps running seamlessly.
                        let mut promoted = r.shared_assignments.remove(0);
                        promoted.allocation_id = command_id();
                        r.assignment = Some(promoted);
                        needs_reapply = true;
                    } else {
                        release_alloc = old.map(|a| a.allocation_id);
                        needs_reapply = false;
                    }
                }
            }
            if needs_reapply {
                if let Some(r) = inner.receivers.get_mut(&id)
                    && let Some(a) = r.assignment.as_mut()
                {
                    a.allocation_id = command_id();
                }
                out.extend(self.current_apply(inner, &id));
            } else if let Some(alloc_id) = release_alloc
                && inner.receivers.get(&id).is_some_and(|r| r.cover.is_none())
            {
                out.extend(self.release_command(inner, &id, &alloc_id));
            }
        }
        out
    }

    /// Installs `plan` for an active watch and stores the part of it the watch acquired.
    fn install_plan(
        &self,
        inner: &mut FleetInner,
        watch_id: Uuid,
        plan: CoveragePlan,
    ) -> Vec<Outbound> {
        let mut out = Vec::new();
        let Some(priority) = inner.watches.get(&watch_id).map(|w| w.watch.priority) else {
            return out;
        };
        let mut grouped: HashMap<String, Vec<WindowAlloc>> = HashMap::new();
        let mut may_preempt: HashMap<String, HashSet<Uuid>> = HashMap::new();
        let mut shared_rids: HashSet<String> = HashSet::new();
        for w in &plan.windows {
            if let Some(victim) = w.preempts_watch_id {
                may_preempt
                    .entry(w.receiver_id.clone())
                    .or_default()
                    .insert(victim);
            }
            if w.shared_with_watch_id.is_some() {
                shared_rids.insert(w.receiver_id.clone());
            }
            grouped
                .entry(w.receiver_id.clone())
                .or_default()
                .push(WindowAlloc {
                    center_freq_hz: w.center_freq_hz,
                    sample_rate_hz: w.sample_rate_hz,
                    targets: w.targets.clone(),
                });
        }
        // Never displace another watch from a receiver on an active hold, and otherwise only when
        // the plan declared a preemption of a strictly lower-priority holder, a reclaim of this
        // watch's fair-share receiver from an equal-priority holder, or a valid same-window
        // multi-watch share.
        let fair = Self::fair_share_with(inner, &Self::views(inner), None, &self.policy);
        let blocked: Vec<String> = grouped
            .keys()
            .filter(|rid| {
                !shared_rids.contains(*rid)
                    && inner.receivers.get(*rid).is_some_and(|r| {
                        r.assignment.as_ref().is_some_and(|a| {
                            let top = r.top_priority().unwrap_or(a.priority);
                            let reclaim = top == priority
                                && fair.get(*rid).is_some_and(|c| c.is_watch(watch_id));
                            a.watch_id != watch_id
                                && (r.hold_id.is_some()
                                    || !((top < priority || reclaim)
                                        && may_preempt
                                            .get(*rid)
                                            .is_some_and(|v| v.contains(&a.watch_id))))
                        })
                    })
            })
            .cloned()
            .collect();
        for rid in &blocked {
            tracing::warn!(%watch_id, receiver_id = %rid, "refusing to displace a peer watch without a valid preemption");
            grouped.remove(rid);
        }
        if let Some(ws) = inner.watches.get_mut(&watch_id) {
            let blocked: HashSet<String> = blocked.into_iter().collect();
            ws.plan = without_receivers(
                plan,
                &ws.watch.spec.targets,
                &blocked,
                "receiver kept by an equal/higher-priority watch",
            );
        }
        let keep: HashSet<String> = grouped.keys().cloned().collect();
        out.extend(self.release_watch_receivers(inner, watch_id, &keep));
        let mut preempted: HashSet<Uuid> = HashSet::new();
        let mut ids: Vec<String> = grouped.keys().cloned().collect();
        ids.sort();
        for id in ids {
            let windows = grouped.remove(&id).unwrap_or_default();
            let Some(r) = inner.receivers.get_mut(&id) else {
                continue;
            };
            if shared_rids.contains(&id)
                && r.assignment
                    .as_ref()
                    .is_some_and(|a| a.watch_id != watch_id)
            {
                if r.shared_assignments
                    .iter()
                    .any(|a| same_allocation(a, watch_id, priority, &windows))
                {
                    continue;
                }
                r.shared_assignments.retain(|a| a.watch_id != watch_id);
                r.shared_assignments.push(Assignment {
                    watch_id,
                    priority,
                    windows,
                    current: 0,
                    allocation_id: command_id(),
                    dwell_started: Instant::now(),
                });
                if let Some(a) = r.assignment.as_mut() {
                    a.allocation_id = command_id();
                }
                r.last_change = Some(Instant::now());
                r.last_reconcile = Some(Instant::now());
                if r.cover.is_none() && r.hold_id.is_none() {
                    out.extend(self.current_apply(inner, &id));
                }
                continue;
            }
            let unchanged = r
                .assignment
                .as_ref()
                .is_some_and(|a| same_allocation(a, watch_id, priority, &windows));
            if unchanged {
                continue;
            }
            if let Some(prev) = &r.assignment
                && prev.watch_id != watch_id
            {
                preempted.insert(prev.watch_id);
                r.shared_assignments.clear();
            }
            r.free_sweep = None;
            r.assignment = Some(Assignment {
                watch_id,
                priority,
                windows,
                current: 0,
                allocation_id: command_id(),
                dwell_started: Instant::now(),
            });
            r.last_change = Some(Instant::now());
            r.last_reconcile = Some(Instant::now());
            if r.cover.is_none() && r.hold_id.is_none() {
                out.extend(self.current_apply(inner, &id));
            }
        }
        for victim in preempted {
            if let Some(ws) = inner.watches.get_mut(&victim) {
                ws.plan.status = PlanStatus::Degraded;
            }
        }
        out
    }

    /// Installs `watch`, re-planning under the fleet write lock: `plan` was computed before the
    /// caller awaited Postgres, and receivers may have connected, failed or been claimed since.
    pub fn activate_watch(&self, watch: Watch, plan: CoveragePlan) -> Vec<Outbound> {
        let mut out = Vec::new();
        {
            let mut inner = self.write();
            let id = watch.id;
            let fresh = Self::plan_with(&inner, &watch, watch.spec.on_contention, &self.policy);
            let plan = if fresh.windows == plan.windows && fresh.status == plan.status {
                plan
            } else {
                tracing::info!(watch_id = %id, "fleet changed while activating watch; re-planned");
                fresh
            };
            let install = !matches!(
                plan.status,
                PlanStatus::Contention | PlanStatus::Unsatisfiable
            );
            inner.watches.insert(
                id,
                WatchState {
                    watch,
                    plan: plan.clone(),
                },
            );
            if install {
                out.extend(self.install_plan(&mut inner, id, plan));
            }
        }
        out.extend(self.rebalance());
        out
    }

    pub fn restore_watch(&self, watch: Watch) {
        let mut inner = self.write();
        let id = watch.id;
        inner.watches.insert(
            id,
            WatchState {
                watch,
                plan: CoveragePlan::empty(PlanStatus::Degraded),
            },
        );
    }

    pub fn deactivate_watch(&self, watch_id: Uuid, status: WatchStatus) -> Vec<Outbound> {
        let mut out = Vec::new();
        {
            let mut inner = self.write();
            out.extend(self.release_watch_receivers(&mut inner, watch_id, &HashSet::new()));
            let holds: Vec<String> = inner
                .receivers
                .values()
                .filter_map(|r| {
                    r.cover
                        .as_ref()
                        .filter(|c| c.watch_id == watch_id)
                        .map(|c| c.hold_id.clone())
                })
                .collect();
            for hold in holds {
                out.extend(self.revoke_cover(&mut inner, &hold));
            }
            if status == WatchStatus::Stopped {
                inner.watches.remove(&watch_id);
            } else if let Some(ws) = inner.watches.get_mut(&watch_id) {
                ws.watch.status = status;
                ws.plan = CoveragePlan::empty(PlanStatus::Degraded);
            }
        }
        out.extend(self.rebalance());
        out
    }

    /// Re-plans an active watch and returns the plan it holds once the fleet has rebalanced.
    pub fn update_watch(&self, watch: Watch) -> (CoveragePlan, Vec<Outbound>) {
        let mut out = Vec::new();
        let id = watch.id;
        {
            let mut inner = self.write();
            let plan = Self::plan_with(&inner, &watch, watch.spec.on_contention, &self.policy);
            let install = !matches!(
                plan.status,
                PlanStatus::Contention | PlanStatus::Unsatisfiable
            );
            inner.watches.insert(
                id,
                WatchState {
                    watch,
                    plan: plan.clone(),
                },
            );
            if install {
                out.extend(self.install_plan(&mut inner, id, plan));
            } else {
                out.extend(self.release_watch_receivers(&mut inner, id, &HashSet::new()));
            }
        }
        out.extend(self.rebalance());
        let plan = self
            .watch(id)
            .map(|w| w.plan)
            .unwrap_or_else(|| CoveragePlan::empty(PlanStatus::Degraded));
        (plan, out)
    }

    fn plan_merit_and_virtual(
        inner: &FleetInner,
        watch: &Watch,
        plan: &CoveragePlan,
    ) -> (f32, bool) {
        if plan.windows.is_empty() {
            return (f32::NEG_INFINITY, true);
        }
        let mut req_bands: Vec<&str> = Vec::new();
        if let Some(b) = watch.spec.band.as_deref().filter(|s| !s.trim().is_empty()) {
            req_bands.push(b);
        } else {
            for t in &watch.spec.targets {
                if let Some(nb) = band_for_freq(t.freq_hz)
                    && !req_bands.contains(&nb.tag)
                {
                    req_bands.push(nb.tag);
                }
            }
        }
        let mut sum = 0.0f32;
        let mut count = 0usize;
        let mut any_virtual = false;
        for w in &plan.windows {
            if let Some(r) = inner.receivers.get(&w.receiver_id) {
                let win_freqs: Vec<u64> = w
                    .targets
                    .iter()
                    .filter_map(|&i| watch.spec.targets.get(i).map(|t| t.freq_hz))
                    .collect();
                sum += antenna_merit_for_freqs(&r.caps, &win_freqs, &req_bands);
                count += 1;
                any_virtual |= r.caps.is_virtual;
            }
        }
        if count == 0 {
            (f32::NEG_INFINITY, true)
        } else {
            (sum / count as f32, any_virtual)
        }
    }

    /// Re-plans active watches until no plan changes. Reclaiming a fair-share receiver displaces
    /// its holder, which re-plans in a later pass.
    pub fn rebalance(&self) -> Vec<Outbound> {
        self.rebalance_in(&mut self.write())
    }

    fn rebalance_in(&self, inner: &mut FleetInner) -> Vec<Outbound> {
        let mut out = Vec::new();
        let passes = inner.watches.len() + 1;
        for _ in 0..passes {
            if !self.rebalance_pass(inner, &mut out) {
                break;
            }
        }
        out
    }

    /// Moves equal-priority watches onto the receivers their fair share now names when that
    /// gains at least [`REOPTIMIZE_GAIN_DB`] of total measured merit. Merit keeps changing after
    /// a watch is placed, and with every receiver busy nothing else re-plans. A receiver on a
    /// hold or cover, or one this pass moved within [`REOPTIMIZE_COOLDOWN`], stays put.
    fn reoptimize_merit(&self, inner: &mut FleetInner, now: Instant) -> Vec<Outbound> {
        let views = Self::views(inner);
        let watches: Vec<&Watch> = inner
            .watches
            .values()
            .map(|w| &w.watch)
            .filter(|w| w.status == WatchStatus::Active)
            .collect();
        let fair = fair_share(&views, &watches, &self.policy, true);
        let merit = |watch: &Watch, rids: &[&str]| {
            let freqs: Vec<u64> = watch.spec.targets.iter().map(|t| t.freq_hz).collect();
            let bands = spec_bands(&watch.spec);
            rids.iter()
                .filter_map(|rid| inner.receivers.get(*rid))
                .map(|r| antenna_merit_for_freqs(&r.caps, &freqs, &bands))
                .fold(f32::NEG_INFINITY, f32::max)
        };
        let mut level = None;
        let mut gain = 0.0f32;
        let mut moved: HashSet<&str> = HashSet::new();
        for ws in inner.watches.values() {
            let watch = &ws.watch;
            if watch.status != WatchStatus::Active {
                continue;
            }
            let held: Vec<&str> = inner
                .receivers
                .iter()
                .filter(|(_, r)| {
                    r.assignment
                        .as_ref()
                        .is_some_and(|a| a.watch_id == watch.id)
                })
                .map(|(rid, _)| rid.as_str())
                .collect();
            let share: Vec<&str> = fair
                .iter()
                .filter(|(_, c)| c.is_watch(watch.id))
                .map(|(rid, _)| rid.as_str())
                .collect();
            let misfit = fair
                .iter()
                .any(|(rid, c)| c.is_watch(watch.id) != held.contains(&rid.as_str()));
            if !misfit {
                continue;
            }
            if held.is_empty() || share.is_empty() || level.is_some_and(|p| p != watch.priority) {
                return Vec::new();
            }
            level = Some(watch.priority);
            gain += merit(watch, &share) - merit(watch, &held);
            moved.extend(held.iter().chain(&share));
        }
        let blocked = moved.iter().any(|rid| {
            inner.receivers.get(*rid).is_none_or(|r| {
                r.hold_id.is_some()
                    || r.cover.is_some()
                    || r.last_reoptimized
                        .is_some_and(|t| now.duration_since(t) < REOPTIMIZE_COOLDOWN)
            })
        });
        if moved.is_empty() || blocked || gain < REOPTIMIZE_GAIN_DB {
            return Vec::new();
        }
        let before = Self::assignment_fingerprint(inner);
        inner.merit_pass = true;
        let out = self.rebalance_in(inner);
        inner.merit_pass = false;
        let after = Self::assignment_fingerprint(inner);
        for ((rid, was), (_, now_alloc)) in before.iter().zip(&after) {
            if was != now_alloc
                && let Some(r) = inner.receivers.get_mut(rid)
            {
                r.last_reoptimized = Some(now);
            }
        }
        out
    }

    fn assignment_fingerprint(inner: &FleetInner) -> Vec<(String, Option<String>)> {
        let mut v: Vec<(String, Option<String>)> = inner
            .receivers
            .iter()
            .map(|(id, r)| {
                (
                    id.clone(),
                    r.assignment.as_ref().map(|a| a.allocation_id.clone()),
                )
            })
            .collect();
        v.sort();
        v
    }

    fn rebalance_pass(&self, inner: &mut FleetInner, out: &mut Vec<Outbound>) -> bool {
        let before = Self::assignment_fingerprint(inner);
        let mut ids: Vec<(Priority, DateTime<Utc>, Uuid)> = inner
            .watches
            .values()
            .filter(|w| w.watch.status == WatchStatus::Active)
            .map(|w| (w.watch.priority, w.watch.created_at, w.watch.id))
            .collect();
        ids.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
        for (_, _, id) in ids {
            let Some(watch) = inner.watches.get(&id).map(|w| w.watch.clone()) else {
                continue;
            };
            let current = inner
                .watches
                .get(&id)
                .map(|w| w.plan.clone())
                .unwrap_or_else(|| CoveragePlan::empty(PlanStatus::Degraded));
            let on_watch = |r: &ReceiverEntry| {
                r.assignment.as_ref().is_some_and(|a| a.watch_id == id)
                    || r.shared_assignments.iter().any(|a| a.watch_id == id)
            };
            // A receiver on hold keeps its windows until the hold ends; re-planning it now would
            // release or retune a receiver that is still following a transmission.
            let frozen: Vec<(String, Vec<WindowAlloc>)> = inner
                .receivers
                .iter()
                .filter(|(_, r)| r.is_available() && r.hold_id.is_some() && on_watch(r))
                .map(|(rid, r)| {
                    let windows = r
                        .assignment
                        .iter()
                        .chain(&r.shared_assignments)
                        .find(|a| a.watch_id == id)
                        .map(|a| a.windows.clone())
                        .unwrap_or_default();
                    (rid.clone(), windows)
                })
                .collect();
            let policy = match watch.spec.on_contention {
                ContentionPolicy::PreemptLower => ContentionPolicy::PreemptLower,
                _ => ContentionPolicy::Hop,
            };
            let live: HashSet<String> = inner
                .receivers
                .iter()
                .filter(|(_, r)| r.is_available() && on_watch(r))
                .map(|(rid, _)| rid.clone())
                .collect();
            let lost = current
                .windows
                .iter()
                .any(|w| !live.contains(&w.receiver_id));
            let fair = Self::fair_share_with(inner, &Self::views(inner), None, &self.policy);
            let held: HashSet<&str> = inner
                .receivers
                .iter()
                .filter(|(_, r)| r.assignment.as_ref().is_some_and(|a| a.watch_id == id))
                .map(|(rid, _)| rid.as_str())
                .collect();
            // Misfit: the watch lacks its fair-share receiver or holds another watch's.
            let misfit = fair
                .iter()
                .any(|(rid, c)| c.is_watch(id) != held.contains(rid.as_str()));
            if !frozen.is_empty() {
                if lost || misfit {
                    let plan =
                        Self::plan_around_holds(inner, &watch, &frozen, policy, &self.policy);
                    out.extend(self.install_plan(inner, id, plan));
                }
                continue;
            }
            if current.status == PlanStatus::Ok && !lost && !misfit {
                // Only migrate an already-satisfied watch onto a newly connected free receiver
                // when no involved receiver is mid-HOLD, cooldown allows it, and the new receiver
                // provides strictly higher antenna merit (never downgrading hardware -> virtual)
                // or upgrades virtual -> hardware.
                let now = Instant::now();
                let current_locked = current.windows.iter().any(|w| {
                    inner.receivers.get(&w.receiver_id).is_some_and(|r| {
                        r.hold_id.is_some()
                            || r.last_change.is_some_and(|t| {
                                now.duration_since(t) < self.timing.preempt_cooldown
                            })
                    })
                });
                if current_locked {
                    continue;
                }
                let candidate =
                    Self::plan_with(inner, &watch, ContentionPolicy::Fail, &self.policy);
                let cand_holding = candidate.windows.iter().any(|w| {
                    inner
                        .receivers
                        .get(&w.receiver_id)
                        .is_some_and(|r| r.hold_id.is_some())
                });
                if candidate.status == PlanStatus::Ok
                    && !cand_holding
                    && candidate.report.continuous_pct >= current.report.continuous_pct - 1e-9
                    && candidate
                        .windows
                        .iter()
                        .all(|w| w.preempts_watch_id.is_none())
                {
                    let (cur_merit, cur_virt) =
                        Self::plan_merit_and_virtual(inner, &watch, &current);
                    let (cand_merit, cand_virt) =
                        Self::plan_merit_and_virtual(inner, &watch, &candidate);
                    let merit_upgrade = cand_merit > cur_merit + 0.5 && !(!cur_virt && cand_virt);
                    let hw_upgrade = cur_virt && !cand_virt && cand_merit >= cur_merit - 0.5;
                    if merit_upgrade || hw_upgrade {
                        out.extend(self.install_plan(inner, id, candidate));
                    }
                }
                continue;
            }
            let candidate = Self::plan_with(inner, &watch, policy, &self.policy);
            if matches!(
                candidate.status,
                PlanStatus::Contention | PlanStatus::Unsatisfiable
            ) {
                if lost || current.windows.is_empty() {
                    let keep: HashSet<String> = HashSet::new();
                    out.extend(self.release_watch_receivers(inner, id, &keep));
                    if let Some(ws) = inner.watches.get_mut(&id) {
                        ws.plan = candidate;
                    }
                }
                continue;
            }
            let better = lost
                || misfit
                || candidate.report.continuous_pct > current.report.continuous_pct + 1e-9
                || candidate.report.scan_duty_cycle > current.report.scan_duty_cycle + 1e-9
                || current.windows.is_empty();
            if better {
                out.extend(self.install_plan(inner, id, candidate));
            }
        }
        Self::assignment_fingerprint(inner) != before
    }

    /// Records the sweep cells the node reports completed since the last status as visits, and
    /// learns the per-cell overhead from a free sweep's completed cycle.
    fn observe_sweep_progress(r: &mut ReceiverEntry, activity: &mut crate::activity::ActivityMap) {
        let Some(status) = r.status.as_ref() else {
            return;
        };
        if status.sweep_cycle_cells > 0 {
            r.last_cycle = Some((status.sweep_cycle_ms, status.sweep_cycle_cells));
        }
        let active = status.active_allocation_id.as_str();
        if active.is_empty() || active != r.expected_allocation_id() {
            return;
        }
        let (cells, start): (Vec<(u64, u32)>, usize) = match (&r.assignment, &r.free_sweep) {
            (Some(a), _) => (
                a.windows
                    .iter()
                    .map(|w| (w.center_freq_hz, w.sample_rate_hz))
                    .collect(),
                a.current,
            ),
            (None, Some(f)) => (f.cells.clone(), 0),
            (None, None) => return,
        };
        if cells.len() < 2 || !r.caps.steps_locally {
            return;
        }
        if r.visited.0 != active {
            r.visited = (active.to_string(), 0);
        }
        let completed = status.sweep_cells_completed;
        let from = r
            .visited
            .1
            .max(completed.saturating_sub(cells.len() as u64));
        let now = Utc::now();
        for k in from..completed {
            let (center, rate) = cells[(start + k as usize) % cells.len()];
            activity.record_visit(center, r.caps.usable_bw_hz.max(1).min(rate), now);
        }
        r.visited.1 = r.visited.1.max(completed);
        if let Some(f) = r.free_sweep.as_mut()
            && completed >= f.cells.len() as u64
            && !f.cycle_done
        {
            f.cycle_done = true;
            if status.sweep_cycle_cells as usize == f.cells.len() {
                let beyond_dwell = f64::from(status.sweep_cycle_ms) - f.dwell_ms_total as f64;
                r.cell_overhead_ms = Some((beyond_dwell / f.cells.len() as f64).max(0.0));
            }
        }
    }

    /// Puts every idle receiver that steps locally on a free-time sweep of its legal range, and
    /// re-plans a sweep once the node has completed a cycle of it.
    fn plan_free_sweeps(&self, inner: &mut FleetInner, now: Instant) -> Vec<Outbound> {
        let due: Vec<String> = inner
            .receivers
            .iter()
            .filter(|(_, r)| {
                r.can_free_sweep()
                    && r.status.is_some()
                    && r.free_sweep.as_ref().is_none_or(|f| f.cycle_done)
                    && r.last_reconcile
                        .is_none_or(|t| now.duration_since(t) >= RECONCILE_BACKOFF)
            })
            .map(|(id, _)| id.clone())
            .collect();
        let mut out = Vec::new();
        for id in due {
            let Some(r) = inner.receivers.get(&id) else {
                continue;
            };
            let plan = inner.activity.plan_free_sweep(
                &r.caps,
                &self.policy,
                Utc::now(),
                crate::activity::FREE_SWEEP_CYCLE_SECS,
                r.cell_overhead_ms
                    .unwrap_or(crate::activity::DEFAULT_RETUNE_OVERHEAD_MS),
            );
            let mut cells = plan.cells;
            if cells.len() < 2 {
                continue;
            }
            for cell in &mut cells {
                cell.birdie_masks = masks_in_span(
                    &inner.birdie_masks,
                    &id,
                    cell.center_freq_hz,
                    cell.sample_rate_hz,
                );
            }
            let first = cells[0].clone();
            let allocation_id = command_id();
            let alloc = pb::AllocationSpec {
                allocation_id: allocation_id.clone(),
                receiver_id: id.clone(),
                receiver_generation: r.generation(),
                center_freq_hz: first.center_freq_hz,
                sample_rate_hz: first.sample_rate_hz,
                fixed_gain_db: first.fixed_gain_db,
                priority: Priority::P3.to_pb() as i32,
                offline_deadline_unix_ms: offline_deadline_ms(Priority::P3, false),
                band: first.band.clone(),
                birdie_masks: first.birdie_masks.clone(),
                sweep_cells: cells.clone(),
                ..Default::default()
            };
            let Some(outbound) = self.apply_command(inner, &id, alloc) else {
                continue;
            };
            if let Some(r) = inner.receivers.get_mut(&id) {
                r.free_sweep = Some(FreeSweep {
                    allocation_id,
                    cells: cells
                        .iter()
                        .map(|c| (c.center_freq_hz, c.sample_rate_hz))
                        .collect(),
                    dwell_ms_total: cells.iter().map(|c| u64::from(c.dwell_ms)).sum(),
                    planned_secs: plan.estimated_cycle_secs,
                    cycle_done: false,
                });
                r.last_reconcile = Some(now);
            }
            out.push(outbound);
        }
        out
    }

    pub fn hop_tick(&self, now: Instant) -> Vec<Outbound> {
        let mut out = Vec::new();
        let has_idle_rx = {
            let mut inner = self.write();
            let due: Vec<String> = inner
                .receivers
                .iter()
                .filter(|(_, r)| {
                    r.is_available()
                        && r.cover.is_none()
                        && r.hold_id.is_none()
                        && !r.caps.steps_locally
                        && r.assignment.as_ref().is_some_and(|a| {
                            a.windows.len() > 1
                                && now.duration_since(a.dwell_started) >= self.timing.hop_dwell
                        })
                })
                .map(|(id, _)| id.clone())
                .collect();
            for id in due {
                if let Some(a) = inner
                    .receivers
                    .get_mut(&id)
                    .and_then(|r| r.assignment.as_mut())
                {
                    a.current = (a.current + 1) % a.windows.len();
                    a.allocation_id = command_id();
                    a.dwell_started = now;
                }
                if let Some(r) = inner.receivers.get_mut(&id) {
                    r.last_reconcile = Some(now);
                }
                out.extend(self.current_apply(&mut inner, &id));
            }
            let any_active_watch = inner
                .watches
                .values()
                .any(|w| w.watch.status == WatchStatus::Active);
            any_active_watch
                && inner.receivers.values().any(|r| {
                    r.is_available()
                        && r.assignment.is_none()
                        && r.cover.is_none()
                        && r.hold_id.is_none()
                })
        };
        if has_idle_rx {
            out.extend(self.rebalance());
        }
        out.extend(self.reoptimize_merit(&mut self.write(), now));
        out.extend(self.plan_free_sweeps(&mut self.write(), now));
        out
    }

    pub fn handle_hold_change(&self, node_id: &str, hc: &pb::HoldStateChange) -> Vec<Outbound> {
        self.handle_hold_change_for_conn(node_id, None, hc)
    }

    pub fn handle_hold_change_for_conn(
        &self,
        node_id: &str,
        conn_id: Option<Uuid>,
        hc: &pb::HoldStateChange,
    ) -> Vec<Outbound> {
        let mut inner = self.write();
        if !Self::conn_is_current(&inner, node_id, conn_id) {
            return Vec::new();
        }
        let Some(r) = inner.receivers.get(&hc.receiver_id) else {
            return Vec::new();
        };
        if r.node_id != node_id || hc.hold_id.is_empty() {
            return Vec::new();
        }
        if hc.receiver_generation < r.generation() {
            tracing::debug!(receiver_id = %hc.receiver_id, hold_id = %hc.hold_id, "stale hold change ignored");
            return Vec::new();
        }
        if hc.active {
            self.start_cover(&mut inner, hc)
        } else {
            if let Some(r) = inner.receivers.get_mut(&hc.receiver_id) {
                if r.hold_id.as_deref() == Some(hc.hold_id.as_str()) {
                    r.hold_id = None;
                }
                if let Some(s) = r.status.as_mut()
                    && s.receiver_generation < hc.receiver_generation
                {
                    s.receiver_generation = hc.receiver_generation;
                }
            }
            let mut out = self.revoke_cover(&mut inner, &hc.hold_id);
            out.extend(self.reconcile_receiver(&mut inner, &hc.receiver_id, false));
            out
        }
    }

    fn start_cover(&self, inner: &mut FleetInner, hc: &pb::HoldStateChange) -> Vec<Outbound> {
        let now = Instant::now();
        let Some(source) = inner.receivers.get_mut(&hc.receiver_id) else {
            return Vec::new();
        };
        source.hold_id = Some(hc.hold_id.clone());
        let source_virtual = source.caps.is_virtual || looks_virtual(&source.caps.receiver_id);
        let source_site = Some(source.caps.site_tag.trim())
            .filter(|s| !s.is_empty())
            .map(String::from);
        let Some(a) = source.assignment.clone() else {
            return Vec::new();
        };
        if a.windows.len() <= 1 || inner.covers.contains_key(&hc.hold_id) {
            return Vec::new();
        }
        let held = a
            .windows
            .iter()
            .enumerate()
            .min_by_key(|(_, w)| w.center_freq_hz.abs_diff(hc.center_freq_hz))
            .map(|(i, _)| i)
            .unwrap_or(a.current);
        let Some(ws) = inner.watches.get(&a.watch_id) else {
            return Vec::new();
        };
        let band = ws.watch.spec.band.clone();
        let targets = ws.watch.spec.targets.clone();
        let site_tag = source_site.or_else(|| ws.watch.spec.site_tag.clone());
        let mut used: HashSet<String> = HashSet::new();
        let mut plan: Vec<(String, WindowAlloc)> = Vec::new();
        for (i, window) in a.windows.iter().enumerate() {
            if i == held {
                continue;
            }
            let mut floats: Vec<&ReceiverEntry> = inner
                .receivers
                .values()
                .filter(|f| {
                    f.caps.receiver_id != hc.receiver_id
                        && (f.caps.is_virtual || looks_virtual(&f.caps.receiver_id))
                            == source_virtual
                        && site_matches(&f.caps, site_tag.as_deref())
                        && f.is_available()
                        && f.cover.is_none()
                        && f.hold_id.is_none()
                        && !used.contains(&f.caps.receiver_id)
                        && routing_allows_band(&f.caps, band.as_deref())
                        && f.top_priority().is_none_or(|top| top < a.priority)
                        && (a.priority == Priority::P4
                            || f.last_change.is_none_or(|t| {
                                now.duration_since(t) >= self.timing.preempt_cooldown
                            }))
                })
                .filter(|f| {
                    Geometry::from_caps(&f.caps).is_some_and(|g| {
                        let left = window.center_freq_hz as i64 - g.width / 2;
                        self.policy
                            .check_span(window.center_freq_hz, g.sample_rate_hz())
                            .is_ok()
                            && dedicated_allows_center(&f.caps, window.center_freq_hz)
                            && window
                                .targets
                                .iter()
                                .filter_map(|&t| targets.get(t))
                                .all(|t| {
                                    g.covers(left, t) && routing_allows_freq(&f.caps, t.freq_hz)
                                })
                    })
                })
                .collect();
            let win_band = band.as_deref().or_else(|| {
                window
                    .targets
                    .iter()
                    .filter_map(|&t| targets.get(t))
                    .find_map(|t| band_for_freq(t.freq_hz))
                    .map(|b| b.tag)
            });
            let cover_bands: Vec<&str> = win_band.into_iter().collect();
            let cover_freqs: Vec<u64> = window
                .targets
                .iter()
                .filter_map(|&t| targets.get(t).map(|t| t.freq_hz))
                .collect();
            floats.sort_by_key(|f| {
                (
                    f.top_priority(),
                    merit_sort_key(antenna_merit_for_freqs(&f.caps, &cover_freqs, &cover_bands)),
                    f.caps.receiver_id.clone(),
                )
            });
            if let Some(f) = floats.first() {
                used.insert(f.caps.receiver_id.clone());
                plan.push((f.caps.receiver_id.clone(), window.clone()));
            }
        }
        let mut out = Vec::new();
        let mut floats = Vec::new();
        for (fid, window) in plan {
            let alloc_id = command_id();
            let lease = Lease {
                watch_id: a.watch_id,
                priority: a.priority,
                allocation_id: &alloc_id,
                hold_id: Some(&hc.hold_id),
            };
            let Some(alloc) = self.build_allocation(inner, &fid, &window, lease) else {
                continue;
            };
            if let Some(f) = inner.receivers.get_mut(&fid) {
                f.free_sweep = None;
                f.cover = Some(CoverAssignment {
                    hold_id: hc.hold_id.clone(),
                    source_receiver_id: hc.receiver_id.clone(),
                    watch_id: a.watch_id,
                    priority: a.priority,
                    window,
                    allocation_id: alloc_id,
                    generation: alloc.receiver_generation,
                });
                f.last_change = Some(now);
            }
            out.extend(self.apply_command(inner, &fid, alloc));
            floats.push(fid);
        }
        if !floats.is_empty() {
            inner.covers.insert(hc.hold_id.clone(), floats);
        }
        out
    }

    /// Re-sends a cover the node never ran: a status from a newer generation that is not running
    /// the cover means the node applied something else first (an in-flight idle sweep) and
    /// rejected the cover as stale. The sweep yields to the cover.
    fn resend_stale_cover(&self, inner: &mut FleetInner, receiver_id: &str) -> Option<Outbound> {
        let (lease_of, window, generation) = {
            let r = inner.receivers.get(receiver_id)?;
            let c = r.cover.as_ref()?;
            let s = r.status.as_ref()?;
            if s.active_allocation_id == c.allocation_id || s.receiver_generation <= c.generation {
                return None;
            }
            (
                (c.watch_id, c.priority, c.hold_id.clone()),
                c.window.clone(),
                r.generation(),
            )
        };
        let (watch_id, priority, hold_id) = lease_of;
        let alloc_id = command_id();
        let lease = Lease {
            watch_id,
            priority,
            allocation_id: &alloc_id,
            hold_id: Some(&hold_id),
        };
        let alloc = self.build_allocation(inner, receiver_id, &window, lease)?;
        tracing::info!(%receiver_id, %hold_id, generation, "re-sending a hold cover the node never ran");
        if let Some(c) = inner
            .receivers
            .get_mut(receiver_id)
            .and_then(|r| r.cover.as_mut())
        {
            c.allocation_id = alloc_id;
            c.generation = generation;
        }
        self.apply_command(inner, receiver_id, alloc)
    }

    fn revoke_cover(&self, inner: &mut FleetInner, hold_id: &str) -> Vec<Outbound> {
        let Some(floats) = inner.covers.remove(hold_id) else {
            return Vec::new();
        };
        let now = Instant::now();
        let mut out = Vec::new();
        for fid in floats {
            let direct_restore = {
                let Some(f) = inner.receivers.get_mut(&fid) else {
                    continue;
                };
                let Some(cover_alloc_id) = f
                    .cover
                    .as_ref()
                    .filter(|c| c.hold_id == hold_id)
                    .map(|c| c.allocation_id.clone())
                else {
                    continue;
                };
                f.cover = None;
                f.last_change = Some(now);
                let confirmed_running_cover = f
                    .status
                    .as_ref()
                    .is_some_and(|s| s.active_allocation_id == cover_alloc_id);
                if f.assignment.is_some() && confirmed_running_cover {
                    if f.hold_id.as_deref() == Some(hold_id) {
                        f.hold_id = None;
                    }
                    if f.caps.steps_locally
                        && let Some(a) = f.assignment.as_mut()
                        && a.windows.len() > 1
                    {
                        a.current = (a.current + 1) % a.windows.len();
                    }
                    f.last_reconcile = Some(now);
                    true
                } else {
                    f.last_reconcile = None;
                    false
                }
            };
            if direct_restore {
                out.extend(self.current_apply(inner, &fid));
                continue;
            }
            let Some(node_id) = inner.receivers.get(&fid).map(|f| f.node_id.clone()) else {
                continue;
            };
            if let Some(tx) = Self::node_tx(inner, &node_id) {
                let cmd_id = command_id();
                inner.record_command(&cmd_id, &fid, true);
                out.push(Outbound {
                    node_id,
                    tx,
                    command: pb::ControlCommand {
                        command_id: cmd_id,
                        payload: Some(pb::control_command::Payload::RevokeHoldCover(
                            pb::RevokeHoldCover {
                                receiver_id: fid.clone(),
                                hold_id: hold_id.to_string(),
                            },
                        )),
                    },
                });
            }
        }
        out
    }

    /// Records a measured noise floor into the fleet's merit & outlier monitor.
    pub fn observe_noise_floor(
        &self,
        receiver_id: &str,
        site_tag: &str,
        center_freq_hz: u64,
        floor_dbfs: f32,
    ) {
        let mut inner = self.write();
        inner.merit.observe_noise_floor(
            receiver_id,
            site_tag,
            center_freq_hz,
            floor_dbfs,
            Utc::now(),
        );
    }

    /// Records a positioned ADS-B fix for bearing/range learning and updates 1090 MHz merit.
    pub fn observe_adsb_fix(
        &self,
        receiver_id: &str,
        site_tag: &str,
        bearing_deg: f64,
        range_km: f64,
    ) {
        let mut inner = self.write();
        inner
            .merit
            .observe_adsb_fix(receiver_id, site_tag, bearing_deg, range_km, Utc::now());
        let merit_pb = inner.merit.freq_merit_pb(receiver_id);
        if let Some(r) = inner.receivers.get_mut(receiver_id)
            && !merit_pb.is_empty()
        {
            r.caps.freq_merit_table = merit_pb;
        }
    }

    /// Records an aircraft position a receiver decoded. A receiver whose node configured no site
    /// takes the site its positions imply, and keeps refining it; a configured site never moves.
    pub fn observe_adsb_position(&self, receiver_id: &str, icao_hex: &str, lat: f64, lon: f64) {
        let mut inner = self.write();
        let inner = &mut *inner;
        let Some(r) = inner.receivers.get_mut(receiver_id) else {
            return;
        };
        if site_configured(&inner.merit, &r.caps) {
            return;
        }
        let Some(site) = inner
            .merit
            .observe_adsb_position(receiver_id, icao_hex, lat, lon)
        else {
            return;
        };
        if (r.caps.lat, r.caps.lon) == (0.0, 0.0) {
            tracing::info!(
                receiver_id,
                lat = site.0,
                lon = site.1,
                "receiver site located from ADS-B positions"
            );
        }
        (r.caps.lat, r.caps.lon) = site;
    }

    /// Records an HF weak-signal decode (FT8/FT4/WSPR) as HF reception merit proof.
    pub fn observe_hf_decode(&self, receiver_id: &str, site_tag: &str, freq_hz: u64, snr_db: f32) {
        let mut inner = self.write();
        inner
            .merit
            .observe_hf_decode(receiver_id, site_tag, freq_hz, snr_db, Utc::now());
        let merit_pb = inner.merit.freq_merit_pb(receiver_id);
        if let Some(r) = inner.receivers.get_mut(receiver_id)
            && !merit_pb.is_empty()
        {
            r.caps.freq_merit_table = merit_pb;
        }
    }

    /// Records an arbitrary measured merit cell (e.g., from a gain-ladder survey) and refreshes
    /// the receiver's `freq_merit_table` for live routing.
    pub fn observe_merit_cell(&self, obs: crate::merit::MeritObservation<'_>) {
        let receiver_id = obs.receiver_id.to_string();
        let mut inner = self.write();
        inner.merit.observe_merit(obs);
        let merit_pb = inner.merit.freq_merit_pb(&receiver_id);
        if let Some(r) = inner.receivers.get_mut(&receiver_id)
            && !merit_pb.is_empty()
        {
            r.caps.freq_merit_table = merit_pb;
        }
    }

    /// Persistable merit state: estimates, merit findings and folded survey revisions.
    pub fn merit_snapshot(&self) -> crate::merit::MeritSnapshot {
        self.read().merit.snapshot()
    }

    /// Replaces the merit store with persisted state and refreshes every known receiver's
    /// `freq_merit_table` from it.
    pub fn restore_emissions(&self, records: Vec<crate::emissions::EmissionRecord>) {
        self.write().emissions.restore(records);
    }

    pub fn restore_drift_findings(&self, findings: Vec<crate::merit::HealthFinding>) {
        self.write().emissions.restore_drift_findings(findings);
    }

    pub fn power_drift_findings(&self) -> Vec<crate::merit::HealthFinding> {
        self.read().emissions.active_drift_findings(Utc::now())
    }

    pub fn restore_power_offsets(&self, cals: Vec<crate::emissions::PowerCalibration>) {
        self.write().emissions.restore_calibrations(cals);
    }

    pub fn restore_merit(&self, snap: crate::merit::MeritSnapshot) {
        let mut inner = self.write();
        let inner = &mut *inner;
        inner.merit.restore(snap);
        for (id, r) in inner.receivers.iter_mut() {
            r.caps.freq_merit_table = inner.merit.freq_merit_pb(id);
        }
    }

    /// Returns all active automated receiver health findings (floor outliers, antenna changes,
    /// and cross-receiver power drift). Findings for retired/renamed receiver IDs are suppressed
    /// once fleet receivers are connected.
    pub fn health_findings(&self) -> Vec<crate::merit::HealthFinding> {
        let inner = self.read();
        let mut out = inner.merit.findings();
        out.extend(inner.emissions.active_drift_findings(Utc::now()));
        if !inner.receivers.is_empty() {
            out.retain(|f| inner.receivers.contains_key(&f.receiver_id));
        }
        out.sort_by(|a, b| a.receiver_id.cmp(&b.receiver_id).then(a.kind.cmp(&b.kind)));
        out
    }

    /// Records an RF observation into the fleet emissions ledger and unknown-emitter clusters.
    pub fn record_emission(&self, mut input: crate::emissions::EmissionInput) -> Uuid {
        let mut inner = self.write();
        if let Some(rx) = inner.receivers.get(&input.receiver_id) {
            let settled = rx.status.as_ref().is_some_and(|s| s.settled);
            input.receiver_settled = settled;
            if input.gain_db.is_none() {
                input.gain_db = rx
                    .status
                    .as_ref()
                    .map(|s| s.gain_db)
                    .filter(|g| g.is_finite() && *g > 0.0);
            }
        }
        inner.emissions.record(input)
    }

    /// Applies an authoritative `record_judgment` identity label to an emission.
    pub fn judge_emission(&self, emission_id: Uuid, label: &str) -> bool {
        self.write().emissions.apply_judgment(emission_id, label)
    }

    /// Lists recent emissions.
    pub fn emissions(&self, limit: usize) -> Vec<crate::emissions::EmissionRecord> {
        self.read().emissions.list(limit)
    }

    /// Lists clustered unknown emissions with SigMF metadata for triage.
    pub fn unknown_emissions(&self, limit: usize) -> Vec<crate::emissions::UnknownCluster> {
        self.read().emissions.unknown_clusters(limit)
    }

    /// Returns all learned cross-receiver relative power calibrations (for persistence).
    pub fn power_calibrations(&self) -> Vec<crate::emissions::PowerCalibration> {
        self.read().emissions.calibrations()
    }

    /// Returns learned cross-receiver power calibrations for receivers currently known to the
    /// fleet (falling back to all stored calibrations before any node connects).
    pub fn active_power_calibrations(&self) -> Vec<crate::emissions::PowerCalibration> {
        let inner = self.read();
        let mut cals = inner.emissions.calibrations();
        if !inner.receivers.is_empty() {
            cals.retain(|c| {
                inner.receivers.contains_key(&c.receiver_a)
                    && inner.receivers.contains_key(&c.receiver_b)
            });
        }
        cals
    }

    /// Returns the learned 12-sector ADS-B range pattern for `receiver_id`, if any.
    pub fn adsb_pattern(&self, receiver_id: &str) -> Option<crate::merit::AdsbBearingPattern> {
        self.read().merit.adsb_pattern(receiver_id).cloned()
    }

    /// Records a detected signal into the fleet's frequency × hour activity map.
    pub fn record_detection(&self, freq_hz: u64, snr_db: f32, burst_ms: f32, ts: DateTime<Utc>) {
        self.write()
            .activity
            .record_detection(freq_hz, snr_db, burst_ms, ts);
    }

    /// Summarizes the frequency × hour activity map for operators and agents.
    pub fn activity_summary(&self, limit: usize) -> crate::activity::ActivitySummary {
        let inner = self.read();
        let mut summary = inner.activity.summary(limit);
        summary.receivers = inner
            .receivers
            .iter()
            .filter(|(_, r)| r.caps.steps_locally)
            .map(|(id, r)| crate::activity::ReceiverSearch {
                receiver_id: id.clone(),
                settle_ms: r.status.as_ref().map_or(0, |s| s.settle_ms),
                free_sweep_cells: r.free_sweep.as_ref().map(|f| f.cells.len()),
                free_sweep_planned_secs: r.free_sweep.as_ref().map(|f| f.planned_secs),
                last_cycle_ms: r.last_cycle.map(|c| c.0),
                last_cycle_cells: r.last_cycle.map(|c| c.1),
                cell_overhead_ms: r.cell_overhead_ms,
            })
            .collect();
        summary
            .receivers
            .sort_by(|a, b| a.receiver_id.cmp(&b.receiver_id));
        summary
    }

    /// Cues the highest-merit free receiver to dwell on a detected signal (`freq_hz`, `bw_hz`)
    /// under `hold_id`, following the HOLD/COVER lifecycle without disturbing tasked watches.
    pub fn cue_detection(
        &self,
        freq_hz: u64,
        bw_hz: u32,
        site_tag: Option<&str>,
        hold_id: &str,
    ) -> Option<(String, Outbound)> {
        let mut inner = self.write();
        let band = active_band_plan()
            .band_for_freq(freq_hz)
            .map(|b| b.tag.to_string())
            .unwrap_or_default();
        let band_opt = (!band.is_empty()).then_some(band.as_str());
        let mode = active_band_plan()
            .band_for_freq(freq_hz)
            .map(|b| b.default_mode)
            .unwrap_or(pb::DemodMode::Nfm);

        let tap_bw_hz = bw_hz.max(12_500);
        let mut candidates: Vec<(String, i32, u32, u64)> = inner
            .receivers
            .iter()
            .filter_map(|(id, r)| {
                if !r.is_available()
                    || r.caps.is_virtual
                    || looks_virtual(id)
                    || r.assignment.is_some()
                    || r.cover.is_some()
                    || r.hold_id.is_some()
                {
                    return None;
                }
                if !site_matches(&r.caps, site_tag) || !routing_allows_freq(&r.caps, freq_hz) {
                    return None;
                }
                if !(r.caps.freq_min_hz..=r.caps.freq_max_hz).contains(&freq_hz) {
                    return None;
                }
                let rate = r
                    .caps
                    .supported_sample_rates_hz
                    .iter()
                    .copied()
                    .max()
                    .unwrap_or(2_400_000);
                let center = cue_center(&r.caps, &self.policy, freq_hz, tap_bw_hz, rate)?;
                let merit = antenna_merit_for_freqs(&r.caps, &[freq_hz], band_opt.as_slice());
                Some((id.clone(), (-merit * 100.0).round() as i32, rate, center))
            })
            .collect();
        candidates.sort_by(|a, b| a.1.cmp(&b.1).then(a.0.cmp(&b.0)));
        let (rx_id, _, sample_rate_hz, center_freq_hz) = candidates.into_iter().next()?;

        let alloc = {
            let r = inner.receivers.get_mut(&rx_id)?;
            r.hold_id = Some(hold_id.to_string());
            r.free_sweep = None;
            let alloc_id = command_id();
            pb::AllocationSpec {
                allocation_id: alloc_id,
                receiver_id: rx_id.clone(),
                receiver_generation: r.generation(),
                center_freq_hz,
                sample_rate_hz,
                fixed_gain_db: fixed_gain_for_freq(&r.caps, freq_hz, &band),
                priority: pb::Priority::P3Active as i32,
                offline_deadline_unix_ms: offline_deadline_ms(Priority::P3, true),
                hold_id: hold_id.to_string(),
                taps: vec![pb::TapSpec {
                    tap_id: format!("cue:{hold_id}"),
                    watch_id: format!("cue:{hold_id}"),
                    freq_hz,
                    bw_hz: tap_bw_hz,
                    mode: mode as i32,
                    label: format!("Cue {:.4} MHz", freq_hz as f64 / 1e6),
                    dynamic_energy: false,
                    subband_start_hz: 0,
                    subband_end_hz: 0,
                    squelch_snr_db: 7.0,
                    pre_roll_ms: 500,
                    hang_time_ms: 1_500,
                }],
                band,
                birdie_masks: masks_in_span(
                    &inner.birdie_masks,
                    &rx_id,
                    center_freq_hz,
                    sample_rate_hz,
                ),
                sweep_cells: Vec::new(),
            }
        };
        let outbound = self.apply_command(&mut inner, &rx_id, alloc)?;
        Some((rx_id, outbound))
    }

    /// Cues the best free receiver onto a detection that matched a cue rule, for `dwell`. The
    /// hold id carries the cue's end, which [`Self::expire_cues`] reads.
    pub fn cue_rule_match(
        &self,
        freq_hz: u64,
        bw_hz: u32,
        site_tag: Option<&str>,
        dwell: Duration,
        now: DateTime<Utc>,
    ) -> Option<(String, Outbound)> {
        let until = now + chrono::Duration::from_std(dwell).ok()?;
        let hold_id = format!(
            "{CUE_HOLD_PREFIX}{}-{}",
            until.timestamp_millis(),
            command_id()
        );
        self.cue_detection(freq_hz, bw_hz, site_tag, &hold_id)
    }

    /// Ends every cue whose dwell is over at `now`: its receiver drops the hold and goes back to
    /// the planner.
    pub fn expire_cues(&self, now: DateTime<Utc>) -> Vec<Outbound> {
        let ended = |r: &ReceiverEntry| {
            r.hold_id
                .as_deref()
                .and_then(|h| h.strip_prefix(CUE_HOLD_PREFIX))
                .and_then(|rest| rest.split('-').next())
                .and_then(|ms| ms.parse::<i64>().ok())
                .is_some_and(|until| until <= now.timestamp_millis())
        };
        if !self.read().receivers.values().any(ended) {
            return Vec::new();
        }
        let mut inner = self.write();
        let expired: Vec<String> = inner
            .receivers
            .iter()
            .filter(|(_, r)| ended(r))
            .map(|(id, _)| id.clone())
            .collect();
        let mut out = Vec::new();
        for receiver_id in expired {
            let Some(r) = inner.receivers.get_mut(&receiver_id) else {
                continue;
            };
            let Some(hold_id) = r.hold_id.take() else {
                continue;
            };
            r.last_change = Some(Instant::now());
            r.last_reconcile = None;
            let node_id = r.node_id.clone();
            let Some(tx) = Self::node_tx(&inner, &node_id) else {
                continue;
            };
            let cmd_id = command_id();
            inner.record_command(&cmd_id, &receiver_id, true);
            out.push(Outbound {
                node_id,
                tx,
                command: pb::ControlCommand {
                    command_id: cmd_id,
                    payload: Some(pb::control_command::Payload::RevokeHoldCover(
                        pb::RevokeHoldCover {
                            receiver_id,
                            hold_id,
                        },
                    )),
                },
            });
        }
        out
    }

    pub fn snapshot(&self) -> (Vec<NodeInfo>, Vec<ReceiverInfo>) {
        let inner = self.read();
        let mut nodes: Vec<NodeInfo> = inner
            .nodes
            .iter()
            .map(|(id, n)| NodeInfo {
                node_id: id.clone(),
                site_tag: n.site_tag.clone(),
                connected: n.tx.is_some(),
                connected_at: n.connected_at,
                last_seen: n.last_seen,
                spool_evictions: n.spool_evictions,
            })
            .collect();
        nodes.sort_by(|a, b| a.node_id.cmp(&b.node_id));
        let mut receivers: Vec<ReceiverInfo> = inner
            .receivers
            .values()
            .map(|r| {
                let assignment = r.assignment.as_ref().map(|a| AssignmentView {
                    watch_id: a.watch_id,
                    priority: a.priority,
                    mode: if a.windows.len() > 1 {
                        "hop"
                    } else {
                        "continuous"
                    },
                    current_center_freq_hz: r
                        .status
                        .as_ref()
                        .map(|s| s.center_freq_hz)
                        .filter(|&c| {
                            r.caps.steps_locally && a.windows.iter().any(|w| w.center_freq_hz == c)
                        })
                        .or_else(|| a.windows.get(a.current).map(|w| w.center_freq_hz))
                        .unwrap_or(0),
                    window_centers_hz: a.windows.iter().map(|w| w.center_freq_hz).collect(),
                    dwell_fraction: 1.0 / a.windows.len().max(1) as f64,
                    allocation_id: a.allocation_id.clone(),
                });
                let state = if !r.connected {
                    "offline"
                } else if r.hardware_failed {
                    "faulted"
                } else if r.cover.is_some() {
                    "cover"
                } else if r.hold_id.is_some() {
                    "hold"
                } else if r.assignment.as_ref().is_some_and(|a| a.windows.len() > 1) {
                    "scan"
                } else if r.assignment.is_some() {
                    "dwell"
                } else {
                    "idle"
                };
                let (lat, lon) = Self::receiver_location_in(&inner, &r.caps.receiver_id)
                    .unwrap_or((r.caps.lat, r.caps.lon));
                ReceiverInfo {
                    receiver_id: r.caps.receiver_id.clone(),
                    node_id: r.node_id.clone(),
                    serial: r.caps.serial.clone(),
                    site_tag: r.caps.site_tag.clone(),
                    lat,
                    lon,
                    tuner_model: r.caps.tuner_model.clone(),
                    ppm: r.caps.ppm,
                    antenna_desc: r.caps.antenna_desc.clone(),
                    antenna_band_gain_db: r
                        .caps
                        .antenna_band_gain_db
                        .iter()
                        .map(|(k, v)| (k.clone(), *v))
                        .collect(),
                    freq_gain_table: r
                        .caps
                        .freq_gain_table
                        .iter()
                        .map(|f| FreqRangeView {
                            start_hz: f.start_hz,
                            end_hz: f.end_hz,
                            value_db: f.value_db,
                            uncertainty_db: f.uncertainty_db,
                            sample_count: f.sample_count,
                        })
                        .collect(),
                    freq_merit_table: r
                        .caps
                        .freq_merit_table
                        .iter()
                        .map(|f| FreqRangeView {
                            start_hz: f.start_hz,
                            end_hz: f.end_hz,
                            value_db: f.value_db,
                            uncertainty_db: f.uncertainty_db,
                            sample_count: f.sample_count,
                        })
                        .collect(),
                    survey_overload_cells: r
                        .caps
                        .survey_overload_cells
                        .iter()
                        .map(|f| FreqRangeView {
                            start_hz: f.start_hz,
                            end_hz: f.end_hz,
                            value_db: f.value_db,
                            uncertainty_db: f.uncertainty_db,
                            sample_count: f.sample_count,
                        })
                        .collect(),
                    supported_bands: r.caps.supported_bands.clone(),
                    filters: r.caps.filters.clone(),
                    freq_min_hz: r.caps.freq_min_hz,
                    freq_max_hz: r.caps.freq_max_hz,
                    usable_bw_hz: r.caps.usable_bw_hz,
                    dc_notch_hz: r.caps.dc_notch_hz,
                    bias_t_allowed: r.caps.bias_t_allowed,
                    bias_t_enabled: r.caps.bias_t_enabled,
                    tuner_bw_hz: r.caps.tuner_bw_hz,
                    rtl_agc_enabled: r.caps.rtl_agc_enabled,
                    direct_sampling_mode: r.caps.direct_sampling_mode,
                    supported_sample_rates_hz: r.caps.supported_sample_rates_hz.clone(),
                    upconverter_offset_hz: r.caps.upconverter_offset_hz,
                    is_virtual: r.caps.is_virtual,
                    connected: r.connected,
                    state,
                    clip_alarm: r.status.as_ref().is_some_and(|s| {
                        (s.quality_epoch_id == 0 || s.quality_epoch_id == s.tune_epoch_id)
                            && s.adc_clip_pct >= CLIP_ALARM_PCT
                    }),
                    status: r.status.as_ref().map(status_view),
                    assignment,
                    cover: r.cover.as_ref().map(|c| CoverView {
                        hold_id: c.hold_id.clone(),
                        source_receiver_id: c.source_receiver_id.clone(),
                        watch_id: c.watch_id,
                        priority: c.priority,
                        center_freq_hz: c.window.center_freq_hz,
                        allocation_id: c.allocation_id.clone(),
                    }),
                    last_error: r.last_error.clone(),
                }
            })
            .collect();
        receivers.sort_by(|a, b| a.receiver_id.cmp(&b.receiver_id));
        (nodes, receivers)
    }

    pub fn watches(&self) -> Vec<WatchState> {
        let inner = self.read();
        let mut v: Vec<WatchState> = inner.watches.values().cloned().collect();
        v.sort_by(|a, b| {
            b.watch
                .priority
                .cmp(&a.watch.priority)
                .then(a.watch.created_at.cmp(&b.watch.created_at))
        });
        v
    }

    pub fn watch(&self, id: Uuid) -> Option<WatchState> {
        self.read().watches.get(&id).cloned()
    }

    /// A receiver's own site, or else the site of a located receiver sharing its site tag.
    /// Survey cells of `receiver_id` that clipped only at their top gain steps; `value_db` is the
    /// gain the node fell back to.
    pub fn survey_gain_capped_cells(&self, receiver_id: &str) -> Vec<FreqRangeView> {
        self.read()
            .receivers
            .get(receiver_id)
            .map(|r| {
                r.survey_gain_capped_cells
                    .iter()
                    .map(|f| FreqRangeView {
                        start_hz: f.start_hz,
                        end_hz: f.end_hz,
                        value_db: f.value_db,
                        uncertainty_db: f.uncertainty_db,
                        sample_count: f.sample_count,
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    fn receiver_location_in(inner: &FleetInner, receiver_id: &str) -> Option<(f64, f64)> {
        let r = inner.receivers.get(receiver_id)?;
        let located =
            |c: &pb::ReceiverCapabilities| (c.lat != 0.0 || c.lon != 0.0).then_some((c.lat, c.lon));
        located(&r.caps).or_else(|| {
            let tag = r.caps.site_tag.trim();
            if tag.is_empty() {
                return None;
            }
            let mut peers: Vec<_> = inner
                .receivers
                .iter()
                .filter(|(id, p)| {
                    id.as_str() != receiver_id
                        && !p.caps.is_virtual
                        && p.caps.site_tag.trim().eq_ignore_ascii_case(tag)
                })
                .collect();
            peers.sort_by(|a, b| a.0.cmp(b.0));
            peers.into_iter().find_map(|(_, p)| located(&p.caps))
        })
    }

    pub fn receiver_location(&self, receiver_id: &str) -> Option<(f64, f64)> {
        let inner = self.read();
        Self::receiver_location_in(&inner, receiver_id)
    }

    /// Unknown or disconnected receivers fall back to the `-sim-` / `virtual` naming convention so
    /// simulated traffic never fails open as physical.
    pub fn is_virtual_receiver(&self, receiver_id: &str) -> bool {
        self.read()
            .receivers
            .get(receiver_id)
            .is_some_and(|r| r.caps.is_virtual)
            || looks_virtual(receiver_id)
    }

    pub fn live_audio_target(&self, receiver_id: &str) -> Option<LiveAudioTarget> {
        let inner = self.read();
        let r = inner.receivers.get(receiver_id)?;
        let node = inner.nodes.get(&r.node_id);
        let node_connected = node.is_some_and(|n| n.tx.is_some());
        Some(LiveAudioTarget {
            node_id: r.node_id.clone(),
            conn_id: node.map_or(Uuid::nil(), |n| n.conn_id),
            available: r.is_available() && node_connected,
            freq_min_hz: r.caps.freq_min_hz,
            freq_max_hz: r.caps.freq_max_hz,
        })
    }

    /// The ControlStream sender of a connected node; with `conn_id`, only while that connection
    /// is still the current one.
    pub fn command_tx(&self, node_id: &str, conn_id: Option<Uuid>) -> Option<CommandTx> {
        let inner = self.read();
        if !Self::conn_is_current(&inner, node_id, conn_id) {
            return None;
        }
        Self::node_tx(&inner, node_id)
    }

    pub fn request_capture(
        &self,
        mut req: pb::CaptureRequest,
        band: &str,
    ) -> Option<(CaptureRecord, Outbound)> {
        let mut inner = self.write();
        let receiver_id = if req.receiver_id.is_empty() {
            inner
                .receivers
                .values()
                .filter(|r| r.is_available())
                .filter(|r| {
                    r.status.as_ref().is_some_and(|s| {
                        let half = u64::from(s.sample_rate_hz / 2);
                        s.center_freq_hz.saturating_sub(half) <= req.freq_hz
                            && req.freq_hz <= s.center_freq_hz + half
                    })
                })
                .min_by(|a, b| {
                    a.caps
                        .is_virtual
                        .cmp(&b.caps.is_virtual)
                        .then_with(|| a.caps.receiver_id.cmp(&b.caps.receiver_id))
                })
                .map(|r| r.caps.receiver_id.clone())?
        } else {
            req.receiver_id.clone()
        };
        let r = inner
            .receivers
            .get(&receiver_id)
            .filter(|r| r.is_available())?;
        let tx = Self::node_tx(&inner, &r.node_id)?;
        let node_id = r.node_id.clone();
        let site_tag = r.caps.site_tag.clone();
        let is_virtual = r.caps.is_virtual || looks_virtual(&receiver_id);
        req.receiver_id = receiver_id.clone();
        let record = CaptureRecord {
            capture_id: req.capture_id.clone(),
            receiver_id,
            site_tag,
            is_virtual,
            freq_hz: req.freq_hz,
            bw_hz: req.bw_hz,
            band: canonicalize_band(band).unwrap_or(band).to_string(),
            t0: crate::storage::ms_to_datetime(req.t0_unix_ms),
            t1: crate::storage::ms_to_datetime(req.t1_unix_ms),
            include_iq: req.include_iq,
            include_spectrogram: req.include_spectrogram,
            reflex_bundle_id: req.reflex_bundle_id.parse().ok(),
            requested_at: Utc::now(),
        };
        inner
            .captures
            .insert(record.capture_id.clone(), record.clone());
        let cutoff = Utc::now() - crate::state::CAPTURE_GRANT_TTL;
        inner.captures.retain(|_, c| c.requested_at > cutoff);
        let cmd_id = command_id();
        inner.record_command_for(
            &cmd_id,
            &record.receiver_id,
            false,
            Some(record.capture_id.clone()),
        );
        Some((
            record,
            Outbound {
                node_id,
                tx,
                command: pb::ControlCommand {
                    command_id: cmd_id,
                    payload: Some(pb::control_command::Payload::CaptureRequest(req)),
                },
            },
        ))
    }

    /// Unexpired in-memory grant; the persisted lookup applies the same TTL.
    pub fn capture(&self, capture_id: &str) -> Option<CaptureRecord> {
        let cutoff = Utc::now() - crate::state::CAPTURE_GRANT_TTL;
        self.read()
            .captures
            .get(capture_id)
            .filter(|c| c.requested_at > cutoff)
            .cloned()
    }

    pub fn cancel_capture(&self, capture_id: &str) {
        self.write().captures.remove(capture_id);
    }

    pub fn band_receivers(&self, band: &str) -> Vec<(String, u64, u32)> {
        self.band_receivers_scoped(band, None, None)
    }

    pub fn band_receivers_scoped(
        &self,
        band: &str,
        site_tag: Option<&str>,
        is_virtual: Option<bool>,
    ) -> Vec<(String, u64, u32)> {
        let inner = self.read();
        let wanted_nb = named_band(band);
        let wanted_tag = wanted_nb.map_or(band, |nb| nb.tag);
        let wanted_site = site_tag.map(str::trim).filter(|s| !s.is_empty());
        inner
            .receivers
            .values()
            .filter(|r| r.is_available())
            .filter(|r| is_virtual.is_none_or(|v| r.caps.is_virtual == v))
            .filter(|r| wanted_site.is_none_or(|site| r.caps.site_tag.eq_ignore_ascii_case(site)))
            .filter_map(|r| {
                let s = r.status.as_ref()?;
                let matches = if s.center_freq_hz > 0
                    && let Some(nb) = wanted_nb
                {
                    (nb.start_hz..=nb.end_hz).contains(&s.center_freq_hz)
                } else {
                    let current_band = (s.center_freq_hz > 0)
                        .then(|| band_for_freq(s.center_freq_hz))
                        .flatten()
                        .map(|b| b.tag)
                        .or_else(|| {
                            r.assignment
                                .as_ref()
                                .and_then(|a| inner.watches.get(&a.watch_id))
                                .and_then(|w| w.watch.spec.band.as_deref())
                                .map(|b| named_band(b).map_or(b, |nb| nb.tag))
                        });
                    current_band == Some(wanted_tag)
                };
                matches.then(|| {
                    (
                        r.caps.receiver_id.clone(),
                        s.center_freq_hz,
                        s.sample_rate_hz,
                    )
                })
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn caps(id: &str, bands: &[&str], min: u64, max: u64, notch: u32) -> pb::ReceiverCapabilities {
        pb::ReceiverCapabilities {
            receiver_id: id.into(),
            node_id: "node-a".into(),
            site_tag: "phx".into(),
            freq_min_hz: min,
            freq_max_hz: max,
            usable_bw_hz: 2_000_000,
            dc_notch_hz: notch,
            supported_bands: bands.iter().map(|s| s.to_string()).collect(),
            ..Default::default()
        }
    }

    fn view(c: pb::ReceiverCapabilities, busy: Option<(Uuid, Priority)>) -> ReceiverView {
        ReceiverView {
            caps: c,
            connected: true,
            generation: 1,
            busy: busy.map(|(watch_id, priority)| BusyInfo {
                watch_id,
                priority,
                top_priority: priority,
            }),
            active_window: None,
            on_hold: false,
        }
    }

    fn chan(label: &str, mhz: f64) -> Target {
        Target {
            label: label.into(),
            freq_hz: (mhz * 1e6) as u64,
            bw_hz: 25_000,
            mode: TapMode::Am,
            dynamic_energy: false,
        }
    }

    fn req<'a>(
        targets: &'a [Target],
        band: Option<&'a str>,
        priority: Priority,
        policy: ContentionPolicy,
    ) -> PlanRequest<'a> {
        PlanRequest {
            watch_id: sparks_proto::new_uuid_v7(),
            priority,
            band,
            site_tag: None,
            targets,
            on_contention: policy,
        }
    }

    #[test]
    fn interval_cover_is_minimal_and_respects_dc_notch() {
        let targets = vec![
            chan("a", 119.0),
            chan("b", 119.5),
            chan("c", 120.4),
            chan("d", 121.9),
        ];
        let rx = vec![
            view(caps("v4", &["airband"], 24_000_000, 1_766_000_000, 0), None),
            view(caps("noo1", &[], 24_000_000, 1_700_000_000, 0), None),
        ];
        let plan = plan_coverage(
            &req(
                &targets,
                Some("airband"),
                Priority::P2,
                ContentionPolicy::Fail,
            ),
            &rx,
            &BandPolicy::default_rx_only(),
        );
        assert_eq!(plan.status, PlanStatus::Ok);
        assert_eq!(plan.windows.len(), 2);
        assert!(plan.report.exact);
        assert_eq!(plan.report.continuous_pct, 100.0);
        assert_eq!(plan.report.scan_duty_cycle, 1.0);

        let tight = vec![chan("a", 119.000), chan("b", 120.000)];
        let notched = vec![view(
            caps("v4", &[], 24_000_000, 1_766_000_000, 200_000),
            None,
        )];
        let plan = plan_coverage(
            &req(&tight, None, Priority::P2, ContentionPolicy::Fail),
            &notched,
            &BandPolicy::default_rx_only(),
        );
        assert_eq!(plan.windows.len(), 1);
        let center = plan.windows[0].center_freq_hz as i64;
        for t in &tight {
            assert!(
                (t.freq_hz as i64 - center).abs() > 100_000,
                "target sits in DC notch"
            );
        }
    }

    #[test]
    fn antenna_filter_excludes_adsb_only_receiver() {
        let targets = vec![chan("twr", 118.7)];
        let rx = vec![view(
            caps("noo2", &["adsb"], 24_000_000, 1_700_000_000, 0),
            None,
        )];
        let plan = plan_coverage(
            &req(
                &targets,
                Some("airband"),
                Priority::P2,
                ContentionPolicy::Hop,
            ),
            &rx,
            &BandPolicy::default_rx_only(),
        );
        assert_eq!(plan.status, PlanStatus::Unsatisfiable);
        assert_eq!(plan.report.uncovered_targets.len(), 1);
        assert!(
            plan.report.uncovered_targets[0]
                .reason
                .contains("antenna/band")
        );

        let out_of_range = vec![chan("hf", 7.2)];
        let rx = vec![view(caps("noo1", &[], 24_000_000, 1_700_000_000, 0), None)];
        let plan = plan_coverage(
            &req(&out_of_range, None, Priority::P2, ContentionPolicy::Hop),
            &rx,
            &BandPolicy::default_rx_only(),
        );
        assert_eq!(plan.status, PlanStatus::Unsatisfiable);
    }

    #[test]
    fn band_policy_blocks_candidate_windows() {
        let targets = vec![chan("pager-adjacent", 928.5)];
        let rx = vec![view(caps("noo1", &[], 24_000_000, 1_700_000_000, 0), None)];
        let plan = plan_coverage(
            &req(&targets, None, Priority::P2, ContentionPolicy::Fail),
            &rx,
            &BandPolicy::default_rx_only(),
        );
        assert_eq!(plan.windows.len(), 1);
        for w in &plan.windows {
            assert!(
                BandPolicy::default_rx_only()
                    .check_span(w.center_freq_hz, w.sample_rate_hz)
                    .is_ok()
            );
        }
    }

    #[test]
    fn hop_reports_honest_duty_cycle() {
        let targets = span_targets("2m", 144_000_000, 148_000_000, TapMode::Nfm);
        let rx = vec![view(
            caps("noo1", &["2m"], 24_000_000, 1_700_000_000, 0),
            None,
        )];
        let fail = plan_coverage(
            &req(&targets, Some("2m"), Priority::P2, ContentionPolicy::Fail),
            &rx,
            &BandPolicy::default_rx_only(),
        );
        assert_eq!(fail.status, PlanStatus::Contention);
        let c = fail.contention.as_ref().unwrap();
        assert!(
            c.options
                .iter()
                .any(|o| o.on_contention == ContentionPolicy::Hop && o.available)
        );
        assert!(fail.windows.is_empty());

        let hop = plan_coverage(
            &req(&targets, Some("2m"), Priority::P2, ContentionPolicy::Hop),
            &rx,
            &BandPolicy::default_rx_only(),
        );
        assert_eq!(hop.status, PlanStatus::Degraded);
        assert_eq!(hop.windows.len(), 2);
        assert_eq!(hop.report.continuous_pct, 0.0);
        assert!((hop.report.scan_duty_cycle - 0.5).abs() < 1e-9);
        assert_eq!(hop.report.assigned_receivers, vec!["noo1".to_string()]);
    }

    #[test]
    fn preemption_only_takes_strictly_lower_priority() {
        let targets = vec![chan("twr", 118.7)];
        let other = sparks_proto::new_uuid_v7();
        let rx = vec![view(
            caps("v4", &[], 24_000_000, 1_766_000_000, 0),
            Some((other, Priority::P1)),
        )];
        let plan = plan_coverage(
            &req(&targets, None, Priority::P3, ContentionPolicy::PreemptLower),
            &rx,
            &BandPolicy::default_rx_only(),
        );
        assert_eq!(plan.status, PlanStatus::Ok);
        assert_eq!(plan.windows[0].preempts_watch_id, Some(other));
        let c = plan.contention.unwrap();
        assert_eq!(c.blockers.len(), 1);

        let rx = vec![view(
            caps("v4", &[], 24_000_000, 1_766_000_000, 0),
            Some((other, Priority::P3)),
        )];
        let plan = plan_coverage(
            &req(&targets, None, Priority::P3, ContentionPolicy::PreemptLower),
            &rx,
            &BandPolicy::default_rx_only(),
        );
        assert_eq!(plan.status, PlanStatus::Contention);
        let c = plan.contention.unwrap();
        assert!(
            !c.options
                .iter()
                .find(|o| o.on_contention == ContentionPolicy::PreemptLower)
                .unwrap()
                .available
        );
    }

    #[test]
    fn preemption_prefers_free_receivers() {
        let targets = vec![chan("twr", 118.7)];
        let other = sparks_proto::new_uuid_v7();
        let rx = vec![
            view(
                caps("a-busy", &[], 24_000_000, 1_766_000_000, 0),
                Some((other, Priority::P1)),
            ),
            view(caps("b-free", &[], 24_000_000, 1_766_000_000, 0), None),
        ];
        let plan = plan_coverage(
            &req(&targets, None, Priority::P3, ContentionPolicy::PreemptLower),
            &rx,
            &BandPolicy::default_rx_only(),
        );
        assert_eq!(plan.status, PlanStatus::Ok);
        assert_eq!(plan.windows[0].receiver_id, "b-free");
        assert!(plan.contention.is_none());
    }

    #[test]
    fn status_view_allowlists_hf_frontend_mode() {
        let with = |mode: &str| {
            status_view(&pb::ReceiverStatus {
                hf_frontend_mode: mode.into(),
                ..Default::default()
            })
            .hf_frontend_mode
        };
        assert_eq!(with("v4_upconverter").as_deref(), Some("v4_upconverter"));
        assert_eq!(
            with("direct_sampling_q").as_deref(),
            Some("direct_sampling_q")
        );
        for bad in ["", "evil; rm -rf", "V4_UPCONVERTER"] {
            assert_eq!(with(bad), None, "{bad}");
        }
        let json = serde_json::to_value(status_view(&pb::ReceiverStatus::default())).unwrap();
        assert!(json["hf_frontend_mode"].is_null());
    }

    #[test]
    fn named_bands_resolve() {
        assert_eq!(named_band("ham:2m").unwrap().tag, "2m");
        assert_eq!(named_band("2m").unwrap().name, "ham:2m");
        assert!(named_band("airband:KPHX").is_none());
        assert!(named_band("2m:typo").is_none());
        assert!(named_band("typo:2m").is_none());
        assert_eq!(named_band("HAM-2M").unwrap().tag, "2m");
        assert_eq!(named_band("ism 433").unwrap().tag, "ism433");
        assert_eq!(band_for_freq(1_090_000_000).unwrap().tag, "adsb");
    }

    #[test]
    fn band_table_matches_canonical_edges_every_25_khz_and_at_every_edge() {
        for (tag, lo, hi) in sparks_proto::CANONICAL_BAND_EDGES {
            let nb =
                named_band(tag).unwrap_or_else(|| panic!("{tag} missing from active band plan"));
            assert_eq!((nb.start_hz, nb.end_hz), (*lo, *hi), "{tag}");
        }
        assert_eq!(
            active_band_plan().allocations.len(),
            sparks_proto::CANONICAL_BAND_EDGES.len()
        );
        // Region 1 (Europe) schedules FM from 87.5 MHz and 2m at 144..146 MHz.
        let r1_2m = named_band_in_region("2m", sparks_proto::ItuRegion::Region1).unwrap();
        assert_eq!((r1_2m.start_hz, r1_2m.end_hz), (144_000_000, 146_000_000));
        assert_eq!(
            band_for_freq_in_region(87_500_000, sparks_proto::ItuRegion::Region1).map(|b| b.tag),
            Some("fm")
        );
        assert!(band_for_freq_in_region(146_520_000, sparks_proto::ItuRegion::Region1).is_none());

        // Frequency-range-keyed gain and merit override band-keyed tables and penalize uncertainty.
        let mut c = caps(
            "rx-measured",
            &["2m", "adsb"],
            24_000_000,
            1_766_000_000,
            10_000,
        );
        c.fixed_gain_table.insert("2m".into(), 29.7);
        c.freq_gain_table.push(pb::FreqRangeValue {
            start_hz: 144_000_000,
            end_hz: 148_000_000,
            value_db: 36.4,
            uncertainty_db: 0.0,
            sample_count: 10,
        });
        assert_eq!(fixed_gain_for_freq(&c, 146_520_000, "2m"), 36.4);
        c.freq_merit_table.push(pb::FreqRangeValue {
            start_hz: 1_088_000_000,
            end_hz: 1_092_000_000,
            value_db: 9.0,
            uncertainty_db: 1.5,
            sample_count: 25,
        });
        assert!((antenna_merit_for_freqs(&c, &[1_090_000_000], &["adsb"]) - 7.5).abs() < 1e-4);

        let edges = sparks_proto::CANONICAL_BAND_EDGES
            .iter()
            .flat_map(|(_, lo, hi)| [lo - 1, *lo, lo + 1, hi - 1, *hi, hi + 1]);
        for f in (500_000u64..=1_766_000_000)
            .step_by(25_000)
            .chain(edges)
            .chain([499_999, 1_766_000_001])
        {
            assert_eq!(
                band_for_freq(f).map(|b| b.tag),
                sparks_proto::canonical_band_for_freq(f),
                "{f} Hz"
            );
        }
        assert_eq!(band_for_freq(14_074_000).map(|b| b.tag), Some("20m"));
        assert_eq!(band_for_freq(14_074_000).unwrap().mode, TapMode::Usb);
        assert_eq!(band_for_freq(7_074_000).unwrap().mode, TapMode::Lsb);
        assert_eq!(band_for_freq(13_000_000).map(|b| b.tag), Some("hf"));
        for tag in [
            "160m", "80m", "60m", "40m", "30m", "20m", "17m", "15m", "12m", "10m",
        ] {
            let nb = named_band(tag).unwrap();
            assert_eq!(nb.channel_bw_hz, 2_800, "{tag}");
            let want = if matches!(tag, "160m" | "80m" | "40m") {
                TapMode::Lsb
            } else {
                TapMode::Usb
            };
            assert_eq!(nb.mode, want, "{tag}");
            assert_eq!(named_band(&format!("ham:{tag}")).unwrap().tag, tag);
        }
        assert_eq!(band_for_freq(87_500_000).map(|b| b.tag), Some("fm"));
        assert_eq!(
            band_for_freq(sparks_proto::APRS_NA_FREQ_HZ).map(|b| b.tag),
            Some("2m")
        );
    }

    #[test]
    fn tap_modes_round_trip_including_aprs_and_digital_voice() {
        for (raw, mode, pb_mode) in [
            ("am", TapMode::Am, pb::DemodMode::Am),
            ("nfm", TapMode::Nfm, pb::DemodMode::Nfm),
            ("wfm_mpx", TapMode::WfmMpx, pb::DemodMode::WfmMpx),
            ("raw_adsb", TapMode::RawAdsb, pb::DemodMode::RawAdsb),
            ("raw_iq", TapMode::RawIq, pb::DemodMode::RawIq),
            ("aprs", TapMode::Aprs, pb::DemodMode::Aprs),
            (
                "digital_voice",
                TapMode::DigitalVoice,
                pb::DemodMode::DigitalVoice,
            ),
            ("dmr", TapMode::Dmr, pb::DemodMode::Dmr),
            ("p25", TapMode::P25, pb::DemodMode::P25),
            ("ysf", TapMode::Ysf, pb::DemodMode::Ysf),
            ("nxdn", TapMode::Nxdn, pb::DemodMode::Nxdn),
        ] {
            assert_eq!(TapMode::parse(raw), Some(mode), "{raw}");
            assert_eq!(TapMode::parse(&raw.to_ascii_uppercase()), Some(mode));
            assert_eq!(mode.as_str(), raw);
            assert_eq!(mode.to_pb(), pb_mode);
            assert_eq!(serde_json::to_value(mode).unwrap(), serde_json::json!(raw));
            assert!(!mode.notch_tolerant() || matches!(mode, TapMode::RawAdsb | TapMode::RawIq));
            assert_eq!(
                mode.is_digital_voice(),
                matches!(
                    mode,
                    TapMode::DigitalVoice
                        | TapMode::Dmr
                        | TapMode::P25
                        | TapMode::Ysf
                        | TapMode::Nxdn
                )
            );
        }
        assert_eq!(TapMode::parse("wfm"), Some(TapMode::WfmMpx));
        assert_eq!(TapMode::parse("dstar"), None);
    }

    #[test]
    fn tap_modes_round_trip_hf_sideband_cw_and_weak_signal() {
        for (raw, mode, pb_mode) in [
            ("usb", TapMode::Usb, pb::DemodMode::Usb),
            ("lsb", TapMode::Lsb, pb::DemodMode::Lsb),
            ("cw", TapMode::Cw, pb::DemodMode::Cw),
            ("ft8", TapMode::Ft8, pb::DemodMode::Ft8),
            ("ft4", TapMode::Ft4, pb::DemodMode::Ft4),
            ("wspr", TapMode::Wspr, pb::DemodMode::Wspr),
        ] {
            assert_eq!(TapMode::parse(raw), Some(mode), "{raw}");
            assert_eq!(TapMode::parse(&raw.to_ascii_uppercase()), Some(mode));
            assert_eq!(mode.as_str(), raw);
            assert_eq!(mode.to_pb(), pb_mode);
            assert_eq!(serde_json::to_value(mode).unwrap(), serde_json::json!(raw));
            assert!(!mode.notch_tolerant() && !mode.is_digital_voice());
            assert_eq!(mode.is_weak_signal(), matches!(raw, "ft8" | "ft4" | "wspr"));
        }
    }

    #[test]
    fn hf_receiver_is_eligible_for_every_hf_subband() {
        let hf = pb::ReceiverCapabilities {
            supported_bands: vec!["hf".into()],
            antenna_band_gain_db: [("hf".to_string(), 3.0f32)].into_iter().collect(),
            fixed_gain_table: [("hf".to_string(), 12.5f32)].into_iter().collect(),
            ..Default::default()
        };
        let vhf = pb::ReceiverCapabilities {
            supported_bands: vec!["2m".into(), "airband".into()],
            ..Default::default()
        };
        let subband = pb::ReceiverCapabilities {
            supported_bands: vec!["20m".into()],
            ..Default::default()
        };
        for (tag, _, _) in sparks_proto::CANONICAL_BAND_EDGES {
            let is_hf = sparks_proto::is_hf_band_tag(tag);
            assert_eq!(band_compatible(&hf, Some(tag)), is_hf, "{tag}");
            assert!(!band_compatible(&vhf, Some(tag)) || !is_hf, "{tag}");
            if is_hf {
                assert_eq!(antenna_merit_db(&hf, &[tag]), 3.0, "{tag}");
                assert_eq!(fixed_gain_for(&hf, tag), 12.5, "{tag}");
            }
        }
        assert!(band_compatible(&hf, Some("ham:40m")));
        assert!(band_compatible(&subband, Some("20m")));
        assert!(!band_compatible(&subband, Some("40m")));
        assert!(!band_compatible(&subband, Some("hf")));
        assert!(band_tag_covers("HF", "ham_17m"));
        assert!(!band_tag_covers("10m", "hf"));
    }

    fn watch(
        targets: Vec<Target>,
        band: &str,
        priority: Priority,
        policy: ContentionPolicy,
    ) -> Watch {
        Watch {
            id: sparks_proto::new_uuid_v7(),
            name: "w".into(),
            priority,
            status: WatchStatus::Active,
            spec: WatchSpec {
                kind: WatchKind::BandWatch,
                band: Some(band.into()),
                profile: None,
                site_tag: None,
                targets,
                on_contention: policy,
            },
            created_at: Utc::now(),
        }
    }

    fn snapshot(receivers: Vec<pb::ReceiverCapabilities>) -> pb::ReceiverSnapshot {
        pb::ReceiverSnapshot {
            node_id: "node-a".into(),
            site_tag: "phx".into(),
            statuses: receivers
                .iter()
                .map(|r| pb::ReceiverStatus {
                    receiver_id: r.receiver_id.clone(),
                    receiver_generation: 3,
                    ..Default::default()
                })
                .collect(),
            receivers,
            ..Default::default()
        }
    }

    fn payloads(out: &[Outbound]) -> Vec<&pb::control_command::Payload> {
        out.iter()
            .filter_map(|o| o.command.payload.as_ref())
            .collect()
    }

    #[test]
    fn hold_dispatches_generation_bound_cover_and_revokes() {
        let fleet = FleetState::with_timing(
            BandPolicy::default_rx_only(),
            FleetTiming {
                hop_dwell: HOP_DWELL,
                preempt_cooldown: Duration::ZERO,
            },
        );
        let (tx, _rx) = mpsc::channel(64);
        let mut snap = snapshot(vec![
            caps("noo1", &["2m"], 24_000_000, 1_700_000_000, 0),
            caps("noo2", &["wideband"], 24_000_000, 1_700_000_000, 0),
        ]);
        snap.statuses[1].receiver_generation = 7;
        fleet.connect_node(&snap, tx);

        let survey = watch(
            vec![chan("wx", 162.475)],
            "noaa",
            Priority::P1,
            ContentionPolicy::Fail,
        );
        let plan = fleet.plan_watch(&survey);
        assert_eq!(plan.windows[0].receiver_id, "noo2");
        fleet.activate_watch(survey, plan);

        let w = watch(
            span_targets("2m", 144_000_000, 148_000_000, TapMode::Nfm),
            "2m",
            Priority::P2,
            ContentionPolicy::Hop,
        );
        let plan = fleet.plan_watch(&w);
        assert_eq!(plan.windows.len(), 2);
        assert!(plan.windows.iter().all(|w| w.receiver_id == "noo1"));
        let out = fleet.activate_watch(w.clone(), plan);
        assert!(
            payloads(&out)
                .iter()
                .any(|p| matches!(p, pb::control_command::Payload::ApplyAllocation(_)))
        );

        let hold = pb::HoldStateChange {
            receiver_id: "noo1".into(),
            receiver_generation: 3,
            hold_id: "hold-1".into(),
            active: true,
            center_freq_hz: 145_000_000,
            watch_id: w.id.to_string(),
            timestamp_unix_ms: 0,
        };
        let stale = pb::HoldStateChange {
            receiver_generation: 1,
            ..hold.clone()
        };
        assert!(fleet.handle_hold_change("node-a", &stale).is_empty());

        let out = fleet.handle_hold_change("node-a", &hold);
        let applies: Vec<&pb::ApplyAllocation> = payloads(&out)
            .into_iter()
            .filter_map(|p| match p {
                pb::control_command::Payload::ApplyAllocation(a) => Some(a),
                _ => None,
            })
            .collect();
        assert_eq!(applies.len(), 1);
        let alloc = applies[0].allocation.as_ref().unwrap();
        assert_eq!(alloc.receiver_id, "noo2");
        assert_eq!(alloc.hold_id, "hold-1");
        assert_eq!(applies[0].expected_generation, 7);
        assert!(alloc.center_freq_hz > 146_000_000);

        let (_, receivers) = fleet.snapshot();
        assert_eq!(
            receivers
                .iter()
                .find(|r| r.receiver_id == "noo2")
                .unwrap()
                .state,
            "cover"
        );

        let end = pb::HoldStateChange {
            active: false,
            ..hold
        };
        let out = fleet.handle_hold_change("node-a", &end);
        let revokes: Vec<_> = payloads(&out)
            .into_iter()
            .filter_map(|p| match p {
                pb::control_command::Payload::RevokeHoldCover(r) => Some(r),
                _ => None,
            })
            .collect();
        assert_eq!(revokes.len(), 1);
        assert_eq!(revokes[0].receiver_id, "noo2");
        assert_eq!(revokes[0].hold_id, "hold-1");
    }

    #[test]
    fn hold_cover_skips_incompatible_or_higher_priority_floaters() {
        let fleet = FleetState::new(BandPolicy::default_rx_only());
        let (tx, _rx) = mpsc::channel(64);
        fleet.connect_node(
            &snapshot(vec![
                caps("noo1", &["2m"], 24_000_000, 1_700_000_000, 0),
                caps("noo2", &["adsb"], 24_000_000, 1_700_000_000, 0),
            ]),
            tx,
        );
        let w = watch(
            span_targets("2m", 144_000_000, 148_000_000, TapMode::Nfm),
            "2m",
            Priority::P2,
            ContentionPolicy::Hop,
        );
        let plan = fleet.plan_watch(&w);
        fleet.activate_watch(w.clone(), plan);
        let hold = pb::HoldStateChange {
            receiver_id: "noo1".into(),
            receiver_generation: 3,
            hold_id: "hold-2".into(),
            active: true,
            center_freq_hz: 145_000_000,
            ..Default::default()
        };
        assert!(fleet.handle_hold_change("node-a", &hold).is_empty());
    }

    #[test]
    fn preempt_lower_watch_takes_receiver_and_victim_degrades() {
        let fleet = FleetState::new(BandPolicy::default_rx_only());
        let (tx, _rx) = mpsc::channel(64);
        fleet.connect_node(
            &snapshot(vec![caps("v4", &[], 24_000_000, 1_766_000_000, 0)]),
            tx,
        );
        let survey = watch(
            vec![chan("s", 162.5)],
            "noaa",
            Priority::P1,
            ContentionPolicy::Fail,
        );
        let plan = fleet.plan_watch(&survey);
        assert_eq!(plan.status, PlanStatus::Ok);
        fleet.activate_watch(survey.clone(), plan);

        let urgent = watch(
            vec![chan("twr", 118.7)],
            "airband",
            Priority::P3,
            ContentionPolicy::Fail,
        );
        assert_eq!(fleet.plan_watch(&urgent).status, PlanStatus::Contention);
        let urgent = Watch {
            spec: WatchSpec {
                on_contention: ContentionPolicy::PreemptLower,
                ..urgent.spec
            },
            ..urgent
        };
        let plan = fleet.plan_watch(&urgent);
        assert_eq!(plan.status, PlanStatus::Ok);
        fleet.activate_watch(urgent.clone(), plan);
        let ws = fleet.watch(survey.id).unwrap();
        assert_ne!(ws.plan.status, PlanStatus::Ok);
        let (_, receivers) = fleet.snapshot();
        assert_eq!(
            receivers[0].assignment.as_ref().unwrap().watch_id,
            urgent.id
        );

        fleet.deactivate_watch(urgent.id, WatchStatus::Stopped);
        let (_, receivers) = fleet.snapshot();
        assert_eq!(
            receivers[0].assignment.as_ref().unwrap().watch_id,
            survey.id
        );
    }

    #[test]
    fn antenna_band_merit_routes_workloads_to_best_aerial_with_discone_fallback() {
        let mut sdr_discone = caps(
            "sdr-4-discone",
            &["airband", "2m", "noaa", "ism433"],
            24_000_000,
            1_766_000_000,
            10_000,
        );
        sdr_discone.antenna_desc = "Wideband discone".into();
        sdr_discone.antenna_band_gain_db = HashMap::from([
            ("airband".into(), 1.5),
            ("2m".into(), 0.5),
            ("ism433".into(), 1.5),
        ]);

        let mut sdr_2m = caps(
            "sdr-3-2m",
            &["airband", "2m", "noaa"],
            24_000_000,
            1_766_000_000,
            10_000,
        );
        sdr_2m.antenna_desc = "High-gain 2m J-pole".into();
        sdr_2m.antenna_band_gain_db = HashMap::from([
            ("2m".into(), 6.0),
            ("noaa".into(), 2.5),
            ("airband".into(), 0.0),
        ]);

        let views = vec![view(sdr_discone.clone(), None), view(sdr_2m.clone(), None)];
        let policy = BandPolicy::default_rx_only();

        let ham_targets = vec![Target {
            label: "2m Calling".into(),
            freq_hz: 146_520_000,
            bw_hz: 12_500,
            mode: TapMode::Nfm,
            dynamic_energy: false,
        }];
        let ham_plan = plan_coverage(
            &req(
                &ham_targets,
                Some("2m"),
                Priority::P2,
                ContentionPolicy::Fail,
            ),
            &views,
            &policy,
        );
        assert_eq!(ham_plan.status, PlanStatus::Ok);
        assert_eq!(ham_plan.windows[0].receiver_id, "sdr-3-2m");

        let air_targets = vec![chan("Approach", 119.2)];
        let air_plan = plan_coverage(
            &req(
                &air_targets,
                Some("airband"),
                Priority::P2,
                ContentionPolicy::Fail,
            ),
            &views,
            &policy,
        );
        assert_eq!(air_plan.status, PlanStatus::Ok);
        assert_eq!(air_plan.windows[0].receiver_id, "sdr-4-discone");

        // When the 2m aerial is busy on a P3 watch, ham:2m cleanly falls back to the discone.
        let busy_views = vec![
            view(sdr_discone, None),
            view(sdr_2m, Some((sparks_proto::new_uuid_v7(), Priority::P3))),
        ];
        let fallback = plan_coverage(
            &req(
                &ham_targets,
                Some("2m"),
                Priority::P2,
                ContentionPolicy::Fail,
            ),
            &busy_views,
            &policy,
        );
        assert_eq!(fallback.status, PlanStatus::Ok);
        assert_eq!(fallback.windows[0].receiver_id, "sdr-4-discone");

        // Verify hop planning through FleetState::plan_watch honors antenna merit even when
        // a narrower receiver has lower antenna merit than a wider receiver.
        let fleet = FleetState::new(BandPolicy::default_rx_only());
        let (tx, _rx) = mpsc::channel(8);
        let mut narrow_low = caps(
            "sdr-narrow",
            &["airband"],
            24_000_000,
            1_766_000_000,
            10_000,
        );
        narrow_low.antenna_band_gain_db = HashMap::from([("airband".into(), 0.0)]);
        let mut wide_high = caps(
            "sdr-wide-air",
            &["airband", "2m", "noaa"],
            24_000_000,
            1_766_000_000,
            10_000,
        );
        wide_high.antenna_band_gain_db = HashMap::from([("airband".into(), 6.0)]);
        fleet.connect_node(&snapshot(vec![narrow_low, wide_high]), tx);

        // 3 targets spaced 3 MHz apart require 3 distinct 2 MHz windows across 2 receivers (hop plan).
        let hop_watch = Watch {
            id: sparks_proto::new_uuid_v7(),
            name: "air-hop".into(),
            priority: Priority::P2,
            status: WatchStatus::Active,
            spec: WatchSpec {
                kind: WatchKind::BandWatch,
                band: Some("airband".into()),
                profile: None,
                site_tag: None,
                targets: vec![
                    chan("118.2", 118.2),
                    chan("121.2", 121.2),
                    chan("124.2", 124.2),
                ],
                on_contention: ContentionPolicy::Hop,
            },
            created_at: Utc::now(),
        };
        let hop_plan = fleet.plan_watch(&hop_watch);
        assert_eq!(hop_plan.status, PlanStatus::Degraded);
        let high_count = hop_plan
            .windows
            .iter()
            .filter(|w| w.receiver_id == "sdr-wide-air")
            .count();
        let low_count = hop_plan
            .windows
            .iter()
            .filter(|w| w.receiver_id == "sdr-narrow")
            .count();
        assert_eq!(high_count, 2);
        assert_eq!(low_count, 1);
    }

    #[test]
    fn multinode_disconnect_fails_over_and_roof_pi_reconnect_reclaims_by_merit() {
        let fleet = FleetState::with_timing(
            BandPolicy::default_rx_only(),
            FleetTiming {
                hop_dwell: Duration::from_secs(5),
                preempt_cooldown: Duration::ZERO,
            },
        );
        let (tx_local, _rx_local) = mpsc::channel(16);
        let (tx_pi, _rx_pi) = mpsc::channel(16);

        let mut local_v4 = caps(
            "phx-v4-01",
            &["airband", "2m", "noaa", "adsb"],
            500_000,
            1_766_000_000,
            10_000,
        );
        local_v4.antenna_desc = "Indoor vertical dipole (VHF/2m)".into();
        local_v4.antenna_band_gain_db = HashMap::from([("2m".into(), 3.0), ("adsb".into(), -2.0)]);
        assert!(band_compatible(&local_v4, Some("ham_2m")));
        assert!(band_compatible(&local_v4, Some("ham:2m")));

        let mut roof_pi = caps("phx-roof-01", &["adsb"], 24_000_000, 1_766_000_000, 10_000);
        roof_pi.antenna_desc = "Roof 1090 MHz Collinear + SAW".into();
        roof_pi.antenna_band_gain_db = HashMap::from([("adsb".into(), 8.0)]);

        let snap_local = pb::ReceiverSnapshot {
            node_id: "node-phx-local".into(),
            site_tag: "PHX".into(),
            receivers: vec![local_v4],
            ..Default::default()
        };
        let snap_pi = pb::ReceiverSnapshot {
            node_id: "node-phx-roof-pi".into(),
            site_tag: "PHX".into(),
            receivers: vec![roof_pi],
            ..Default::default()
        };

        // 1. Start with ONLY the local node connected; ads-b watch lands on local indoor dongle.
        let (_c_local, _) = fleet.connect_node(&snap_local, tx_local);
        let adsb_watch = Watch {
            id: sparks_proto::new_uuid_v7(),
            name: "adsb:phx".into(),
            priority: Priority::P3,
            status: WatchStatus::Active,
            spec: WatchSpec {
                kind: WatchKind::Pinned,
                band: Some("adsb".into()),
                profile: None,
                site_tag: Some("PHX".into()),
                targets: vec![Target {
                    label: "1090 MHz ADS-B".into(),
                    freq_hz: 1_090_000_000,
                    bw_hz: 2_000_000,
                    mode: TapMode::RawAdsb,
                    dynamic_energy: false,
                }],
                on_contention: ContentionPolicy::Hop,
            },
            created_at: Utc::now(),
        };
        let plan0 = fleet.plan_watch(&adsb_watch);
        assert_eq!(plan0.status, PlanStatus::Ok);
        assert_eq!(plan0.windows[0].receiver_id, "phx-v4-01");
        let out_act = fleet.activate_watch(adsb_watch.clone(), plan0);
        assert!(out_act.iter().all(|o| o.node_id == "node-phx-local"));

        // 1b. A virtual stub advertising equal/higher merit must NOT steal a watch off real hardware,
        // and a 1090-only SAW receiver cannot cover VHF targets of a multi-band (band: None) watch.
        let mut virt_adsb = caps(
            "phx-virt-adsb",
            &["adsb"],
            24_000_000,
            1_766_000_000,
            10_000,
        );
        virt_adsb.is_virtual = true;
        virt_adsb.antenna_band_gain_db = HashMap::from([("adsb".into(), 8.0)]);
        let (tx_virt, _rx_virt) = mpsc::channel(8);
        let (c_virt, _) = fleet.connect_node(
            &pb::ReceiverSnapshot {
                node_id: "node-virt".into(),
                site_tag: "PHX".into(),
                receivers: vec![virt_adsb],
                ..Default::default()
            },
            tx_virt,
        );
        assert_eq!(
            fleet.watches()[0].plan.windows[0].receiver_id,
            "phx-v4-01",
            "virtual stub must not steal watch from physical hardware"
        );
        let vhf_patrol = Watch {
            id: sparks_proto::new_uuid_v7(),
            name: "vhf-check".into(),
            priority: Priority::P2,
            status: WatchStatus::Active,
            spec: WatchSpec {
                kind: WatchKind::BandWatch,
                band: None,
                profile: None,
                site_tag: Some("PHX".into()),
                targets: vec![Target {
                    label: "KUPD 97.9 FM".into(),
                    freq_hz: 97_900_000,
                    bw_hz: 200_000,
                    mode: TapMode::WfmMpx,
                    dynamic_energy: false,
                }],
                on_contention: ContentionPolicy::Fail,
            },
            created_at: Utc::now(),
        };
        let vhf_plan = fleet.plan_watch(&vhf_patrol);
        assert!(
            vhf_plan
                .windows
                .iter()
                .all(|w| w.receiver_id != "phx-virt-adsb"),
            "1090-only receiver must never cover FM target in band-agnostic watch"
        );
        let _ = fleet.disconnect_node("node-virt", c_virt);

        // 2. Remote roof Raspberry Pi connects -> ads-b migrates to +8 dB roof collinear & frees local!
        let (c_pi, out_pi) = fleet.connect_node(&snap_pi, tx_pi.clone());
        assert!(
            out_pi.iter().any(|o| o.node_id == "node-phx-roof-pi"
                && matches!(
                    o.command.payload,
                    Some(pb::control_command::Payload::ApplyAllocation(_))
                )),
            "roof Pi must receive ApplyAllocation for adsb:phx"
        );
        assert!(
            out_pi.iter().any(|o| o.node_id == "node-phx-local"
                && matches!(
                    o.command.payload,
                    Some(pb::control_command::Payload::ReleaseAllocation(_))
                )),
            "local node must receive ReleaseAllocation after handoff"
        );
        let ws_after_pi = fleet.watches();
        assert_eq!(ws_after_pi[0].plan.status, PlanStatus::Ok);
        assert_eq!(ws_after_pi[0].plan.windows[0].receiver_id, "phx-roof-01");

        // 2b. Mid-session snapshot from Pi must preserve conn_id so disconnect failover still fires!
        let _ = fleet.refresh_node(&snap_pi, c_pi);

        // 3. Remote roof Pi drops offline -> ads-b automatically fails over back to local node!
        let out_drop = fleet.disconnect_node("node-phx-roof-pi", c_pi);
        assert!(
            out_drop.iter().any(|o| o.node_id == "node-phx-local"
                && matches!(
                    o.command.payload,
                    Some(pb::control_command::Payload::ApplyAllocation(_))
                )),
            "local node must take over adsb:phx when roof Pi disconnects"
        );
        let ws_after_drop = fleet.watches();
        assert_eq!(ws_after_drop[0].plan.status, PlanStatus::Ok);
        assert_eq!(ws_after_drop[0].plan.windows[0].receiver_id, "phx-v4-01");
        let (nodes, receivers) = fleet.snapshot();
        assert_eq!(nodes.len(), 3);
        assert!(
            nodes
                .iter()
                .find(|n| n.node_id == "node-phx-local")
                .unwrap()
                .connected
        );
        assert!(
            !nodes
                .iter()
                .find(|n| n.node_id == "node-phx-roof-pi")
                .unwrap()
                .connected
        );
        let pi_info = receivers
            .iter()
            .find(|r| r.receiver_id == "phx-roof-01")
            .unwrap();
        assert!(!pi_info.connected);
        assert!(pi_info.assignment.is_none());

        // 4. Remote roof Pi comes back online -> smoothly reclaims adsb:phx again!
        let (_c_pi2, out_back) = fleet.connect_node(&snap_pi, tx_pi);
        assert!(out_back.iter().any(|o| o.node_id == "node-phx-roof-pi"
            && matches!(
                o.command.payload,
                Some(pb::control_command::Payload::ApplyAllocation(_))
            )));
        assert_eq!(
            fleet.watches()[0].plan.windows[0].receiver_id,
            "phx-roof-01"
        );
    }

    #[test]
    fn command_error_is_receiver_scoped_and_clears_on_accept() {
        let fleet = FleetState::new(BandPolicy::default_rx_only());
        let (tx, _rx) = mpsc::channel(16);
        let r1 = caps(
            "phx-v4-01",
            &["airband", "noaa"],
            500_000,
            1_766_000_000,
            10_000,
        );
        let r2 = caps(
            "phx-sim-01",
            &["airband"],
            24_000_000,
            1_766_000_000,
            10_000,
        );
        fleet.connect_node(
            &pb::ReceiverSnapshot {
                node_id: "node-phx-local".into(),
                site_tag: "PHX".into(),
                receivers: vec![r1, r2],
                ..Default::default()
            },
            tx,
        );
        let w = Watch {
            id: sparks_proto::new_uuid_v7(),
            name: "noaa".into(),
            priority: Priority::P2,
            status: WatchStatus::Active,
            spec: WatchSpec {
                kind: WatchKind::Pinned,
                band: Some("noaa".into()),
                profile: None,
                site_tag: Some("PHX".into()),
                targets: vec![Target {
                    label: "NOAA".into(),
                    freq_hz: 162_550_000,
                    bw_hz: 25_000,
                    mode: TapMode::Nfm,
                    dynamic_energy: false,
                }],
                on_contention: ContentionPolicy::Fail,
            },
            created_at: Utc::now(),
        };
        let w_id = w.id;
        let plan = fleet.plan_watch(&w);
        let out = fleet.activate_watch(w, plan);
        let cmd_id = out[0].command.command_id.clone();

        // Reject command for phx-v4-01 -> must NOT stamp phx-sim-01 on the same node.
        fleet.apply_command_result(
            "node-phx-local",
            &pb::CommandResult {
                command_id: cmd_id.clone(),
                accepted: false,
                error: "stale generation".into(),
                receiver_generation: 2,
            },
        );
        let (_, rxs) = fleet.snapshot();
        assert_eq!(
            rxs.iter()
                .find(|r| r.receiver_id == "phx-v4-01")
                .unwrap()
                .last_error
                .as_deref(),
            Some("stale generation")
        );
        assert!(
            rxs.iter()
                .find(|r| r.receiver_id == "phx-sim-01")
                .unwrap()
                .last_error
                .is_none(),
            "sibling receiver on same node must not inherit last_error"
        );

        // An accepted capture command must not mask a live allocation error.
        let (_, cap_out) = fleet
            .request_capture(
                pb::CaptureRequest {
                    capture_id: sparks_proto::new_uuid_v7().to_string(),
                    receiver_id: "phx-v4-01".into(),
                    freq_hz: 162_550_000,
                    bw_hz: 25_000,
                    ..Default::default()
                },
                "noaa",
            )
            .unwrap();
        fleet.apply_command_result(
            "node-phx-local",
            &pb::CommandResult {
                command_id: cap_out.command.command_id,
                accepted: true,
                error: String::new(),
                receiver_generation: 2,
            },
        );
        let (_, rxs2) = fleet.snapshot();
        assert_eq!(
            rxs2.iter()
                .find(|r| r.receiver_id == "phx-v4-01")
                .unwrap()
                .last_error
                .as_deref(),
            Some("stale generation")
        );

        // Next accepted allocation/release command for phx-v4-01 clears last_error.
        let stop_out = fleet.deactivate_watch(w_id, WatchStatus::Stopped);
        let rel_cmd_id = stop_out
            .iter()
            .find_map(|o| match &o.command.payload {
                Some(pb::control_command::Payload::ReleaseAllocation(rel))
                    if rel.receiver_id == "phx-v4-01" =>
                {
                    Some(o.command.command_id.clone())
                }
                _ => None,
            })
            .expect("expected ReleaseAllocation for phx-v4-01");
        fleet.apply_command_result(
            "node-phx-local",
            &pb::CommandResult {
                command_id: rel_cmd_id,
                accepted: true,
                error: String::new(),
                receiver_generation: 3,
            },
        );
        let (_, rxs3) = fleet.snapshot();
        assert!(
            rxs3.iter()
                .find(|r| r.receiver_id == "phx-v4-01")
                .unwrap()
                .last_error
                .is_none(),
            "accepted allocation/release command must clear last_error"
        );
    }

    #[test]
    fn windows_center_targets_away_from_passband_edge_and_preserve_overlap() {
        let rx = caps(
            "phx-v4-01",
            &["airband", "noaa", "ism433", "2m"],
            500_000,
            1_766_000_000,
            10_000,
        );
        let views = vec![view(rx, None)];
        let policy = BandPolicy::default_rx_only();

        // Single narrow target (NOAA 162.550) should sit deep inside a half-window, not on the edge.
        let noaa = vec![Target {
            label: "NOAA".into(),
            freq_hz: 162_550_000,
            bw_hz: 25_000,
            mode: TapMode::Nfm,
            dynamic_energy: false,
        }];
        let p_noaa = plan_coverage(
            &req(&noaa, Some("noaa"), Priority::P2, ContentionPolicy::Fail),
            &views,
            &policy,
        );
        let c_noaa = p_noaa.windows[0].center_freq_hz as i64;
        let offset = (162_550_000 - c_noaa).abs();
        assert!(
            (400_000..=600_000).contains(&offset),
            "NOAA should be centered in half-window (~500 kHz offset), got offset {offset} (center {c_noaa})"
        );

        // Notch-tolerant ISM 433.920 centers directly on 433.920 MHz.
        let ism = vec![Target {
            label: "ISM".into(),
            freq_hz: 433_920_000,
            bw_hz: 250_000,
            mode: TapMode::RawIq,
            dynamic_energy: false,
        }];
        let p_ism = plan_coverage(
            &req(&ism, Some("ism433"), Priority::P2, ContentionPolicy::Fail),
            &views,
            &policy,
        );
        assert_eq!(p_ism.windows[0].center_freq_hz, 433_920_000);

        // 3-channel KPHX airband (118.7, 119.2, 120.9) keeps 119.2 covered cleanly with edge margin.
        let air = vec![
            chan("South", 118.7),
            chan("Approach", 119.2),
            chan("North", 120.9),
        ];
        let p_air = plan_coverage(
            &req(&air, Some("airband"), Priority::P2, ContentionPolicy::Hop),
            &views,
            &policy,
        );
        assert_eq!(p_air.windows.len(), 2);
        for w in &p_air.windows {
            let lo = w.center_freq_hz as i64 - 1_000_000;
            let hi = w.center_freq_hz as i64 + 1_000_000;
            for &ti in &w.targets {
                let f = air[ti].freq_hz as i64;
                assert!(
                    f - lo >= 100_000 && hi - f >= 100_000,
                    "target {f} too close to window edges [{lo}, {hi}]"
                );
            }
        }
    }

    #[test]
    fn multiband_pinned_watch_tags_each_window_and_prefers_physical_capture() {
        let fleet = FleetState::new(BandPolicy::default_rx_only());
        let (tx, _rx) = mpsc::channel(32);
        let hw = caps(
            "phx-v4-01",
            &["airband", "2m"],
            500_000,
            1_766_000_000,
            10_000,
        );
        let mut sim = caps(
            "phx-sim-01",
            &["airband", "2m"],
            24_000_000,
            1_766_000_000,
            10_000,
        );
        sim.is_virtual = true;
        fleet.connect_node(
            &pb::ReceiverSnapshot {
                node_id: "node-local".into(),
                site_tag: "PHX".into(),
                receivers: vec![hw, sim],
                statuses: vec![
                    pb::ReceiverStatus {
                        receiver_id: "phx-v4-01".into(),
                        center_freq_hz: 146_730_000,
                        sample_rate_hz: 2_400_000,
                        receiver_generation: 1,
                        ..Default::default()
                    },
                    pb::ReceiverStatus {
                        receiver_id: "phx-sim-01".into(),
                        center_freq_hz: 118_950_000,
                        sample_rate_hz: 2_400_000,
                        receiver_generation: 1,
                        ..Default::default()
                    },
                ],
                ..Default::default()
            },
            tx,
        );
        assert!(!fleet.is_virtual_receiver("phx-v4-01"));
        assert!(fleet.is_virtual_receiver("phx-sim-01"));

        // Watch declares band="airband" with both airband and 2m targets; band_for_freq
        // must tag the 146.73 MHz window as "2m" and keep phx-v4-01 out of band_receivers("airband")
        // while tuned to 146.73 MHz.
        let win_2m = WindowAlloc {
            center_freq_hz: 146_730_000,
            sample_rate_hz: 2_400_000,
            targets: vec![1],
        };
        let targets = vec![
            chan("Approach", 119.2),
            chan("W7ARA", 146.94),
            chan("ISM", 433.92),
        ];
        assert_eq!(window_band(Some("airband"), &win_2m, &targets), "2m");
        // Aliases are canonicalized so allocations, fixed-gain lookups and stored rows agree.
        assert_eq!(window_band(Some("ham_2m"), &win_2m, &targets), "2m");
        let win_ism = WindowAlloc {
            center_freq_hz: 433_920_000,
            sample_rate_hz: 2_400_000,
            targets: vec![2],
        };
        assert_eq!(band_for_freq(433_920_000).unwrap().tag, "ism433");
        assert_eq!(window_band(Some("ism433"), &win_ism, &targets), "ism433");
        assert_eq!(window_band(Some("70cm"), &win_ism, &targets), "70cm");
        assert_eq!(window_band(None, &win_ism, &targets), "ism433");
        assert_eq!(
            fleet
                .band_receivers("airband")
                .into_iter()
                .map(|(id, _, _)| id)
                .collect::<Vec<_>>(),
            vec!["phx-sim-01"]
        );
        assert_eq!(
            fleet
                .band_receivers("2m")
                .into_iter()
                .map(|(id, _, _)| id)
                .collect::<Vec<_>>(),
            vec!["phx-v4-01"]
        );

        // When both physical and virtual receivers cover 119.2 MHz, request_capture prefers physical.
        fleet.apply_status(
            "node-local",
            pb::ReceiverStatus {
                receiver_id: "phx-v4-01".into(),
                center_freq_hz: 118_950_000,
                sample_rate_hz: 2_400_000,
                receiver_generation: 2,
                ..Default::default()
            },
        );
        let (rec, _) = fleet
            .request_capture(
                pb::CaptureRequest {
                    capture_id: sparks_proto::new_uuid_v7().to_string(),
                    freq_hz: 119_200_000,
                    bw_hz: 25_000,
                    ..Default::default()
                },
                "airband",
            )
            .unwrap();
        assert_eq!(rec.receiver_id, "phx-v4-01");
    }

    #[test]
    fn conn_id_fencing_and_priority_update() {
        let fleet = FleetState::new(BandPolicy::default_rx_only());
        let snap = pb::ReceiverSnapshot {
            node_id: "node-1".into(),
            site_tag: "phx".into(),
            receivers: vec![caps(
                "rx-1",
                &["airband"],
                24_000_000,
                1_766_000_000,
                10_000,
            )],
            statuses: vec![pb::ReceiverStatus {
                receiver_id: "rx-1".into(),
                center_freq_hz: 0,
                sample_rate_hz: 2_400_000,
                receiver_generation: 0,
                ..Default::default()
            }],
            ..Default::default()
        };
        let (tx1, _rx1) = mpsc::channel(8);
        let (conn1, _) = fleet.connect_node(&snap, tx1);

        // Reconnect replaces conn1 with conn2.
        let (tx2, _rx2) = mpsc::channel(8);
        let (conn2, _) = fleet.connect_node(&snap, tx2);
        assert_ne!(conn1, conn2);

        // Activate a watch to get a real command_id for testing stale command result fencing.
        let mut watch = Watch {
            id: sparks_proto::new_uuid_v7(),
            name: "w-prio".into(),
            priority: Priority::P3,
            status: WatchStatus::Active,
            spec: WatchSpec {
                kind: WatchKind::Pinned,
                band: Some("airband".into()),
                profile: None,
                site_tag: Some("phx".into()),
                targets: vec![chan("Approach", 119.2)],
                on_contention: ContentionPolicy::Fail,
            },
            created_at: Utc::now(),
        };
        let plan = fleet.plan_watch(&watch);
        let out = fleet.activate_watch(watch.clone(), plan);
        let cmd_id = out[0].command.command_id.clone();

        // Stale conn1 status and command error must be ignored.
        fleet.apply_status_for_conn(
            "node-1",
            Some(conn1),
            pb::ReceiverStatus {
                receiver_id: "rx-1".into(),
                center_freq_hz: 162_550_000,
                sample_rate_hz: 2_400_000,
                receiver_generation: 99,
                ..Default::default()
            },
        );
        fleet.apply_command_result_for_conn(
            "node-1",
            Some(conn1),
            &pb::CommandResult {
                command_id: cmd_id,
                accepted: false,
                error: "stale failure".into(),
                receiver_generation: 99,
            },
        );
        let (_, rxs) = fleet.snapshot();
        assert_eq!(rxs[0].status.as_ref().unwrap().center_freq_hz, 0);
        assert!(rxs[0].last_error.is_none());

        // Current conn2 status is applied.
        fleet.apply_status_for_conn(
            "node-1",
            Some(conn2),
            pb::ReceiverStatus {
                receiver_id: "rx-1".into(),
                center_freq_hz: 119_200_000,
                sample_rate_hz: 2_400_000,
                receiver_generation: 1,
                ..Default::default()
            },
        );
        let (_, rxs) = fleet.snapshot();
        assert_eq!(rxs[0].status.as_ref().unwrap().center_freq_hz, 119_200_000);

        // Priority-only watch update refreshes assignment.priority.
        assert_eq!(
            fleet.read().receivers["rx-1"]
                .assignment
                .as_ref()
                .unwrap()
                .priority,
            Priority::P3
        );
        watch.priority = Priority::P1;
        let plan2 = fleet.plan_watch(&watch);
        fleet.activate_watch(watch, plan2);
        assert_eq!(
            fleet.read().receivers["rx-1"]
                .assignment
                .as_ref()
                .unwrap()
                .priority,
            Priority::P1
        );
    }

    #[test]
    fn hardware_failure_triggers_failover_and_duplicate_receiver_id_is_ignored() {
        let fleet = FleetState::with_timing(
            BandPolicy::default_rx_only(),
            FleetTiming {
                hop_dwell: Duration::from_secs(10),
                preempt_cooldown: Duration::ZERO,
            },
        );
        let mut rx_hw = caps("rx-hw", &["airband"], 500_000, 1_766_000_000, 10_000);
        rx_hw.antenna_band_gain_db.insert("airband".into(), 6.0);
        let rx_backup = caps("rx-backup", &["airband"], 500_000, 1_766_000_000, 10_000);
        let (tx1, _rx1) = mpsc::channel(16);
        let (conn1, _) = fleet.connect_node(
            &pb::ReceiverSnapshot {
                node_id: "node-a".into(),
                site_tag: "PHX".into(),
                receivers: vec![rx_hw.clone(), rx_backup],
                statuses: vec![
                    pb::ReceiverStatus {
                        receiver_id: "rx-hw".into(),
                        receiver_generation: 1,
                        ..Default::default()
                    },
                    pb::ReceiverStatus {
                        receiver_id: "rx-backup".into(),
                        receiver_generation: 1,
                        ..Default::default()
                    },
                ],
                ..Default::default()
            },
            tx1,
        );

        // Second node advertising colliding receiver_id "rx-hw" must NOT hijack it from node-a.
        let (tx2, _rx2) = mpsc::channel(16);
        fleet.connect_node(
            &pb::ReceiverSnapshot {
                node_id: "node-b".into(),
                site_tag: "PHX".into(),
                receivers: vec![rx_hw],
                ..Default::default()
            },
            tx2,
        );
        let (_, rxs) = fleet.snapshot();
        assert_eq!(
            rxs.iter()
                .find(|r| r.receiver_id == "rx-hw")
                .unwrap()
                .node_id,
            "node-a"
        );

        // Watch lands on higher-merit rx-hw.
        let w = Watch {
            id: sparks_proto::new_uuid_v7(),
            name: "air-failover".into(),
            priority: Priority::P2,
            status: WatchStatus::Active,
            spec: WatchSpec {
                kind: WatchKind::Pinned,
                band: Some("airband".into()),
                profile: None,
                site_tag: Some("PHX".into()),
                targets: vec![chan("Tower", 118.7)],
                on_contention: ContentionPolicy::Fail,
            },
            created_at: Utc::now(),
        };
        let plan = fleet.plan_watch(&w);
        assert_eq!(plan.windows[0].receiver_id, "rx-hw");
        fleet.activate_watch(w, plan);

        // Unplugging rx-hw (hardware_failed=true) immediately fails the watch over to rx-backup.
        let out = fleet.apply_status_for_conn(
            "node-a",
            Some(conn1),
            pb::ReceiverStatus {
                receiver_id: "rx-hw".into(),
                receiver_generation: 2,
                hardware_failed: true,
                ..Default::default()
            },
        );
        assert!(
            !out.is_empty(),
            "hardware failure should emit failover apply"
        );
        let (_, rxs) = fleet.snapshot();
        let hw = rxs.iter().find(|r| r.receiver_id == "rx-hw").unwrap();
        let backup = rxs.iter().find(|r| r.receiver_id == "rx-backup").unwrap();
        assert_eq!(hw.state, "faulted");
        assert!(hw.assignment.is_none());
        assert!(backup.assignment.is_some());

        // Replugging rx-hw (hardware_failed=false) reclaims the higher-merit dongle on rebalance.
        let out2 = fleet.apply_status_for_conn(
            "node-a",
            Some(conn1),
            pb::ReceiverStatus {
                receiver_id: "rx-hw".into(),
                receiver_generation: 3,
                hardware_failed: false,
                ..Default::default()
            },
        );
        assert!(!out2.is_empty(), "hardware recovery should reclaim watch");
        let (_, rxs) = fleet.snapshot();
        assert!(
            rxs.iter()
                .find(|r| r.receiver_id == "rx-hw")
                .unwrap()
                .assignment
                .is_some()
        );
    }

    fn connected_fleet(
        receivers: Vec<pb::ReceiverCapabilities>,
    ) -> (FleetState, mpsc::Receiver<pb::ControlCommand>) {
        let fleet = FleetState::new(BandPolicy::default_rx_only());
        let (tx, rx) = mpsc::channel(64);
        let statuses = receivers
            .iter()
            .map(|r| pb::ReceiverStatus {
                receiver_id: r.receiver_id.clone(),
                receiver_generation: 1,
                center_freq_hz: 119_000_000,
                sample_rate_hz: 2_400_000,
                ..Default::default()
            })
            .collect();
        fleet.connect_node(
            &pb::ReceiverSnapshot {
                node_id: "node-a".into(),
                site_tag: "phx".into(),
                receivers,
                statuses,
                ..Default::default()
            },
            tx,
        );
        (fleet, rx)
    }

    fn assigned_watch(fleet: &FleetState, receiver_id: &str) -> Option<Uuid> {
        fleet
            .snapshot()
            .1
            .into_iter()
            .find(|r| r.receiver_id == receiver_id)
            .and_then(|r| r.assignment.map(|a| a.watch_id))
    }

    #[test]
    fn bands_canonicalize_including_hf_and_wide_2m_channels() {
        assert_eq!(canonicalize_band("ham_2m"), Some("2m"));
        assert_eq!(canonicalize_band("ham:2m"), Some("2m"));
        assert_eq!(canonicalize_band("ism_433"), Some("ism433"));
        assert_eq!(canonicalize_band("HF"), Some("hf"));
        assert_eq!(canonicalize_band("nope"), None);
        assert_eq!(band_for_freq(7_200_000).unwrap().tag, "40m");
        assert_eq!(band_for_freq(6_000_000).unwrap().tag, "hf");
        assert_eq!(band_for_freq(500_000).unwrap().tag, "hf");
        assert!(band_for_freq(30_000_001).is_none());
        assert_eq!(named_band("ham:2m").unwrap().channel_bw_hz, 25_000);
        let aliases = band_aliases("2m").unwrap();
        for a in ["2m", "ham:2m", "ham_2m"] {
            assert!(
                aliases.contains(&a.to_string()),
                "{a} missing from {aliases:?}"
            );
        }
        let hf = band_filter_values("HF").unwrap();
        for v in ["hf", "20m", "ham:20m", "160m", "10m"] {
            assert!(hf.contains(&v.to_string()), "{v} missing from {hf:?}");
        }
        assert!(!band_aliases("hf").unwrap().contains(&"20m".to_string()));
        assert_eq!(band_filter_values("20m"), band_aliases("20m"));
        assert_eq!(band_filter_values("all"), None);
        assert_eq!(band_aliases("all"), None);
        assert_eq!(band_aliases(" "), None);
        assert_eq!(band_aliases("custom"), Some(vec!["custom".to_string()]));
    }

    #[test]
    fn fixed_gain_never_falls_back_to_zero_db() {
        let mut c = caps("rx", &["airband", "2m"], 24_000_000, 1_766_000_000, 0);
        c.fixed_gain_table = [("airband".to_string(), 29.7), ("2m".to_string(), 32.8)].into();
        assert_eq!(fixed_gain_for(&c, "ham_2m"), 32.8);
        assert_eq!(
            fixed_gain_for(&c, "ism915"),
            29.7,
            "unmapped band uses airband gain"
        );
        c.fixed_gain_table = [
            ("2m".to_string(), 32.8),
            ("70cm".to_string(), 36.4),
            ("noaa".to_string(), 40.2),
        ]
        .into();
        assert_eq!(fixed_gain_for(&c, "ism915"), 36.4, "then the median gain");
        c.fixed_gain_table.clear();
        assert_eq!(fixed_gain_for(&c, "hf"), DEFAULT_FIXED_GAIN_DB);
    }

    #[test]
    fn unknown_simulated_receivers_never_fail_open_as_physical() {
        let fleet = FleetState::new(BandPolicy::default_rx_only());
        assert!(fleet.is_virtual_receiver("phx-sim-02"));
        assert!(fleet.is_virtual_receiver("roof-virtual-1"));
        assert!(!fleet.is_virtual_receiver("phx-v4-01"));
        assert!(!fleet.is_virtual_receiver("noo2"));
    }

    #[test]
    fn physical_wins_merit_ties_only_with_explicit_band_support() {
        let policy = BandPolicy::default_rx_only();
        let targets = [chan("Approach", 119.2)];
        let mut sim = caps("a-sim", &["airband"], 24_000_000, 1_766_000_000, 0);
        sim.is_virtual = true;
        let hw = caps(
            "z-hw",
            &["airband", "2m", "noaa", "fm"],
            24_000_000,
            1_766_000_000,
            0,
        );
        let r = req(
            &targets,
            Some("airband"),
            Priority::P2,
            ContentionPolicy::Fail,
        );
        let plan = plan_coverage(&r, &[view(sim.clone(), None), view(hw, None)], &policy);
        assert_eq!(plan.windows[0].receiver_id, "z-hw");
        let wide_hw = caps("z-hw", &[], 24_000_000, 1_766_000_000, 0);
        let plan = plan_coverage(&r, &[view(sim.clone(), None), view(wide_hw, None)], &policy);
        assert_eq!(
            plan.windows[0].receiver_id, "a-sim",
            "without explicit hardware support the specialized simulator keeps its tie"
        );
        let mut strong_sim = sim;
        strong_sim.antenna_band_gain_db = [("airband".to_string(), 6.0)].into();
        let hw = caps("z-hw", &["airband"], 24_000_000, 1_766_000_000, 0);
        let plan = plan_coverage(&r, &[view(strong_sim, None), view(hw, None)], &policy);
        assert_eq!(
            plan.windows[0].receiver_id, "a-sim",
            "the tie-breaker never overrides real antenna merit"
        );
    }

    #[test]
    fn stale_plans_never_displace_a_peer_watch() {
        let (fleet, _rx) =
            connected_fleet(vec![caps("rx", &["airband"], 24_000_000, 1_766_000_000, 0)]);
        let a = watch(
            vec![chan("Approach", 119.2)],
            "airband",
            Priority::P3,
            ContentionPolicy::Fail,
        );
        let b = watch(
            vec![chan("Tower", 125.0)],
            "airband",
            Priority::P3,
            ContentionPolicy::Fail,
        );
        let plan_a = fleet.plan_watch(&a);
        let stale_b = fleet.plan_watch(&b);
        assert_eq!(stale_b.status, PlanStatus::Ok);
        fleet.activate_watch(a.clone(), plan_a);
        assert_eq!(assigned_watch(&fleet, "rx"), Some(a.id));

        // Activation re-plans under the lock: the receiver is now held by an equal-priority watch.
        fleet.activate_watch(b.clone(), stale_b.clone());
        assert_eq!(assigned_watch(&fleet, "rx"), Some(a.id));
        assert_eq!(
            fleet.watch(b.id).unwrap().plan.status,
            PlanStatus::Contention
        );

        // install_plan itself refuses a stale window that declares no preemption.
        let out = {
            let mut inner = fleet.write();
            fleet.install_plan(&mut inner, b.id, stale_b)
        };
        assert!(out.is_empty());
        assert_eq!(assigned_watch(&fleet, "rx"), Some(a.id));
        let stored = fleet.watch(b.id).unwrap().plan;
        assert_eq!(stored.status, PlanStatus::Contention);
        assert!(stored.windows.is_empty());
        assert_eq!(stored.report.continuous_pct, 0.0);
        assert_eq!(stored.report.uncovered_targets.len(), 1);
    }

    #[test]
    fn capture_grants_carry_window_and_command_results_report_them() {
        let (fleet, mut rx) = connected_fleet(vec![caps(
            "rx",
            &["airband", "2m"],
            24_000_000,
            1_766_000_000,
            0,
        )]);
        let capture_id = sparks_proto::new_uuid_v7().to_string();
        let (record, out) = fleet
            .request_capture(
                pb::CaptureRequest {
                    capture_id: capture_id.clone(),
                    receiver_id: "rx".into(),
                    freq_hz: 146_940_000,
                    bw_hz: 25_000,
                    t0_unix_ms: 1_765_000_000_000,
                    t1_unix_ms: 1_765_000_030_000,
                    include_spectrogram: true,
                    ..Default::default()
                },
                "ham_2m",
            )
            .unwrap();
        assert_eq!(record.band, "2m");
        assert_eq!(record.site_tag, "phx");
        assert!(!record.is_virtual);
        assert_eq!(record.t0.timestamp_millis(), 1_765_000_000_000);
        assert_eq!(record.t1.timestamp_millis(), 1_765_000_030_000);
        let cmd_id = out.command.command_id.clone();
        drop(out);
        while rx.try_recv().is_ok() {}
        let outcome = fleet.apply_command_result(
            "node-a",
            &pb::CommandResult {
                command_id: cmd_id,
                accepted: false,
                error: "rewind window evicted".into(),
                ..Default::default()
            },
        );
        assert_eq!(
            outcome,
            Some(CaptureCommandOutcome {
                capture_id,
                accepted: false,
                error: "rewind window evicted".into(),
            })
        );
        assert_eq!(
            fleet.apply_command_result(
                "node-a",
                &pb::CommandResult {
                    command_id: "unknown".into(),
                    accepted: true,
                    ..Default::default()
                },
            ),
            None
        );
    }

    #[test]
    fn hold_cover_never_recruits_virtual_or_cross_site_floaters() {
        let cover_for = |float: pb::ReceiverCapabilities| -> usize {
            let fleet = FleetState::with_timing(
                BandPolicy::default_rx_only(),
                FleetTiming {
                    hop_dwell: HOP_DWELL,
                    preempt_cooldown: Duration::ZERO,
                },
            );
            let (tx, _rx) = mpsc::channel(64);
            fleet.connect_node(
                &snapshot(vec![
                    caps("noo1", &["2m"], 24_000_000, 1_700_000_000, 0),
                    float,
                ]),
                tx,
            );
            let survey = watch(
                vec![chan("wx", 162.475)],
                "noaa",
                Priority::P1,
                ContentionPolicy::Fail,
            );
            let plan = fleet.plan_watch(&survey);
            assert_eq!(plan.windows[0].receiver_id, "noo2");
            fleet.activate_watch(survey, plan);
            let w = watch(
                span_targets("2m", 144_000_000, 148_000_000, TapMode::Nfm),
                "2m",
                Priority::P2,
                ContentionPolicy::Hop,
            );
            let plan = fleet.plan_watch(&w);
            assert!(plan.windows.iter().all(|w| w.receiver_id == "noo1"));
            fleet.activate_watch(w.clone(), plan);
            let out = fleet.handle_hold_change(
                "node-a",
                &pb::HoldStateChange {
                    receiver_id: "noo1".into(),
                    receiver_generation: 3,
                    hold_id: "hold-iso".into(),
                    active: true,
                    center_freq_hz: 145_000_000,
                    watch_id: w.id.to_string(),
                    timestamp_unix_ms: 0,
                },
            );
            payloads(&out)
                .into_iter()
                .filter(|p| matches!(p, pb::control_command::Payload::ApplyAllocation(_)))
                .count()
        };
        let wide = || caps("noo2", &["wideband"], 24_000_000, 1_700_000_000, 0);
        assert_eq!(cover_for(wide()), 1, "same-site physical floater covers");
        let mut virt = wide();
        virt.is_virtual = true;
        assert_eq!(cover_for(virt), 0, "a physical hold never recruits a stub");
        let mut far = wide();
        far.site_tag = "tus".into();
        assert_eq!(cover_for(far), 0, "a hold never recruits another site");
    }

    #[test]
    fn expired_in_memory_capture_grants_are_not_honored() {
        let (fleet, _rx) =
            connected_fleet(vec![caps("rx", &["airband"], 24_000_000, 1_766_000_000, 0)]);
        let capture_id = sparks_proto::new_uuid_v7().to_string();
        fleet
            .request_capture(
                pb::CaptureRequest {
                    capture_id: capture_id.clone(),
                    receiver_id: "rx".into(),
                    freq_hz: 119_250_000,
                    bw_hz: 25_000,
                    include_spectrogram: true,
                    ..Default::default()
                },
                "airband",
            )
            .unwrap();
        assert!(fleet.capture(&capture_id).is_some());
        fleet
            .write()
            .captures
            .get_mut(&capture_id)
            .unwrap()
            .requested_at -= crate::state::CAPTURE_GRANT_TTL + chrono::Duration::seconds(1);
        assert!(fleet.capture(&capture_id).is_none());
        fleet.cancel_capture(&capture_id);
        assert!(!fleet.read().captures.contains_key(&capture_id));
    }

    /// Aircraft around a receiver near Berlin, far outside any default site: one position per
    /// aircraft, spread over the receiver's coverage on every bearing.
    fn aircraft_around(site: (f64, f64), count: usize) -> Vec<(String, f64, f64)> {
        (0..count)
            .map(|i| {
                let bearing = (i as f64 * 137.5).rem_euclid(360.0);
                let range_km = 20.0 + (i * 53 % 280) as f64;
                let (lat, lon) = crate::views::destination_point(site.0, site.1, bearing, range_km);
                (format!("{:06x}", 0x3c_0000 + i), lat, lon)
            })
            .collect()
    }

    #[test]
    fn a_receiver_without_a_site_takes_the_one_its_aircraft_imply() {
        let fleet = FleetState::new(BandPolicy::default_rx_only());
        let (tx, _rx) = mpsc::channel(64);
        let unlocated = caps("rx-adsb", &["adsb"], 24_000_000, 1_766_000_000, 0);
        let mut located = caps("rx-home", &["adsb"], 24_000_000, 1_766_000_000, 0);
        (located.lat, located.lon) = (33.4484, -112.074);
        located.site_tag = "ELSEWHERE".into();
        let snap = snapshot(vec![unlocated.clone(), located.clone()]);
        let (conn_id, _) = fleet.connect_node(&snap, tx);
        let site_of = |id: &str| {
            let (_, receivers) = fleet.snapshot();
            let r = receivers.into_iter().find(|r| r.receiver_id == id).unwrap();
            (r.lat, r.lon)
        };
        assert_eq!(site_of("rx-adsb"), (0.0, 0.0));
        assert_eq!(fleet.receiver_location("rx-adsb"), None);

        let truth = (52.52, 13.40);
        let heard = aircraft_around(truth, 30);
        for (icao, lat, lon) in &heard[..crate::merit::SITE_MIN_AIRCRAFT - 1] {
            fleet.observe_adsb_position("rx-adsb", icao, *lat, *lon);
        }
        assert_eq!(fleet.receiver_location("rx-adsb"), None, "too few aircraft");
        for (icao, lat, lon) in &heard {
            fleet.observe_adsb_position("rx-adsb", icao, *lat, *lon);
            fleet.observe_adsb_position("rx-home", icao, *lat, *lon);
        }
        let (lat, lon) = site_of("rx-adsb");
        let miss_km = crate::views::haversine_km(truth.0, truth.1, lat, lon);
        assert!(miss_km < 50.0, "located {miss_km:.0} km from the receiver");
        assert_eq!(fleet.receiver_location("rx-adsb"), Some((lat, lon)));
        assert_eq!(
            site_of("rx-home"),
            (33.4484, -112.074),
            "a configured site never moves"
        );

        fleet.refresh_node(&snap, conn_id);
        assert_eq!(
            site_of("rx-adsb"),
            (lat, lon),
            "a node snapshot with no site keeps the located one"
        );
    }

    #[test]
    fn a_receiver_without_a_site_uses_a_located_peer_at_its_site() {
        let fleet = FleetState::new(BandPolicy::default_rx_only());
        let (tx, _rx) = mpsc::channel(64);
        let mut voice = caps("rx-voice", &["2m"], 24_000_000, 1_766_000_000, 0);
        voice.site_tag = "PHX".into();
        let mut adsb = caps("rx-adsb", &["adsb"], 24_000_000, 1_766_000_000, 0);
        adsb.site_tag = "PHX".into();
        let mut away = caps("rx-away", &["2m"], 24_000_000, 1_766_000_000, 0);
        away.site_tag = "DEN".into();
        fleet.connect_node(&snapshot(vec![voice, adsb, away]), tx);
        assert_eq!(fleet.receiver_location("rx-voice"), None);

        for (icao, lat, lon) in &aircraft_around((52.52, 13.40), 30) {
            fleet.observe_adsb_position("rx-adsb", icao, *lat, *lon);
        }
        let site = fleet.receiver_location("rx-adsb").expect("rx-adsb located");
        assert_eq!(fleet.receiver_location("rx-voice"), Some(site));
        assert_eq!(
            fleet.receiver_location("rx-away"),
            None,
            "another site stays unlocated"
        );
    }

    #[test]
    fn birdie_masks_ride_allocations_and_redispatch_only_on_change() {
        let fleet = FleetState::new(BandPolicy::default_rx_only());
        let (tx, _rx) = mpsc::channel(64);
        let mut c = caps("noo1", &["2m"], 24_000_000, 1_700_000_000, 0);
        c.bias_t_enabled = true;
        c.tuner_bw_hz = 1_500_000;
        c.rtl_agc_enabled = false;
        c.direct_sampling_mode = 2;
        c.supported_sample_rates_hz = vec![240_000, 1_024_000, 2_400_000];
        fleet.connect_node(&snapshot(vec![c]), tx);
        let allocs = |out: &[Outbound]| -> Vec<pb::AllocationSpec> {
            payloads(out)
                .into_iter()
                .filter_map(|p| match p {
                    pb::control_command::Payload::ApplyAllocation(a) => a.allocation.clone(),
                    _ => None,
                })
                .collect()
        };
        let w = watch(
            vec![chan("W7ARA", 146.94)],
            "2m",
            Priority::P2,
            ContentionPolicy::Hop,
        );
        let plan = fleet.plan_watch(&w);
        let first = allocs(&fleet.activate_watch(w, plan));
        assert_eq!(first.len(), 1);
        assert!(first[0].birdie_masks.is_empty());

        let mask = |f: u64| pb::BirdieMask {
            freq_hz: f,
            half_bw_hz: 15_000,
        };
        let mut masks: HashMap<String, Vec<pb::BirdieMask>> = HashMap::new();
        masks.insert("noo1".into(), vec![mask(440_000_000), mask(147_040_000)]);
        masks.insert("other-rx".into(), vec![mask(146_960_000)]);
        let re = allocs(&fleet.set_birdie_masks(masks.clone()));
        assert_eq!(re.len(), 1, "in-span mask change re-dispatches");
        assert_eq!(re[0].birdie_masks, vec![mask(147_040_000)]);
        assert_ne!(re[0].allocation_id, first[0].allocation_id);
        assert_eq!(re[0].center_freq_hz, first[0].center_freq_hz);

        masks.get_mut("noo1").unwrap().push(mask(900_000_000));
        assert!(
            fleet.set_birdie_masks(masks).is_empty(),
            "out-of-span masks never retune"
        );
        assert!(
            allocs(&fleet.set_birdie_masks(HashMap::new()))[0]
                .birdie_masks
                .is_empty()
        );

        let (_, rx) = fleet.snapshot();
        assert!(rx[0].bias_t_enabled);
        assert_eq!(
            (
                rx[0].tuner_bw_hz,
                rx[0].rtl_agc_enabled,
                rx[0].direct_sampling_mode
            ),
            (1_500_000, false, 2)
        );
        assert_eq!(
            rx[0].supported_sample_rates_hz,
            vec![240_000, 1_024_000, 2_400_000]
        );
        let v = serde_json::to_value(&rx[0]).unwrap();
        assert_eq!(v["bias_t_enabled"], true);
    }

    #[test]
    fn empty_config_routes_adsb_and_2m_from_measured_merit() {
        let fleet = FleetState::new(BandPolicy::default_rx_only());
        let (tx, _rx) = mpsc::channel(64);
        // Both receivers have ZERO hand-declared antenna_band_gain_db (simulating empty receivers.json).
        let rx_fa = caps("rx-fa", &["adsb", "2m"], 24_000_000, 1_766_000_000, 0);
        let rx_whip = caps("rx-whip", &["adsb", "2m"], 24_000_000, 1_766_000_000, 0);
        assert!(rx_fa.antenna_band_gain_db.is_empty());
        assert!(rx_whip.antenna_band_gain_db.is_empty());
        fleet.connect_node(&snapshot(vec![rx_fa, rx_whip]), tx);

        // Measured evidence: rx-fa decodes distant ADS-B and is deaf on 2m; rx-whip is strong on 2m.
        let now = Utc::now();
        for deg in [0.0, 90.0, 180.0, 270.0] {
            fleet.observe_adsb_fix("rx-fa", "PHX", deg, 220.0);
        }
        fleet.observe_adsb_fix("rx-whip", "PHX", 90.0, 12.0);
        fleet.observe_merit_cell(crate::merit::MeritObservation {
            receiver_id: "rx-fa",
            site_tag: "PHX",
            start_hz: 144_000_000,
            end_hz: 148_000_000,
            obs_db: -3.0,
            obs_uncertainty_db: 1.5,
            source: "gain_ladder",
            now,
        });
        fleet.observe_merit_cell(crate::merit::MeritObservation {
            receiver_id: "rx-whip",
            site_tag: "PHX",
            start_hz: 144_000_000,
            end_hz: 148_000_000,
            obs_db: 6.0,
            obs_uncertainty_db: 1.5,
            source: "gain_ladder",
            now,
        });

        let w_adsb = watch(
            vec![chan("1090ES", 1090.0)],
            "adsb",
            Priority::P1,
            ContentionPolicy::Hop,
        );
        let plan_adsb = fleet.plan_watch(&w_adsb);
        assert_eq!(plan_adsb.windows[0].receiver_id, "rx-fa");
        fleet.activate_watch(w_adsb, plan_adsb);

        let w_2m = watch(
            vec![chan("W7ARA", 146.94)],
            "2m",
            Priority::P2,
            ContentionPolicy::Hop,
        );
        let plan_2m = fleet.plan_watch(&w_2m);
        assert_eq!(plan_2m.windows[0].receiver_id, "rx-whip");
    }

    #[test]
    fn wide_spans_inside_receiver_range_never_return_unsatisfiable() {
        let fleet = FleetState::new(BandPolicy::default_rx_only());
        let (tx, _rx) = mpsc::channel(64);
        let c = caps("rtl1", &["*"], 24_000_000, 1_766_000_000, 100_000);
        fleet.connect_node(&snapshot(vec![c]), tx);

        for (start_hz, end_hz) in [
            (24_000_000, 1_766_000_000),
            (108_000_000, 512_000_000),
            (144_000_000, 450_000_000),
        ] {
            let targets = span_targets("survey", start_hz, end_hz, TapMode::Nfm);
            assert!(!targets.is_empty());
            let w = watch(targets, "*", Priority::P1, ContentionPolicy::Hop);
            let plan = fleet.plan_watch(&w);
            assert_ne!(
                plan.status,
                PlanStatus::Unsatisfiable,
                "span {start_hz}..{end_hz} must be satisfiable"
            );
            assert!(!plan.windows.is_empty());
        }
    }

    #[test]
    fn two_watches_inside_one_window_share_a_single_receiver() {
        let fleet = FleetState::new(BandPolicy::default_rx_only());
        let (tx, _rx) = mpsc::channel(64);
        let c = caps("rx-only", &["2m"], 24_000_000, 1_766_000_000, 0);
        fleet.connect_node(&snapshot(vec![c]), tx);

        let w1 = watch(
            vec![chan("RPT-A", 146.52)],
            "2m",
            Priority::P2,
            ContentionPolicy::Fail,
        );
        let w1_id = w1.id;
        let p1 = fleet.plan_watch(&w1);
        assert_eq!(p1.status, PlanStatus::Ok);
        fleet.activate_watch(w1, p1);

        // Second watch 420 kHz away fits inside the same 2 MHz passband on the only dongle.
        let w2 = watch(
            vec![chan("RPT-B", 146.94)],
            "2m",
            Priority::P2,
            ContentionPolicy::Fail,
        );
        let w2_id = w2.id;
        let p2 = fleet.plan_watch(&w2);
        assert_eq!(
            p2.status,
            PlanStatus::Ok,
            "compatible watch shares passband"
        );
        assert_eq!(p2.windows[0].receiver_id, "rx-only");
        assert_eq!(p2.windows[0].shared_with_watch_id, Some(w1_id));
        let out = fleet.activate_watch(w2, p2);
        let alloc = payloads(&out)
            .into_iter()
            .find_map(|p| match p {
                pb::control_command::Payload::ApplyAllocation(a) => a.allocation.clone(),
                _ => None,
            })
            .expect("merged allocation sent");
        assert_eq!(
            alloc.taps.len(),
            2,
            "both watches' taps merged onto one allocation"
        );

        // Removing the primary watch promotes the shared watch seamlessly.
        let rem = fleet.deactivate_watch(w1_id, WatchStatus::Stopped);
        let promoted = payloads(&rem)
            .into_iter()
            .find_map(|p| match p {
                pb::control_command::Payload::ApplyAllocation(a) => a.allocation.clone(),
                _ => None,
            })
            .expect("remaining shared watch stays active");
        assert_eq!(promoted.taps.len(), 1);
        assert_eq!(promoted.taps[0].watch_id, w2_id.to_string());
    }

    fn applied(out: &[Outbound]) -> Vec<pb::AllocationSpec> {
        payloads(out)
            .into_iter()
            .filter_map(|p| match p {
                pb::control_command::Payload::ApplyAllocation(a) => a.allocation.clone(),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn a_mask_inside_any_local_hop_window_reaches_the_node() {
        let mut rx = caps("rx-hop", &["airband"], 24_000_000, 1_766_000_000, 0);
        rx.steps_locally = true;
        let (fleet, _commands) = connected_fleet(vec![rx]);
        let w = watch(
            vec![chan("A", 119.0), chan("B", 127.0)],
            "airband",
            Priority::P2,
            ContentionPolicy::Hop,
        );
        let plan = fleet.plan_watch(&w);
        let sent = applied(&fleet.activate_watch(w, plan));
        assert_eq!(sent[0].sweep_cells.len(), 2, "{sent:?}");
        let later = sent[0]
            .sweep_cells
            .iter()
            .find(|c| c.center_freq_hz != sent[0].center_freq_hz)
            .unwrap()
            .center_freq_hz;
        let mask = pb::BirdieMask {
            freq_hz: later + 50_000,
            half_bw_hz: 10_000,
        };
        let masks = HashMap::from([("rx-hop".to_string(), vec![mask])]);

        let resent = applied(&fleet.set_birdie_masks(masks.clone()));
        assert_eq!(
            resent.len(),
            1,
            "a mask edit in a later window re-dispatches"
        );
        let cell = resent[0]
            .sweep_cells
            .iter()
            .find(|c| c.center_freq_hz == later)
            .unwrap();
        assert_eq!(cell.birdie_masks, vec![mask]);
        assert!(
            fleet.set_birdie_masks(masks).is_empty(),
            "an unchanged mask set is not resent"
        );
    }

    #[test]
    fn a_receiver_that_steps_locally_gets_every_hop_window_and_no_core_hops() {
        for steps_locally in [true, false] {
            let mut rx = caps("rx-hop", &["airband"], 24_000_000, 1_766_000_000, 0);
            rx.steps_locally = steps_locally;
            let (fleet, _commands) = connected_fleet(vec![rx]);
            let w = watch(
                vec![chan("A", 119.0), chan("B", 123.0), chan("C", 127.0)],
                "airband",
                Priority::P2,
                ContentionPolicy::Hop,
            );
            let plan = fleet.plan_watch(&w);
            let windows = plan.windows.len();
            assert!(windows > 1, "{plan:?}");
            let sent = applied(&fleet.activate_watch(w, plan));
            assert_eq!(sent.len(), 1);
            let later = applied(&fleet.hop_tick(Instant::now() + HOP_DWELL * 2));
            if steps_locally {
                let cells = &sent[0].sweep_cells;
                assert_eq!(cells.len(), windows);
                for cell in cells {
                    assert_eq!(u128::from(cell.dwell_ms), HOP_DWELL.as_millis());
                    assert!(!cell.taps.is_empty());
                    assert!(cell.taps.iter().all(|t| {
                        t.freq_hz.abs_diff(cell.center_freq_hz) < u64::from(cell.sample_rate_hz) / 2
                    }));
                }
                assert!(later.is_empty(), "core hopped a node-stepped allocation");
            } else {
                assert!(sent[0].sweep_cells.is_empty());
                assert_eq!(later.len(), 1, "core hops a receiver that cannot");
                assert_ne!(later[0].center_freq_hz, sent[0].center_freq_hz);
            }
        }
    }

    #[test]
    fn idle_receivers_sweep_their_range_and_core_records_each_visited_cell() {
        let mut rx = caps("rx-idle", &[], 24_000_000, 1_766_000_000, 0);
        rx.steps_locally = true;
        rx.supported_sample_rates_hz = vec![960_000, 2_400_000];
        let mut sim = caps("rx-sim", &[], 24_000_000, 1_766_000_000, 0);
        sim.is_virtual = true;
        let (fleet, _commands) = connected_fleet(vec![rx, sim]);
        let t0 = Instant::now();
        let sent = applied(&fleet.hop_tick(t0));
        assert_eq!(sent.len(), 1, "only the receiver that steps locally sweeps");
        let sweep = &sent[0];
        assert_eq!(sweep.receiver_id, "rx-idle");
        assert!(sweep.taps.is_empty());
        let n = sweep.sweep_cells.len();
        assert!(n >= 800, "{n} cells");
        assert!(applied(&fleet.hop_tick(t0 + Duration::from_secs(1))).is_empty());

        let status = |completed: u64, cycle_ms: u32| pb::ReceiverStatus {
            receiver_id: "rx-idle".into(),
            receiver_generation: 2,
            active_allocation_id: sweep.allocation_id.clone(),
            center_freq_hz: sweep.center_freq_hz,
            sample_rate_hz: sweep.sample_rate_hz,
            settled: true,
            settle_ms: 14,
            sweep_cells_completed: completed,
            sweep_cycle_ms: cycle_ms,
            sweep_cycle_cells: if cycle_ms > 0 { n as u32 } else { 0 },
            ..Default::default()
        };
        assert!(fleet.apply_status("node-a", status(300, 0)).is_empty());
        let summary = fleet.activity_summary(10);
        let first_300: HashSet<u64> = sweep.sweep_cells[..300]
            .iter()
            .map(|c| c.center_freq_hz)
            .collect();
        assert_eq!(summary.visited_cells, first_300.len());
        assert!(summary.last_visited_at.is_some());
        let search = &summary.receivers[0];
        assert_eq!((search.settle_ms, search.free_sweep_cells), (14, Some(n)));
        assert!(fleet.apply_status("node-a", status(300, 0)).is_empty());
        assert_eq!(
            fleet.activity_summary(10).cell_visits,
            300,
            "a repeat is no visit"
        );

        let planned_dwell_ms: u64 = sweep
            .sweep_cells
            .iter()
            .map(|c| u64::from(c.dwell_ms))
            .sum();
        let overran_ms = (crate::activity::FREE_SWEEP_CYCLE_SECS * 1_300.0) as u32;
        assert!(u64::from(overran_ms) > planned_dwell_ms);
        fleet.apply_status("node-a", status(n as u64, overran_ms));
        assert_eq!(fleet.activity_summary(10).visited_cells, n);
        let replanned = applied(&fleet.hop_tick(t0 + RECONCILE_BACKOFF));
        assert_eq!(replanned.len(), 1, "a completed cycle is re-planned");
        assert_ne!(replanned[0].allocation_id, sweep.allocation_id);
        let search = fleet.activity_summary(10).receivers[0].clone();
        assert_eq!(search.last_cycle_ms, Some(overran_ms));
        let next_dwell_ms: u64 = replanned[0]
            .sweep_cells
            .iter()
            .map(|c| u64::from(c.dwell_ms))
            .sum();
        assert!(
            next_dwell_ms < planned_dwell_ms,
            "an overrun shortens dwell"
        );
        assert!(search.free_sweep_planned_secs.unwrap() < f64::from(overran_ms) / 1_000.0);

        let w = watch(
            vec![chan("TWR", 119.0)],
            "airband",
            Priority::P2,
            ContentionPolicy::Fail,
        );
        let plan = fleet.plan_watch(&w);
        assert_eq!(
            plan.windows[0].receiver_id, "rx-idle",
            "a sweeping receiver is free"
        );
        let claimed = applied(&fleet.activate_watch(w, plan));
        assert!(
            claimed
                .iter()
                .any(|a| a.receiver_id == "rx-idle" && a.sweep_cells.is_empty())
        );
        assert_eq!(
            fleet.activity_summary(10).receivers[0].free_sweep_cells,
            None
        );
    }

    #[test]
    fn a_rule_cue_holds_its_receiver_for_the_dwell_and_then_lets_it_go() {
        let fleet = FleetState::new(BandPolicy::default_rx_only());
        let (tx, _rx) = mpsc::channel(64);
        fleet.connect_node(
            &snapshot(vec![caps("rx-1", &["2m"], 24_000_000, 1_766_000_000, 0)]),
            tx,
        );
        let now = Utc::now();
        let (chosen, outbound) = fleet
            .cue_rule_match(162_719_000, 1_758, None, Duration::from_secs(60), now)
            .expect("the free receiver is cued");
        assert_eq!(chosen, "rx-1");
        let Some(pb::control_command::Payload::ApplyAllocation(apply)) = outbound.command.payload
        else {
            panic!("expected ApplyAllocation");
        };
        let hold_id = apply.allocation.unwrap().hold_id;
        assert!(fleet.expire_cues(now).is_empty());
        assert!(
            fleet
                .expire_cues(now + chrono::Duration::seconds(59))
                .is_empty()
        );
        let ended = fleet.expire_cues(now + chrono::Duration::seconds(60));
        assert_eq!(ended.len(), 1);
        let Some(pb::control_command::Payload::RevokeHoldCover(revoke)) =
            ended[0].command.payload.clone()
        else {
            panic!("expected RevokeHoldCover");
        };
        assert_eq!(revoke.receiver_id, "rx-1");
        assert_eq!(revoke.hold_id, hold_id);
        assert!(
            fleet
                .expire_cues(now + chrono::Duration::seconds(61))
                .is_empty(),
            "a cue ends once"
        );
        assert!(
            fleet
                .cue_rule_match(162_719_000, 1_758, None, Duration::from_secs(60), now)
                .is_some(),
            "the receiver is free again"
        );
    }

    #[test]
    fn cue_detection_assigns_highest_merit_free_receiver_with_hold() {
        let fleet = FleetState::new(BandPolicy::default_rx_only());
        let (tx, _rx) = mpsc::channel(64);
        let mut r1 = caps("rx-weak", &["2m"], 24_000_000, 1_766_000_000, 0);
        r1.antenna_band_gain_db.insert("2m".into(), -2.0);
        let mut r2 = caps("rx-strong", &["2m"], 24_000_000, 1_766_000_000, 0);
        r2.antenna_band_gain_db.insert("2m".into(), 6.0);
        fleet.connect_node(&snapshot(vec![r1, r2]), tx);

        let (chosen, outbound) = fleet
            .cue_detection(146_940_000, 15_000, None, "hold-cue-1")
            .expect("cues best free receiver");
        assert_eq!(chosen, "rx-strong");
        let pb::control_command::Payload::ApplyAllocation(apply) =
            outbound.command.payload.unwrap()
        else {
            panic!("expected ApplyAllocation");
        };
        let alloc = apply.allocation.unwrap();
        assert_eq!(alloc.hold_id, "hold-cue-1");
        assert_eq!(alloc.center_freq_hz, 146_940_000);
    }

    fn merit_rows(fleet: &FleetState, receiver_id: &str) -> Vec<(u64, u64, f32, f32, u32)> {
        fleet
            .snapshot()
            .1
            .into_iter()
            .find(|r| r.receiver_id == receiver_id)
            .map(|r| {
                r.freq_merit_table
                    .iter()
                    .map(|c| {
                        (
                            c.start_hz,
                            c.end_hz,
                            c.value_db,
                            c.uncertainty_db,
                            c.sample_count,
                        )
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    #[test]
    fn repeated_node_snapshots_of_one_survey_fold_it_once() {
        let fleet = FleetState::new(BandPolicy::default_rx_only());
        let (tx, _rx) = mpsc::channel(64);
        let mut vhf = caps("phx-pi-vhf-01", &["2m"], 24_000_000, 1_766_000_000, 0);
        vhf.survey_revision = 1_765_000_000_123;
        vhf.freq_merit_table = vec![pb::FreqRangeValue {
            start_hz: 144_000_000,
            end_hz: 148_000_000,
            value_db: 4.6,
            uncertainty_db: 2.0,
            sample_count: 3,
        }];
        let peer = caps("phx-v4-01", &["2m"], 24_000_000, 1_766_000_000, 0);
        let snap = snapshot(vec![vhf, peer]);
        let (conn_id, _) = fleet.connect_node(&snap, tx);
        fleet.observe_noise_floor("phx-v4-01", "phx", 146_520_000, -72.0);
        fleet.observe_noise_floor("phx-pi-vhf-01", "phx", 146_520_000, -58.5);

        let rows_once = merit_rows(&fleet, "phx-pi-vhf-01");
        let findings_once = fleet.health_findings();
        assert_eq!(rows_once.len(), 1);
        assert_eq!(findings_once.len(), 1, "{findings_once:?}");

        for _ in 0..100 {
            fleet.refresh_node(&snap, conn_id);
        }
        assert_eq!(merit_rows(&fleet, "phx-pi-vhf-01"), rows_once);
        assert_eq!(fleet.health_findings(), findings_once);
    }

    fn nfm(label: &str, mhz: f64) -> Target {
        Target {
            label: label.into(),
            freq_hz: (mhz * 1e6).round() as u64,
            bw_hz: 12_500,
            mode: TapMode::Nfm,
            dynamic_energy: false,
        }
    }

    #[test]
    fn gmrs_targets_route_on_measured_merit_despite_an_unlisted_band() {
        let fleet = FleetState::new(BandPolicy::default_rx_only());
        let (tx, _rx) = mpsc::channel(64);
        let mut uhf = caps(
            "phx-pi-uhf-01",
            &["70cm", "ism915", "ism433"],
            24_000_000,
            1_766_000_000,
            0,
        );
        uhf.survey_revision = 3;
        uhf.freq_merit_table = vec![pb::FreqRangeValue {
            start_hz: 462_500_000,
            end_hz: 467_750_000,
            value_db: 1.8,
            uncertainty_db: 2.0,
            sample_count: 3,
        }];
        let mut fa = caps("phx-pi-fa-01", &["adsb"], 24_000_000, 1_766_000_000, 0);
        fa.filters = vec!["saw_1090".into()];
        fleet.connect_node(&snapshot(vec![uhf, fa]), tx);

        let targets: Vec<Target> = [462.550, 462.575, 462.600, 462.650, 462.725]
            .iter()
            .enumerate()
            .map(|(i, &mhz)| nfm(&format!("gmrs-{i}"), mhz))
            .collect();
        let mut w = watch(targets, "*", Priority::P2, ContentionPolicy::Hop);
        w.spec.band = None;
        let plan = fleet.plan_watch(&w);
        assert!(
            plan.report.uncovered_targets.is_empty(),
            "{:?}",
            plan.report.uncovered_targets
        );
        assert_ne!(plan.status, PlanStatus::Unsatisfiable);
        assert!(
            plan.windows
                .iter()
                .all(|win| win.receiver_id == "phx-pi-uhf-01"),
            "{:?}",
            plan.windows
        );
    }

    #[test]
    fn dedicated_saw_receiver_refuses_out_of_passband_work_even_when_alone() {
        let fleet = FleetState::new(BandPolicy::default_rx_only());
        let (tx, _rx) = mpsc::channel(64);
        let mut fa = caps("phx-pi-fa-01", &[], 24_000_000, 1_766_000_000, 0);
        fa.filters = vec!["saw_1090".into()];
        fleet.connect_node(&snapshot(vec![fa]), tx);

        let mut gmrs = watch(
            vec![nfm("gmrs-1", 462.5625)],
            "*",
            Priority::P2,
            ContentionPolicy::Hop,
        );
        gmrs.spec.band = None;
        let plan = fleet.plan_watch(&gmrs);
        assert_eq!(plan.report.uncovered_targets.len(), 1);

        let adsb = watch(
            vec![chan("1090ES", 1090.0)],
            "adsb",
            Priority::P1,
            ContentionPolicy::Hop,
        );
        let plan = fleet.plan_watch(&adsb);
        assert_eq!(plan.windows[0].receiver_id, "phx-pi-fa-01");
    }

    #[test]
    fn a_dedicated_receiver_covers_more_than_max_targets_inside_its_passband() {
        let mut fa = caps("phx-pi-fa-01", &["adsb"], 24_000_000, 1_766_000_000, 0);
        fa.filters = vec!["saw_1090".into()];
        let rx = vec![view(fa, None)];
        let targets: Vec<Target> = (0..=MAX_TARGETS)
            .map(|i| nfm(&format!("t{i}"), 1089.25 + i as f64 * 0.01))
            .collect();
        let plan = plan_coverage(
            &req(&targets, None, Priority::P2, ContentionPolicy::Fail),
            &rx,
            &BandPolicy::default_rx_only(),
        );
        assert_eq!(plan.status, PlanStatus::Ok, "{:?}", plan.report);
        let covered: HashSet<usize> = plan
            .windows
            .iter()
            .flat_map(|w| w.targets.iter().copied())
            .collect();
        assert_eq!(covered.len(), targets.len());

        // Targets outside the passband stay uncovered on that receiver.
        let mut mixed = targets.clone();
        mixed.push(nfm("2m", 146.52));
        let plan = plan_coverage(
            &req(&mixed, None, Priority::P2, ContentionPolicy::Fail),
            &rx,
            &BandPolicy::default_rx_only(),
        );
        assert_eq!(plan.status, PlanStatus::Degraded, "{:?}", plan.report);
        assert_eq!(
            plan.report
                .uncovered_targets
                .iter()
                .map(|t| t.label.as_str())
                .collect::<Vec<_>>(),
            ["2m"]
        );
    }

    fn cell(start_mhz: f64, end_mhz: f64, value_db: f32) -> pb::FreqRangeValue {
        pb::FreqRangeValue {
            start_hz: (start_mhz * 1e6) as u64,
            end_hz: (end_mhz * 1e6) as u64,
            value_db,
            uncertainty_db: 2.0,
            sample_count: 3,
        }
    }

    fn live_phx_fleet() -> FleetState {
        let fleet = FleetState::new(BandPolicy::default_rx_only());
        let (tx, _rx) = mpsc::channel(256);
        let mut fa = caps("phx-pi-fa-01", &["adsb"], 24_000_000, 1_766_000_000, 0);
        fa.filters = vec!["saw_1090".into()];
        let mut vhf = caps("phx-pi-vhf-01", &["2m"], 24_000_000, 1_766_000_000, 0);
        vhf.survey_revision = 1;
        vhf.freq_merit_table = vec![
            cell(118.0, 137.0, 4.0),
            cell(144.0, 148.0, 5.0),
            cell(420.0, 450.0, -3.0),
            cell(462.5, 467.75, -3.0),
        ];
        let mut v4 = caps("phx-v4-01", &["airband"], 24_000_000, 1_766_000_000, 0);
        v4.survey_revision = 1;
        v4.freq_merit_table = vec![
            cell(118.0, 137.0, 4.0),
            cell(144.0, 148.0, 2.0),
            cell(420.0, 450.0, 0.0),
            cell(462.5, 467.75, 0.0),
        ];
        let mut uhf = caps(
            "phx-pi-uhf-01",
            &["70cm", "ism915", "ism433"],
            24_000_000,
            1_766_000_000,
            0,
        );
        uhf.survey_revision = 1;
        uhf.freq_merit_table = vec![
            cell(118.0, 137.0, -2.0),
            cell(144.0, 148.0, 0.0),
            cell(420.0, 450.0, 4.5),
            cell(462.5, 467.75, 4.0),
        ];
        fleet.connect_node(&snapshot(vec![fa, vhf, v4, uhf]), tx);
        fleet
    }

    fn live_phx_watches() -> Vec<Watch> {
        let named = |targets: Vec<Target>, band: Option<&str>| {
            let mut w = watch(targets, "*", Priority::P3, ContentionPolicy::Hop);
            w.spec.band = band.map(String::from);
            w
        };
        let gmrs = [
            462.550, 462.575, 462.600, 462.625, 462.650, 462.675, 462.700, 462.725,
        ];
        let ham70 = [440.0, 441.5, 442.9, 444.1, 445.6, 447.3, 449.2];
        vec![
            named(vec![chan("1090ES", 1090.0)], Some("adsb")),
            named(
                vec![
                    chan("ATIS", 118.0),
                    chan("TWR", 118.7),
                    chan("GND", 119.2),
                    chan("APP", 124.1),
                    chan("DEP", 125.0),
                ],
                Some("airband"),
            ),
            named(
                vec![nfm("2m-a", 146.52), nfm("2m-b", 146.94), nfm("2m-c", 147.3)],
                Some("2m"),
            ),
            named(
                gmrs.iter()
                    .chain(ham70.iter())
                    .enumerate()
                    .map(|(i, &mhz)| nfm(&format!("uhf-{i}"), mhz))
                    .collect(),
                None,
            ),
        ]
    }

    fn receivers_of(fleet: &FleetState, watch_id: Uuid) -> Vec<String> {
        let mut ids: Vec<String> = fleet
            .snapshot()
            .1
            .into_iter()
            .filter(|r| {
                r.assignment
                    .as_ref()
                    .is_some_and(|a| a.watch_id == watch_id)
            })
            .map(|r| r.receiver_id)
            .collect();
        ids.sort();
        ids
    }

    fn held_by(fleet: &FleetState, ids: &[Uuid]) -> Vec<Vec<String>> {
        ids.iter().map(|&id| receivers_of(fleet, id)).collect()
    }

    fn merit_best_phx() -> Vec<Vec<String>> {
        [
            "phx-pi-fa-01",
            "phx-v4-01",
            "phx-pi-vhf-01",
            "phx-pi-uhf-01",
        ]
        .iter()
        .map(|r| vec![r.to_string()])
        .collect()
    }

    #[test]
    fn every_equal_priority_watch_gets_a_receiver_before_any_gets_a_second() {
        let fleet = live_phx_fleet();
        let watches = live_phx_watches();
        let ids: Vec<Uuid> = watches.iter().map(|w| w.id).collect();
        for w in watches {
            let plan = fleet.plan_watch(&w);
            fleet.activate_watch(w, plan);
        }
        assert_eq!(
            held_by(&fleet, &ids),
            merit_best_phx(),
            "adsb, airband, 2m, 70cm/gmrs"
        );
        let uhf = fleet.watch(ids[3]).unwrap().plan;
        assert!(uhf.report.uncovered_targets.is_empty(), "{:?}", uhf.report);
        assert_ne!(uhf.status, PlanStatus::Contention);
        assert_eq!(
            fleet.rebalance().len(),
            0,
            "a settled fleet resends nothing"
        );

        // A spare general-purpose receiver adds continuity to a watch that already has one.
        let (tx, _rx) = mpsc::channel(64);
        let mut spare_snap = snapshot(vec![caps(
            "phx-spare-01",
            &[],
            24_000_000,
            1_766_000_000,
            0,
        )]);
        spare_snap.node_id = "node-spare".into();
        fleet.connect_node(&spare_snap, tx);
        let held = held_by(&fleet, &ids);
        assert_eq!(held.iter().map(Vec::len).sum::<usize>(), 5, "{held:?}");
        assert!(held.iter().all(|h| !h.is_empty()), "{held:?}");
    }

    #[test]
    fn a_higher_priority_hop_watch_never_starves_a_lower_one_for_continuity() {
        let fleet = live_phx_fleet();
        let mut watches = live_phx_watches();
        watches[3].priority = Priority::P2;
        let ids: Vec<Uuid> = watches.iter().map(|w| w.id).collect();
        for w in watches {
            let plan = fleet.plan_watch(&w);
            fleet.activate_watch(w, plan);
        }
        fleet.rebalance();
        assert_eq!(
            held_by(&fleet, &ids),
            merit_best_phx(),
            "the P2 70cm/gmrs watch keeps its receiver while P3 airband hops"
        );
        for id in [ids[1], ids[3]] {
            let plan = fleet.watch(id).unwrap().plan;
            assert!(
                plan.report.uncovered_targets.is_empty(),
                "{:?}",
                plan.report
            );
        }
        assert_eq!(
            fleet.rebalance().len(),
            0,
            "a settled fleet resends nothing"
        );

        let restarted = live_phx_fleet();
        for w in live_phx_watches()
            .into_iter()
            .zip(&ids)
            .map(|(mut w, &id)| {
                w.id = id;
                w.priority = if id == ids[3] {
                    Priority::P2
                } else {
                    w.priority
                };
                w
            })
        {
            restarted.restore_watch(w);
        }
        restarted.rebalance();
        assert_eq!(held_by(&restarted, &ids), merit_best_phx());
    }

    #[test]
    fn a_restarted_core_spreads_equal_priority_watches_by_merit() {
        let fleet = live_phx_fleet();
        let watches = live_phx_watches();
        let ids: Vec<Uuid> = watches.iter().map(|w| w.id).collect();
        for w in watches {
            fleet.restore_watch(w);
        }
        fleet.rebalance();
        assert_eq!(held_by(&fleet, &ids), merit_best_phx());
    }

    #[test]
    fn unmeasured_frequency_ranks_below_modest_measured_merit() {
        let unmeasured = caps("rx-new", &[], 24_000_000, 1_766_000_000, 0);
        let mut measured = caps("rx-surveyed", &[], 24_000_000, 1_766_000_000, 0);
        measured.freq_merit_table = vec![pb::FreqRangeValue {
            start_hz: 144_000_000,
            end_hz: 148_000_000,
            value_db: 1.0,
            uncertainty_db: 2.0,
            sample_count: 3,
        }];
        let f = [146_520_000];
        let new_score = antenna_merit_for_freqs(&unmeasured, &f, &["2m"]);
        let measured_score = antenna_merit_for_freqs(&measured, &f, &["2m"]);
        assert!(
            new_score < measured_score,
            "{new_score} vs {measured_score}"
        );
        assert!(new_score < 0.0, "an unmeasured cell is not a 0 dB merit");

        // A measured receiver's unmeasured frequency falls back to the same wide prior.
        let other = [433_920_000];
        assert_eq!(
            antenna_merit_for_freqs(&measured, &other, &["ism433"]),
            antenna_merit_for_freqs(&unmeasured, &other, &["ism433"])
        );

        // supported_bands is a soft prior: an unlisted band ranks lower but stays eligible.
        let listed = caps("rx-listed", &["2m"], 24_000_000, 1_766_000_000, 0);
        let unlisted = caps("rx-unlisted", &["70cm"], 24_000_000, 1_766_000_000, 0);
        assert!(
            antenna_merit_for_freqs(&unlisted, &f, &["2m"])
                < antenna_merit_for_freqs(&listed, &f, &["2m"])
        );
        assert!(routing_allows_freq(&unlisted, f[0]));
        assert!(routing_allows_band(&unlisted, Some("2m")));
    }

    #[test]
    fn rebalance_keeps_shared_watches_without_resending_allocations() {
        let fleet = FleetState::new(BandPolicy::default_rx_only());
        let (tx, _rx) = mpsc::channel(64);
        let c = caps("rx-only", &["2m"], 24_000_000, 1_766_000_000, 0);
        fleet.connect_node(&snapshot(vec![c]), tx);

        let w1 = watch(
            vec![chan("RPT-A", 146.52)],
            "2m",
            Priority::P2,
            ContentionPolicy::Fail,
        );
        let p1 = fleet.plan_watch(&w1);
        fleet.activate_watch(w1, p1);
        let w2 = watch(
            vec![chan("RPT-B", 146.94)],
            "2m",
            Priority::P2,
            ContentionPolicy::Fail,
        );
        let w2_id = w2.id;
        let p2 = fleet.plan_watch(&w2);
        assert!(p2.windows[0].shared_with_watch_id.is_some());
        fleet.activate_watch(w2, p2);
        let alloc_before = fleet.snapshot().1[0]
            .assignment
            .as_ref()
            .map(|a| a.allocation_id.clone());

        let resent: usize = (0..100).map(|_| fleet.rebalance().len()).sum();
        assert_eq!(resent, 0, "unchanged shared allocation was resent");
        let rx = &fleet.snapshot().1[0];
        assert_eq!(
            rx.assignment.as_ref().map(|a| a.allocation_id.clone()),
            alloc_before
        );
        assert_eq!(
            fleet.watch(w2_id).map(|w| w.plan.status),
            Some(PlanStatus::Ok)
        );
    }

    fn surveyed(id: &str, cells: Vec<pb::FreqRangeValue>) -> pb::ReceiverCapabilities {
        let mut c = caps(id, &[], 24_000_000, 1_766_000_000, 0);
        c.survey_revision = 1;
        c.freq_merit_table = cells;
        c
    }

    fn zero_cooldown_fleet() -> FleetState {
        FleetState::with_timing(
            BandPolicy::default_rx_only(),
            FleetTiming {
                hop_dwell: HOP_DWELL,
                preempt_cooldown: Duration::ZERO,
            },
        )
    }

    fn activate(fleet: &FleetState, w: Watch) -> (CoveragePlan, Vec<Outbound>) {
        let plan = fleet.plan_watch(&w);
        let out = fleet.activate_watch(w, plan.clone());
        (plan, out)
    }

    fn continuous_pct(fleet: &FleetState, id: Uuid) -> f64 {
        fleet.watch(id).unwrap().plan.report.continuous_pct
    }

    #[test]
    fn a_default_fail_watch_never_evicts_an_equal_priority_incumbent() {
        let fleet = zero_cooldown_fleet();
        let (tx, _rx) = mpsc::channel(64);
        let rx = surveyed(
            "rx-only",
            vec![cell(144.0, 148.0, 0.0), cell(462.5, 467.75, 6.0)],
        );
        fleet.connect_node(&snapshot(vec![rx]), tx);

        let incumbent = watch(
            vec![nfm("2m", 146.52)],
            "*",
            Priority::P2,
            ContentionPolicy::Fail,
        );
        let incumbent_id = incumbent.id;
        let (plan, _) = activate(&fleet, incumbent);
        assert_eq!(plan.status, PlanStatus::Ok);

        let newcomer = watch(
            vec![nfm("gmrs", 462.65)],
            "*",
            Priority::P2,
            ContentionPolicy::Fail,
        );
        let (plan, _) = activate(&fleet, newcomer);
        assert_eq!(plan.status, PlanStatus::Contention, "{:?}", plan.windows);
        assert_eq!(receivers_of(&fleet, incumbent_id), ["rx-only"]);
        assert_eq!(continuous_pct(&fleet, incumbent_id), 100.0);
    }

    #[test]
    fn a_lower_priority_watch_never_reclaims_a_receiver_shared_with_a_higher_one() {
        let fleet = zero_cooldown_fleet();
        let (tx, _rx) = mpsc::channel(64);
        let rx = surveyed(
            "rx-wide",
            vec![cell(144.0, 148.0, 0.0), cell(420.0, 450.0, 6.0)],
        );
        let mut low = surveyed("rx-low", vec![cell(144.0, 148.0, -2.0)]);
        low.freq_max_hz = 146_600_000;
        fleet.connect_node(&snapshot(vec![rx, low]), tx);

        let primary = watch(
            vec![nfm("2m-a", 146.52)],
            "*",
            Priority::P2,
            ContentionPolicy::Fail,
        );
        let primary_id = primary.id;
        let (plan, _) = activate(&fleet, primary);
        assert_eq!(plan.status, PlanStatus::Ok);
        assert_eq!(receivers_of(&fleet, primary_id), ["rx-wide"]);
        let urgent = watch(
            vec![nfm("2m-b", 146.94)],
            "*",
            Priority::P4,
            ContentionPolicy::Fail,
        );
        let urgent_id = urgent.id;
        let (plan, _) = activate(&fleet, urgent);
        assert!(plan.windows[0].shared_with_watch_id.is_some(), "{plan:?}");
        assert_eq!(continuous_pct(&fleet, urgent_id), 100.0);

        let newcomer = watch(
            vec![nfm("70cm", 445.0)],
            "*",
            Priority::P2,
            ContentionPolicy::Fail,
        );
        let (plan, _) = activate(&fleet, newcomer);
        assert_eq!(plan.status, PlanStatus::Contention, "{:?}", plan.windows);
        assert_eq!(continuous_pct(&fleet, urgent_id), 100.0);
        assert_ne!(
            fleet.watch(urgent_id).unwrap().plan.status,
            PlanStatus::Contention
        );
        assert_eq!(
            fleet.rebalance().len(),
            0,
            "a settled fleet resends nothing"
        );
    }

    #[test]
    fn a_restored_higher_priority_hop_watch_claims_only_for_reach() {
        let restored = |rx1_max_hz: u64| {
            let fleet = zero_cooldown_fleet();
            let mut hop = watch(
                vec![nfm("2m", 146.52), nfm("gmrs", 462.65)],
                "*",
                Priority::P3,
                ContentionPolicy::Hop,
            );
            hop.spec.band = None;
            let hop_id = hop.id;
            let mut wx = watch(
                vec![nfm("wx", 162.55)],
                "*",
                Priority::P2,
                ContentionPolicy::Hop,
            );
            wx.spec.band = None;
            let wx_id = wx.id;
            fleet.restore_watch(hop);
            fleet.restore_watch(wx);
            let (tx, _rx) = mpsc::channel(64);
            fleet.connect_node(
                &snapshot(vec![
                    caps("rx-1", &[], 24_000_000, rx1_max_hz, 0),
                    caps("rx-2", &[], 24_000_000, 1_766_000_000, 0),
                ]),
                tx,
            );
            (fleet, hop_id, wx_id)
        };
        let uncovered =
            |fleet: &FleetState, id: Uuid| fleet.watch(id).unwrap().plan.report.uncovered_targets;

        let (fleet, hop_id, wx_id) = restored(1_766_000_000);
        assert!(uncovered(&fleet, hop_id).is_empty());
        assert_eq!(receivers_of(&fleet, hop_id).len(), 1, "P3 hops on one");
        assert_eq!(receivers_of(&fleet, wx_id).len(), 1, "P2 keeps the other");
        assert_eq!(continuous_pct(&fleet, wx_id), 100.0);

        let (fleet, hop_id, _) = restored(300_000_000);
        assert!(
            uncovered(&fleet, hop_id).is_empty(),
            "P3 claims the receiver that reaches gmrs"
        );
    }

    #[test]
    fn a_merit_upgrade_never_moves_a_watch_off_an_active_hold() {
        let fleet = zero_cooldown_fleet();
        let (tx, _rx) = mpsc::channel(64);
        fleet.connect_node(
            &snapshot(vec![surveyed("rx-a", vec![cell(144.0, 148.0, 0.0)])]),
            tx,
        );
        let w = watch(
            vec![nfm("2m", 146.52)],
            "*",
            Priority::P2,
            ContentionPolicy::Fail,
        );
        let id = w.id;
        activate(&fleet, w);
        assert_eq!(receivers_of(&fleet, id), ["rx-a"]);

        let hold = pb::HoldStateChange {
            receiver_id: "rx-a".into(),
            receiver_generation: 3,
            hold_id: "hold-1".into(),
            active: true,
            center_freq_hz: 146_520_000,
            watch_id: id.to_string(),
            timestamp_unix_ms: 0,
        };
        fleet.handle_hold_change("node-a", &hold);

        let urgent = watch(
            vec![nfm("2m-b", 146.94)],
            "*",
            Priority::P4,
            ContentionPolicy::PreemptLower,
        );
        let urgent_id = urgent.id;
        let (plan, out) = activate(&fleet, urgent);
        assert!(
            plan.windows.iter().all(|w| w.receiver_id != "rx-a"),
            "{:?}",
            plan.windows
        );
        assert!(
            !payloads(&out)
                .iter()
                .any(|p| matches!(p, pb::control_command::Payload::ReleaseAllocation(_))),
        );
        assert_eq!(receivers_of(&fleet, id), ["rx-a"]);
        fleet.deactivate_watch(urgent_id, WatchStatus::Stopped);

        let (tx_b, _rx_b) = mpsc::channel(64);
        let mut snap_b = snapshot(vec![surveyed("rx-b", vec![cell(144.0, 148.0, 8.0)])]);
        snap_b.node_id = "node-b".into();
        let (_, out) = fleet.connect_node(&snap_b, tx_b);
        assert!(
            !payloads(&out)
                .iter()
                .any(|p| matches!(p, pb::control_command::Payload::ReleaseAllocation(_))),
            "{:?}",
            payloads(&out)
        );
        assert_eq!(receivers_of(&fleet, id), ["rx-a"]);

        let end = pb::HoldStateChange {
            active: false,
            ..hold
        };
        fleet.handle_hold_change("node-a", &end);
        fleet.rebalance();
        assert_eq!(
            receivers_of(&fleet, id),
            ["rx-b"],
            "the upgrade waits for the hold to end"
        );
    }

    fn hold_on(receiver_id: &str, watch_id: Uuid, center_freq_hz: u64) -> pb::HoldStateChange {
        pb::HoldStateChange {
            receiver_id: receiver_id.into(),
            receiver_generation: 3,
            hold_id: format!("hold-{receiver_id}"),
            active: true,
            center_freq_hz,
            watch_id: watch_id.to_string(),
            timestamp_unix_ms: 0,
        }
    }

    fn allocation_of(fleet: &FleetState, receiver_id: &str) -> Option<String> {
        fleet
            .snapshot()
            .1
            .into_iter()
            .find(|r| r.receiver_id == receiver_id)
            .and_then(|r| r.assignment.map(|a| a.allocation_id))
    }

    fn connect_second_node(fleet: &FleetState, rx: pb::ReceiverCapabilities) -> Vec<Outbound> {
        let (tx, _rx) = mpsc::channel(64);
        let mut snap = snapshot(vec![rx]);
        snap.node_id = "node-b".into();
        fleet.connect_node(&snap, tx).1
    }

    #[test]
    fn a_wider_receiver_never_cuts_an_active_hold_on_a_degraded_hop_watch() {
        let fleet = zero_cooldown_fleet();
        let (tx, _rx) = mpsc::channel(64);
        let mut narrow = caps("rx-narrow", &["airband"], 24_000_000, 1_766_000_000, 0);
        narrow.usable_bw_hz = 200_000;
        fleet.connect_node(&snapshot(vec![narrow]), tx);
        let w = watch(
            vec![chan("A", 119.1), chan("B", 119.7)],
            "airband",
            Priority::P2,
            ContentionPolicy::Hop,
        );
        let id = w.id;
        activate(&fleet, w);
        assert_eq!(fleet.watch(id).unwrap().plan.status, PlanStatus::Degraded);
        let before = allocation_of(&fleet, "rx-narrow");
        fleet.handle_hold_change("node-a", &hold_on("rx-narrow", id, 119_100_000));

        let out = connect_second_node(
            &fleet,
            caps("rx-wide", &["airband"], 24_000_000, 1_766_000_000, 0),
        );
        assert!(
            !out.iter().any(|o| o.node_id == "node-a"),
            "{:?}",
            payloads(&out)
        );
        assert_eq!(allocation_of(&fleet, "rx-narrow"), before);
        assert_eq!(receivers_of(&fleet, id), ["rx-narrow"]);

        let end = pb::HoldStateChange {
            active: false,
            ..hold_on("rx-narrow", id, 119_100_000)
        };
        fleet.handle_hold_change("node-a", &end);
        fleet.rebalance();
        assert_eq!(
            continuous_pct(&fleet, id),
            100.0,
            "the upgrade waits for the hold"
        );
    }

    #[test]
    fn rebalancing_during_a_hold_never_reports_coverage_the_held_receiver_lacks() {
        let fleet = zero_cooldown_fleet();
        let (tx, _rx) = mpsc::channel(64);
        fleet.connect_node(
            &snapshot(vec![caps("rx-a", &[], 24_000_000, 1_766_000_000, 0)]),
            tx,
        );
        let mut w = watch(
            vec![nfm("2m", 146.52), nfm("gmrs", 462.65)],
            "*",
            Priority::P2,
            ContentionPolicy::Hop,
        );
        w.spec.band = None;
        let id = w.id;
        activate(&fleet, w);
        let before = allocation_of(&fleet, "rx-a");
        fleet.handle_hold_change("node-a", &hold_on("rx-a", id, 146_520_000));

        connect_second_node(&fleet, caps("rx-2m", &[], 24_000_000, 300_000_000, 0));
        assert_eq!(allocation_of(&fleet, "rx-a"), before);
        assert!(continuous_pct(&fleet, id) < 100.0);

        let end = pb::HoldStateChange {
            active: false,
            ..hold_on("rx-a", id, 146_520_000)
        };
        fleet.handle_hold_change("node-a", &end);
        fleet.rebalance();
        assert_eq!(receivers_of(&fleet, id), ["rx-2m", "rx-a"]);
        assert_eq!(continuous_pct(&fleet, id), 100.0);
    }

    #[test]
    fn a_hold_cover_never_retunes_a_receiver_shared_with_a_higher_priority_watch() {
        let fleet = zero_cooldown_fleet();
        let (tx, _rx) = mpsc::channel(64);
        fleet.connect_node(
            &snapshot(vec![
                caps("rx-1", &[], 24_000_000, 1_766_000_000, 0),
                caps("rx-2", &[], 24_000_000, 1_766_000_000, 0),
            ]),
            tx,
        );
        let wx = |priority| {
            let mut w = watch(
                vec![nfm("wx", 162.475)],
                "*",
                priority,
                ContentionPolicy::Fail,
            );
            w.spec.band = None;
            w
        };
        let primary = wx(Priority::P2);
        let primary_id = primary.id;
        activate(&fleet, primary);
        let shared_rx = receivers_of(&fleet, primary_id).remove(0);
        let mut hop = watch(
            vec![nfm("2m", 146.52), nfm("gmrs", 462.65)],
            "*",
            Priority::P3,
            ContentionPolicy::Hop,
        );
        hop.spec.band = None;
        let hop_id = hop.id;
        activate(&fleet, hop);
        let hop_rx = receivers_of(&fleet, hop_id).remove(0);
        assert_ne!(hop_rx, shared_rx);
        let (plan, _) = activate(&fleet, wx(Priority::P4));
        assert_eq!(plan.windows[0].shared_with_watch_id, Some(primary_id));

        let out = fleet.handle_hold_change("node-a", &hold_on(&hop_rx, hop_id, 146_520_000));
        assert!(
            applied(&out).iter().all(|a| a.receiver_id != shared_rx),
            "{:?}",
            payloads(&out)
        );
        let (_, receivers) = fleet.snapshot();
        let shared = receivers
            .iter()
            .find(|r| r.receiver_id == shared_rx)
            .unwrap();
        assert!(shared.cover.is_none());
    }

    #[test]
    fn an_idle_sweep_that_lands_first_still_yields_to_hold_cover() {
        let fleet = zero_cooldown_fleet();
        let (tx, _rx) = mpsc::channel(64);
        fleet.connect_node(
            &snapshot(vec![caps("rx-a", &[], 24_000_000, 1_766_000_000, 0)]),
            tx,
        );
        let mut w = watch(
            vec![nfm("2m", 146.52), nfm("gmrs", 462.65)],
            "*",
            Priority::P3,
            ContentionPolicy::Hop,
        );
        w.spec.band = None;
        let id = w.id;
        activate(&fleet, w);
        let first = hold_on("rx-a", id, 146_520_000);
        fleet.handle_hold_change("node-a", &first);

        let mut float = caps("rx-b", &[], 24_000_000, 1_766_000_000, 0);
        float.steps_locally = true;
        connect_second_node(&fleet, float);
        let sweep = applied(&fleet.hop_tick(Instant::now() + RECONCILE_BACKOFF))
            .into_iter()
            .find(|a| a.receiver_id == "rx-b")
            .expect("the idle float sweeps");
        fleet.handle_hold_change(
            "node-a",
            &pb::HoldStateChange {
                active: false,
                ..first
            },
        );
        let cover = applied(&fleet.handle_hold_change(
            "node-a",
            &pb::HoldStateChange {
                hold_id: "hold-2".into(),
                ..hold_on("rx-a", id, 146_520_000)
            },
        ));
        assert_eq!(cover.len(), 1);
        assert_eq!(cover[0].receiver_id, "rx-b");
        assert_eq!(cover[0].receiver_generation, 3);

        // The node ran the sweep first, so it rejects the cover as stale.
        let out = fleet.apply_status(
            "node-b",
            pb::ReceiverStatus {
                receiver_id: "rx-b".into(),
                receiver_generation: 4,
                active_allocation_id: sweep.allocation_id.clone(),
                ..Default::default()
            },
        );
        let resent = applied(&out);
        assert_eq!(resent.len(), 1, "{:?}", payloads(&out));
        assert_eq!(resent[0].receiver_id, "rx-b");
        assert_eq!(resent[0].hold_id, "hold-2");
        assert_eq!(resent[0].receiver_generation, 4);
        assert_eq!(resent[0].center_freq_hz, cover[0].center_freq_hz);
        let (_, receivers) = fleet.snapshot();
        let b = receivers.iter().find(|r| r.receiver_id == "rx-b").unwrap();
        assert_eq!(
            b.cover.as_ref().map(|c| c.allocation_id.clone()),
            Some(resent[0].allocation_id.clone())
        );

        let accepted = pb::ReceiverStatus {
            receiver_id: "rx-b".into(),
            receiver_generation: 5,
            active_allocation_id: resent[0].allocation_id.clone(),
            hold_id: "hold-2".into(),
            ..Default::default()
        };
        assert!(applied(&fleet.apply_status("node-b", accepted)).is_empty());
    }

    #[test]
    fn a_wide_watch_on_a_dedicated_receiver_uses_only_centers_the_node_accepts() {
        let mut fa = caps("phx-pi-fa-01", &["adsb"], 24_000_000, 1_766_000_000, 0);
        fa.filters = vec!["saw_1090".into()];
        let adsb = named_band("adsb").unwrap();
        let rx = vec![view(fa, None)];
        let targets: Vec<Target> = (0..=MAX_TARGETS)
            .map(|i| nfm(&format!("t{i}"), 1090.5 + i as f64 * 0.002))
            .collect();
        let plan = plan_coverage(
            &req(&targets, None, Priority::P2, ContentionPolicy::Fail),
            &rx,
            &BandPolicy::default_rx_only(),
        );
        assert_eq!(plan.status, PlanStatus::Ok, "{:?}", plan.report);
        for w in &plan.windows {
            assert!(
                (adsb.start_hz..=adsb.end_hz).contains(&w.center_freq_hz),
                "center {} outside the adsb band the node accepts",
                w.center_freq_hz
            );
        }
    }

    #[test]
    fn an_older_survey_snapshot_never_replaces_the_current_survey() {
        let fleet = FleetState::new(BandPolicy::default_rx_only());
        let (tx, _rx) = mpsc::channel(64);
        let mut v41 = surveyed("phx-v4-01", vec![cell(88.0, 108.0, 2.0)]);
        v41.survey_revision = 41;
        let (conn, _) = fleet.connect_node(&snapshot(vec![v41.clone()]), tx);
        let mut v42 = v41.clone();
        v42.survey_revision = 42;
        v42.survey_overload_cells = vec![cell(88.0, 108.0, 0.0)];
        fleet.refresh_node(&snapshot(vec![v42]), conn);
        let overloads = |fleet: &FleetState| {
            fleet.snapshot().1[0].survey_overload_cells.len()
                + fleet.survey_gain_capped_cells("phx-v4-01").len()
        };
        assert_eq!(overloads(&fleet), 1);

        fleet.refresh_node(&snapshot(vec![v41]), conn);
        assert_eq!(
            overloads(&fleet),
            1,
            "a stale survey replaced the current one"
        );
    }

    fn connect_as(
        fleet: &FleetState,
        node: &str,
        receivers: Vec<pb::ReceiverCapabilities>,
    ) -> Uuid {
        let (tx, _rx) = mpsc::channel(256);
        let mut snap = snapshot(receivers);
        snap.node_id = node.into();
        fleet.connect_node(&snap, tx).0
    }

    fn any_band(mut w: Watch) -> Watch {
        w.spec.band = None;
        w
    }

    /// A watch's stored plan names exactly the receivers that carry it, and reports no
    /// continuous coverage when it carries none.
    fn assert_acquired(fleet: &FleetState, id: Uuid) {
        let plan = fleet.watch(id).unwrap().plan;
        let carrying = receivers_of(fleet, id);
        assert_eq!(plan.report.assigned_receivers, carrying, "{plan:?}");
        let mut named: Vec<String> = plan.windows.iter().map(|w| w.receiver_id.clone()).collect();
        named.sort();
        named.dedup();
        assert_eq!(named, carrying, "{plan:?}");
        if carrying.is_empty() {
            assert_eq!(plan.report.continuous_pct, 0.0, "{plan:?}");
            assert_ne!(plan.status, PlanStatus::Ok, "{plan:?}");
        }
    }

    #[test]
    fn a_watch_never_reports_coverage_on_a_receiver_a_higher_watch_keeps_for_reach() {
        let fleet = zero_cooldown_fleet();
        let mut vhf = caps("rx-vhf", &[], 24_000_000, 300_000_000, 0);
        vhf.survey_revision = 1;
        vhf.freq_merit_table = vec![cell(144.0, 148.0, 3.0)];
        connect_as(
            &fleet,
            "node-a",
            vec![vhf, caps("rx-uhf", &[], 300_000_000, 1_766_000_000, 0)],
        );
        let mixed = any_band(watch(
            vec![nfm("2m", 146.52), nfm("gmrs", 462.65)],
            "*",
            Priority::P3,
            ContentionPolicy::Hop,
        ));
        let mixed_id = mixed.id;
        activate(&fleet, mixed);
        assert_eq!(receivers_of(&fleet, mixed_id), ["rx-uhf", "rx-vhf"]);

        let ham = any_band(watch(
            vec![nfm("70cm", 446.0)],
            "*",
            Priority::P2,
            ContentionPolicy::Hop,
        ));
        let ham_id = ham.id;
        let dry_run = fleet.plan_watch(&ham);
        assert!(dry_run.windows.is_empty(), "{dry_run:?}");
        assert_eq!(dry_run.report.continuous_pct, 0.0);
        let (_, out) = activate(&fleet, ham);
        assert!(
            applied(&out)
                .iter()
                .all(|a| a.taps.iter().all(|t| t.watch_id != ham_id.to_string())),
            "{:?}",
            payloads(&out)
        );
        assert_acquired(&fleet, ham_id);
        assert_acquired(&fleet, mixed_id);
        fleet.rebalance();
        assert_acquired(&fleet, ham_id);
        assert_eq!(continuous_pct(&fleet, mixed_id), 100.0);
    }

    #[test]
    fn a_hop_watch_leaves_a_lower_watch_the_only_receiver_that_reaches_it() {
        let fleet = zero_cooldown_fleet();
        let mut rx_a = caps("rx-a", &[], 24_000_000, 1_766_000_000, 0);
        rx_a.survey_revision = 1;
        rx_a.freq_merit_table = vec![cell(118.0, 137.0, 3.0)];
        connect_as(
            &fleet,
            "node-a",
            vec![rx_a, caps("rx-b", &[], 24_000_000, 150_000_000, 0)],
        );
        let airband = watch(
            vec![chan("A", 119.0), chan("B", 127.0)],
            "airband",
            Priority::P3,
            ContentionPolicy::Hop,
        );
        let airband_id = airband.id;
        activate(&fleet, airband);
        assert_eq!(receivers_of(&fleet, airband_id).len(), 2);

        let wx = any_band(watch(
            vec![nfm("wx", 162.55)],
            "*",
            Priority::P2,
            ContentionPolicy::Hop,
        ));
        let wx_id = wx.id;
        activate(&fleet, wx);
        assert_eq!(receivers_of(&fleet, wx_id), ["rx-a"]);
        assert_eq!(continuous_pct(&fleet, wx_id), 100.0);
        assert_eq!(receivers_of(&fleet, airband_id), ["rx-b"]);
        assert!(
            fleet
                .watch(airband_id)
                .unwrap()
                .plan
                .report
                .uncovered_targets
                .is_empty()
        );
        assert_acquired(&fleet, wx_id);
        assert_acquired(&fleet, airband_id);
    }

    fn airband_profile(priority: Priority) -> Watch {
        let targets: Vec<Target> = (0..=MAX_TARGETS)
            .map(|i| chan(&format!("ch{i}"), 118.0 + i as f64 * 0.1))
            .collect();
        watch(targets, "airband", priority, ContentionPolicy::Hop)
    }

    #[test]
    fn a_wide_hop_watch_never_keeps_a_receiver_a_lower_watch_needs() {
        let pair = || {
            vec![
                caps("rx-1", &[], 24_000_000, 1_766_000_000, 0),
                caps("rx-2", &[], 24_000_000, 1_766_000_000, 0),
            ]
        };
        let wx = || {
            any_band(watch(
                vec![nfm("wx", 162.55)],
                "*",
                Priority::P2,
                ContentionPolicy::Hop,
            ))
        };
        let check = |fleet: &FleetState, profile_id: Uuid, wx_id: Uuid| {
            assert_eq!(receivers_of(fleet, wx_id).len(), 1);
            assert_eq!(continuous_pct(fleet, wx_id), 100.0);
            assert_eq!(receivers_of(fleet, profile_id).len(), 1, "P3 hops on one");
            assert!(
                fleet
                    .watch(profile_id)
                    .unwrap()
                    .plan
                    .report
                    .uncovered_targets
                    .is_empty()
            );
            assert_acquired(fleet, wx_id);
            assert_acquired(fleet, profile_id);
        };

        let fleet = zero_cooldown_fleet();
        connect_as(&fleet, "node-a", pair());
        let profile = airband_profile(Priority::P3);
        let profile_id = profile.id;
        activate(&fleet, profile);
        assert_eq!(receivers_of(&fleet, profile_id).len(), 2);
        let wx_watch = wx();
        let wx_id = wx_watch.id;
        activate(&fleet, wx_watch);
        check(&fleet, profile_id, wx_id);

        let restored = zero_cooldown_fleet();
        let profile = airband_profile(Priority::P3);
        let profile_id = profile.id;
        let wx_watch = wx();
        let wx_id = wx_watch.id;
        restored.restore_watch(profile);
        restored.restore_watch(wx_watch);
        connect_as(&restored, "node-a", pair());
        check(&restored, profile_id, wx_id);
    }

    fn sweeping(fleet: &FleetState) -> Vec<String> {
        fleet
            .activity_summary(10)
            .receivers
            .into_iter()
            .filter(|r| r.free_sweep_cells.is_some())
            .map(|r| r.receiver_id)
            .collect()
    }

    #[test]
    fn a_spare_receiver_runs_the_survey_until_a_watch_needs_it_for_coverage() {
        let fleet = zero_cooldown_fleet();
        let local = |id: &str, max_hz: u64| {
            let mut c = caps(id, &[], 24_000_000, max_hz, 0);
            c.steps_locally = true;
            c
        };
        connect_as(
            &fleet,
            "node-a",
            vec![
                local("rx-1", 1_000_000_000),
                local("rx-2", 1_000_000_000),
                local("rx-3", 1_000_000_000),
                local("rx-wide", 1_766_000_000),
            ],
        );
        let watches = vec![
            watch(
                vec![chan("A", 119.0), chan("B", 127.0)],
                "airband",
                Priority::P2,
                ContentionPolicy::Hop,
            ),
            any_band(watch(
                vec![nfm("2m", 146.52)],
                "*",
                Priority::P2,
                ContentionPolicy::Hop,
            )),
            any_band(watch(
                vec![nfm("gmrs", 462.65)],
                "*",
                Priority::P2,
                ContentionPolicy::Hop,
            )),
        ];
        let ids: Vec<Uuid> = watches.iter().map(|w| w.id).collect();
        for w in watches {
            activate(&fleet, w);
        }
        let t0 = Instant::now() + RECONCILE_BACKOFF;
        let sweeps: Vec<pb::AllocationSpec> = applied(&fleet.hop_tick(t0))
            .into_iter()
            .filter(|a| !a.sweep_cells.is_empty() && a.taps.is_empty())
            .collect();
        assert_eq!(sweeps.len(), 1, "{sweeps:?}");
        assert_eq!(
            sweeps[0].receiver_id, "rx-wide",
            "the widest receiver surveys"
        );
        assert_eq!(sweeping(&fleet), ["rx-wide"]);
        assert_eq!(receivers_of(&fleet, ids[0]).len(), 1, "airband hops");
        for &id in &ids {
            assert_acquired(&fleet, id);
        }
        fleet.rebalance();
        fleet.hop_tick(t0 + RECONCILE_BACKOFF);
        assert_eq!(
            sweeping(&fleet),
            ["rx-wide"],
            "no watch takes it for continuity"
        );

        let fourth = any_band(watch(
            vec![nfm("70cm", 446.0)],
            "*",
            Priority::P1,
            ContentionPolicy::Hop,
        ));
        let fourth_id = fourth.id;
        activate(&fleet, fourth);
        fleet.hop_tick(t0 + RECONCILE_BACKOFF * 2);
        assert!(sweeping(&fleet).is_empty(), "{:?}", sweeping(&fleet));
        assert_eq!(receivers_of(&fleet, fourth_id).len(), 1);
        assert_eq!(continuous_pct(&fleet, fourth_id), 100.0);
    }

    #[test]
    fn a_hold_on_one_receiver_never_blocks_failover_for_another() {
        let fleet = zero_cooldown_fleet();
        connect_as(
            &fleet,
            "node-a",
            vec![caps("rx-vhf", &[], 24_000_000, 300_000_000, 0)],
        );
        let uhf_conn = connect_as(
            &fleet,
            "node-b",
            vec![caps("rx-uhf", &[], 300_000_000, 1_766_000_000, 0)],
        );
        let w = any_band(watch(
            vec![nfm("2m", 146.52), nfm("gmrs", 462.65)],
            "*",
            Priority::P2,
            ContentionPolicy::Hop,
        ));
        let id = w.id;
        activate(&fleet, w);
        assert_eq!(receivers_of(&fleet, id), ["rx-uhf", "rx-vhf"]);
        connect_as(
            &fleet,
            "node-c",
            vec![caps("rx-spare", &[], 300_000_000, 1_766_000_000, 0)],
        );
        assert_eq!(receivers_of(&fleet, id), ["rx-uhf", "rx-vhf"]);
        let before = allocation_of(&fleet, "rx-vhf");
        fleet.handle_hold_change("node-a", &hold_on("rx-vhf", id, 146_520_000));

        let out = fleet.disconnect_node("node-b", uhf_conn);
        assert!(
            applied(&out).iter().any(|a| a.receiver_id == "rx-spare"),
            "{:?}",
            payloads(&out)
        );
        assert!(!out.iter().any(|o| o.node_id == "node-a"));
        assert_eq!(allocation_of(&fleet, "rx-vhf"), before);
        assert_eq!(receivers_of(&fleet, id), ["rx-spare", "rx-vhf"]);
        assert_acquired(&fleet, id);
        assert_eq!(continuous_pct(&fleet, id), 100.0);
    }

    #[test]
    fn a_mask_edited_during_a_hold_reaches_the_node_when_the_hold_ends() {
        let mut rx = caps("rx-hop", &["airband"], 24_000_000, 1_766_000_000, 0);
        rx.steps_locally = true;
        let (fleet, _commands) = connected_fleet(vec![rx]);
        let w = watch(
            vec![chan("A", 119.0), chan("B", 127.0)],
            "airband",
            Priority::P2,
            ContentionPolicy::Hop,
        );
        let id = w.id;
        let plan = fleet.plan_watch(&w);
        let sent = applied(&fleet.activate_watch(w, plan));
        let first = sent[0].center_freq_hz;
        let later = sent[0]
            .sweep_cells
            .iter()
            .find(|c| c.center_freq_hz != first)
            .unwrap()
            .center_freq_hz;
        let hold = pb::HoldStateChange {
            receiver_generation: 1,
            ..hold_on("rx-hop", id, first)
        };
        fleet.handle_hold_change("node-a", &hold);
        let mask = pb::BirdieMask {
            freq_hz: later + 50_000,
            half_bw_hz: 10_000,
        };
        let held = fleet.set_birdie_masks(HashMap::from([("rx-hop".to_string(), vec![mask])]));
        assert!(applied(&held).is_empty(), "a held receiver is not retuned");

        let mut out = fleet.handle_hold_change(
            "node-a",
            &pb::HoldStateChange {
                active: false,
                ..hold
            },
        );
        out.extend(fleet.apply_status(
            "node-a",
            pb::ReceiverStatus {
                receiver_id: "rx-hop".into(),
                receiver_generation: 1,
                active_allocation_id: sent[0].allocation_id.clone(),
                center_freq_hz: first,
                sample_rate_hz: sent[0].sample_rate_hz,
                ..Default::default()
            },
        ));
        let resent = applied(&out);
        assert_eq!(resent.len(), 1, "{:?}", payloads(&out));
        let cell = resent[0]
            .sweep_cells
            .iter()
            .find(|c| c.center_freq_hz == later)
            .unwrap();
        assert_eq!(cell.birdie_masks, vec![mask]);
    }

    #[test]
    fn a_sweep_snapshot_after_a_cover_was_sent_resends_the_cover() {
        let fleet = zero_cooldown_fleet();
        connect_as(
            &fleet,
            "node-a",
            vec![caps("rx-a", &[], 24_000_000, 1_766_000_000, 0)],
        );
        let w = any_band(watch(
            vec![nfm("2m", 146.52), nfm("gmrs", 462.65)],
            "*",
            Priority::P3,
            ContentionPolicy::Hop,
        ));
        let id = w.id;
        activate(&fleet, w);
        let first = hold_on("rx-a", id, 146_520_000);
        fleet.handle_hold_change("node-a", &first);
        let mut float = caps("rx-b", &[], 24_000_000, 1_766_000_000, 0);
        float.steps_locally = true;
        let float_conn = connect_as(&fleet, "node-b", vec![float.clone()]);
        let sweep = applied(&fleet.hop_tick(Instant::now() + RECONCILE_BACKOFF))
            .into_iter()
            .find(|a| a.receiver_id == "rx-b")
            .expect("the idle float sweeps");
        fleet.handle_hold_change(
            "node-a",
            &pb::HoldStateChange {
                active: false,
                ..first
            },
        );
        let cover = applied(&fleet.handle_hold_change(
            "node-a",
            &pb::HoldStateChange {
                hold_id: "hold-2".into(),
                ..hold_on("rx-a", id, 146_520_000)
            },
        ));
        assert_eq!(cover.len(), 1);
        assert_eq!(cover[0].receiver_id, "rx-b");

        // The node accepted the in-flight sweep and sent its immediate snapshot.
        let mut snap = snapshot(vec![float]);
        snap.node_id = "node-b".into();
        snap.statuses[0].receiver_generation = 4;
        snap.statuses[0].active_allocation_id = sweep.allocation_id.clone();
        let out = fleet.refresh_node(&snap, float_conn);
        let resent = applied(&out);
        assert_eq!(resent.len(), 1, "{:?}", payloads(&out));
        assert_eq!(resent[0].receiver_id, "rx-b");
        assert_eq!(resent[0].hold_id, "hold-2");
        assert_eq!(resent[0].receiver_generation, 4);
    }

    #[test]
    fn a_watch_never_reports_coverage_on_a_receiver_held_on_a_cue() {
        let fleet = zero_cooldown_fleet();
        connect_as(
            &fleet,
            "node-a",
            vec![caps("rx-1", &[], 24_000_000, 1_766_000_000, 0)],
        );
        let now = Utc::now();
        let (cued, _) = fleet
            .cue_rule_match(162_719_000, 1_758, None, Duration::from_secs(60), now)
            .expect("the free receiver is cued");
        assert_eq!(cued, "rx-1");

        let w = any_band(watch(
            vec![nfm("2m", 146.52)],
            "*",
            Priority::P2,
            ContentionPolicy::Hop,
        ));
        let id = w.id;
        let dry_run = fleet.plan_watch(&w);
        assert!(dry_run.windows.is_empty(), "{dry_run:?}");
        assert_eq!(dry_run.report.continuous_pct, 0.0);
        let reason = dry_run.contention.expect("contention").reason;
        assert!(reason.contains("held on a cue"), "{reason}");
        activate(&fleet, w);
        assert_acquired(&fleet, id);

        let mut out = fleet.expire_cues(now + chrono::Duration::seconds(60));
        out.extend(fleet.rebalance());
        let sent = applied(&out);
        assert_eq!(sent.len(), 1, "{:?}", payloads(&out));
        assert_eq!(sent[0].receiver_id, "rx-1");
        assert!(sent[0].taps.iter().any(|t| t.watch_id == id.to_string()));
        assert_acquired(&fleet, id);
        assert_eq!(continuous_pct(&fleet, id), 100.0);
    }

    /// Runs `check` on a fleet where `higher` was active before `lower`, then on a restarted
    /// core that restores both before the receivers connect.
    fn in_both_orders(
        receivers: impl Fn() -> Vec<pb::ReceiverCapabilities>,
        higher: impl Fn() -> Watch,
        lower: impl Fn() -> Watch,
        check: impl Fn(&FleetState, Uuid, Uuid),
    ) {
        let fleet = zero_cooldown_fleet();
        connect_as(&fleet, "node-a", receivers());
        let (hi, lo) = (higher(), lower());
        let (hi_id, lo_id) = (hi.id, lo.id);
        activate(&fleet, hi);
        activate(&fleet, lo);
        check(&fleet, hi_id, lo_id);

        let restored = zero_cooldown_fleet();
        let (hi, lo) = (higher(), lower());
        let (hi_id, lo_id) = (hi.id, lo.id);
        restored.restore_watch(hi);
        restored.restore_watch(lo);
        connect_as(&restored, "node-a", receivers());
        check(&restored, hi_id, lo_id);
    }

    fn hops_alone_and_leaves(fleet: &FleetState, hop_id: Uuid, lower_id: Uuid, hop_rx: &str) {
        assert_eq!(receivers_of(fleet, hop_id), [hop_rx]);
        assert!(
            fleet
                .watch(hop_id)
                .unwrap()
                .plan
                .report
                .uncovered_targets
                .is_empty(),
            "{:?}",
            fleet.watch(hop_id).unwrap().plan
        );
        assert_eq!(receivers_of(fleet, lower_id).len(), 1);
        assert_eq!(continuous_pct(fleet, lower_id), 100.0);
        assert_acquired(fleet, hop_id);
        assert_acquired(fleet, lower_id);
    }

    #[test]
    fn a_hop_watch_whose_reach_receiver_covers_everything_frees_its_better_match() {
        let receivers = || {
            let mut stock = caps("rx-a-stock", &[], 24_000_000, 1_766_000_000, 0);
            stock.survey_revision = 1;
            stock.freq_merit_table = vec![cell(144.0, 148.0, 6.0)];
            vec![stock, caps("rx-b-v4", &[], 500_000, 1_766_000_000, 0)]
        };
        let hop = || {
            any_band(watch(
                vec![nfm("2m", 146.52), chan("20m", 14.074)],
                "*",
                Priority::P3,
                ContentionPolicy::Hop,
            ))
        };
        let wx = || {
            any_band(watch(
                vec![nfm("wx", 162.55)],
                "*",
                Priority::P2,
                ContentionPolicy::Hop,
            ))
        };
        in_both_orders(receivers, hop, wx, |fleet, hop_id, wx_id| {
            hops_alone_and_leaves(fleet, hop_id, wx_id, "rx-b-v4");
            assert_eq!(receivers_of(fleet, wx_id), ["rx-a-stock"]);
        });
    }

    #[test]
    fn a_hop_watch_leaves_its_higher_merit_receiver_to_a_lower_watch_it_alone_serves() {
        let receivers = || {
            let mut vhf = caps("rx-vhf", &[], 24_000_000, 300_000_000, 0);
            vhf.survey_revision = 1;
            vhf.freq_merit_table = vec![cell(118.0, 148.0, 6.0)];
            vec![vhf, caps("rx-wide", &[], 24_000_000, 1_766_000_000, 0)]
        };
        let hop = || {
            any_band(watch(
                vec![nfm("2m", 146.52), nfm("gmrs", 462.65)],
                "*",
                Priority::P3,
                ContentionPolicy::Hop,
            ))
        };
        let airband = || {
            any_band(watch(
                vec![chan("air", 125.0)],
                "*",
                Priority::P2,
                ContentionPolicy::Hop,
            ))
        };
        in_both_orders(receivers, hop, airband, |fleet, hop_id, air_id| {
            hops_alone_and_leaves(fleet, hop_id, air_id, "rx-wide");
            assert_eq!(receivers_of(fleet, air_id), ["rx-vhf"]);
        });
    }

    fn cued_allocation(out: Outbound) -> pb::AllocationSpec {
        let Some(pb::control_command::Payload::ApplyAllocation(apply)) = out.command.payload else {
            panic!("expected ApplyAllocation");
        };
        apply.allocation.unwrap()
    }

    #[test]
    fn a_cue_tunes_a_narrow_signal_clear_of_the_dc_notch() {
        let fleet = zero_cooldown_fleet();
        connect_as(
            &fleet,
            "node-a",
            vec![caps("rx-1", &[], 24_000_000, 1_766_000_000, 10_000)],
        );
        let (_, out) = fleet
            .cue_rule_match(
                162_719_000,
                1_758,
                None,
                Duration::from_secs(60),
                Utc::now(),
            )
            .expect("the free receiver is cued");
        let alloc = cued_allocation(out);
        let tap = &alloc.taps[0];
        assert_eq!(tap.freq_hz, 162_719_000);
        let notch_half = 10_000 / 2;
        let gap = tap.freq_hz.abs_diff(alloc.center_freq_hz);
        assert!(
            gap >= notch_half + u64::from(tap.bw_hz) / 2,
            "center {} leaves the tap within the notch",
            alloc.center_freq_hz
        );
        assert!(
            gap + u64::from(tap.bw_hz) / 2 <= u64::from(alloc.sample_rate_hz) / 2,
            "the tap stays inside the passband"
        );
    }

    #[test]
    fn a_cue_at_the_bottom_of_a_receiver_range_still_clears_the_dc_notch() {
        let fleet = zero_cooldown_fleet();
        connect_as(
            &fleet,
            "node-a",
            vec![caps("rx-1", &[], 24_000_000, 1_766_000_000, 10_000)],
        );
        let (_, out) = fleet
            .cue_detection(24_000_000, 1_758, None, "hold-edge")
            .expect("the free receiver is cued");
        let alloc = cued_allocation(out);
        assert!(alloc.center_freq_hz >= 24_000_000);
        assert!(alloc.center_freq_hz.abs_diff(24_000_000) >= 5_000 + 12_500 / 2);
    }

    #[test]
    fn a_physical_detection_never_cues_a_simulated_receiver() {
        let fleet = zero_cooldown_fleet();
        let mut sim = caps("rx-sim", &[], 24_000_000, 1_766_000_000, 10_000);
        sim.is_virtual = true;
        connect_as(&fleet, "node-sim", vec![sim]);
        assert!(
            fleet
                .cue_rule_match(
                    162_719_000,
                    1_758,
                    None,
                    Duration::from_secs(60),
                    Utc::now()
                )
                .is_none()
        );
        connect_as(
            &fleet,
            "node-a",
            vec![caps("rx-1", &[], 24_000_000, 1_766_000_000, 10_000)],
        );
        let (chosen, _) = fleet
            .cue_rule_match(
                162_719_000,
                1_758,
                None,
                Duration::from_secs(60),
                Utc::now(),
            )
            .expect("the physical receiver is cued");
        assert_eq!(chosen, "rx-1");
    }

    #[test]
    fn receivers_with_no_site_tag_never_share_a_location() {
        let fleet = FleetState::new(BandPolicy::default_rx_only());
        let untagged = |id: &str, node: &str| {
            let mut c = caps(id, &[], 24_000_000, 1_766_000_000, 0);
            c.site_tag = String::new();
            let mut snap = snapshot(vec![c]);
            snap.node_id = node.into();
            snap.site_tag = String::new();
            snap
        };
        let (tx, _rx) = mpsc::channel(8);
        fleet.connect_node(&untagged("rx-here", "node-here"), tx);
        let (tx, _rx) = mpsc::channel(8);
        fleet.connect_node(&untagged("rx-there", "node-there"), tx);
        for (icao, lat, lon) in &aircraft_around((52.52, 13.40), 30) {
            fleet.observe_adsb_position("rx-there", icao, *lat, *lon);
        }
        assert!(fleet.receiver_location("rx-there").is_some());
        assert_eq!(fleet.receiver_location("rx-here"), None);
    }

    fn untagged_node(fleet: &FleetState, node: &str, rx: pb::ReceiverCapabilities) {
        let mut rx = rx;
        rx.site_tag = String::new();
        let mut snap = snapshot(vec![rx]);
        snap.node_id = node.into();
        snap.site_tag = String::new();
        let (tx, _rx) = mpsc::channel(8);
        fleet.connect_node(&snap, tx);
    }

    #[test]
    fn an_untagged_node_is_its_own_site_and_matches_no_other() {
        let fleet = FleetState::new(BandPolicy::default_rx_only());
        untagged_node(
            &fleet,
            "node-west",
            caps("rx-west", &[], 24_000_000, 1_766_000_000, 0),
        );
        let mut phx = snapshot(vec![caps("rx-phx", &[], 24_000_000, 1_766_000_000, 0)]);
        phx.node_id = "node-phx".into();
        let (tx, _rx) = mpsc::channel(8);
        fleet.connect_node(&phx, tx);
        for (node, rid) in [("node-west", "rx-west"), ("node-phx", "rx-phx")] {
            fleet.apply_status(
                node,
                pb::ReceiverStatus {
                    receiver_id: rid.into(),
                    receiver_generation: 3,
                    center_freq_hz: 146_000_000,
                    sample_rate_hz: 2_400_000,
                    ..Default::default()
                },
            );
        }
        let site_of = |rid: &str| {
            fleet
                .snapshot()
                .1
                .into_iter()
                .find(|r| r.receiver_id == rid)
                .map(|r| r.site_tag)
        };
        assert_eq!(site_of("rx-west").as_deref(), Some("node-west"));
        let scoped = |site: &str| -> Vec<String> {
            let mut ids: Vec<String> = fleet
                .band_receivers_scoped("2m", Some(site), None)
                .into_iter()
                .map(|(rid, _, _)| rid)
                .collect();
            ids.sort();
            ids
        };
        assert_eq!(scoped("phx"), ["rx-phx"]);
        assert_eq!(scoped("node-west"), ["rx-west"]);
    }

    #[test]
    fn a_hold_on_an_untagged_node_never_recruits_another_untagged_node() {
        let fleet = zero_cooldown_fleet();
        untagged_node(
            &fleet,
            "node-a",
            caps("noo1", &["2m"], 24_000_000, 1_700_000_000, 0),
        );
        untagged_node(
            &fleet,
            "node-b",
            caps("noo2", &["wideband"], 24_000_000, 1_700_000_000, 0),
        );
        let survey = watch(
            vec![chan("wx", 162.475)],
            "noaa",
            Priority::P1,
            ContentionPolicy::Fail,
        );
        activate(&fleet, survey);
        let w = watch(
            span_targets("2m", 144_000_000, 148_000_000, TapMode::Nfm),
            "2m",
            Priority::P2,
            ContentionPolicy::Hop,
        );
        let plan = fleet.plan_watch(&w);
        assert!(plan.windows.iter().all(|w| w.receiver_id == "noo1"));
        fleet.activate_watch(w.clone(), plan);
        let out = fleet.handle_hold_change("node-a", &hold_on("noo1", w.id, 145_000_000));
        assert!(applied(&out).is_empty(), "{:?}", payloads(&out));
    }

    #[test]
    fn compose_files_never_default_a_site_tag() {
        for (name, compose) in [
            (
                "docker-compose.yml",
                include_str!("../../../docker-compose.yml"),
            ),
            (
                "docker-compose.hw.yml",
                include_str!("../../../docker-compose.hw.yml"),
            ),
            (
                "deploy/pi-node/docker-compose.pi.yml",
                include_str!("../../../deploy/pi-node/docker-compose.pi.yml"),
            ),
        ] {
            for line in compose.lines().map(str::trim) {
                assert!(
                    !line.starts_with("- --site-tag="),
                    "{name} pins a site tag: {line}"
                );
                if line.starts_with("SPARKS_SITE_TAG:") {
                    assert_eq!(
                        line, "SPARKS_SITE_TAG: \"${SPARKS_SITE_TAG:-}\"",
                        "{name} defaults the site tag"
                    );
                }
            }
        }
    }

    /// Folds `db` into `receiver_id`'s merit for `[start_mhz, end_mhz]` until it is settled.
    fn measure(fleet: &FleetState, receiver_id: &str, start_mhz: f64, end_mhz: f64, db: f32) {
        for _ in 0..20 {
            fleet.observe_merit_cell(crate::merit::MeritObservation {
                receiver_id,
                site_tag: "phx",
                start_hz: (start_mhz * 1e6) as u64,
                end_hz: (end_mhz * 1e6) as u64,
                obs_db: db,
                obs_uncertainty_db: 1.0,
                source: "noise_floor",
                now: Utc::now(),
            });
        }
    }

    /// Two equal-priority watches each on one of two busy receivers, so nothing is idle. Returns
    /// the fleet, the 2m and 70cm watch ids, and the receivers 2m and 70cm hold.
    fn two_watches_on_two_receivers() -> (FleetState, Uuid, Uuid, String, String) {
        let fleet = zero_cooldown_fleet();
        connect_as(
            &fleet,
            "node-a",
            vec![
                caps("rx-a", &[], 24_000_000, 1_766_000_000, 0),
                caps("rx-b", &[], 24_000_000, 1_766_000_000, 0),
            ],
        );
        let two = any_band(watch(
            vec![nfm("2m", 146.52)],
            "*",
            Priority::P3,
            ContentionPolicy::Hop,
        ));
        let seventy = any_band(watch(
            vec![nfm("70cm", 446.0)],
            "*",
            Priority::P3,
            ContentionPolicy::Hop,
        ));
        let (two_id, seventy_id) = (two.id, seventy.id);
        activate(&fleet, two);
        activate(&fleet, seventy);
        let on_two = receivers_of(&fleet, two_id).remove(0);
        let on_seventy = receivers_of(&fleet, seventy_id).remove(0);
        assert_ne!(on_two, on_seventy);
        (fleet, two_id, seventy_id, on_two, on_seventy)
    }

    #[test]
    fn a_periodic_pass_swaps_equal_priority_watches_for_three_db_of_merit() {
        let (fleet, two_id, seventy_id, stub, whip) = two_watches_on_two_receivers();
        measure(&fleet, &stub, 144.0, 148.0, 1.0);
        measure(&fleet, &whip, 144.0, 148.0, 5.0);
        measure(&fleet, &stub, 420.0, 450.0, 3.0);
        measure(&fleet, &whip, 420.0, 450.0, 3.0);
        assert_eq!(receivers_of(&fleet, two_id), std::slice::from_ref(&stub));

        let t0 = Instant::now();
        let out = fleet.hop_tick(t0);
        assert_eq!(applied(&out).len(), 2, "{:?}", payloads(&out));
        assert_eq!(receivers_of(&fleet, two_id), std::slice::from_ref(&whip));
        assert_eq!(
            receivers_of(&fleet, seventy_id),
            std::slice::from_ref(&stub)
        );
        assert_acquired(&fleet, two_id);
        assert_acquired(&fleet, seventy_id);

        // The 2m antenna on the whip receiver breaks: swapping back would gain about 7 dB, but
        // neither receiver moves again within ten minutes.
        measure(&fleet, &whip, 144.0, 148.0, -5.0);
        assert!(applied(&fleet.hop_tick(t0 + Duration::from_secs(9 * 60))).is_empty());
        assert_eq!(receivers_of(&fleet, two_id), std::slice::from_ref(&whip));
        let out = fleet.hop_tick(t0 + Duration::from_secs(10 * 60 + 1));
        assert_eq!(applied(&out).len(), 2, "{:?}", payloads(&out));
        assert_eq!(receivers_of(&fleet, two_id), [stub]);
        assert_eq!(receivers_of(&fleet, seventy_id), [whip]);
    }

    #[test]
    fn a_periodic_pass_keeps_assignments_for_less_than_three_db_of_merit() {
        let (fleet, two_id, _, stub, whip) = two_watches_on_two_receivers();
        measure(&fleet, &stub, 144.0, 148.0, 1.0);
        measure(&fleet, &whip, 144.0, 148.0, 3.0);
        measure(&fleet, &stub, 420.0, 450.0, 3.0);
        measure(&fleet, &whip, 420.0, 450.0, 3.0);
        assert!(applied(&fleet.hop_tick(Instant::now())).is_empty());
        assert_eq!(receivers_of(&fleet, two_id), [stub]);
    }

    #[test]
    fn a_periodic_pass_never_moves_a_watch_off_a_hold() {
        let (fleet, two_id, _, stub, whip) = two_watches_on_two_receivers();
        measure(&fleet, &stub, 144.0, 148.0, 1.0);
        measure(&fleet, &whip, 144.0, 148.0, 5.0);
        measure(&fleet, &stub, 420.0, 450.0, 3.0);
        measure(&fleet, &whip, 420.0, 450.0, 3.0);
        fleet.handle_hold_change("node-a", &hold_on(&stub, two_id, 146_520_000));
        assert!(applied(&fleet.hop_tick(Instant::now())).is_empty());
        assert_eq!(receivers_of(&fleet, two_id), [stub]);
    }

    /// The node's control plane as far as generations go (control.rs `check_generation`): an
    /// allocation command must name the receiver's current generation and the active allocation
    /// it releases, and every command the node accepts advances the generation. Each receiver a
    /// command reached reports its status back to Core.
    struct SimNode {
        node_id: String,
        commands: mpsc::Receiver<pb::ControlCommand>,
        generation: HashMap<String, u64>,
        active: HashMap<String, String>,
        rejected: Vec<String>,
    }

    impl SimNode {
        fn connect(fleet: &FleetState, receivers: Vec<pb::ReceiverCapabilities>) -> (Self, Uuid) {
            let (tx, commands) = mpsc::channel(256);
            let snap = snapshot(receivers);
            let generation = snap
                .statuses
                .iter()
                .map(|s| (s.receiver_id.clone(), s.receiver_generation))
                .collect();
            let (conn_id, _) = fleet.connect_node(&snap, tx);
            let node = SimNode {
                node_id: snap.node_id,
                commands,
                generation,
                active: HashMap::new(),
                rejected: Vec::new(),
            };
            (node, conn_id)
        }

        async fn run(&mut self, fleet: &FleetState, mut out: Vec<Outbound>) {
            use pb::control_command::Payload;
            for _ in 0..8 {
                if out.is_empty() {
                    return;
                }
                dispatch(std::mem::take(&mut out)).await;
                let mut touched: Vec<String> = Vec::new();
                while let Ok(cmd) = self.commands.try_recv() {
                    let (rid, expected, releases, next) = match cmd.payload {
                        Some(Payload::ApplyAllocation(a)) => {
                            let spec = a.allocation.unwrap();
                            (
                                spec.receiver_id,
                                a.expected_generation,
                                None,
                                spec.allocation_id,
                            )
                        }
                        Some(Payload::ReleaseAllocation(r)) => (
                            r.receiver_id,
                            r.expected_generation,
                            Some(r.allocation_id),
                            String::new(),
                        ),
                        _ => continue,
                    };
                    touched.push(rid.clone());
                    let generation = self.generation.entry(rid.clone()).or_default();
                    let active = self.active.entry(rid.clone()).or_default();
                    if expected != *generation || releases.is_some_and(|r| r != *active) {
                        self.rejected
                            .push(format!("{rid}: expected {expected}, at {generation}"));
                        continue;
                    }
                    *generation += 1;
                    *active = next;
                }
                touched.sort();
                touched.dedup();
                for rid in touched {
                    out.extend(fleet.apply_status(
                        &self.node_id,
                        pb::ReceiverStatus {
                            receiver_generation: self.generation[&rid],
                            active_allocation_id: self.active[&rid].clone(),
                            receiver_id: rid,
                            ..Default::default()
                        },
                    ));
                }
            }
        }

        /// Every receiver runs exactly the allocation Core believes it runs.
        fn assert_in_step(&self, fleet: &FleetState) {
            assert_eq!(self.rejected, Vec::<String>::new());
            for (rid, active) in &self.active {
                assert_eq!(
                    Some(active.as_str()).filter(|a| !a.is_empty()),
                    allocation_of(fleet, rid).as_deref(),
                    "{rid}"
                );
            }
        }
    }

    fn two_metre_and_seventy() -> (Watch, Watch) {
        let two = any_band(watch(
            vec![nfm("2m", 146.52)],
            "*",
            Priority::P3,
            ContentionPolicy::Hop,
        ));
        let seventy = any_band(watch(
            vec![nfm("70cm", 446.0)],
            "*",
            Priority::P3,
            ContentionPolicy::Hop,
        ));
        (two, seventy)
    }

    #[tokio::test]
    async fn a_merit_swap_reaches_the_node_as_commands_it_accepts() {
        let fleet = zero_cooldown_fleet();
        let (mut node, _) = SimNode::connect(
            &fleet,
            vec![
                caps("rx-a", &[], 24_000_000, 1_766_000_000, 0),
                caps("rx-b", &[], 24_000_000, 1_766_000_000, 0),
            ],
        );
        let (two, seventy) = two_metre_and_seventy();
        let (two_id, seventy_id) = (two.id, seventy.id);
        let out = activate(&fleet, two).1;
        node.run(&fleet, out).await;
        let out = activate(&fleet, seventy).1;
        node.run(&fleet, out).await;
        node.assert_in_step(&fleet);
        let stub = receivers_of(&fleet, two_id).remove(0);
        let whip = receivers_of(&fleet, seventy_id).remove(0);

        measure(&fleet, &stub, 144.0, 148.0, 1.0);
        measure(&fleet, &whip, 144.0, 148.0, 5.0);
        measure(&fleet, &stub, 420.0, 450.0, 3.0);
        measure(&fleet, &whip, 420.0, 450.0, 3.0);
        let out = fleet.hop_tick(Instant::now());
        node.run(&fleet, out).await;
        assert_eq!(receivers_of(&fleet, two_id), [whip]);
        assert_eq!(receivers_of(&fleet, seventy_id), [stub]);
        node.assert_in_step(&fleet);
    }

    #[test]
    fn a_release_after_an_apply_in_one_batch_expects_the_generation_the_apply_leaves() {
        let (tx, _rx) = mpsc::channel(4);
        let command = |payload| Outbound {
            node_id: "node-a".into(),
            tx: tx.clone(),
            command: pb::ControlCommand {
                command_id: command_id(),
                payload: Some(payload),
            },
        };
        let apply = pb::control_command::Payload::ApplyAllocation(pb::ApplyAllocation {
            allocation: Some(pb::AllocationSpec {
                allocation_id: "a1".into(),
                receiver_id: "rx-a".into(),
                receiver_generation: 3,
                ..Default::default()
            }),
            expected_generation: 3,
        });
        let release = pb::control_command::Payload::ReleaseAllocation(pb::ReleaseAllocation {
            receiver_id: "rx-a".into(),
            allocation_id: "a1".into(),
            expected_generation: 3,
        });
        let out = sequence_allocations(vec![command(apply), command(release)]);
        let expected: Vec<u64> = payloads(&out)
            .into_iter()
            .map(|p| match p {
                pb::control_command::Payload::ApplyAllocation(a) => {
                    assert_eq!(a.allocation.as_ref().unwrap().receiver_generation, 3);
                    a.expected_generation
                }
                pb::control_command::Payload::ReleaseAllocation(r) => r.expected_generation,
                _ => unreachable!(),
            })
            .collect();
        assert_eq!(expected, [3, 4]);
    }

    #[test]
    fn a_routine_snapshot_never_reverses_a_merit_swap_inside_its_cooldown() {
        let fleet = zero_cooldown_fleet();
        let receivers = vec![
            caps("rx-a", &[], 24_000_000, 1_766_000_000, 0),
            caps("rx-b", &[], 24_000_000, 1_766_000_000, 0),
        ];
        let conn_id = connect_as(&fleet, "node-a", receivers.clone());
        let (two, seventy) = two_metre_and_seventy();
        let two_id = two.id;
        activate(&fleet, two);
        activate(&fleet, seventy);
        let stub = receivers_of(&fleet, two_id).remove(0);
        let whip = if stub == "rx-a" { "rx-b" } else { "rx-a" }.to_string();
        measure(&fleet, &stub, 144.0, 148.0, 1.0);
        measure(&fleet, &whip, 144.0, 148.0, 5.0);
        measure(&fleet, &stub, 420.0, 450.0, 3.0);
        measure(&fleet, &whip, 420.0, 450.0, 3.0);
        let t0 = Instant::now();
        fleet.hop_tick(t0);
        assert_eq!(receivers_of(&fleet, two_id), std::slice::from_ref(&whip));

        measure(&fleet, &whip, 144.0, 148.0, -5.0);
        assert!(applied(&fleet.hop_tick(t0 + Duration::from_secs(6))).is_empty());
        fleet.refresh_node(&snapshot(receivers), conn_id);
        assert_eq!(receivers_of(&fleet, two_id), [whip]);
    }

    #[test]
    fn a_spare_receiver_never_lets_a_small_merit_gain_swap_watches() {
        let fleet = zero_cooldown_fleet();
        connect_as(
            &fleet,
            "node-a",
            vec![
                caps("rx-a", &[], 24_000_000, 1_766_000_000, 0),
                caps("rx-b", &[], 24_000_000, 1_766_000_000, 0),
                caps("rx-adsb", &["adsb"], 24_000_000, 1_766_000_000, 0),
            ],
        );
        let (two, seventy) = two_metre_and_seventy();
        let two_id = two.id;
        activate(&fleet, two);
        activate(&fleet, seventy);
        let stub = receivers_of(&fleet, two_id).remove(0);
        let whip = if stub == "rx-a" { "rx-b" } else { "rx-a" }.to_string();
        measure(&fleet, &stub, 144.0, 148.0, 1.0);
        measure(&fleet, &whip, 144.0, 148.0, 3.0);
        measure(&fleet, &stub, 420.0, 450.0, 3.0);
        measure(&fleet, &whip, 420.0, 450.0, 3.0);
        assert!(applied(&fleet.hop_tick(Instant::now())).is_empty());
        assert_eq!(receivers_of(&fleet, two_id), [stub]);
    }

    #[test]
    fn gmrs_cluster_centers_inside_gmrs_band_avoiding_dc_notch() {
        let rx = caps(
            "phx-office-pi4-v4-01",
            &["70cm", "gmrs"],
            24_000_000,
            1_766_000_000,
            10_000,
        );
        let views = vec![view(rx, None)];
        let policy = BandPolicy::default_rx_only();
        let gmrs = vec![
            Target {
                label: "GMRS 15R".into(),
                freq_hz: 462_550_000,
                bw_hz: 12_500,
                mode: TapMode::Nfm,
                dynamic_energy: false,
            },
            Target {
                label: "GMRS Ch 1".into(),
                freq_hz: 462_562_500,
                bw_hz: 12_500,
                mode: TapMode::Nfm,
                dynamic_energy: false,
            },
            Target {
                label: "GMRS 19R".into(),
                freq_hz: 462_650_000,
                bw_hz: 25_000,
                mode: TapMode::Nfm,
                dynamic_energy: false,
            },
            Target {
                label: "GMRS 20R".into(),
                freq_hz: 462_675_000,
                bw_hz: 25_000,
                mode: TapMode::Nfm,
                dynamic_energy: false,
            },
            Target {
                label: "GMRS 22R".into(),
                freq_hz: 462_725_000,
                bw_hz: 25_000,
                mode: TapMode::Nfm,
                dynamic_energy: false,
            },
        ];
        let plan = plan_coverage(
            &req(&gmrs, None, Priority::P2, ContentionPolicy::Hop),
            &views,
            &policy,
        );
        assert_eq!(plan.windows.len(), 1);
        let center = plan.windows[0].center_freq_hz;
        assert!(
            (462_500_000..=462_750_000).contains(&center),
            "GMRS cluster should stay centered inside GMRS band, got {center} Hz"
        );
        for t in &gmrs {
            let offset = center.abs_diff(t.freq_hz);
            assert!(
                offset >= 5_000 + u64::from(t.bw_hz / 2),
                "target {} ({} Hz) collides with DC notch around {center} Hz",
                t.label,
                t.freq_hz
            );
        }
    }

    #[test]
    fn fixed_gain_for_freq_interpolates_gaps_without_crossing_hf_boundary() {
        let mut c = caps(
            "phx-v4",
            &["airband", "70cm"],
            500_000,
            1_766_000_000,
            10_000,
        );
        c.fixed_gain_table.insert("airband".into(), 29.7);
        let cell = |start_hz, end_hz, value_db| pb::FreqRangeValue {
            start_hz,
            end_hz,
            value_db,
            uncertainty_db: 0.0,
            sample_count: 3,
        };
        c.freq_gain_table = vec![
            cell(7_000_000, 7_300_000, 25.4),
            cell(14_000_000, 14_350_000, 25.4),
            cell(144_000_000, 148_000_000, 38.6),
            cell(162_400_000, 162_550_000, 38.6),
            cell(314_000_000, 316_000_000, 25.4),
            cell(420_000_000, 450_000_000, 25.4),
            cell(462_500_000, 467_750_000, 25.4),
        ];
        // Gap between 450 MHz (25.4 dB) and 462.5 MHz (25.4 dB) uses measured 25.4 dB, not 29.7 fallback.
        assert!((fixed_gain_for_freq(&c, 462_138_125, "") - 25.4).abs() < 1e-3);
        // Gap between 162.55 MHz (38.6 dB) and 314 MHz (25.4 dB) interpolates smoothly.
        let mid_vhf = fixed_gain_for_freq(&c, 238_275_000, "");
        assert!(
            (mid_vhf - 32.0).abs() < 0.2,
            "expected ~32.0 dB, got {mid_vhf}"
        );
        // Gap inside HF (10 MHz between 7.3 and 14 MHz) uses HF cells.
        assert!((fixed_gain_for_freq(&c, 10_000_000, "hf") - 25.4).abs() < 1e-3);
        // 30 MHz (above 28.8 MHz boundary) must not bridge across HF to 14 MHz (25.4 dB) or >1 octave to 144 MHz.
        assert_eq!(fixed_gain_for_freq(&c, 30_000_000, "airband"), 29.7);

        // SAW-filtered ADS-B stick with only 1090 MHz measured must not extrapolate down to 146 MHz.
        let mut adsb = caps("phx-fa", &["adsb"], 24_000_000, 1_766_000_000, 10_000);
        adsb.fixed_gain_table.insert("2m".into(), 32.8);
        adsb.freq_gain_table = vec![cell(1_089_000_000, 1_091_000_000, 25.4)];
        assert_eq!(fixed_gain_for_freq(&adsb, 146_520_000, "2m"), 32.8);
    }

    #[test]
    fn revoke_cover_directly_restores_confirmed_assigned_float_and_tracks_legacy_hold_gen() {
        let fleet = zero_cooldown_fleet();
        let (tx, _rx) = mpsc::channel(64);
        let mut air_rx = caps("rx-air", &["airband"], 24_000_000, 1_766_000_000, 10_000);
        air_rx.steps_locally = true;
        air_rx.antenna_band_gain_db.insert("airband".into(), 6.0);
        let mut uhf_rx = caps("rx-uhf", &[], 24_000_000, 1_766_000_000, 10_000);
        uhf_rx.steps_locally = true;
        fleet.connect_node(&snapshot(vec![air_rx, uhf_rx]), tx);

        // Activate P2 UHF on rx-uhf first so P3 airband hops its 2 windows on rx-air alone
        // and borrows rx-uhf only for squelch-hold covers.
        let uhf = any_band(watch(
            vec![nfm("u1", 442.65), nfm("u2", 449.3125), nfm("u3", 462.65)],
            "*",
            Priority::P2,
            ContentionPolicy::Hop,
        ));
        let (_, uhf_out) = activate(&fleet, uhf);
        let uhf_alloc = applied(&uhf_out)
            .into_iter()
            .find(|a| a.receiver_id == "rx-uhf")
            .unwrap();
        let first_uhf_center = uhf_alloc.center_freq_hz;

        let air = watch(
            vec![chan("TWR1", 118.1), chan("TWR2", 121.9)],
            "airband",
            Priority::P3,
            ContentionPolicy::Hop,
        );
        let air_id = air.id;
        let (_, air_out) = activate(&fleet, air);
        let air_alloc = applied(&air_out)
            .into_iter()
            .find(|a| a.receiver_id == "rx-air")
            .unwrap();

        fleet.apply_status(
            "node-a",
            pb::ReceiverStatus {
                receiver_id: "rx-air".into(),
                receiver_generation: 4,
                active_allocation_id: air_alloc.allocation_id.clone(),
                center_freq_hz: air_alloc.center_freq_hz,
                settled: true,
                ..Default::default()
            },
        );
        fleet.apply_status(
            "node-a",
            pb::ReceiverStatus {
                receiver_id: "rx-uhf".into(),
                receiver_generation: 4,
                active_allocation_id: uhf_alloc.allocation_id.clone(),
                center_freq_hz: first_uhf_center,
                settled: true,
                ..Default::default()
            },
        );

        // Airband opens squelch -> rx-uhf covers the other airband window.
        let hold = pb::HoldStateChange {
            receiver_id: "rx-air".into(),
            receiver_generation: 4,
            hold_id: "hold-air-1".into(),
            active: true,
            center_freq_hz: air_alloc.center_freq_hz,
            watch_id: air_id.to_string(),
            timestamp_unix_ms: 0,
        };
        let cover_out = fleet.handle_hold_change("node-a", &hold);
        let cover_alloc = applied(&cover_out)
            .into_iter()
            .find(|a| a.receiver_id == "rx-uhf")
            .expect("rx-uhf assigned cover");
        assert_eq!(cover_alloc.hold_id, "hold-air-1");
        assert_eq!(cover_alloc.receiver_generation, 4);

        // Confirm rx-uhf applied cover at gen 5.
        fleet.apply_status(
            "node-a",
            pb::ReceiverStatus {
                receiver_id: "rx-uhf".into(),
                receiver_generation: 5,
                active_allocation_id: cover_alloc.allocation_id.clone(),
                hold_id: "hold-air-1".into(),
                center_freq_hz: cover_alloc.center_freq_hz,
                settled: true,
                ..Default::default()
            },
        );

        // Hold ends -> Core directly restores rx-uhf via ApplyAllocation (no RevokeHoldCover / 162.475 MHz detour)
        // at exact generation 5 and rotates to the next UHF window.
        let end = pb::HoldStateChange {
            active: false,
            ..hold.clone()
        };
        let end_out = fleet.handle_hold_change("node-a", &end);
        assert!(
            payloads(&end_out)
                .iter()
                .all(|p| !matches!(p, pb::control_command::Payload::RevokeHoldCover(_))),
            "confirmed assigned float should restore directly without RevokeHoldCover: {:?}",
            payloads(&end_out)
        );
        let restored = applied(&end_out)
            .into_iter()
            .find(|a| a.receiver_id == "rx-uhf")
            .expect("rx-uhf directly restored");
        assert_eq!(restored.allocation_id, uhf_alloc.allocation_id);
        assert_eq!(restored.receiver_generation, 5);
        assert!(restored.hold_id.is_empty());
        assert_ne!(restored.center_freq_hz, first_uhf_center);

        // Legacy ordering guard: when a cover is revoked via RevokeHoldCover (e.g. while still
        // in flight), an older v0.1.2 node sends HoldChange(active=false, gen=7) BEFORE
        // Snapshot(gen=7). Core must advance generation from HoldChange and reconcile at gen 7,
        // never stale gen 5.
        let hold2 = pb::HoldStateChange {
            hold_id: "hold-air-2".into(),
            ..hold
        };
        let cover2_out = fleet.handle_hold_change("node-a", &hold2);
        assert!(
            applied(&cover2_out)
                .iter()
                .any(|a| a.receiver_id == "rx-uhf" && a.hold_id == "hold-air-2")
        );
        // End hold2 before rx-uhf confirms cover2 -> RevokeHoldCover path clears last_reconcile.
        let revoke2_out = fleet.handle_hold_change(
            "node-a",
            &pb::HoldStateChange {
                active: false,
                ..hold2
            },
        );
        assert!(payloads(&revoke2_out).iter().any(|p| matches!(
            p,
            pb::control_command::Payload::RevokeHoldCover(r)
                if r.receiver_id == "rx-uhf" && r.hold_id == "hold-air-2"
        )));
        let legacy_reconcile = fleet.handle_hold_change(
            "node-a",
            &pb::HoldStateChange {
                receiver_id: "rx-uhf".into(),
                receiver_generation: 7,
                hold_id: "hold-air-2".into(),
                active: false,
                ..Default::default()
            },
        );
        let reconciled = applied(&legacy_reconcile)
            .into_iter()
            .find(|a| a.receiver_id == "rx-uhf")
            .expect("reconciles using updated generation from HoldChange");
        assert_eq!(reconciled.receiver_generation, 7);
    }

    #[test]
    fn health_findings_and_calibrations_expire_stale_drift_and_hide_renamed_receivers() {
        let fleet = FleetState::new(BandPolicy::default_rx_only());
        let now = Utc::now();
        let stale = crate::merit::HealthFinding {
            receiver_id: "phx-office-pi4-v4-01".into(),
            site_tag: "PHX".into(),
            kind: "power_drift".into(),
            severity: "warning".into(),
            freq_hz: Some(162_550_000),
            delta_db: -8.1,
            summary: "stale".into(),
            detected_at: now - chrono::Duration::seconds(crate::merit::FINDING_TTL_SECS + 60),
        };
        let retired = crate::merit::HealthFinding {
            receiver_id: "phx-v4-01".into(),
            detected_at: now,
            ..stale.clone()
        };
        let active = crate::merit::HealthFinding {
            receiver_id: "phx-office-pi4-vhf-01".into(),
            detected_at: now,
            ..stale.clone()
        };
        fleet.restore_drift_findings(vec![stale, retired, active]);
        fleet.restore_power_offsets(vec![
            crate::emissions::PowerCalibration {
                site_tag: "PHX".into(),
                receiver_a: "phx-pi-uhf-01".into(),
                receiver_b: "phx-v4-01".into(),
                offset_db: -28.2,
                sample_count: 100,
                updated_at: now,
            },
            crate::emissions::PowerCalibration {
                site_tag: "PHX".into(),
                receiver_a: "phx-office-pi4-v4-01".into(),
                receiver_b: "phx-office-pi4-vhf-01".into(),
                offset_db: -4.5,
                sample_count: 10,
                updated_at: now,
            },
        ]);

        // Before any receiver connects: stale finding is expired; fresh findings remain.
        assert_eq!(fleet.power_drift_findings().len(), 2);

        // Once current receivers connect, retired pre-rename IDs are filtered out of health views.
        let (tx, _rx) = mpsc::channel(16);
        fleet.connect_node(
            &snapshot(vec![
                caps(
                    "phx-office-pi4-v4-01",
                    &["70cm"],
                    24_000_000,
                    1_766_000_000,
                    0,
                ),
                caps(
                    "phx-office-pi4-vhf-01",
                    &["2m"],
                    24_000_000,
                    1_766_000_000,
                    0,
                ),
            ]),
            tx,
        );
        let findings = fleet.health_findings();
        assert_eq!(findings.len(), 1);
        assert_eq!(findings[0].receiver_id, "phx-office-pi4-vhf-01");
        let cals = fleet.active_power_calibrations();
        assert_eq!(cals.len(), 1);
        assert_eq!(cals[0].receiver_a, "phx-office-pi4-v4-01");
        assert_eq!(cals[0].receiver_b, "phx-office-pi4-vhf-01");
    }

    #[test]
    fn snapshot_inherits_site_location_from_same_site_peer() {
        let fleet = FleetState::new(BandPolicy::default_rx_only());
        let (tx, _rx) = mpsc::channel(16);
        let mut voice = caps("rx-voice", &["2m"], 24_000_000, 1_766_000_000, 0);
        voice.site_tag = "PHX".into();
        let mut adsb = caps("rx-adsb", &["adsb"], 24_000_000, 1_766_000_000, 0);
        adsb.site_tag = "PHX".into();
        let mut away = caps("rx-away", &["2m"], 24_000_000, 1_766_000_000, 0);
        away.site_tag = "DEN".into();
        fleet.connect_node(&snapshot(vec![voice, adsb, away]), tx);

        for (icao, lat, lon) in &aircraft_around((33.63, -112.17), 30) {
            fleet.observe_adsb_position("rx-adsb", icao, *lat, *lon);
        }
        let (_, receivers) = fleet.snapshot();
        let by_id = |id: &str| receivers.iter().find(|r| r.receiver_id == id).unwrap();
        let adsb_info = by_id("rx-adsb");
        let voice_info = by_id("rx-voice");
        let away_info = by_id("rx-away");
        assert_ne!((adsb_info.lat, adsb_info.lon), (0.0, 0.0));
        assert_eq!(
            (voice_info.lat, voice_info.lon),
            (adsb_info.lat, adsb_info.lon)
        );
        assert_eq!((away_info.lat, away_info.lon), (0.0, 0.0));
    }
}
