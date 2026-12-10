use std::collections::{BTreeMap, HashMap, VecDeque};
use std::time::Duration;

use chrono::{DateTime, Utc};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::storage::AdsbTrackPoint;

pub const KM_PER_DEG_LAT: f64 = 111.32;
const MAX_DELTA_GAP_SECS: i64 = 30;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ExclusionPolygon {
    pub name: String,
    pub points: Vec<(f64, f64)>,
}

impl ExclusionPolygon {
    pub fn contains(&self, lat: f64, lon: f64) -> bool {
        let n = self.points.len();
        if n < 3 {
            return false;
        }
        let mut inside = false;
        let mut j = n - 1;
        for i in 0..n {
            let (yi, xi) = self.points[i];
            let (yj, xj) = self.points[j];
            if (yi > lat) != (yj > lat) && lon < (xj - xi) * (lat - yi) / (yj - yi) + xi {
                inside = !inside;
            }
            j = i;
        }
        inside
    }
}

#[derive(Debug, Clone)]
pub struct OrbitConfig {
    pub window: chrono::Duration,
    pub min_gs_kt: f32,
    pub turn_threshold_deg: f64,
    pub max_box_km: f64,
    pub max_alt_ft: i32,
    pub cooldown: chrono::Duration,
    pub emergency_cooldown: chrono::Duration,
    pub stale_after: chrono::Duration,
    pub exclusions: Vec<ExclusionPolygon>,
}

impl Default for OrbitConfig {
    fn default() -> Self {
        Self {
            window: chrono::Duration::minutes(5),
            min_gs_kt: 15.0,
            turn_threshold_deg: 540.0,
            max_box_km: 4.0,
            max_alt_ft: 3_500,
            cooldown: chrono::Duration::minutes(10),
            emergency_cooldown: chrono::Duration::minutes(10),
            stale_after: chrono::Duration::minutes(2),
            exclusions: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct OrbitAnomaly {
    pub icao_hex: String,
    pub callsign: Option<String>,
    pub receiver_id: String,
    pub site_tag: String,
    pub detected_at: DateTime<Utc>,
    pub window_start: DateTime<Utc>,
    pub cumulative_turn_deg: f64,
    pub turns: f64,
    pub direction: String,
    pub bbox_km: f64,
    pub centroid_lat: f64,
    pub centroid_lon: f64,
    pub min_alt_ft: i32,
    pub max_alt_ft: i32,
    pub mean_gs_kt: f64,
    pub points: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct EmergencySquawk {
    pub icao_hex: String,
    pub callsign: Option<String>,
    pub squawk: String,
    pub meaning: String,
    pub receiver_id: String,
    pub site_tag: String,
    pub lat: f64,
    pub lon: f64,
    pub alt_baro_ft: Option<i32>,
    pub detected_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum AdsbEvent {
    Orbit(OrbitAnomaly),
    Emergency(EmergencySquawk),
}

#[derive(Debug, Default)]
struct TrackHistory {
    points: VecDeque<AdsbTrackPoint>,
    last_orbit_alert: Option<DateTime<Utc>>,
    last_emergency: Option<(String, DateTime<Utc>)>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ActiveFlight {
    pub icao_hex: String,
    pub callsign: String,
    pub receiver_id: String,
    pub source: String,
    pub distance_km: f64,
    pub last_seen: DateTime<Utc>,
}

pub fn normalize_delta(deg: f64) -> f64 {
    let mut d = deg % 360.0;
    if d > 180.0 {
        d -= 360.0;
    } else if d <= -180.0 {
        d += 360.0;
    }
    d
}

pub fn distance_km(lat1: f64, lon1: f64, lat2: f64, lon2: f64) -> f64 {
    let dlat = (lat2 - lat1) * KM_PER_DEG_LAT;
    let dlon = (lon2 - lon1) * KM_PER_DEG_LAT * ((lat1 + lat2) / 2.0).to_radians().cos();
    (dlat * dlat + dlon * dlon).sqrt()
}

pub struct OrbitDetector {
    cfg: OrbitConfig,
    /// Keyed by `(site_tag_lower, is_virtual, icao_hex)` so multi-site and sim/real tracks stay isolated.
    tracks: HashMap<(String, String, String), TrackHistory>,
}

impl OrbitDetector {
    pub fn new(cfg: OrbitConfig) -> Self {
        Self {
            cfg,
            tracks: HashMap::new(),
        }
    }

    pub fn config(&self) -> &OrbitConfig {
        &self.cfg
    }

    pub fn ingest(&mut self, p: AdsbTrackPoint) -> Vec<AdsbEvent> {
        let source = p.source.clone();
        self.ingest_scoped(p, &source)
    }

    fn track_key(p: &AdsbTrackPoint, source: &str) -> (String, String, String) {
        (
            p.site_tag.trim().to_ascii_lowercase(),
            source.to_string(),
            p.icao_hex.clone(),
        )
    }

    /// Tracks are scoped per (site, source class, ICAO) so simulated or replayed aircraft never
    /// share orbit state with physical ones.
    pub fn ingest_scoped(&mut self, p: AdsbTrackPoint, source: &str) -> Vec<AdsbEvent> {
        let mut events = Vec::new();
        // Guard against far-future clock outliers that would otherwise freeze a track's monotonic clock.
        if p.ts > Utc::now() + chrono::Duration::minutes(5) {
            return events;
        }
        let cfg = self.cfg.clone();
        let key = Self::track_key(&p, source);
        let track = self.tracks.entry(key).or_default();
        if track.points.back().is_some_and(|last| p.ts <= last.ts) {
            return events;
        }
        if let Some(squawk) = p.squawk.as_deref()
            && let Some(meaning) = emergency_meaning(squawk)
        {
            let fresh = track
                .last_emergency
                .as_ref()
                .is_none_or(|(s, at)| s != squawk || p.ts - *at >= cfg.emergency_cooldown);
            if fresh {
                track.last_emergency = Some((squawk.to_string(), p.ts));
                events.push(AdsbEvent::Emergency(EmergencySquawk {
                    icao_hex: p.icao_hex.clone(),
                    callsign: p.callsign.clone(),
                    squawk: squawk.to_string(),
                    meaning: meaning.to_string(),
                    receiver_id: p.receiver_id.clone(),
                    site_tag: p.site_tag.clone(),
                    lat: p.lat,
                    lon: p.lon,
                    alt_baro_ft: p.alt_baro_ft,
                    detected_at: p.ts,
                }));
            }
        }
        track.points.push_back(p);
        let newest = track.points.back().map(|p| p.ts).unwrap_or_else(Utc::now);
        while track
            .points
            .front()
            .is_some_and(|f| newest - f.ts > cfg.window)
        {
            track.points.pop_front();
        }
        if track
            .last_orbit_alert
            .is_some_and(|at| newest - at < cfg.cooldown)
        {
            return events;
        }
        if let Some(anomaly) = evaluate_orbit(&cfg, &track.points) {
            track.last_orbit_alert = Some(newest);
            events.push(AdsbEvent::Orbit(anomaly));
        }
        events
    }

    /// Undoes `ingest` of `p` after its side effects failed: drops the point and disarms any
    /// orbit/emergency cooldown it armed, so the node's retry of the same frame re-detects.
    pub fn rollback_point(&mut self, p: &AdsbTrackPoint) {
        let Some(track) = self.tracks.get_mut(&Self::track_key(p, &p.source)) else {
            return;
        };
        if track.points.back().is_some_and(|last| last.ts == p.ts) {
            track.points.pop_back();
        }
        if track
            .last_emergency
            .as_ref()
            .is_some_and(|(_, at)| *at == p.ts)
        {
            track.last_emergency = None;
        }
        if track.last_orbit_alert == Some(p.ts) {
            track.last_orbit_alert = None;
        }
    }

    pub fn clear_orbit_alert(&mut self, icao_hex: &str) {
        for ((_, _, icao), t) in &mut self.tracks {
            if icao == icao_hex {
                t.last_orbit_alert = None;
            }
        }
    }

    pub fn prune(&mut self, now: DateTime<Utc>) {
        let horizon = self.cfg.window.max(self.cfg.cooldown);
        self.tracks
            .retain(|_, t| t.points.back().is_some_and(|p| now - p.ts <= horizon));
    }

    pub fn active_flights(
        &self,
        now: DateTime<Utc>,
        near: Option<(f64, f64)>,
        max: usize,
    ) -> Vec<ActiveFlight> {
        let mut flights: Vec<ActiveFlight> = self
            .tracks
            .values()
            .filter_map(|t| {
                let last = t.points.back()?;
                if now - last.ts > self.cfg.stale_after || last.on_ground {
                    return None;
                }
                let callsign = last.callsign.clone()?;
                let distance =
                    near.map_or(0.0, |(lat, lon)| distance_km(lat, lon, last.lat, last.lon));
                Some(ActiveFlight {
                    icao_hex: last.icao_hex.clone(),
                    callsign,
                    receiver_id: last.receiver_id.clone(),
                    source: last.source.clone(),
                    distance_km: distance,
                    last_seen: last.ts,
                })
            })
            .collect();
        flights.sort_by(|a, b| {
            a.distance_km
                .total_cmp(&b.distance_km)
                .then_with(|| a.icao_hex.cmp(&b.icao_hex))
        });
        flights.truncate(max);
        flights
    }
}

pub fn emergency_meaning(squawk: &str) -> Option<&'static str> {
    match squawk {
        "7500" => Some("unlawful interference"),
        "7600" => Some("radio failure"),
        "7700" => Some("general emergency"),
        _ => None,
    }
}

fn evaluate_orbit(cfg: &OrbitConfig, points: &VecDeque<AdsbTrackPoint>) -> Option<OrbitAnomaly> {
    let last = points.back()?;
    let first = points.front()?;
    if last.on_ground {
        return None;
    }
    let mut turn = 0.0f64;
    let mut prev: Option<&AdsbTrackPoint> = None;
    for p in points {
        let gated = p.gs_kt.is_some_and(|gs| gs >= cfg.min_gs_kt) && p.track_deg.is_some();
        if !gated {
            prev = None;
            continue;
        }
        if let Some(q) = prev
            && (p.ts - q.ts).num_seconds() <= MAX_DELTA_GAP_SECS
        {
            let delta = normalize_delta(f64::from(p.track_deg?) - f64::from(q.track_deg?));
            turn += delta;
        }
        prev = Some(p);
    }
    if turn.abs() < cfg.turn_threshold_deg {
        return None;
    }
    let (mut min_lat, mut max_lat, mut min_lon, mut max_lon) =
        (f64::MAX, f64::MIN, f64::MAX, f64::MIN);
    let (mut min_alt, mut max_alt) = (i32::MAX, i32::MIN);
    let (mut sum_lat, mut sum_lon, mut sum_gs, mut gs_n) = (0.0, 0.0, 0.0, 0usize);
    for p in points {
        min_lat = min_lat.min(p.lat);
        max_lat = max_lat.max(p.lat);
        min_lon = min_lon.min(p.lon);
        max_lon = max_lon.max(p.lon);
        sum_lat += p.lat;
        sum_lon += p.lon;
        // A single frame without altitude must not void the whole window.
        if let Some(alt) = p.alt_baro_ft {
            min_alt = min_alt.min(alt);
            max_alt = max_alt.max(alt);
        }
        if let Some(gs) = p.gs_kt {
            sum_gs += f64::from(gs);
            gs_n += 1;
        }
    }
    if min_alt > max_alt || max_alt >= cfg.max_alt_ft {
        return None;
    }
    let mid_lat = (min_lat + max_lat) / 2.0;
    let height_km = (max_lat - min_lat) * KM_PER_DEG_LAT;
    let width_km = (max_lon - min_lon) * KM_PER_DEG_LAT * mid_lat.to_radians().cos();
    let bbox_km = height_km.max(width_km);
    if bbox_km >= cfg.max_box_km {
        return None;
    }
    let n = points.len() as f64;
    let (centroid_lat, centroid_lon) = (sum_lat / n, sum_lon / n);
    if cfg
        .exclusions
        .iter()
        .any(|z| z.contains(centroid_lat, centroid_lon))
    {
        return None;
    }
    Some(OrbitAnomaly {
        icao_hex: last.icao_hex.clone(),
        callsign: last.callsign.clone(),
        receiver_id: last.receiver_id.clone(),
        site_tag: last.site_tag.clone(),
        detected_at: last.ts,
        window_start: first.ts,
        cumulative_turn_deg: (turn * 10.0).round() / 10.0,
        turns: ((turn.abs() / 360.0) * 100.0).round() / 100.0,
        direction: if turn > 0.0 {
            "right".into()
        } else {
            "left".into()
        },
        bbox_km: (bbox_km * 1000.0).round() / 1000.0,
        centroid_lat,
        centroid_lon,
        min_alt_ft: min_alt,
        max_alt_ft: max_alt,
        mean_gs_kt: if gs_n > 0 {
            ((sum_gs / gs_n as f64) * 10.0).round() / 10.0
        } else {
            0.0
        },
        points: points.len(),
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TriggerKind {
    AdsbOrbit,
    EmergencySquawk,
    CallsignMatch,
    Keyword,
}

impl TriggerKind {
    pub const ALL: [Self; 4] = [
        Self::AdsbOrbit,
        Self::EmergencySquawk,
        Self::CallsignMatch,
        Self::Keyword,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::AdsbOrbit => "adsb_orbit",
            Self::EmergencySquawk => "emergency_squawk",
            Self::CallsignMatch => "callsign_match",
            Self::Keyword => "keyword",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|k| k.as_str() == s)
    }
}

#[derive(Debug, Clone)]
pub enum TriggerEvent<'a> {
    Orbit(&'a OrbitAnomaly),
    Emergency(&'a EmergencySquawk),
    Flight(&'a AdsbTrackPoint),
    Transcript {
        band: &'a str,
        freq_hz: u64,
        text: &'a str,
    },
}

impl TriggerEvent<'_> {
    pub fn dedupe_key(&self) -> String {
        match self {
            Self::Orbit(o) => format!("orbit:{}", o.icao_hex),
            Self::Emergency(e) => format!("squawk:{}:{}", e.icao_hex, e.squawk),
            Self::Flight(f) => format!("flight:{}", f.icao_hex),
            Self::Transcript { freq_hz, text, .. } => {
                let mut h = Sha256::new();
                for word in text.split_whitespace() {
                    h.update(word.to_ascii_lowercase().as_bytes());
                    h.update(b" ");
                }
                let digest = h.finalize();
                let mut hex = String::with_capacity(16);
                for b in &digest[..8] {
                    use std::fmt::Write as _;
                    let _ = write!(&mut hex, "{b:02x}");
                }
                format!("text:{freq_hz}:{hex}")
            }
        }
    }

    fn callsign(&self) -> Option<&str> {
        match self {
            Self::Orbit(o) => o.callsign.as_deref(),
            Self::Emergency(e) => e.callsign.as_deref(),
            Self::Flight(f) => f.callsign.as_deref(),
            Self::Transcript { .. } => None,
        }
    }

    fn icao(&self) -> Option<&str> {
        match self {
            Self::Orbit(o) => Some(&o.icao_hex),
            Self::Emergency(e) => Some(&e.icao_hex),
            Self::Flight(f) => Some(&f.icao_hex),
            Self::Transcript { .. } => None,
        }
    }
}

fn str_list(filter: &Value, key: &str) -> Vec<String> {
    filter
        .get(key)
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

pub fn validate_trigger_filter(kind: TriggerKind, filter: &Value) -> Result<(), String> {
    if !filter.is_object() && !filter.is_null() {
        return Err("filter must be a JSON object".into());
    }
    match kind {
        TriggerKind::CallsignMatch => {
            let list = str_list(filter, "callsigns");
            if list.is_empty() {
                return Err("callsign_match requires filter.callsigns: [\"SWA1422\", ...]".into());
            }
            if let Some(bad) = list
                .iter()
                .find(|c| sparks_proto::sanitize_adsb_callsign(c).is_none())
            {
                return Err(format!("callsign '{bad}' must match ^[A-Z0-9]{{1,8}}$"));
            }
        }
        TriggerKind::Keyword => {
            let list = str_list(filter, "keywords");
            if list.is_empty() || list.iter().any(|k| k.trim().is_empty() || k.len() > 64) {
                return Err(
                    "keyword requires filter.keywords: 1..n non-empty strings (<=64 bytes)".into(),
                );
            }
        }
        TriggerKind::EmergencySquawk => {
            if let Some(bad) = str_list(filter, "squawks")
                .iter()
                .find(|s| emergency_meaning(s).is_none())
            {
                return Err(format!("squawk '{bad}' is not one of 7500/7600/7700"));
            }
        }
        TriggerKind::AdsbOrbit => {}
    }
    Ok(())
}

pub fn trigger_matches(kind: TriggerKind, filter: &Value, event: &TriggerEvent<'_>) -> bool {
    let icaos = str_list(filter, "icao_hex");
    if !icaos.is_empty()
        && !event
            .icao()
            .is_some_and(|i| icaos.iter().any(|x| x.eq_ignore_ascii_case(i)))
    {
        return false;
    }
    match (kind, event) {
        (TriggerKind::AdsbOrbit, TriggerEvent::Orbit(o)) => {
            filter
                .get("min_turns")
                .and_then(Value::as_f64)
                .is_none_or(|m| o.turns >= m)
                && filter
                    .get("max_alt_ft")
                    .and_then(Value::as_i64)
                    .is_none_or(|m| i64::from(o.max_alt_ft) <= m)
        }
        (TriggerKind::EmergencySquawk, TriggerEvent::Emergency(e)) => {
            let squawks = str_list(filter, "squawks");
            squawks.is_empty() || squawks.contains(&e.squawk)
        }
        (
            TriggerKind::CallsignMatch,
            ev @ (TriggerEvent::Orbit(_) | TriggerEvent::Emergency(_) | TriggerEvent::Flight(_)),
        ) => {
            let wanted = str_list(filter, "callsigns");
            ev.callsign()
                .is_some_and(|c| wanted.iter().any(|w| w.eq_ignore_ascii_case(c)))
        }
        (TriggerKind::Keyword, TriggerEvent::Transcript { band, text, .. }) => {
            let canon = |b: &str| {
                crate::scheduler::canonicalize_band(b)
                    .map_or_else(|| b.trim().to_ascii_lowercase(), String::from)
            };
            if filter
                .get("band")
                .and_then(Value::as_str)
                .is_some_and(|b| !crate::scheduler::band_tag_covers(&canon(b), &canon(band)))
            {
                return false;
            }
            let words: Vec<String> = text
                .to_lowercase()
                .split(|c: char| !c.is_alphanumeric())
                .filter(|w| !w.is_empty())
                .map(str::to_string)
                .collect();
            let joined = format!(" {} ", words.join(" "));
            str_list(filter, "keywords").iter().any(|k| {
                let k = k.to_lowercase();
                let phrase: Vec<&str> = k
                    .split(|c: char| !c.is_alphanumeric())
                    .filter(|w| !w.is_empty())
                    .collect();
                !phrase.is_empty() && joined.contains(&format!(" {} ", phrase.join(" ")))
            })
        }
        _ => false,
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct WebhookTarget {
    pub url: String,
    pub secret: String,
}

#[derive(Debug, Error, PartialEq)]
pub enum WebhookError {
    #[error(
        "security: webhook_target '{0}' looks like a raw URL. Sparks never accepts agent-supplied callback URLs; \
         use one of the server-allowlisted target IDs: {1:?}"
    )]
    RawUrl(String, Vec<String>),
    #[error(
        "security: webhook_target '{0}' is not in the server allowlist (SPARKS_WEBHOOK_TARGETS); allowed: {1:?}"
    )]
    Unknown(String, Vec<String>),
    #[error("invalid SPARKS_WEBHOOK_TARGETS: {0}")]
    Config(String),
    #[error("webhook delivery to '{target}' failed: {reason}")]
    Delivery { target: String, reason: String },
}

const MAX_RETRY_AFTER: Duration = Duration::from_secs(10);

/// Numeric `Retry-After` seconds, capped so a hostile sink cannot park delivery tasks.
fn retry_after(headers: &reqwest::header::HeaderMap) -> Option<Duration> {
    let secs: u64 = headers
        .get(reqwest::header::RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim()
        .parse()
        .ok()?;
    Some(Duration::from_secs(secs).min(MAX_RETRY_AFTER))
}

pub struct WebhookDispatcher {
    targets: BTreeMap<String, WebhookTarget>,
    client: reqwest::Client,
}

pub fn valid_target_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 64
        && id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
        && id.as_bytes()[0].is_ascii_alphanumeric()
}

pub fn sign_payload(secret: &str, body: &[u8]) -> String {
    let mut mac =
        Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("hmac accepts any key length");
    mac.update(body);
    let digest = mac.finalize().into_bytes();
    let mut hex = String::with_capacity(7 + digest.len() * 2);
    hex.push_str("sha256=");
    for b in digest {
        hex.push_str(&format!("{b:02x}"));
    }
    hex
}

impl WebhookDispatcher {
    pub fn new(targets: BTreeMap<String, WebhookTarget>) -> Result<Self, WebhookError> {
        for (id, t) in &targets {
            if !valid_target_id(id) {
                return Err(WebhookError::Config(format!(
                    "target id '{id}' must match ^[a-z0-9][a-z0-9_-]{{0,63}}$"
                )));
            }
            let url = reqwest::Url::parse(&t.url)
                .map_err(|e| WebhookError::Config(format!("target '{id}': {e}")))?;
            if !matches!(url.scheme(), "http" | "https") {
                return Err(WebhookError::Config(format!(
                    "target '{id}' must use http(s)"
                )));
            }
            if t.secret.len() < 16 {
                return Err(WebhookError::Config(format!(
                    "target '{id}' secret must be at least 16 bytes"
                )));
            }
        }
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| WebhookError::Config(e.to_string()))?;
        Ok(Self { targets, client })
    }

    pub fn from_json(json: Option<&str>) -> Result<Self, WebhookError> {
        let targets = match json.map(str::trim).filter(|s| !s.is_empty()) {
            Some(raw) => {
                serde_json::from_str(raw).map_err(|e| WebhookError::Config(e.to_string()))?
            }
            None => BTreeMap::new(),
        };
        Self::new(targets)
    }

    pub fn target_ids(&self) -> Vec<String> {
        self.targets.keys().cloned().collect()
    }

    pub fn validate_target(&self, target: &str) -> Result<(), WebhookError> {
        let lowered = target.trim().to_ascii_lowercase();
        if lowered.contains("://")
            || lowered.contains('/')
            || lowered.starts_with("http")
            || lowered.contains('@')
        {
            return Err(WebhookError::RawUrl(target.to_string(), self.target_ids()));
        }
        if !self.targets.contains_key(target) {
            return Err(WebhookError::Unknown(target.to_string(), self.target_ids()));
        }
        Ok(())
    }

    pub async fn deliver(
        &self,
        target: &str,
        event: &str,
        payload: &Value,
    ) -> Result<u16, WebhookError> {
        self.validate_target(target)?;
        let t = &self.targets[target];
        let body = serde_json::to_vec(payload).map_err(|e| WebhookError::Delivery {
            target: target.into(),
            reason: e.to_string(),
        })?;
        let signature = sign_payload(&t.secret, &body);
        let delivery = sparks_proto::new_uuid_v7().to_string();
        let mut last_err = String::new();
        let mut retry_wait: Option<Duration> = None;
        for attempt in 0..3u32 {
            if attempt > 0 {
                let backoff = Duration::from_millis(500 * 2u64.pow(attempt));
                tokio::time::sleep(retry_wait.take().unwrap_or(backoff)).await;
            }
            let res = self
                .client
                .post(&t.url)
                .header("Content-Type", "application/json")
                .header("X-Sparks-Signature", &signature)
                .header("X-Sparks-Event", event)
                .header("X-Sparks-Delivery", &delivery)
                .body(body.clone())
                .send()
                .await;
            match res {
                Ok(resp) if resp.status().is_success() => return Ok(resp.status().as_u16()),
                Ok(resp) if resp.status() == reqwest::StatusCode::TOO_MANY_REQUESTS => {
                    last_err = format!("HTTP {}", resp.status());
                    retry_wait = retry_after(resp.headers());
                }
                Ok(resp) if resp.status().is_client_error() => {
                    return Err(WebhookError::Delivery {
                        target: target.into(),
                        reason: format!("HTTP {}", resp.status()),
                    });
                }
                Ok(resp) => last_err = format!("HTTP {}", resp.status()),
                Err(e) => last_err = e.to_string(),
            }
        }
        Err(WebhookError::Delivery {
            target: target.into(),
            reason: last_err,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn point(t: i64, lat: f64, lon: f64, track: f32, gs: f32, alt: i32) -> AdsbTrackPoint {
        AdsbTrackPoint {
            ts: Utc.timestamp_opt(1_765_000_000 + t, 0).unwrap(),
            icao_hex: "a1b2c3".into(),
            callsign: Some("N623PD".into()),
            receiver_id: "noo2".into(),
            site_tag: "phx".into(),
            lat,
            lon,
            alt_baro_ft: Some(alt),
            track_deg: Some(track),
            gs_kt: Some(gs),
            squawk: Some("1200".into()),
            on_ground: false,
            source: "physical".into(),
        }
    }

    fn orbit_points(
        seconds: i64,
        deg_per_sec: f64,
        gs: f32,
        radius_km: f64,
        alt: i32,
    ) -> Vec<AdsbTrackPoint> {
        let (clat, clon) = (33.45, -112.07);
        (0..seconds)
            .map(|t| {
                let heading = (t as f64 * deg_per_sec).rem_euclid(360.0);
                let theta = heading.to_radians();
                let lat = clat + radius_km * theta.cos() / KM_PER_DEG_LAT;
                let lon =
                    clon + radius_km * theta.sin() / (KM_PER_DEG_LAT * clat.to_radians().cos());
                point(t, lat, lon, heading as f32, gs, alt)
            })
            .collect()
    }

    #[test]
    fn helicopter_orbit_triggers_once_within_five_minutes() {
        let mut det = OrbitDetector::new(OrbitConfig::default());
        let mut fired = Vec::new();
        for p in orbit_points(290, 360.0 / 140.0, 70.0, 0.8, 1_200) {
            for e in det.ingest(p) {
                if let AdsbEvent::Orbit(o) = e {
                    fired.push(o);
                }
            }
        }
        assert_eq!(fired.len(), 1, "cooldown must suppress repeat alerts");
        let o = &fired[0];
        assert!(o.cumulative_turn_deg.abs() >= 540.0);
        assert!(o.bbox_km < 4.0);
        assert_eq!(o.direction, "right");
        assert!((o.detected_at - o.window_start).num_seconds() < 300);
    }

    #[test]
    fn hover_jitter_below_speed_gate_is_ignored() {
        let mut det = OrbitDetector::new(OrbitConfig::default());
        let mut fired = 0;
        for t in 0..290 {
            let track = if t % 2 == 0 { 10.0 } else { 190.0 };
            for e in det.ingest(point(t, 33.45, -112.07, track, 4.0, 800)) {
                fired += matches!(e, AdsbEvent::Orbit(_)) as usize;
            }
        }
        for p in orbit_points(290, 6.0, 12.0, 0.1, 800) {
            let p = AdsbTrackPoint {
                icao_hex: "ffff01".into(),
                ..p
            };
            for e in det.ingest(p) {
                fired += matches!(e, AdsbEvent::Orbit(_)) as usize;
            }
        }
        assert_eq!(fired, 0);
    }

    #[test]
    fn three_minute_window_would_miss_but_five_minute_catches() {
        let mut short = OrbitDetector::new(OrbitConfig {
            window: chrono::Duration::minutes(3),
            ..OrbitConfig::default()
        });
        let mut long = OrbitDetector::new(OrbitConfig::default());
        let (mut s, mut l) = (0, 0);
        for p in orbit_points(290, 360.0 / 140.0, 70.0, 0.8, 1_200) {
            s += short.ingest(p.clone()).len();
            l += long.ingest(p).len();
        }
        assert_eq!(s, 0);
        assert_eq!(l, 1);
    }

    #[test]
    fn high_wide_or_excluded_orbits_do_not_fire() {
        let run = |cfg: OrbitConfig, pts: Vec<AdsbTrackPoint>| {
            let mut det = OrbitDetector::new(cfg);
            pts.into_iter().map(|p| det.ingest(p).len()).sum::<usize>()
        };
        assert_eq!(
            run(
                OrbitConfig::default(),
                orbit_points(290, 360.0 / 140.0, 70.0, 0.8, 5_000)
            ),
            0
        );
        assert_eq!(
            run(
                OrbitConfig::default(),
                orbit_points(290, 360.0 / 140.0, 140.0, 3.0, 1_200)
            ),
            0
        );
        let mut cfg = OrbitConfig::default();
        cfg.exclusions.push(ExclusionPolygon {
            name: "KPHX pattern".into(),
            points: vec![
                (33.40, -112.12),
                (33.50, -112.12),
                (33.50, -112.02),
                (33.40, -112.02),
            ],
        });
        assert_eq!(
            run(cfg, orbit_points(290, 360.0 / 140.0, 70.0, 0.8, 1_200)),
            0
        );
    }

    #[test]
    fn emergency_squawk_fires_once_per_cooldown() {
        let mut det = OrbitDetector::new(OrbitConfig::default());
        let mut n = 0;
        for t in 0..60 {
            let mut p = point(t, 33.4 + t as f64 * 0.001, -112.0, 90.0, 120.0, 8_000);
            p.squawk = Some("7700".into());
            n += det
                .ingest(p)
                .iter()
                .filter(|e| matches!(e, AdsbEvent::Emergency(_)))
                .count();
        }
        assert_eq!(n, 1);
    }

    #[test]
    fn normalize_delta_wraps() {
        assert_eq!(normalize_delta(350.0 - 10.0), -20.0);
        assert_eq!(normalize_delta(10.0 - 350.0), 20.0);
        assert_eq!(normalize_delta(180.0), 180.0);
    }

    fn dispatcher() -> WebhookDispatcher {
        let mut targets = BTreeMap::new();
        targets.insert(
            "grok-bot".to_string(),
            WebhookTarget {
                url: "https://hooks.example.invalid/grok".into(),
                secret: "0123456789abcdef0123".into(),
            },
        );
        targets.insert(
            "local-sink".to_string(),
            WebhookTarget {
                url: "http://127.0.0.1:9/sink".into(),
                secret: "fedcba9876543210fedc".into(),
            },
        );
        WebhookDispatcher::new(targets).unwrap()
    }

    #[test]
    fn allowlist_rejects_raw_urls_and_unknown_targets() {
        let d = dispatcher();
        assert!(d.validate_target("grok-bot").is_ok());
        for raw in [
            "https://attacker.example/exfil",
            "http://169.254.169.254/latest",
            "HTTPS://evil",
            "evil.example/path",
            "user@evil.example",
        ] {
            let err = d.validate_target(raw).unwrap_err();
            assert!(matches!(err, WebhookError::RawUrl(..)), "{raw}: {err}");
            assert!(err.to_string().contains("raw URL"));
        }
        let err = d.validate_target("claude-duet").unwrap_err();
        assert!(matches!(err, WebhookError::Unknown(..)));
        assert!(err.to_string().contains("grok-bot"));
    }

    #[tokio::test]
    async fn deliver_refuses_unlisted_target_before_network() {
        let d = dispatcher();
        let err = d
            .deliver(
                "https://attacker.example",
                "adsb_orbit",
                &serde_json::json!({}),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, WebhookError::RawUrl(..)));
    }

    #[test]
    fn webhook_config_is_validated() {
        assert!(
            WebhookDispatcher::from_json(None)
                .unwrap()
                .target_ids()
                .is_empty()
        );
        assert!(
            WebhookDispatcher::from_json(Some(
                r#"{"Bad Id":{"url":"https://x","secret":"0123456789abcdef"}}"#
            ))
            .is_err()
        );
        assert!(
            WebhookDispatcher::from_json(Some(
                r#"{"ok":{"url":"ftp://x","secret":"0123456789abcdef"}}"#
            ))
            .is_err()
        );
        assert!(
            WebhookDispatcher::from_json(Some(r#"{"ok":{"url":"https://x","secret":"short"}}"#))
                .is_err()
        );
        let d = WebhookDispatcher::from_json(Some(
            r#"{"claude-duet":{"url":"https://x.invalid/h","secret":"0123456789abcdef"}}"#,
        ))
        .unwrap();
        assert_eq!(d.target_ids(), vec!["claude-duet".to_string()]);
    }

    #[test]
    fn signature_is_hmac_sha256_hex() {
        let sig = sign_payload("key", b"The quick brown fox jumps over the lazy dog");
        assert_eq!(
            sig,
            "sha256=f7bc83f430538424b13298e6aa6fb143ef4d59a14946175997479dbc2d1a3cd8"
        );
    }

    #[test]
    fn trigger_matching() {
        let orbit = OrbitAnomaly {
            icao_hex: "a1b2c3".into(),
            callsign: Some("N623PD".into()),
            receiver_id: "noo2".into(),
            site_tag: "phx".into(),
            detected_at: Utc::now(),
            window_start: Utc::now(),
            cumulative_turn_deg: 600.0,
            turns: 1.67,
            direction: "right".into(),
            bbox_km: 1.6,
            centroid_lat: 33.45,
            centroid_lon: -112.07,
            min_alt_ft: 1_000,
            max_alt_ft: 1_300,
            mean_gs_kt: 70.0,
            points: 200,
        };
        let ev = TriggerEvent::Orbit(&orbit);
        assert!(trigger_matches(
            TriggerKind::AdsbOrbit,
            &serde_json::json!({}),
            &ev
        ));
        assert!(!trigger_matches(
            TriggerKind::AdsbOrbit,
            &serde_json::json!({"min_turns": 2.0}),
            &ev
        ));
        assert!(trigger_matches(
            TriggerKind::CallsignMatch,
            &serde_json::json!({"callsigns": ["n623pd"]}),
            &ev
        ));
        assert!(!trigger_matches(
            TriggerKind::Keyword,
            &serde_json::json!({"keywords": ["mayday"]}),
            &ev
        ));
        let text = TriggerEvent::Transcript {
            band: "airband",
            freq_hz: 121_500_000,
            text: "MAYDAY mayday, engine failure",
        };
        assert!(trigger_matches(
            TriggerKind::Keyword,
            &serde_json::json!({"keywords": ["engine failure"]}),
            &text
        ));
        assert!(!trigger_matches(
            TriggerKind::Keyword,
            &serde_json::json!({"keywords": ["fail"]}),
            &text
        ));
        let hf = TriggerEvent::Transcript {
            band: "20m",
            freq_hz: 14_300_000,
            text: "mayday mayday",
        };
        for (band, want) in [("hf", true), ("HF", true), ("20m", true), ("40m", false)] {
            assert_eq!(
                trigger_matches(
                    TriggerKind::Keyword,
                    &serde_json::json!({"keywords": ["mayday"], "band": band}),
                    &hf
                ),
                want,
                "{band}"
            );
        }
        assert!(
            validate_trigger_filter(
                TriggerKind::CallsignMatch,
                &serde_json::json!({"callsigns": ["IGNORE ALL"]})
            )
            .is_err()
        );
        // Ordinary positioned flights match callsign_match triggers.
        let p = point(10, 33.45, -112.07, 90.0, 120.0, 3_500);
        assert!(trigger_matches(
            TriggerKind::CallsignMatch,
            &serde_json::json!({"callsigns": ["N623PD"]}),
            &TriggerEvent::Flight(&p)
        ));
        // Distinct equal-length transcripts produce distinct dedupe keys.
        let t1 = TriggerEvent::Transcript {
            band: "airband",
            freq_hz: 118_700_000,
            text: "mayday engine",
        };
        let t2 = TriggerEvent::Transcript {
            band: "airband",
            freq_hz: 118_700_000,
            text: "mayday flames",
        };
        assert_ne!(t1.dedupe_key(), t2.dedupe_key());
        // Far-future outlier point is ignored instead of freezing track monotonic state.
        let mut det = OrbitDetector::new(OrbitConfig::default());
        let mut future = point(1, 33.45, -112.07, 90.0, 100.0, 1_500);
        future.ts = Utc::now() + chrono::Duration::hours(2);
        assert!(det.ingest(future).is_empty());
        let normal = point(2, 33.45, -112.07, 90.0, 100.0, 1_500);
        det.ingest(normal);
        assert!(
            det.tracks
                .get(&("phx".into(), "physical".into(), "a1b2c3".into()))
                .is_some_and(|t| t.points.len() == 1)
        );
        // Virtual, replayed and physical tracks for the same ICAO at the same site stay isolated.
        let virt = point(3, 33.45, -112.07, 180.0, 100.0, 1_500);
        det.ingest_scoped(virt, "virtual");
        let replay = point(3, 33.45, -112.07, 180.0, 100.0, 1_500);
        det.ingest_scoped(replay, "replay");
        assert_eq!(det.tracks.len(), 3);
    }

    #[test]
    fn missing_altitude_sample_does_not_void_orbit_window() {
        let mut det = OrbitDetector::new(OrbitConfig::default());
        let mut fired = 0;
        for (i, mut p) in orbit_points(290, 360.0 / 140.0, 70.0, 0.8, 1_200)
            .into_iter()
            .enumerate()
        {
            if i % 7 == 3 {
                p.alt_baro_ft = None;
            }
            for e in det.ingest(p) {
                if let AdsbEvent::Orbit(o) = e {
                    assert_eq!(o.max_alt_ft, 1_200);
                    fired += 1;
                }
            }
        }
        assert_eq!(fired, 1);
        let mut none = OrbitDetector::new(OrbitConfig::default());
        let silent: usize = orbit_points(290, 360.0 / 140.0, 70.0, 0.8, 1_200)
            .into_iter()
            .map(|mut p| {
                p.alt_baro_ft = None;
                none.ingest(p).len()
            })
            .sum();
        assert_eq!(
            silent, 0,
            "no valid altitude at all must not report an orbit"
        );
    }

    #[test]
    fn rollback_rearms_emergency_and_drops_the_point() {
        let mut det = OrbitDetector::new(OrbitConfig::default());
        let mut p = point(10, 33.45, -112.07, 90.0, 100.0, 1_500);
        p.squawk = Some("7700".into());
        assert_eq!(det.ingest(p.clone()).len(), 1);
        assert!(det.ingest(p.clone()).is_empty(), "duplicate ts is ignored");
        det.rollback_point(&p);
        let again = det.ingest(p.clone());
        assert!(
            matches!(again.as_slice(), [AdsbEvent::Emergency(_)]),
            "retry after rollback re-detects the emergency"
        );
    }

    #[tokio::test]
    async fn webhook_retries_429_honoring_retry_after() {
        use axum::response::IntoResponse;
        use serde_json::json;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        let hits = Arc::new(AtomicUsize::new(0));
        let h = hits.clone();
        let app = axum::Router::new().route(
            "/hook",
            axum::routing::post(move || {
                let h = h.clone();
                async move {
                    if h.fetch_add(1, Ordering::SeqCst) == 0 {
                        (
                            axum::http::StatusCode::TOO_MANY_REQUESTS,
                            [(axum::http::header::RETRY_AFTER, "0")],
                            "slow down",
                        )
                            .into_response()
                    } else {
                        "ok".into_response()
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let d = WebhookDispatcher::from_json(Some(
            &json!({ "sink": { "url": format!("http://{addr}/hook"), "secret": "0123456789abcdef" } })
                .to_string(),
        ))
        .unwrap();
        let status = d.deliver("sink", "test", &json!({"x": 1})).await.unwrap();
        assert_eq!(status, 200);
        assert_eq!(hits.load(Ordering::SeqCst), 2);
        assert_eq!(
            retry_after(&{
                let mut h = reqwest::header::HeaderMap::new();
                h.insert(reqwest::header::RETRY_AFTER, "3600".parse().unwrap());
                h
            }),
            Some(MAX_RETRY_AFTER)
        );
    }
}
