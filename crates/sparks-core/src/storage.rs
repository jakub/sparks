use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};

use chrono::{DateTime, Datelike, Days, NaiveDate, TimeZone, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sparks_proto::{UntrustedRfContent, pb};
use sqlx::postgres::PgPool;
use sqlx::{FromRow, Postgres, QueryBuilder};
use thiserror::Error;
use tokio::io::AsyncWriteExt;
use uuid::Uuid;

use crate::scheduler::band_filter_values;
use crate::sightings;
use crate::views::{lat_lon_to_maidenhead, split_untrusted};

#[derive(Debug, Error)]
pub enum StorageError {
    #[error("database error: {0}")]
    Db(#[from] sqlx::Error),
    #[error("migration error: {0}")]
    Migrate(#[from] sqlx::migrate::MigrateError),
    #[error("blob io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("invalid blob key: {0}")]
    InvalidKey(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("invalid input: {0}")]
    Invalid(String),
    #[error("conflict: {0}")]
    Conflict(String),
}

pub type Result<T> = std::result::Result<T, StorageError>;

/// Where an RF record came from. Persisted on every observation, sighting, track point and tile
/// so physical, simulated and replayed streams never merge.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceClass {
    Physical,
    Virtual,
    Replay,
}

impl SourceClass {
    pub const ALL: [Self; 3] = [Self::Physical, Self::Virtual, Self::Replay];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Physical => "physical",
            Self::Virtual => "virtual",
            Self::Replay => "replay",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|s| s.as_str().eq_ignore_ascii_case(raw.trim()))
    }
}

/// Parses a `source` read filter: `physical | virtual | replay | all`. `None` means all sources.
pub fn source_filter(raw: Option<&str>) -> Result<Option<SourceClass>> {
    match raw.map(str::trim).filter(|s| !s.is_empty()) {
        None => Ok(None),
        Some(s) if s.eq_ignore_ascii_case("all") => Ok(None),
        Some(s) => SourceClass::parse(s).map(Some).ok_or_else(|| {
            StorageError::Invalid(format!(
                "source '{s}' must be one of physical | virtual | replay | all"
            ))
        }),
    }
}

/// Non-packet core observation kinds excluded when expanding `kind=packet`, so both built-in
/// packet decoders (`packet`, `ism`, `rds`, `weather_station`) and any future custom packet kinds
/// are matched automatically.
pub const NON_PACKET_KINDS: &[&str] = &["voice", "adsb_anomaly", "capture", "gap", "psd"];

pub const DEFAULT_EVIDENCE_HOLD_DAYS: i64 = 90;

fn push_band_filter(qb: &mut QueryBuilder<'_, Postgres>, column: &str, band: Option<&str>) {
    if let Some(aliases) = band.and_then(band_filter_values) {
        qb.push(format!(" AND {column} = ANY("))
            .push_bind(aliases)
            .push(")");
    }
}

fn push_source_filter(
    qb: &mut QueryBuilder<'_, Postgres>,
    column: &str,
    source: Option<&str>,
) -> Result<()> {
    if let Some(src) = source_filter(source)? {
        qb.push(format!(" AND {column} = ")).push_bind(src.as_str());
    }
    Ok(())
}

fn push_take_filters(
    qb: &mut QueryBuilder<'_, Postgres>,
    q: &TakeQuery,
    with_source: bool,
) -> Result<()> {
    push_band_filter(qb, "o.band", q.band.as_deref());
    if with_source {
        push_source_filter(qb, "o.source", q.source.as_deref())?;
    }
    if let Some(site) = q
        .site_tag
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        qb.push(" AND lower(o.site_tag) = lower(")
            .push_bind(site.to_string())
            .push(")");
    }
    if let Some(from) = q.from {
        qb.push(" AND o.ts >= ").push_bind(from);
    }
    if let Some(to) = q.to {
        qb.push(" AND o.ts < ").push_bind(to);
    }
    if let Some(text) = q.q.as_deref().map(str::trim).filter(|t| !t.is_empty()) {
        qb.push(" AND o.rf_text_tsv @@ websearch_to_tsquery('english', ")
            .push_bind(text.to_string())
            .push(")");
    }
    if let Some(kind) = q.kind.as_deref().map(str::trim).filter(|k| !k.is_empty()) {
        if kind.eq_ignore_ascii_case("packet") {
            qb.push(" AND NOT (o.kind = ANY(")
                .push_bind(
                    NON_PACKET_KINDS
                        .iter()
                        .map(|k| k.to_string())
                        .collect::<Vec<_>>(),
                )
                .push("))");
        } else {
            qb.push(" AND o.kind = ").push_bind(kind.to_string());
        }
    }
    if let Some(rx) = q.receiver_id.as_deref().filter(|r| !r.is_empty()) {
        qb.push(" AND o.receiver_id = ").push_bind(rx.to_string());
    }
    if let Some(raw) = q.callsign.as_deref().filter(|c| !c.is_empty()) {
        let callsign = sparks_proto::sanitize_adsb_callsign(raw)
            .ok_or_else(|| StorageError::Invalid("callsign must match ^[A-Z0-9]{1,8}$".into()))?;
        qb.push(" AND o.payload @> jsonb_build_object('callsign', ")
            .push_bind(callsign)
            .push("::text)");
    }
    if let Some(bundle) = q.reflex_bundle_id {
        qb.push(" AND (o.reflex_bundle_id = ")
            .push_bind(bundle)
            .push(
                " OR o.id IN (SELECT observation_id FROM reflex_bundle_members WHERE bundle_id = ",
            )
            .push_bind(bundle)
            .push("))");
    }
    if let Some(watch) = q.watch_id {
        qb.push(" AND o.watch_id = ").push_bind(watch);
    }
    if let Some(lo) = q.freq_min_hz {
        qb.push(" AND o.freq_hz >= ").push_bind(lo);
    }
    if let Some(hi) = q.freq_max_hz {
        qb.push(" AND o.freq_hz <= ").push_bind(hi);
    }
    if let Some(capture) = q.capture_id {
        qb.push(" AND (o.id = ")
            .push_bind(capture)
            .push(" OR o.payload->>'capture_id' = ")
            .push_bind(capture.to_string())
            .push(")");
    }
    match q.has_transcript {
        Some(true) => {
            qb.push(" AND o.kind = 'voice' AND coalesce(o.untrusted_rf_text, '') <> ''");
        }
        Some(false) => {
            qb.push(" AND o.kind = 'voice' AND coalesce(o.untrusted_rf_text, '') = ''");
        }
        None => {}
    }
    if let Some(statuses) = q.asr_status.as_ref().filter(|s| !s.is_empty()) {
        qb.push(" AND o.payload->>'asr_status' = ANY(")
            .push_bind(statuses.clone())
            .push(")");
    }
    if let Some(snr) = q.min_snr_db {
        qb.push(" AND o.snr_db >= ").push_bind(snr);
    }
    Ok(())
}

const MAX_KEY_LEN: usize = 512;
const MAX_ARTIFACT_NAME_LEN: usize = 96;

fn valid_segment(segment: &str) -> bool {
    !segment.is_empty()
        && !segment.starts_with('.')
        && segment
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

pub fn sanitize_artifact_name(name: &str) -> Result<String> {
    if name.len() > MAX_ARTIFACT_NAME_LEN || !valid_segment(name) {
        return Err(StorageError::InvalidKey(format!(
            "artifact name '{name}' must match [A-Za-z0-9._-]{{1,{MAX_ARTIFACT_NAME_LEN}}} and not start with '.'"
        )));
    }
    Ok(name.to_string())
}

pub fn validate_blob_key(key: &str) -> Result<()> {
    if key.is_empty() || key.len() > MAX_KEY_LEN {
        return Err(StorageError::InvalidKey("key length out of range".into()));
    }
    if key.split('/').all(valid_segment) {
        Ok(())
    } else {
        Err(StorageError::InvalidKey(format!("rejected key '{key}'")))
    }
}

#[derive(Debug, Clone)]
pub struct BlobStore {
    root: PathBuf,
}

impl BlobStore {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Blob day directories follow the observation's partition key (`ts`) so partition
    /// maintenance prunes exactly the blobs whose rows it drops.
    pub fn observation_key(
        observation_id: Uuid,
        obs_ts: DateTime<Utc>,
        artifact: &str,
    ) -> Result<String> {
        let artifact = sanitize_artifact_name(artifact)?;
        let day = obs_ts.format("%Y-%m-%d");
        Ok(format!("obs/{day}/{observation_id}/{artifact}"))
    }

    pub fn resolve(&self, key: &str) -> Result<PathBuf> {
        validate_blob_key(key)?;
        Ok(self.root.join(key))
    }

    pub async fn writer(&self, key: &str) -> Result<BlobWriter> {
        let dest = self.resolve(key)?;
        let parent = dest
            .parent()
            .ok_or_else(|| StorageError::InvalidKey(key.into()))?
            .to_path_buf();
        tokio::fs::create_dir_all(&parent).await?;
        let file_name = dest
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or_else(|| StorageError::InvalidKey(key.into()))?;
        let tmp = parent.join(format!(".{file_name}.{}.part", sparks_proto::new_uuid_v7()));
        let file = tokio::fs::File::create(&tmp).await?;
        Ok(BlobWriter {
            key: key.to_string(),
            tmp,
            dest,
            parent,
            file,
            written: 0,
        })
    }

    pub async fn put(&self, key: &str, data: &[u8]) -> Result<()> {
        let mut writer = self.writer(key).await?;
        if let Err(err) = writer.write(data).await {
            writer.abort().await;
            return Err(err);
        }
        writer.commit().await.map(|_| ())
    }

    pub async fn read(&self, key: &str) -> Result<Vec<u8>> {
        let path = self.resolve(key)?;
        match tokio::fs::read(&path).await {
            Ok(bytes) => Ok(bytes),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                Err(StorageError::NotFound(key.into()))
            }
            Err(err) => Err(err.into()),
        }
    }

    pub async fn open(&self, key: &str) -> Result<(tokio::fs::File, u64)> {
        let path = self.resolve(key)?;
        let file = match tokio::fs::File::open(&path).await {
            Ok(file) => file,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                return Err(StorageError::NotFound(key.into()));
            }
            Err(err) => return Err(err.into()),
        };
        let meta = file.metadata().await?;
        if !meta.is_file() {
            return Err(StorageError::NotFound(key.into()));
        }
        Ok((file, meta.len()))
    }

    pub async fn remove_key(&self, key: &str) -> Result<()> {
        let path = self.resolve(key)?;
        match tokio::fs::remove_file(&path).await {
            Ok(()) => Ok(()),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(err) => Err(err.into()),
        }
    }
}

fn sha256_file(path: &Path) -> std::io::Result<[u8; 32]> {
    use std::io::Read;
    let mut f = std::fs::File::open(path)?;
    let mut h = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        h.update(&buf[..n]);
    }
    Ok(h.finalize().into())
}

pub struct BlobWriter {
    key: String,
    tmp: PathBuf,
    dest: PathBuf,
    parent: PathBuf,
    file: tokio::fs::File,
    written: u64,
}

impl BlobWriter {
    pub fn key(&self) -> &str {
        &self.key
    }

    pub fn written(&self) -> u64 {
        self.written
    }

    pub async fn write(&mut self, data: &[u8]) -> Result<()> {
        self.file.write_all(data).await?;
        self.written += data.len() as u64;
        Ok(())
    }

    pub async fn commit(mut self) -> Result<String> {
        self.file.flush().await?;
        self.file.sync_all().await?;
        drop(self.file);
        tokio::fs::rename(&self.tmp, &self.dest).await?;
        let parent = self.parent.clone();
        tokio::task::spawn_blocking(move || std::fs::File::open(parent)?.sync_all())
            .await
            .map_err(std::io::Error::other)??;
        Ok(self.key)
    }

    /// Write-once commit: atomically links into place without overwriting an existing blob.
    /// Returns `(key, true)` if newly created, `(key, false)` on an identical-content retry,
    /// or `StorageError::Conflict` if different bytes already exist at `dest`.
    pub async fn commit_once(mut self) -> Result<(String, bool)> {
        self.file.flush().await?;
        self.file.sync_all().await?;
        drop(self.file);
        match tokio::fs::hard_link(&self.tmp, &self.dest).await {
            Ok(()) => {
                let _ = tokio::fs::remove_file(&self.tmp).await;
                let parent = self.parent.clone();
                tokio::task::spawn_blocking(move || std::fs::File::open(parent)?.sync_all())
                    .await
                    .map_err(std::io::Error::other)??;
                Ok((self.key, true))
            }
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
                let tmp = self.tmp.clone();
                let dest = self.dest.clone();
                let same = tokio::task::spawn_blocking(move || -> std::io::Result<bool> {
                    Ok(sha256_file(&tmp)? == sha256_file(&dest)?)
                })
                .await
                .map_err(std::io::Error::other)??;
                let _ = tokio::fs::remove_file(&self.tmp).await;
                if same {
                    Ok((self.key, false))
                } else {
                    Err(StorageError::Conflict(format!(
                        "artifact '{}' already exists with different content",
                        self.key
                    )))
                }
            }
            Err(err) => {
                let _ = tokio::fs::remove_file(&self.tmp).await;
                Err(err.into())
            }
        }
    }

    pub async fn abort(self) {
        drop(self.file);
        let _ = tokio::fs::remove_file(&self.tmp).await;
    }
}

pub fn ms_to_datetime(ms: i64) -> DateTime<Utc> {
    Utc.timestamp_millis_opt(ms)
        .single()
        .unwrap_or_else(Utc::now)
}

pub fn clamp_i16(v: i64) -> i16 {
    v.clamp(i16::MIN as i64, i16::MAX as i64) as i16
}

#[derive(Debug, Clone)]
pub struct NewObservation {
    pub id: Uuid,
    pub ts: DateTime<Utc>,
    pub kind: String,
    pub band: String,
    pub freq_hz: Option<i64>,
    pub bw_hz: Option<i32>,
    pub snr_db: Option<f32>,
    pub gain_db: Option<f32>,
    pub adc_clip_pct: Option<f32>,
    pub receiver_id: Option<String>,
    pub site_tag: Option<String>,
    pub watch_id: Option<Uuid>,
    pub reflex_bundle_id: Option<Uuid>,
    pub payload: Value,
    pub untrusted_rf_text: Option<String>,
    pub evidence_keys: BTreeMap<String, String>,
    pub policy_class: String,
    pub retain_until: Option<DateTime<Utc>>,
    pub source: String,
}

impl NewObservation {
    pub fn new(id: Uuid, ts: DateTime<Utc>, kind: impl Into<String>) -> Self {
        Self {
            id,
            ts,
            kind: kind.into(),
            band: String::new(),
            freq_hz: None,
            bw_hz: None,
            snr_db: None,
            gain_db: None,
            adc_clip_pct: None,
            receiver_id: None,
            site_tag: None,
            watch_id: None,
            reflex_bundle_id: None,
            payload: Value::Object(Default::default()),
            untrusted_rf_text: None,
            evidence_keys: BTreeMap::new(),
            policy_class: "standard".into(),
            retain_until: None,
            source: SourceClass::Physical.as_str().into(),
        }
    }

    pub fn to_row(&self) -> ObservationRow {
        ObservationRow {
            ts: self.ts,
            id: self.id,
            kind: self.kind.clone(),
            band: self.band.clone(),
            freq_hz: self.freq_hz,
            bw_hz: self.bw_hz,
            snr_db: self.snr_db,
            gain_db: self.gain_db,
            adc_clip_pct: self.adc_clip_pct,
            receiver_id: self.receiver_id.clone(),
            site_tag: self.site_tag.clone(),
            watch_id: self.watch_id,
            reflex_bundle_id: self.reflex_bundle_id,
            payload: self.payload.clone(),
            untrusted_rf_text: self.untrusted_rf_text.clone(),
            evidence_keys: serde_json::to_value(&self.evidence_keys).unwrap_or_default(),
            policy_class: self.policy_class.clone(),
            retain_until: self.retain_until,
            source: self.source.clone(),
        }
    }
}

#[derive(Debug, Clone, Serialize, FromRow)]
pub struct ObservationRow {
    pub ts: DateTime<Utc>,
    pub id: Uuid,
    pub kind: String,
    pub band: String,
    pub freq_hz: Option<i64>,
    pub bw_hz: Option<i32>,
    pub snr_db: Option<f32>,
    pub gain_db: Option<f32>,
    pub adc_clip_pct: Option<f32>,
    pub receiver_id: Option<String>,
    pub site_tag: Option<String>,
    pub watch_id: Option<Uuid>,
    pub reflex_bundle_id: Option<Uuid>,
    pub payload: Value,
    pub untrusted_rf_text: Option<String>,
    pub evidence_keys: Value,
    pub policy_class: String,
    pub retain_until: Option<DateTime<Utc>>,
    pub source: String,
}

const OBSERVATION_COLUMNS: &str = "ts, id, kind, band, freq_hz, bw_hz, snr_db, gain_db, adc_clip_pct, \
     receiver_id, site_tag, watch_id, reflex_bundle_id, payload, untrusted_rf_text, evidence_keys, \
     policy_class, retain_until, source";

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TakeQuery {
    pub band: Option<String>,
    pub from: Option<DateTime<Utc>>,
    pub to: Option<DateTime<Utc>>,
    pub q: Option<String>,
    pub kind: Option<String>,
    pub callsign: Option<String>,
    pub receiver_id: Option<String>,
    pub reflex_bundle_id: Option<Uuid>,
    pub watch_id: Option<Uuid>,
    pub freq_min_hz: Option<i64>,
    pub freq_max_hz: Option<i64>,
    pub limit: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub site_tag: Option<String>,
    /// Matches the capture observation itself (`id`) or anything carrying `payload.capture_id`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capture_id: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub has_transcript: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub asr_status: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_snr_db: Option<f32>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub oldest_first: bool,
    /// Keyset position `(ts, id)`: rows strictly after it in the requested order.
    #[serde(skip)]
    pub cursor: Option<(DateTime<Utc>, Uuid)>,
}

/// Grouping for `take_aggregate`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TakeAggregate {
    Band,
    Receiver,
    Freq,
    Hour,
}

impl TakeAggregate {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "band" => Some(Self::Band),
            "receiver" => Some(Self::Receiver),
            "freq" => Some(Self::Freq),
            "hour" => Some(Self::Hour),
            _ => None,
        }
    }

    fn key_sql(self) -> &'static str {
        match self {
            Self::Band => "o.band",
            Self::Receiver => "coalesce(o.receiver_id, '')",
            Self::Freq => "coalesce(o.freq_hz::text, '')",
            Self::Hour => {
                "to_char(date_trunc('hour', o.ts AT TIME ZONE 'UTC'), 'YYYY-MM-DD\"T\"HH24:00:00\"Z\"')"
            }
        }
    }
}

#[derive(Debug, Clone, Serialize, FromRow)]
pub struct TakeGroup {
    pub key: String,
    pub source: String,
    pub count: i64,
    pub kinds: Vec<String>,
    pub first_ts: DateTime<Utc>,
    pub last_ts: DateTime<Utc>,
    pub max_snr_db: Option<f32>,
}

#[derive(Debug, Clone, Serialize, FromRow)]
pub struct SourceCount {
    pub source: String,
    pub count: i64,
}

#[derive(Debug, Clone, Serialize, FromRow)]
pub struct SpectrumTile {
    pub ts: DateTime<Utc>,
    pub receiver_id: String,
    pub site_tag: String,
    pub band: String,
    pub center_freq_hz: i64,
    pub bin_width_hz: i32,
    pub observed_secs: i16,
    pub gain_db: f32,
    pub p50_db_x10: Vec<i16>,
    pub p95_db_x10: Vec<i16>,
    pub max_db_x10: Vec<i16>,
    pub occ_pct: Vec<i16>,
    pub source: String,
}

const TILE_COLUMNS: &str = "ts, receiver_id, site_tag, band, center_freq_hz, bin_width_hz, observed_secs, \
     gain_db, p50_db_x10, p95_db_x10, max_db_x10, occ_pct, source";

impl SpectrumTile {
    pub fn from_pb(tile: &pb::PsdTile) -> Self {
        let pack = |v: &[i32]| v.iter().map(|&x| clamp_i16(x as i64)).collect::<Vec<_>>();
        Self {
            ts: ms_to_datetime(tile.ts_unix_ms),
            receiver_id: tile.receiver_id.clone(),
            site_tag: tile.site_tag.clone(),
            band: tile.band.clone(),
            center_freq_hz: tile.center_freq_hz as i64,
            bin_width_hz: tile.bin_width_hz.min(i32::MAX as u32) as i32,
            observed_secs: tile.observed_secs.min(i16::MAX as u32) as i16,
            gain_db: tile.gain_db,
            p50_db_x10: pack(&tile.p50_db_x10),
            p95_db_x10: pack(&tile.p95_db_x10),
            max_db_x10: pack(&tile.max_db_x10),
            occ_pct: tile.occ_pct.iter().map(|&x| x.min(100) as i16).collect(),
            source: SourceClass::Physical.as_str().into(),
        }
    }

    pub fn span_hz(&self) -> (i64, i64) {
        let n = self.p50_db_x10.len() as i64;
        let half = n * self.bin_width_hz as i64 / 2;
        (self.center_freq_hz - half, self.center_freq_hz + half)
    }

    pub fn bin_freq_hz(&self, idx: usize) -> i64 {
        let (lo, _) = self.span_hz();
        lo + idx as i64 * self.bin_width_hz as i64 + self.bin_width_hz as i64 / 2
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow, PartialEq)]
pub struct AdsbTrackPoint {
    pub ts: DateTime<Utc>,
    pub icao_hex: String,
    pub callsign: Option<String>,
    pub receiver_id: String,
    pub site_tag: String,
    pub lat: f64,
    pub lon: f64,
    pub alt_baro_ft: Option<i32>,
    pub track_deg: Option<f32>,
    pub gs_kt: Option<f32>,
    pub squawk: Option<String>,
    pub on_ground: bool,
    #[serde(default = "physical_source")]
    pub source: String,
}

fn physical_source() -> String {
    SourceClass::Physical.as_str().into()
}

const ADSB_COLUMNS: &str = "ts, icao_hex, callsign, receiver_id, site_tag, lat, lon, alt_baro_ft, track_deg, \
     gs_kt, squawk, on_ground, source";

impl AdsbTrackPoint {
    pub fn from_pb(frame: &pb::AdsbFrameEvent) -> Option<Self> {
        let icao = frame.icao_hex.trim().to_ascii_lowercase();
        if icao.len() != 6 || !icao.bytes().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }
        if !(-90.0..=90.0).contains(&frame.lat) || !(-180.0..=180.0).contains(&frame.lon) {
            return None;
        }
        let squawk = frame.squawk.trim();
        let squawk = (squawk.len() == 4 && squawk.bytes().all(|b| (b'0'..=b'7').contains(&b)))
            .then(|| squawk.to_string());
        Some(Self {
            ts: ms_to_datetime(frame.ts_unix_ms),
            icao_hex: icao,
            callsign: sparks_proto::sanitize_adsb_callsign(&frame.callsign),
            receiver_id: frame.receiver_id.clone(),
            site_tag: frame.site_tag.clone(),
            lat: frame.lat,
            lon: frame.lon,
            alt_baro_ft: frame.alt_baro_ft,
            track_deg: frame.track_deg.filter(|v| v.is_finite()),
            gs_kt: frame.gs_kt.filter(|v| v.is_finite()),
            squawk,
            on_ground: frame.on_ground,
            source: physical_source(),
        })
    }
}

pub const DIRECTORY_MODES: &[&str] = &[
    "am",
    "nfm",
    "wfm",
    "wfm_mpx",
    "raw_adsb",
    "raw_iq",
    "aprs",
    "digital_voice",
    "dmr",
    "p25",
    "ysf",
    "nxdn",
    "usb",
    "lsb",
    "cw",
    "ft8",
    "ft4",
    "wspr",
];

const DIRECTORY_CHANNEL_COLUMNS: &str = "id, profile_name, freq_hz, bw_hz, mode, label, source_uri, updated_by, \
     verified_at, last_heard_snr_db, lat, lon, offset_hz, tone_mode, \
     round(tx_ctcss_hz::numeric, 1)::float8 AS tx_ctcss_hz, round(rx_ctcss_hz::numeric, 1)::float8 AS rx_ctcss_hz, \
     dcs_code, callsign, sponsor";

/// Repeater fields are optional on upsert: an omitted field keeps the stored value. The tone
/// group (`tone_mode`, `tx_ctcss_hz`, `rx_ctcss_hz`, `dcs_code`) is written as one unit whenever
/// any of it is given.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct DirectoryChannelInput {
    pub freq_hz: i64,
    #[serde(default = "default_channel_bw")]
    pub bw_hz: i32,
    pub mode: String,
    #[serde(default)]
    pub label: String,
    #[serde(default)]
    pub source_uri: Option<String>,
    #[serde(default)]
    pub lat: Option<f64>,
    #[serde(default)]
    pub lon: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub offset_hz: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tone_mode: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tx_ctcss_hz: Option<f32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rx_ctcss_hz: Option<f32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dcs_code: Option<i16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub callsign: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sponsor: Option<String>,
}

impl DirectoryChannelInput {
    pub fn validate(&self) -> Result<()> {
        self.clone().normalize().map(|_| ())
    }

    /// Validates the channel and returns its canonical form: uppercase callsign, tones rounded
    /// to 0.1 Hz, and `tone_mode` inferred when only tone values were given.
    pub fn normalize(mut self) -> Result<Self> {
        if !(100_000..=6_000_000_000).contains(&self.freq_hz) {
            return Err(StorageError::Invalid(format!(
                "channel freq_hz {} outside 100 kHz..6 GHz",
                self.freq_hz
            )));
        }
        if !(1..=10_000_000).contains(&self.bw_hz) {
            return Err(StorageError::Invalid(format!(
                "channel bw_hz {} outside 1 Hz..10 MHz",
                self.bw_hz
            )));
        }
        if !DIRECTORY_MODES.contains(&self.mode.as_str()) {
            return Err(StorageError::Invalid(format!(
                "channel mode '{}' not one of {DIRECTORY_MODES:?}",
                self.mode
            )));
        }
        if self.label.len() > 128 || self.source_uri.as_ref().is_some_and(|s| s.len() > 512) {
            return Err(StorageError::Invalid(
                "channel label/source_uri too long".into(),
            ));
        }
        validate_lat_lon(self.lat, self.lon)?;
        if let Some(off) = self.offset_hz
            && (off.unsigned_abs() > 1_000_000_000
                || self.freq_hz.checked_add(off).is_none_or(|tx| tx <= 0))
        {
            return Err(StorageError::Invalid(format!(
                "offset_hz {off} must be within +/-1 GHz and keep the input frequency positive"
            )));
        }
        for (name, tone) in [
            ("tx_ctcss_hz", &mut self.tx_ctcss_hz),
            ("rx_ctcss_hz", &mut self.rx_ctcss_hz),
        ] {
            if let Some(hz) = *tone {
                if !crate::ham::valid_ctcss(hz) {
                    return Err(StorageError::Invalid(format!(
                        "{name} {hz} outside {}..{} Hz",
                        crate::ham::CTCSS_MIN_HZ,
                        crate::ham::CTCSS_MAX_HZ
                    )));
                }
                *tone = Some(crate::ham::round_tone(hz));
            }
        }
        if let Some(code) = self.dcs_code
            && !crate::ham::valid_dcs(code)
        {
            return Err(StorageError::Invalid(format!(
                "dcs_code {code} must be three octal digits (000..777, e.g. 23 for D023)"
            )));
        }
        let (tx, rx, dcs) = (self.tx_ctcss_hz, self.rx_ctcss_hz, self.dcs_code);
        let mode = match self
            .tone_mode
            .as_deref()
            .map(str::trim)
            .map(str::to_ascii_lowercase)
        {
            Some(m) => Some(m),
            None if dcs.is_some() && tx.is_none() && rx.is_none() => Some("dcs".into()),
            None if crate::ham::is_split_pl(tx, rx) => Some("cross".into()),
            None if tx.is_some() && rx.is_some() => Some("tsql".into()),
            None if tx.is_some() => Some("tone".into()),
            None if rx.is_some() || dcs.is_some() => Some("cross".into()),
            None => None,
        };
        if let Some(m) = mode.as_deref() {
            let ok = match m {
                "none" => tx.is_none() && rx.is_none() && dcs.is_none(),
                "tone" => tx.is_some() && rx.is_none() && dcs.is_none(),
                "tsql" => tx.or(rx).is_some() && dcs.is_none(),
                "dcs" => dcs.is_some() && tx.is_none() && rx.is_none(),
                "cross" => tx.is_some() || rx.is_some() || dcs.is_some(),
                _ => {
                    return Err(StorageError::Invalid(format!(
                        "tone_mode '{m}' not one of {:?}",
                        crate::ham::TONE_MODES
                    )));
                }
            };
            if !ok {
                return Err(StorageError::Invalid(format!(
                    "tone_mode '{m}' does not match the given tones (none: no tones; tone: tx_ctcss_hz; \
                     tsql: tx/rx_ctcss_hz; dcs: dcs_code only; cross: any)"
                )));
            }
            if m == "tsql" {
                self.tx_ctcss_hz = tx.or(rx);
                self.rx_ctcss_hz = rx.or(tx);
            }
        }
        self.tone_mode = mode;
        if let Some(cs) = self.callsign.as_deref().map(str::trim) {
            self.callsign = Some(if cs.is_empty() {
                String::new()
            } else {
                crate::ham::sanitize_callsign(cs).ok_or_else(|| {
                    StorageError::Invalid(format!(
                        "callsign '{}' is not an amateur or GMRS callsign",
                        crate::ham::clean_text(cs, 16)
                    ))
                })?
            });
        }
        if let Some(sp) = self.sponsor.as_deref() {
            if sp.len() > 128 {
                return Err(StorageError::Invalid("sponsor exceeds 128 bytes".into()));
            }
            self.sponsor = Some(crate::ham::clean_text(sp, 128));
        }
        Ok(self)
    }
}

impl From<&DirectoryChannel> for DirectoryChannelInput {
    fn from(c: &DirectoryChannel) -> Self {
        Self {
            freq_hz: c.freq_hz,
            bw_hz: c.bw_hz,
            mode: c.mode.clone(),
            label: c.label.clone(),
            source_uri: c.source_uri.clone(),
            lat: c.lat,
            lon: c.lon,
            offset_hz: c.offset_hz,
            tone_mode: Some(c.tone_mode.clone()),
            tx_ctcss_hz: c.tx_ctcss_hz.map(|v| v as f32),
            rx_ctcss_hz: c.rx_ctcss_hz.map(|v| v as f32),
            dcs_code: c.dcs_code,
            callsign: Some(c.callsign.clone()),
            sponsor: Some(c.sponsor.clone()),
        }
    }
}

fn default_channel_bw() -> i32 {
    25_000
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct DirectoryProfileInput {
    pub name: String,
    #[serde(default)]
    pub site_tag: Option<String>,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub channels: Vec<DirectoryChannelInput>,
}

impl DirectoryProfileInput {
    pub fn validate(&self) -> Result<()> {
        let name_ok = !self.name.is_empty()
            && self.name.len() <= 64
            && self
                .name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"-_:.".contains(&b));
        if !name_ok {
            return Err(StorageError::Invalid(
                "profile name must match ^[a-z0-9:_.-]{1,64}$ (e.g. airband:kphx)".into(),
            ));
        }
        if self.description.len() > 2_000 {
            return Err(StorageError::Invalid(
                "description exceeds 2000 bytes".into(),
            ));
        }
        if self.channels.len() > 512 {
            return Err(StorageError::Invalid(
                "at most 512 channels per profile".into(),
            ));
        }
        let mut seen = std::collections::HashSet::new();
        for ch in &self.channels {
            ch.validate()?;
            if !seen.insert((ch.freq_hz, ch.mode.clone())) {
                return Err(StorageError::Invalid(format!(
                    "duplicate channel {} Hz / {}",
                    ch.freq_hz, ch.mode
                )));
            }
        }
        Ok(())
    }
}

/// Both coordinates or neither, finite and inside WGS84 bounds.
pub fn validate_lat_lon(lat: Option<f64>, lon: Option<f64>) -> Result<()> {
    match (lat, lon) {
        (None, None) => Ok(()),
        (Some(lat), Some(lon)) => {
            if lat.is_finite()
                && lon.is_finite()
                && (-90.0..=90.0).contains(&lat)
                && (-180.0..=180.0).contains(&lon)
            {
                Ok(())
            } else {
                Err(StorageError::Invalid(format!(
                    "lat/lon ({lat}, {lon}) outside WGS84 bounds (-90..90, -180..180)"
                )))
            }
        }
        _ => Err(StorageError::Invalid(
            "lat and lon must be given together".into(),
        )),
    }
}

#[derive(Debug, Clone, Serialize, FromRow)]
pub struct DirectoryChannel {
    pub id: i64,
    pub profile_name: String,
    pub freq_hz: i64,
    pub bw_hz: i32,
    pub mode: String,
    pub label: String,
    pub source_uri: Option<String>,
    pub updated_by: String,
    pub verified_at: Option<DateTime<Utc>>,
    pub last_heard_snr_db: Option<f32>,
    pub lat: Option<f64>,
    pub lon: Option<f64>,
    #[sqlx(skip)]
    pub maidenhead: Option<String>,
    pub offset_hz: Option<i64>,
    pub tone_mode: String,
    /// REAL in Postgres, read back rounded to 0.1 Hz so JSON shows `162.2`, not `162.1999969`.
    pub tx_ctcss_hz: Option<f64>,
    pub rx_ctcss_hz: Option<f64>,
    pub dcs_code: Option<i16>,
    pub callsign: String,
    pub sponsor: String,
}

#[derive(Debug, Clone, FromRow)]
struct ProfileRow {
    name: String,
    site_tag: Option<String>,
    description: String,
    updated_by: String,
    updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize)]
pub struct DirectoryProfile {
    pub name: String,
    pub site_tag: Option<String>,
    pub description: String,
    pub updated_by: String,
    pub updated_at: DateTime<Utc>,
    pub channels: Vec<DirectoryChannel>,
}

#[derive(Debug, Clone, Serialize, FromRow)]
pub struct Emitter {
    pub id: Uuid,
    pub name: String,
    pub kind: String,
    pub site_tag: Option<String>,
    pub notes: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, FromRow)]
pub struct IdentityJudgment {
    pub id: Uuid,
    pub observation_id: Uuid,
    pub observation_ts: DateTime<Utc>,
    pub emitter_id: Uuid,
    pub origin: String,
    pub confidence: f32,
    pub rationale: String,
    pub created_at: DateTime<Utc>,
    pub supersedes_judgment_id: Option<Uuid>,
}

#[derive(Debug, Clone, Serialize, FromRow)]
pub struct JudgmentView {
    pub id: Uuid,
    pub observation_id: Uuid,
    pub emitter_id: Uuid,
    pub emitter_name: String,
    pub emitter_kind: String,
    pub origin: String,
    pub confidence: f32,
    pub rationale: String,
    pub created_at: DateTime<Utc>,
    #[sqlx(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supersedes_judgment_id: Option<Uuid>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum EmitterRef {
    Existing {
        emitter_id: Uuid,
    },
    New {
        name: String,
        kind: String,
        #[serde(default)]
        site_tag: Option<String>,
        #[serde(default)]
        notes: String,
    },
}

#[derive(Debug, Clone)]
pub struct JudgmentInput {
    pub observation_ids: Vec<Uuid>,
    pub emitter: EmitterRef,
    pub origin: String,
    pub confidence: f32,
    pub rationale: String,
    pub supersedes_judgment_id: Option<Uuid>,
}

impl JudgmentInput {
    pub fn validate(&self) -> Result<()> {
        if !matches!(self.origin.as_str(), "human" | "rule" | "model") {
            return Err(StorageError::Invalid(
                "origin must be one of human | rule | model".into(),
            ));
        }
        if !(0.0..=1.0).contains(&self.confidence) {
            return Err(StorageError::Invalid(
                "confidence must be within 0..1".into(),
            ));
        }
        if self.observation_ids.is_empty() || self.observation_ids.len() > 100 {
            return Err(StorageError::Invalid(
                "observation_ids must hold 1..100 ids".into(),
            ));
        }
        if self.rationale.len() > 4_000 {
            return Err(StorageError::Invalid("rationale exceeds 4000 bytes".into()));
        }
        if let EmitterRef::New { name, kind, .. } = &self.emitter
            && (name.trim().is_empty()
                || name.len() > 128
                || kind.trim().is_empty()
                || kind.len() > 64)
        {
            return Err(StorageError::Invalid(
                "new emitter needs a non-empty name (<=128) and kind (<=64)".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct WatchRecord {
    pub id: Uuid,
    pub name: String,
    pub kind: String,
    pub site_tag: Option<String>,
    pub priority: i32,
    pub status: String,
    pub spec: Value,
    pub coverage_plan: Value,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct TriggerRecord {
    pub id: Uuid,
    pub name: String,
    pub kind: String,
    pub filter: Value,
    pub webhook_target: String,
    pub reflex_capture: bool,
    pub enabled: bool,
    pub created_at: DateTime<Utc>,
    #[serde(default = "default_trigger_sources")]
    pub sources: Vec<String>,
}

pub fn default_trigger_sources() -> Vec<String> {
    vec![SourceClass::Physical.as_str().into()]
}

/// Validates and canonicalizes a trigger `sources` list (defaults to physical only).
pub fn normalize_trigger_sources(raw: Option<&[String]>) -> Result<Vec<String>> {
    let Some(raw) = raw.filter(|r| !r.is_empty()) else {
        return Ok(default_trigger_sources());
    };
    let mut out: Vec<String> = Vec::new();
    for s in raw {
        let src = SourceClass::parse(s).ok_or_else(|| {
            StorageError::Invalid(format!(
                "trigger source '{s}' must be one of physical | virtual | replay"
            ))
        })?;
        if !out.iter().any(|o| o == src.as_str()) {
            out.push(src.as_str().into());
        }
    }
    Ok(out)
}

impl TriggerRecord {
    pub fn accepts_source(&self, source: SourceClass) -> bool {
        self.sources.iter().any(|s| s == source.as_str())
    }
}

#[derive(Debug, Clone, Default)]
pub struct TriggerUpdate {
    pub name: Option<String>,
    pub filter: Option<Value>,
    pub webhook_target: Option<String>,
    pub reflex_capture: Option<bool>,
    pub enabled: Option<bool>,
    pub sources: Option<Vec<String>>,
}

#[derive(Debug, Clone, Default)]
pub struct EmitterUpdate {
    pub name: Option<String>,
    pub kind: Option<String>,
    pub site_tag: Option<Option<String>>,
    pub notes: Option<String>,
}

#[derive(Debug, Clone, Serialize, FromRow)]
pub struct EmitterSummary {
    pub id: Uuid,
    pub name: String,
    pub kind: String,
    pub site_tag: Option<String>,
    pub notes: String,
    pub created_at: DateTime<Utc>,
    pub judgment_count: i64,
    pub last_judged_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum EmitterRemoval {
    Deleted,
    Merged { into: Uuid, judgments_moved: u64 },
    NotFound,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct CaptureRequestRecord {
    pub capture_id: Uuid,
    pub receiver_id: String,
    pub site_tag: String,
    pub source: String,
    pub band: String,
    pub freq_hz: i64,
    pub bw_hz: i32,
    pub t0: DateTime<Utc>,
    pub t1: DateTime<Utc>,
    pub include_spectrogram: bool,
    pub include_iq: bool,
    pub reflex_bundle_id: Option<Uuid>,
    pub status: String,
    pub error: Option<String>,
    pub observation_id: Option<Uuid>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
}

const CAPTURE_REQUEST_COLUMNS: &str = "capture_id, receiver_id, site_tag, source, band, freq_hz, bw_hz, t0, t1, \
     include_spectrogram, include_iq, reflex_bundle_id, status, error, observation_id, created_at, updated_at, expires_at";

#[derive(Debug, Clone, Default)]
pub struct AircraftQuery {
    pub icao_hex: Option<String>,
    pub receiver_id: Option<String>,
    pub callsign: Option<String>,
    pub source: Option<String>,
    pub site_tag: Option<String>,
    pub from: Option<DateTime<Utc>>,
    pub to: Option<DateTime<Utc>>,
    pub max_alt_ft: Option<i32>,
    /// `(lat, lon, radius_km)`: only aircraft with at least one point inside the circle.
    pub near: Option<(f64, f64, f64)>,
    pub orbiting: Option<bool>,
    pub include_track: bool,
    pub max_track_points: Option<i64>,
    pub limit: Option<i64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct AircraftSummary {
    pub icao_hex: String,
    pub source: String,
    pub site_tag: String,
    pub first_seen: DateTime<Utc>,
    pub last_seen: DateTime<Utc>,
    pub point_count: i64,
    pub min_alt_ft: Option<i32>,
    pub max_alt_ft: Option<i32>,
    pub last_lat: f64,
    pub last_lon: f64,
    pub last_alt_ft: Option<i32>,
    pub last_gs_kt: Option<f32>,
    pub last_track_deg: Option<f32>,
    pub last_squawk: Option<String>,
    pub on_ground: bool,
    pub receivers: Vec<String>,
    pub orbiting: bool,
    /// Callsigns are RF-derived and always enveloped as untrusted content.
    pub untrusted_rf_content: Vec<UntrustedRfContent>,
    pub track: Vec<AdsbTrackPoint>,
}

#[derive(FromRow)]
struct AircraftAggRow {
    icao_hex: String,
    source: String,
    site_tag: String,
    first_seen: DateTime<Utc>,
    last_seen: DateTime<Utc>,
    point_count: i64,
    min_alt_ft: Option<i32>,
    max_alt_ft: Option<i32>,
    last_lat: f64,
    last_lon: f64,
    last_alt_ft: Option<i32>,
    last_gs_kt: Option<f32>,
    last_track_deg: Option<f32>,
    last_squawk: Option<String>,
    on_ground: bool,
    receivers: Vec<String>,
    callsigns: Vec<String>,
    orbiting: bool,
}

#[derive(Debug, Clone, Default)]
pub struct ChannelActivityQuery {
    pub band: Option<String>,
    pub source: Option<String>,
    pub receiver_id: Option<String>,
    pub site_tag: Option<String>,
    pub freq_min_hz: Option<i64>,
    pub freq_max_hz: Option<i64>,
    pub from: Option<DateTime<Utc>>,
    pub to: Option<DateTime<Utc>>,
    pub min_occ_pct: Option<f32>,
    pub min_snr_db: Option<f32>,
    pub raster_hz: Option<i64>,
    pub max_tiles: Option<i64>,
    pub limit: Option<usize>,
}

impl ChannelActivityQuery {
    fn window(&self) -> Result<(DateTime<Utc>, DateTime<Utc>)> {
        let to = self.to.unwrap_or_else(Utc::now);
        let from = self.from.unwrap_or(to - chrono::Duration::hours(1));
        if from >= to {
            return Err(StorageError::Invalid("from must be before to".into()));
        }
        Ok((from, to))
    }

    fn tile_filter<'a>(&'a self, source: Option<&'a str>) -> TileFilter<'a> {
        TileFilter {
            band: self.band.as_deref(),
            source,
            receiver_id: self.receiver_id.as_deref(),
            site_tag: self.site_tag.as_deref(),
            freq_min_hz: self.freq_min_hz,
            freq_max_hz: self.freq_max_hz,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct ChannelActivity {
    pub freq_hz: i64,
    pub band: String,
    pub tiles: usize,
    pub mean_occ_pct: f32,
    pub max_occ_pct: f32,
    pub peak_p95_db: f32,
    pub noise_p50_db: f32,
    pub snr_db: f32,
    pub first_seen: DateTime<Utc>,
    pub last_seen: DateTime<Utc>,
    pub receivers: Vec<String>,
    pub sources: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct BaselineDiffQuery<'a> {
    pub band: Option<&'a str>,
    pub source: Option<&'a str>,
    pub receiver_id: Option<&'a str>,
    pub site_tag: Option<&'a str>,
    pub freq_min_hz: Option<i64>,
    pub freq_max_hz: Option<i64>,
    pub recent_from: DateTime<Utc>,
    pub recent_to: DateTime<Utc>,
    pub baseline_from: DateTime<Utc>,
    pub min_delta_occ_pct: f32,
    pub min_delta_db: f32,
    pub min_baseline_tiles: usize,
    pub require_mature: bool,
    pub limit: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, FromRow)]
pub struct McpAuditRecord {
    pub id: i64,
    pub ts: DateTime<Utc>,
    pub tool_name: String,
    pub args_summary: String,
    pub ok: bool,
    pub outcome: String,
}

#[derive(Debug, Clone, Copy, Default)]
struct TileFilter<'a> {
    band: Option<&'a str>,
    source: Option<&'a str>,
    receiver_id: Option<&'a str>,
    site_tag: Option<&'a str>,
    freq_min_hz: Option<i64>,
    freq_max_hz: Option<i64>,
}

impl<'a> TileFilter<'a> {
    fn from_baseline(q: &BaselineDiffQuery<'a>) -> Self {
        Self {
            band: q.band,
            source: q.source,
            receiver_id: q.receiver_id,
            site_tag: q.site_tag,
            freq_min_hz: q.freq_min_hz,
            freq_max_hz: q.freq_max_hz,
        }
    }

    fn push(&self, qb: &mut QueryBuilder<'_, Postgres>) -> Result<()> {
        push_band_filter(qb, "band", self.band);
        push_source_filter(qb, "source", self.source)?;
        if let Some(rx) = self.receiver_id.map(str::trim).filter(|r| !r.is_empty()) {
            qb.push(" AND receiver_id = ").push_bind(rx.to_string());
        }
        if let Some(site) = self.site_tag.map(str::trim).filter(|s| !s.is_empty()) {
            qb.push(" AND lower(site_tag) = lower(")
                .push_bind(site.to_string())
                .push(")");
        }
        // Tiles span up to a few MHz; keep any tile whose span can overlap the requested range.
        if let Some(lo) = self.freq_min_hz {
            qb.push(" AND center_freq_hz >= ").push_bind(lo - 3_000_000);
        }
        if let Some(hi) = self.freq_max_hz {
            qb.push(" AND center_freq_hz <= ").push_bind(hi + 3_000_000);
        }
        Ok(())
    }
}

/// Point-level aircraft filters shared by the summary and its track, so a track never shows
/// points the summary excluded.
fn push_aircraft_point_filters(
    qb: &mut QueryBuilder<'_, Postgres>,
    q: &AircraftQuery,
) -> Result<()> {
    if let Some(rid) = q
        .receiver_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        qb.push(" AND receiver_id = ").push_bind(rid.to_string());
    }
    if let Some(max_alt) = q.max_alt_ft {
        qb.push(" AND alt_baro_ft IS NOT NULL AND alt_baro_ft <= ")
            .push_bind(max_alt);
    }
    if let Some((lat, lon, radius_km)) = q.near {
        if !(-90.0..=90.0).contains(&lat) || !(-180.0..=180.0).contains(&lon) || radius_km <= 0.0 {
            return Err(StorageError::Invalid(
                "near needs a valid lat/lon and radius_km > 0".into(),
            ));
        }
        qb.push(" AND 111.32 * sqrt(power(lat - ")
            .push_bind(lat)
            .push(", 2) + power((lon - ")
            .push_bind(lon)
            .push(") * cos(radians(")
            .push_bind(lat)
            .push(")), 2)) <= ")
            .push_bind(radius_km);
    }
    Ok(())
}

fn like_pattern(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len() + 2);
    out.push('%');
    for c in raw.chars() {
        if matches!(c, '%' | '_' | '\\') {
            out.push('\\');
        }
        out.push(c);
    }
    out.push('%');
    out
}

#[derive(Clone)]
pub struct Storage {
    pool: PgPool,
    blobs: BlobStore,
    retention: RetentionPolicy,
}

impl Storage {
    pub fn new(pool: PgPool, blobs: BlobStore) -> Self {
        Self {
            pool,
            blobs,
            retention: RetentionPolicy::default(),
        }
    }

    pub fn with_retention(mut self, retention: RetentionPolicy) -> Self {
        self.retention = retention;
        self
    }

    pub fn retention(&self) -> RetentionPolicy {
        self.retention
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    pub fn blobs(&self) -> &BlobStore {
        &self.blobs
    }

    pub async fn migrate(&self) -> Result<()> {
        sqlx::migrate!("./migrations").run(&self.pool).await?;
        Ok(())
    }

    pub async fn ping(&self) -> bool {
        sqlx::query("SELECT 1").execute(&self.pool).await.is_ok()
    }

    async fn ensure_partition_for(&self, table: &str, ts: DateTime<Utc>) -> Result<()> {
        let (cadence, lookback_days) = match table {
            "spectrum_bins" => (
                PartitionCadence::Daily,
                i64::from(self.retention.spectrum_days),
            ),
            "adsb_tracks" => (PartitionCadence::Daily, i64::from(self.retention.adsb_days)),
            "observations" => (
                PartitionCadence::Weekly,
                i64::from(self.retention.observation_days),
            ),
            _ => {
                return Err(StorageError::Invalid(format!(
                    "unknown partitioned table '{table}'"
                )));
            }
        };
        let now = Utc::now();
        let min_ts = now - chrono::Duration::days(lookback_days);
        let max_ts = now + chrono::Duration::days(2);
        if ts < min_ts || ts > max_ts {
            return Err(StorageError::Invalid(format!(
                "no partition for {table} at {ts} (outside auto-create window)"
            )));
        }
        let start = cadence.floor(ts.date_naive());
        let end = start + cadence.step();
        let name = partition_name(table, start);
        let ddl = format!(
            "CREATE TABLE IF NOT EXISTS {name} PARTITION OF {table} \
             FOR VALUES FROM ('{start} 00:00:00+00') TO ('{end} 00:00:00+00')"
        );
        match sqlx::raw_sql(&ddl).execute(&self.pool).await {
            Ok(_) => {
                tracing::info!(table, partition = %name, "created missing partition on demand");
                Ok(())
            }
            // IF NOT EXISTS does not serialize concurrent creators: the loser of the race sees
            // duplicate_table (42P07) or unique_violation (23505) on pg_type, and the partition exists.
            Err(sqlx::Error::Database(e))
                if matches!(e.code().as_deref(), Some("42P07") | Some("23505")) =>
            {
                Ok(())
            }
            Err(e) => Err(e.into()),
        }
    }

    pub async fn insert_spectrum_tile(&self, tile: &SpectrumTile) -> Result<bool> {
        for attempt in 0..2 {
            let res = sqlx::query(
                "INSERT INTO spectrum_bins (ts, receiver_id, site_tag, band, center_freq_hz, bin_width_hz, \
                 observed_secs, gain_db, p50_db_x10, p95_db_x10, max_db_x10, occ_pct, source) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13) \
                 ON CONFLICT (ts, receiver_id, center_freq_hz) DO NOTHING",
            )
            .bind(tile.ts)
            .bind(&tile.receiver_id)
            .bind(&tile.site_tag)
            .bind(&tile.band)
            .bind(tile.center_freq_hz)
            .bind(tile.bin_width_hz)
            .bind(tile.observed_secs)
            .bind(tile.gain_db)
            .bind(&tile.p50_db_x10)
            .bind(&tile.p95_db_x10)
            .bind(&tile.max_db_x10)
            .bind(&tile.occ_pct)
            .bind(&tile.source)
            .execute(&self.pool)
            .await;
            match res {
                Ok(done) => return Ok(done.rows_affected() == 1),
                Err(err) if attempt == 0 && is_missing_partition(&err) => {
                    self.ensure_partition_for("spectrum_bins", tile.ts).await?;
                }
                Err(err) => return Err(err.into()),
            }
        }
        unreachable!()
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn heatmap(
        &self,
        band: Option<&str>,
        source: Option<&str>,
        receiver_id: Option<&str>,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        freq_range: Option<(i64, i64)>,
        limit: i64,
    ) -> Result<Vec<SpectrumTile>> {
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(format!(
            "SELECT {TILE_COLUMNS} FROM spectrum_bins WHERE ts > "
        ));
        qb.push_bind(from)
            .push(" AND ts < ")
            .push_bind(to + chrono::Duration::seconds(i64::from(i16::MAX) + 1))
            .push(
                " AND ts - make_interval(secs => GREATEST(observed_secs, 1)::double precision) < ",
            )
            .push_bind(to);
        TileFilter {
            band,
            source,
            receiver_id,
            freq_min_hz: freq_range.map(|r| r.0),
            freq_max_hz: freq_range.map(|r| r.1),
            ..Default::default()
        }
        .push(&mut qb)?;
        qb.push(" ORDER BY ts DESC, center_freq_hz DESC LIMIT ")
            .push_bind(limit.clamp(1, 20_000));
        let mut tiles: Vec<SpectrumTile> = qb.build_query_as().fetch_all(&self.pool).await?;
        tiles.reverse();
        Ok(tiles)
    }

    pub async fn insert_observation(&self, obs: &NewObservation) -> Result<bool> {
        for attempt in 0..2 {
            let res = sqlx::query(
                "INSERT INTO observations (ts, id, kind, band, freq_hz, bw_hz, snr_db, gain_db, adc_clip_pct, \
                 receiver_id, site_tag, watch_id, reflex_bundle_id, payload, untrusted_rf_text, evidence_keys, \
                 policy_class, retain_until, source) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19) \
                 ON CONFLICT (ts, id) DO NOTHING",
            )
            .bind(obs.ts)
            .bind(obs.id)
            .bind(&obs.kind)
            .bind(&obs.band)
            .bind(obs.freq_hz)
            .bind(obs.bw_hz)
            .bind(obs.snr_db)
            .bind(obs.gain_db)
            .bind(obs.adc_clip_pct)
            .bind(&obs.receiver_id)
            .bind(&obs.site_tag)
            .bind(obs.watch_id)
            .bind(obs.reflex_bundle_id)
            .bind(&obs.payload)
            .bind(&obs.untrusted_rf_text)
            .bind(serde_json::to_value(&obs.evidence_keys).unwrap_or_default())
            .bind(&obs.policy_class)
            .bind(obs.retain_until)
            .bind(&obs.source)
            .execute(&self.pool)
            .await;
            match res {
                Ok(done) => return Ok(done.rows_affected() == 1),
                Err(err) if attempt == 0 && is_missing_partition(&err) => {
                    self.ensure_partition_for("observations", obs.ts).await?;
                }
                Err(err) => return Err(err.into()),
            }
        }
        unreachable!()
    }

    pub async fn commit_observation(
        &self,
        mut obs: NewObservation,
        artifacts: Vec<(String, Vec<u8>)>,
    ) -> Result<NewObservation> {
        for (name, bytes) in artifacts {
            let key = BlobStore::observation_key(obs.id, obs.ts, &name)?;
            self.blobs.put(&key, &bytes).await?;
            obs.evidence_keys.insert(name, key);
        }
        self.insert_observation(&obs).await?;
        Ok(obs)
    }

    /// Upserts a capture observation; a second artifact for the same capture merges both
    /// `evidence_keys` and the per-artifact descriptors in `payload.artifacts`.
    pub async fn attach_artifact(&self, obs: &NewObservation) -> Result<()> {
        for attempt in 0..2 {
            let res = sqlx::query(
                "INSERT INTO observations (ts, id, kind, band, freq_hz, bw_hz, receiver_id, site_tag, \
                 reflex_bundle_id, payload, evidence_keys, policy_class, retain_until, source) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14) \
                 ON CONFLICT (ts, id) DO UPDATE SET \
                   evidence_keys = observations.evidence_keys || EXCLUDED.evidence_keys, \
                   payload = jsonb_set(observations.payload, '{artifacts}', \
                     COALESCE(observations.payload->'artifacts', '{}'::jsonb) \
                       || COALESCE(EXCLUDED.payload->'artifacts', '{}'::jsonb), true)",
            )
            .bind(obs.ts)
            .bind(obs.id)
            .bind(&obs.kind)
            .bind(&obs.band)
            .bind(obs.freq_hz)
            .bind(obs.bw_hz)
            .bind(&obs.receiver_id)
            .bind(&obs.site_tag)
            .bind(obs.reflex_bundle_id)
            .bind(&obs.payload)
            .bind(serde_json::to_value(&obs.evidence_keys).unwrap_or_default())
            .bind(&obs.policy_class)
            .bind(obs.retain_until)
            .bind(&obs.source)
            .execute(&self.pool)
            .await;
            match res {
                Ok(_) => return Ok(()),
                Err(err) if attempt == 0 && is_missing_partition(&err) => {
                    self.ensure_partition_for("observations", obs.ts).await?;
                }
                Err(err) => return Err(err.into()),
            }
        }
        unreachable!()
    }

    pub async fn add_bundle_members(
        &self,
        bundle_id: Uuid,
        members: &[(DateTime<Utc>, Uuid, &str)],
    ) -> Result<()> {
        if members.is_empty() {
            return Ok(());
        }
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
            "INSERT INTO reflex_bundle_members (bundle_id, observation_ts, observation_id, role) ",
        );
        qb.push_values(members, |mut b, (ts, id, role)| {
            b.push_bind(bundle_id)
                .push_bind(*ts)
                .push_bind(*id)
                .push_bind(role.to_string());
        });
        qb.push(" ON CONFLICT DO NOTHING");
        let mut tx = self.pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock_shared($1)")
            .bind(RETENTION_LOCK_KEY)
            .execute(&mut *tx)
            .await?;
        qb.build().execute(&mut *tx).await?;
        Self::promote_bundle_hold(&mut tx, bundle_id).await?;
        tx.commit().await?;
        Ok(())
    }

    /// Extends the bundle's live evidence hold (carried by its own trigger/capture rows, i.e.
    /// `reflex_bundle_id = bundle`) to every non-virtual member such as airband context clips, so
    /// retention never deletes audio that supports a held episode. `GREATEST` keeps a member's
    /// longer hold; an indefinite (NULL) hold on either side stays indefinite.
    async fn promote_bundle_hold(conn: &mut sqlx::PgConnection, bundle_id: Uuid) -> Result<u64> {
        let res = sqlx::query(
            "WITH hold AS ( \
                 SELECT bool_or(o.retain_until IS NULL) AS indefinite, max(o.retain_until) AS until \
                 FROM reflex_bundle_members m \
                 JOIN observations o ON o.id = m.observation_id AND o.ts = m.observation_ts \
                 WHERE m.bundle_id = $1 AND o.reflex_bundle_id = $1 \
                   AND o.policy_class = 'evidence_hold' \
                   AND (o.retain_until IS NULL OR o.retain_until > now())) \
             UPDATE observations o SET policy_class = 'evidence_hold', \
               retain_until = CASE \
                 WHEN COALESCE(hold.indefinite, false) THEN NULL \
                 WHEN o.policy_class = 'evidence_hold' AND o.retain_until IS NULL THEN NULL \
                 ELSE GREATEST(o.retain_until, hold.until) END \
             FROM hold, reflex_bundle_members m \
             WHERE (COALESCE(hold.indefinite, false) OR hold.until IS NOT NULL) \
               AND m.bundle_id = $1 AND o.id = m.observation_id AND o.ts = m.observation_ts \
               AND o.source <> 'virtual' \
               AND NOT (o.policy_class = 'evidence_hold' AND (o.retain_until IS NULL \
                    OR (NOT COALESCE(hold.indefinite, false) AND o.retain_until >= hold.until)))",
        )
        .bind(bundle_id)
        .execute(conn)
        .await?;
        Ok(res.rows_affected())
    }

    pub async fn query_take(&self, q: &TakeQuery) -> Result<Vec<ObservationRow>> {
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(format!(
            "SELECT {OBSERVATION_COLUMNS} FROM observations o WHERE TRUE"
        ));
        push_take_filters(&mut qb, q, true)?;
        let (cmp, dir) = if q.oldest_first {
            (">", "ASC")
        } else {
            ("<", "DESC")
        };
        if let Some((ts, id)) = q.cursor {
            qb.push(format!(" AND (o.ts, o.id) {cmp} ("))
                .push_bind(ts)
                .push(", ")
                .push_bind(id)
                .push(")");
        }
        qb.push(format!(" ORDER BY o.ts {dir}, o.id {dir} LIMIT "))
            .push_bind(q.limit.unwrap_or(200).clamp(1, 1_000));
        Ok(qb.build_query_as().fetch_all(&self.pool).await?)
    }

    /// Real match counts per source class for `q`, ignoring its source filter, cursor and limit.
    pub async fn take_source_counts(&self, q: &TakeQuery) -> Result<Vec<SourceCount>> {
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
            "SELECT o.source, count(*)::bigint AS count FROM observations o WHERE TRUE",
        );
        push_take_filters(&mut qb, q, false)?;
        qb.push(" GROUP BY o.source ORDER BY o.source");
        Ok(qb.build_query_as().fetch_all(&self.pool).await?)
    }

    /// Compact roll-up of every row matching `q` (cursor and limit ignored), largest groups first.
    pub async fn take_aggregate(
        &self,
        q: &TakeQuery,
        by: TakeAggregate,
        limit: i64,
    ) -> Result<Vec<TakeGroup>> {
        let key = by.key_sql();
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(format!(
            "SELECT {key} AS key, o.source, count(*)::bigint AS count, \
             array_agg(DISTINCT o.kind ORDER BY o.kind) AS kinds, min(o.ts) AS first_ts, \
             max(o.ts) AS last_ts, max(o.snr_db) AS max_snr_db FROM observations o WHERE TRUE"
        ));
        push_take_filters(&mut qb, q, true)?;
        qb.push(format!(
            " GROUP BY {key}, o.source ORDER BY count(*) DESC, {key} LIMIT "
        ))
        .push_bind(limit.clamp(1, 500));
        Ok(qb.build_query_as().fetch_all(&self.pool).await?)
    }

    pub async fn locate_observation(&self, id: Uuid) -> Result<Option<DateTime<Utc>>> {
        let hint = (id.get_version_num() == 7)
            .then(|| sparks_proto::uuidv7_timestamp(id))
            .flatten();
        let row: Option<(DateTime<Utc>,)> = match hint {
            Some(ts) => {
                sqlx::query_as(
                    "SELECT ts FROM observations WHERE id = $1 \
                     AND ts BETWEEN $2 - interval '2 days' AND $2 + interval '2 days' LIMIT 1",
                )
                .bind(id)
                .bind(ts)
                .fetch_optional(&self.pool)
                .await?
            }
            None => None,
        };
        if let Some((ts,)) = row {
            return Ok(Some(ts));
        }
        let row: Option<(DateTime<Utc>,)> =
            sqlx::query_as("SELECT ts FROM observations WHERE id = $1 LIMIT 1")
                .bind(id)
                .fetch_optional(&self.pool)
                .await?;
        Ok(row.map(|(ts,)| ts))
    }

    pub async fn insert_adsb_point(&self, p: &AdsbTrackPoint) -> Result<bool> {
        for attempt in 0..2 {
            let res = sqlx::query(
                "INSERT INTO adsb_tracks (ts, icao_hex, callsign, receiver_id, site_tag, lat, lon, alt_baro_ft, \
                 track_deg, gs_kt, squawk, on_ground, source) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13) \
                 ON CONFLICT (ts, icao_hex, receiver_id) DO NOTHING",
            )
            .bind(p.ts)
            .bind(&p.icao_hex)
            .bind(&p.callsign)
            .bind(&p.receiver_id)
            .bind(&p.site_tag)
            .bind(p.lat)
            .bind(p.lon)
            .bind(p.alt_baro_ft)
            .bind(p.track_deg)
            .bind(p.gs_kt)
            .bind(&p.squawk)
            .bind(p.on_ground)
            .bind(&p.source)
            .execute(&self.pool)
            .await;
            match res {
                Ok(done) => return Ok(done.rows_affected() == 1),
                Err(err) if attempt == 0 && is_missing_partition(&err) => {
                    self.ensure_partition_for("adsb_tracks", p.ts).await?;
                }
                Err(err) => return Err(err.into()),
            }
        }
        unreachable!()
    }

    pub async fn adsb_points(
        &self,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        source: Option<&str>,
        limit: i64,
    ) -> Result<Vec<AdsbTrackPoint>> {
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(format!(
            "SELECT {ADSB_COLUMNS} FROM adsb_tracks WHERE ts >= "
        ));
        qb.push_bind(from).push(" AND ts < ").push_bind(to);
        push_source_filter(&mut qb, "source", source)?;
        qb.push(" ORDER BY icao_hex, source, ts LIMIT ")
            .push_bind(limit.clamp(1, 200_000));
        Ok(qb.build_query_as().fetch_all(&self.pool).await?)
    }

    pub async fn directory_search(
        &self,
        query: Option<&str>,
        site_tag: Option<&str>,
        freq_hz: Option<i64>,
        limit: i64,
    ) -> Result<Vec<DirectoryProfile>> {
        let pattern = query
            .map(str::trim)
            .filter(|q| !q.is_empty())
            .map(like_pattern);
        let rows: Vec<ProfileRow> = sqlx::query_as(
            "SELECT p.name, p.site_tag, p.description, p.updated_by, p.updated_at FROM directory_profiles p \
             WHERE ($1::text IS NULL OR p.name ILIKE $1 OR p.description ILIKE $1 OR EXISTS ( \
                 SELECT 1 FROM directory_channels c WHERE c.profile_name = p.name AND c.label ILIKE $1)) \
             AND ($2::text IS NULL OR p.site_tag IS NULL OR lower(p.site_tag) = lower($2)) \
             AND ($3::bigint IS NULL OR EXISTS ( \
                 SELECT 1 FROM directory_channels c WHERE c.profile_name = p.name \
                 AND abs(c.freq_hz - $3) <= greatest(c.bw_hz / 2, 5000))) \
             ORDER BY p.name LIMIT $4",
        )
        .bind(pattern)
        .bind(site_tag)
        .bind(freq_hz)
        .bind(limit.clamp(1, 500))
        .fetch_all(&self.pool)
        .await?;
        self.attach_channels(rows).await
    }

    pub async fn directory_list(&self) -> Result<Vec<DirectoryProfile>> {
        self.directory_search(None, None, None, 500).await
    }

    pub async fn directory_get(&self, name: &str) -> Result<Option<DirectoryProfile>> {
        let rows: Vec<ProfileRow> = sqlx::query_as(
            "SELECT name, site_tag, description, updated_by, updated_at FROM directory_profiles WHERE name = $1",
        )
        .bind(name)
        .fetch_all(&self.pool)
        .await?;
        Ok(self.attach_channels(rows).await?.into_iter().next())
    }

    async fn attach_channels(&self, rows: Vec<ProfileRow>) -> Result<Vec<DirectoryProfile>> {
        let names: Vec<String> = rows.iter().map(|r| r.name.clone()).collect();
        let channels: Vec<DirectoryChannel> = if names.is_empty() {
            Vec::new()
        } else {
            sqlx::query_as(&format!(
                "SELECT {DIRECTORY_CHANNEL_COLUMNS} FROM directory_channels \
                     WHERE profile_name = ANY($1) ORDER BY profile_name, freq_hz"
            ))
            .bind(&names)
            .fetch_all(&self.pool)
            .await?
        };
        let mut by_profile: HashMap<String, Vec<DirectoryChannel>> = HashMap::new();
        for mut ch in channels {
            ch.maidenhead = ch
                .lat
                .zip(ch.lon)
                .and_then(|(lat, lon)| lat_lon_to_maidenhead(lat, lon));
            by_profile
                .entry(ch.profile_name.clone())
                .or_default()
                .push(ch);
        }
        Ok(rows
            .into_iter()
            .map(|r| DirectoryProfile {
                channels: by_profile.remove(&r.name).unwrap_or_default(),
                name: r.name,
                site_tag: r.site_tag,
                description: r.description,
                updated_by: r.updated_by,
                updated_at: r.updated_at,
            })
            .collect())
    }

    pub async fn directory_upsert(
        &self,
        input: &DirectoryProfileInput,
        updated_by: &str,
    ) -> Result<DirectoryProfile> {
        input.validate()?;
        let channels = input
            .channels
            .iter()
            .cloned()
            .map(DirectoryChannelInput::normalize)
            .collect::<Result<Vec<_>>>()?;
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "INSERT INTO directory_profiles (name, site_tag, description, updated_by, updated_at) \
             VALUES ($1, $2, $3, $4, now()) ON CONFLICT (name) DO UPDATE SET site_tag = EXCLUDED.site_tag, \
             description = EXCLUDED.description, updated_by = EXCLUDED.updated_by, updated_at = now()",
        )
        .bind(&input.name)
        .bind(&input.site_tag)
        .bind(&input.description)
        .bind(updated_by)
        .execute(&mut *tx)
        .await?;
        let freqs: Vec<i64> = channels.iter().map(|c| c.freq_hz).collect();
        let modes: Vec<String> = channels.iter().map(|c| c.mode.clone()).collect();
        sqlx::query(
            "DELETE FROM directory_channels d WHERE d.profile_name = $1 AND NOT EXISTS ( \
             SELECT 1 FROM UNNEST($2::bigint[], $3::text[]) AS k(f, m) WHERE k.f = d.freq_hz AND k.m = d.mode)",
        )
        .bind(&input.name)
        .bind(&freqs)
        .bind(&modes)
        .execute(&mut *tx)
        .await?;
        for ch in &channels {
            sqlx::query(
                "INSERT INTO directory_channels (profile_name, freq_hz, bw_hz, mode, label, source_uri, updated_by, \
                 lat, lon, offset_hz, tone_mode, tx_ctcss_hz, rx_ctcss_hz, dcs_code, callsign, sponsor) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, COALESCE($11, 'none'), $12, $13, $14, \
                         COALESCE($15, ''), COALESCE($16, '')) \
                 ON CONFLICT (profile_name, freq_hz, mode) DO UPDATE SET \
                 bw_hz = EXCLUDED.bw_hz, label = EXCLUDED.label, source_uri = EXCLUDED.source_uri, \
                 updated_by = EXCLUDED.updated_by, \
                 lat = COALESCE(EXCLUDED.lat, directory_channels.lat), \
                 lon = COALESCE(EXCLUDED.lon, directory_channels.lon), \
                 offset_hz = COALESCE(EXCLUDED.offset_hz, directory_channels.offset_hz), \
                 tone_mode = CASE WHEN $11::text IS NULL THEN directory_channels.tone_mode ELSE EXCLUDED.tone_mode END, \
                 tx_ctcss_hz = CASE WHEN $11::text IS NULL THEN directory_channels.tx_ctcss_hz ELSE EXCLUDED.tx_ctcss_hz END, \
                 rx_ctcss_hz = CASE WHEN $11::text IS NULL THEN directory_channels.rx_ctcss_hz ELSE EXCLUDED.rx_ctcss_hz END, \
                 dcs_code = CASE WHEN $11::text IS NULL THEN directory_channels.dcs_code ELSE EXCLUDED.dcs_code END, \
                 callsign = CASE WHEN $15::text IS NULL THEN directory_channels.callsign ELSE EXCLUDED.callsign END, \
                 sponsor = CASE WHEN $16::text IS NULL THEN directory_channels.sponsor ELSE EXCLUDED.sponsor END",
            )
            .bind(&input.name)
            .bind(ch.freq_hz)
            .bind(ch.bw_hz)
            .bind(&ch.mode)
            .bind(&ch.label)
            .bind(&ch.source_uri)
            .bind(updated_by)
            .bind(ch.lat)
            .bind(ch.lon)
            .bind(ch.offset_hz)
            .bind(&ch.tone_mode)
            .bind(ch.tx_ctcss_hz)
            .bind(ch.rx_ctcss_hz)
            .bind(ch.dcs_code)
            .bind(&ch.callsign)
            .bind(&ch.sponsor)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        self.directory_get(&input.name)
            .await?
            .ok_or_else(|| StorageError::NotFound(input.name.clone()))
    }

    pub async fn directory_delete(&self, name: &str) -> Result<bool> {
        let res = sqlx::query("DELETE FROM directory_profiles WHERE name = $1")
            .bind(name)
            .execute(&self.pool)
            .await?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn directory_mark_verified(
        &self,
        freq_hz: i64,
        snr_db: Option<f32>,
        site_tag: Option<&str>,
    ) -> Result<u64> {
        let res = sqlx::query(
            "UPDATE directory_channels c SET verified_at = now(), \
             last_heard_snr_db = COALESCE($2, c.last_heard_snr_db) \
             FROM directory_profiles p WHERE p.name = c.profile_name \
             AND abs(c.freq_hz - $1) <= greatest(c.bw_hz / 2, 2500) \
             AND (p.site_tag IS NULL OR lower(p.site_tag) = lower($3))",
        )
        .bind(freq_hz)
        .bind(snr_db)
        .bind(site_tag)
        .execute(&self.pool)
        .await?;
        Ok(res.rows_affected())
    }

    pub async fn record_judgment(
        &self,
        input: &JudgmentInput,
    ) -> Result<(Emitter, Vec<IdentityJudgment>)> {
        input.validate()?;
        let mut located = Vec::with_capacity(input.observation_ids.len());
        for id in &input.observation_ids {
            let ts = self
                .locate_observation(*id)
                .await?
                .ok_or_else(|| StorageError::NotFound(format!("observation {id}")))?;
            located.push((*id, ts));
        }
        let mut tx = self.pool.begin().await?;
        if let Some(prev) = input.supersedes_judgment_id {
            let found: Option<(Uuid,)> =
                sqlx::query_as("SELECT observation_id FROM identity_judgments WHERE id = $1")
                    .bind(prev)
                    .fetch_optional(&mut *tx)
                    .await?;
            let Some((prev_obs_id,)) = found else {
                return Err(StorageError::NotFound(format!("judgment {prev}")));
            };
            let same_target = if input.observation_ids.contains(&prev_obs_id) {
                true
            } else {
                let (shared_sighting,): (bool,) = sqlx::query_as(
                    "SELECT EXISTS ( \
                       SELECT 1 FROM sighting_members a \
                       JOIN sighting_members b ON a.sighting_id = b.sighting_id \
                       WHERE a.observation_id = $1 AND b.observation_id = ANY($2) \
                     )",
                )
                .bind(prev_obs_id)
                .bind(&input.observation_ids)
                .fetch_one(&mut *tx)
                .await?;
                shared_sighting
            };
            if !same_target {
                return Err(StorageError::Invalid(
                    "supersedes_judgment_id must target the same observation or sighting".into(),
                ));
            }
        }
        let emitter: Emitter = match &input.emitter {
            EmitterRef::Existing { emitter_id } => sqlx::query_as(
                "SELECT id, name, kind, site_tag, notes, created_at FROM emitters WHERE id = $1",
            )
            .bind(emitter_id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or_else(|| StorageError::NotFound(format!("emitter {emitter_id}")))?,
            EmitterRef::New {
                name,
                kind,
                site_tag,
                notes,
            } => sqlx::query_as(
                "INSERT INTO emitters (id, name, kind, site_tag, notes) VALUES ($1, $2, $3, $4, $5) \
                 RETURNING id, name, kind, site_tag, notes, created_at",
            )
            .bind(sparks_proto::new_uuid_v7())
            .bind(name.trim())
            .bind(kind.trim())
            .bind(site_tag)
            .bind(notes)
            .fetch_one(&mut *tx)
            .await?,
        };
        let mut judgments = Vec::with_capacity(located.len());
        for (obs_id, obs_ts) in located {
            let j: IdentityJudgment = sqlx::query_as(
                "INSERT INTO identity_judgments (id, observation_id, observation_ts, emitter_id, origin, \
                 confidence, rationale, supersedes_judgment_id) VALUES ($1, $2, $3, $4, $5, $6, $7, $8) \
                 RETURNING id, observation_id, observation_ts, emitter_id, origin, confidence, rationale, \
                 created_at, supersedes_judgment_id",
            )
            .bind(sparks_proto::new_uuid_v7())
            .bind(obs_id)
            .bind(obs_ts)
            .bind(emitter.id)
            .bind(&input.origin)
            .bind(input.confidence)
            .bind(&input.rationale)
            .bind(input.supersedes_judgment_id)
            .fetch_one(&mut *tx)
            .await?;
            judgments.push(j);
        }
        tx.commit().await?;
        Ok((emitter, judgments))
    }

    pub async fn judgments_for(
        &self,
        observation_ids: &[Uuid],
    ) -> Result<HashMap<Uuid, Vec<JudgmentView>>> {
        if observation_ids.is_empty() {
            return Ok(HashMap::new());
        }
        let rows: Vec<JudgmentView> = sqlx::query_as(
            "SELECT j.id, j.observation_id, j.emitter_id, e.name AS emitter_name, e.kind AS emitter_kind, \
             j.origin, j.confidence, j.rationale, j.created_at, j.supersedes_judgment_id \
             FROM identity_judgments j JOIN emitters e ON e.id = j.emitter_id \
             WHERE j.observation_id = ANY($1) ORDER BY j.created_at DESC, j.id DESC",
        )
        .bind(observation_ids)
        .fetch_all(&self.pool)
        .await?;
        let mut out: HashMap<Uuid, Vec<JudgmentView>> = HashMap::new();
        for row in rows {
            out.entry(row.observation_id).or_default().push(row);
        }
        Ok(out)
    }

    /// Judgments on any member of the sighting (not just a displayed page), newest-first.
    pub async fn sighting_judgments(
        &self,
        sighting_id: Uuid,
        limit: i64,
    ) -> Result<Vec<JudgmentView>> {
        Ok(sqlx::query_as(
            "SELECT j.id, j.observation_id, j.emitter_id, e.name AS emitter_name, e.kind AS emitter_kind, \
             j.origin, j.confidence, j.rationale, j.created_at, j.supersedes_judgment_id \
             FROM sighting_members m \
             JOIN identity_judgments j ON j.observation_id = m.observation_id \
             JOIN emitters e ON e.id = j.emitter_id \
             WHERE m.sighting_id = $1 ORDER BY j.created_at DESC, j.id DESC LIMIT $2",
        )
        .bind(sighting_id)
        .bind(limit.clamp(1, 5_000))
        .fetch_all(&self.pool)
        .await?)
    }

    /// Sightings that list any of `observation_ids` as a member.
    pub async fn sightings_for_observations(&self, observation_ids: &[Uuid]) -> Result<Vec<Uuid>> {
        let rows: Vec<(Uuid,)> = sqlx::query_as(
            "SELECT DISTINCT sighting_id FROM sighting_members WHERE observation_id = ANY($1)",
        )
        .bind(observation_ids)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.into_iter().map(|(id,)| id).collect())
    }

    pub async fn insert_watch(&self, w: &WatchRecord) -> Result<()> {
        sqlx::query(
            "INSERT INTO watches (id, name, kind, site_tag, priority, status, spec, coverage_plan, created_at, updated_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
        )
        .bind(w.id)
        .bind(&w.name)
        .bind(&w.kind)
        .bind(&w.site_tag)
        .bind(w.priority)
        .bind(&w.status)
        .bind(&w.spec)
        .bind(&w.coverage_plan)
        .bind(w.created_at)
        .bind(w.updated_at)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn update_watch(&self, w: &WatchRecord) -> Result<()> {
        let res = sqlx::query(
            "UPDATE watches SET name = $2, priority = $3, status = $4, spec = $5, coverage_plan = $6, \
             updated_at = now() WHERE id = $1",
        )
        .bind(w.id)
        .bind(&w.name)
        .bind(w.priority)
        .bind(&w.status)
        .bind(&w.spec)
        .bind(&w.coverage_plan)
        .execute(&self.pool)
        .await?;
        if res.rows_affected() == 0 {
            return Err(StorageError::NotFound(format!("watch {}", w.id)));
        }
        Ok(())
    }

    pub async fn get_watch(&self, id: Uuid) -> Result<Option<WatchRecord>> {
        Ok(sqlx::query_as(
            "SELECT id, name, kind, site_tag, priority, status, spec, coverage_plan, created_at, updated_at \
             FROM watches WHERE id = $1",
        )
        .bind(id)
        .fetch_optional(&self.pool)
        .await?)
    }

    pub async fn list_watches(&self, include_stopped: bool) -> Result<Vec<WatchRecord>> {
        Ok(sqlx::query_as(
            "SELECT id, name, kind, site_tag, priority, status, spec, coverage_plan, created_at, updated_at \
             FROM watches WHERE $1 OR status <> 'stopped' ORDER BY priority DESC, created_at ASC",
        )
        .bind(include_stopped)
        .fetch_all(&self.pool)
        .await?)
    }

    pub async fn insert_trigger(&self, t: &TriggerRecord) -> Result<()> {
        sqlx::query(
            "INSERT INTO triggers (id, name, kind, filter, webhook_target, reflex_capture, enabled, created_at, sources) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
        )
        .bind(t.id)
        .bind(&t.name)
        .bind(&t.kind)
        .bind(&t.filter)
        .bind(&t.webhook_target)
        .bind(t.reflex_capture)
        .bind(t.enabled)
        .bind(t.created_at)
        .bind(normalize_trigger_sources(Some(&t.sources))?)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn list_triggers(&self, enabled_only: bool) -> Result<Vec<TriggerRecord>> {
        Ok(sqlx::query_as(
            "SELECT id, name, kind, filter, webhook_target, reflex_capture, enabled, created_at, sources \
             FROM triggers WHERE NOT $1 OR enabled ORDER BY created_at",
        )
        .bind(enabled_only)
        .fetch_all(&self.pool)
        .await?)
    }

    async fn heatmap_recent(
        &self,
        filter: &TileFilter<'_>,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        limit: i64,
    ) -> Result<Vec<SpectrumTile>> {
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(format!(
            "SELECT {TILE_COLUMNS} FROM spectrum_bins WHERE ts >= "
        ));
        qb.push_bind(from).push(" AND ts < ").push_bind(to);
        filter.push(&mut qb)?;
        qb.push(" ORDER BY ts DESC LIMIT ")
            .push_bind(limit.clamp(1, 5_000));
        Ok(qb.build_query_as().fetch_all(&self.pool).await?)
    }

    pub async fn insert_mcp_audit(
        &self,
        tool_name: &str,
        args_summary: &str,
        ok: bool,
        outcome: &str,
    ) -> Result<()> {
        let clean = |s: &str| -> String { s.chars().filter(|&c| c != '\0').take(240).collect() };
        sqlx::query(
            "INSERT INTO mcp_audit_log (tool_name, args_summary, ok, outcome) \
             VALUES ($1, $2, $3, $4)",
        )
        .bind(clean(tool_name))
        .bind(clean(args_summary))
        .bind(ok)
        .bind(clean(outcome))
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn prune_mcp_audit(&self, keep_latest: i64) -> Result<u64> {
        let res = sqlx::query(
            "DELETE FROM mcp_audit_log WHERE id < COALESCE(( \
                SELECT id FROM mcp_audit_log ORDER BY id DESC OFFSET $1 LIMIT 1 \
             ), 0)",
        )
        .bind(keep_latest.max(100))
        .execute(&self.pool)
        .await?;
        Ok(res.rows_affected())
    }

    pub async fn list_mcp_audit(&self, limit: i64) -> Result<Vec<McpAuditRecord>> {
        Ok(sqlx::query_as(
            "SELECT id, ts, tool_name, args_summary, ok, outcome FROM mcp_audit_log \
             ORDER BY ts DESC, id DESC LIMIT $1",
        )
        .bind(limit.clamp(1, 200))
        .fetch_all(&self.pool)
        .await?)
    }

    async fn baseline_window_stats(
        &self,
        filter: &TileFilter<'_>,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Result<(i64, Option<DateTime<Utc>>, Option<DateTime<Utc>>)> {
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
            "SELECT count(*)::bigint, min(ts), max(ts) FROM spectrum_bins WHERE ts >= ",
        );
        qb.push_bind(from).push(" AND ts < ").push_bind(to);
        filter.push(&mut qb)?;
        Ok(qb.build_query_as().fetch_one(&self.pool).await?)
    }

    async fn baseline_sample(
        &self,
        filter: &TileFilter<'_>,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        total_tiles: i64,
        limit: i64,
    ) -> Result<Vec<SpectrumTile>> {
        let limit = limit.clamp(1, 5_000);
        if total_tiles <= limit {
            return self.heatmap_recent(filter, from, to, limit).await;
        }
        // Aim slightly below `limit` so the hash sample spans the entire baseline window
        // without truncating the oldest tail and without aliasing periodic multi-receiver cycles.
        let target = ((limit * 9) / 10).max(1);
        let stride = ((total_tiles + target - 1) / target).max(1);
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(format!(
            "SELECT {TILE_COLUMNS} FROM spectrum_bins WHERE ts >= "
        ));
        qb.push_bind(from).push(" AND ts < ").push_bind(to);
        filter.push(&mut qb)?;
        qb.push(
            " AND abs(hashtext(ts::text || '|' || receiver_id || '|' || center_freq_hz::text)::bigint) % ",
        )
        .push_bind(stride)
        .push(" = 0 ORDER BY ts DESC LIMIT ")
        .push_bind(limit);
        Ok(qb.build_query_as().fetch_all(&self.pool).await?)
    }

    pub async fn baseline_diff(
        &self,
        q: &BaselineDiffQuery<'_>,
    ) -> Result<crate::spectrogram::BaselineDiffReport> {
        let filter = TileFilter::from_baseline(q);
        let (total_baseline, min_ts, max_ts) = self
            .baseline_window_stats(&filter, q.baseline_from, q.recent_from)
            .await?;
        let total_baseline_usize = usize::try_from(total_baseline.max(0)).unwrap_or(usize::MAX);
        let span_hours = match (min_ts, max_ts) {
            (Some(lo), Some(hi)) => {
                let span_secs = (hi - lo).num_seconds().max(0) as f64;
                ((span_secs / 3600.0) * 100.0).round() / 100.0
            }
            _ => 0.0,
        };
        let requested_hours =
            (q.recent_from - q.baseline_from).num_seconds().max(0) as f64 / 3600.0;
        let recent = self
            .heatmap_recent(&filter, q.recent_from, q.recent_to, 2_500)
            .await?;
        let baseline = if total_baseline > 0 {
            self.baseline_sample(
                &filter,
                q.baseline_from,
                q.recent_from,
                total_baseline,
                5_000,
            )
            .await?
        } else {
            Vec::new()
        };
        let masks = self.birdie_bin_masks().await?;
        // Rank everything, drop out-of-range bins, then limit: a stronger carrier just outside
        // the requested range must never push the requested one out of the result.
        let mut report = crate::spectrogram::compute_baseline_diff_report_masked(
            &recent,
            &baseline,
            Some(total_baseline_usize),
            Some(span_hours),
            requested_hours,
            q.min_delta_occ_pct,
            q.min_delta_db,
            q.min_baseline_tiles,
            q.require_mature,
            usize::MAX,
            &masks,
        );
        report.anomalies.retain(|a| {
            q.freq_min_hz.is_none_or(|lo| a.freq_hz >= lo)
                && q.freq_max_hz.is_none_or(|hi| a.freq_hz <= hi)
        });
        report.anomalies.truncate(q.limit.clamp(1, 200));
        Ok(report)
    }

    /// One baseline per source class, so simulated and physical tiles never share a bucket.
    /// With several classes, classes with no tiles at all are omitted.
    pub async fn baseline_diff_by_source(
        &self,
        q: &BaselineDiffQuery<'_>,
        classes: &[SourceClass],
    ) -> Result<Vec<(SourceClass, crate::spectrogram::BaselineDiffReport)>> {
        let mut out = Vec::with_capacity(classes.len());
        for class in classes {
            let report = self
                .baseline_diff(&BaselineDiffQuery {
                    source: Some(class.as_str()),
                    ..q.clone()
                })
                .await?;
            if classes.len() > 1 && report.recent_tiles == 0 && report.baseline_tiles == 0 {
                continue;
            }
            out.push((*class, report));
        }
        Ok(out)
    }
}

#[derive(Debug, Clone, FromRow)]
pub struct SightingRow {
    pub id: Uuid,
    pub kind: String,
    pub session_key: String,
    pub status: String,
    pub started_at: DateTime<Utc>,
    pub last_seen_at: DateTime<Utc>,
    pub band: String,
    pub freq_hz: Option<i64>,
    pub site_tag: Option<String>,
    pub receiver_id: Option<String>,
    pub reflex_bundle_id: Option<Uuid>,
    pub title: String,
    pub item_count: i32,
    pub summary: Value,
    pub untrusted_rf_payload: Value,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub source: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SightingQuery {
    pub kind: Option<String>,
    pub band: Option<String>,
    pub status: Option<String>,
    pub receiver_id: Option<String>,
    pub q: Option<String>,
    pub from: Option<DateTime<Utc>>,
    pub to: Option<DateTime<Utc>>,
    pub reflex_bundle_id: Option<Uuid>,
    pub limit: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub site_tag: Option<String>,
    /// Keyset position `(last_seen_at, id)`: rows strictly older than it.
    #[serde(skip)]
    pub cursor: Option<(DateTime<Utc>, Uuid)>,
}

impl SightingQuery {
    pub fn validate(&self) -> Result<()> {
        if let Some(kind) = self.kind.as_deref().filter(|k| !k.is_empty())
            && !sightings::KINDS.contains(&kind)
            && !sightings::PACKET_FILTER_KINDS.contains(&kind)
        {
            return Err(StorageError::Invalid(format!(
                "sighting kind must be one of {:?} or {:?}",
                sightings::KINDS,
                sightings::PACKET_FILTER_KINDS
            )));
        }
        if let Some(status) = self.status.as_deref().filter(|s| !s.is_empty())
            && !sightings::STATUSES.contains(&status)
        {
            return Err(StorageError::Invalid(
                "sighting status must be active | closed".into(),
            ));
        }
        source_filter(self.source.as_deref())?;
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct SightingDetail {
    pub sighting: SightingRow,
    /// Newest `DETAIL_OBSERVATION_LIMIT` members, oldest-first.
    pub observations: Vec<ObservationRow>,
    pub observations_total: i64,
    /// Newest `DETAIL_TRACK_LIMIT` points, oldest-first.
    pub track_points: Vec<AdsbTrackPoint>,
    pub track_points_total: i64,
    pub child_sightings: Vec<SightingRow>,
    /// Newest-first.
    pub judgments: Vec<JudgmentView>,
}

pub const DETAIL_OBSERVATION_LIMIT: i64 = 200;
pub const DETAIL_TRACK_LIMIT: i64 = 1_000;

const SIGHTING_BASE_COLUMNS: &str = "id, kind, session_key, started_at, last_seen_at, band, freq_hz, site_tag, \
     receiver_id, reflex_bundle_id, title, item_count, summary, untrusted_rf_payload, created_at, updated_at, source";

fn effective_status_sql(alias: &str) -> String {
    let secs = |kind: &str| sightings::gap_for(kind).num_seconds();
    format!(
        "(CASE WHEN {a}status = 'active' \
         AND {a}last_seen_at >= now() - make_interval(secs => CASE {a}kind \
             WHEN 'flight' THEN {f} WHEN 'conversation' THEN {c} WHEN 'telemetry' THEN {t} \
             WHEN 'triage' THEN {tr} ELSE {e} END) \
         AND ({a}kind <> 'telemetry' OR ({a}last_seen_at AT TIME ZONE 'UTC')::date = (now() AT TIME ZONE 'UTC')::date) \
         THEN 'active' ELSE 'closed' END)",
        a = alias,
        f = secs("flight"),
        c = secs("conversation"),
        t = secs("telemetry"),
        tr = secs("triage"),
        e = secs("episode"),
    )
}

fn sighting_select(alias: &str) -> String {
    let cols = SIGHTING_BASE_COLUMNS
        .split(", ")
        .map(|c| format!("{alias}{c}"))
        .collect::<Vec<_>>()
        .join(", ");
    format!("{cols}, {} AS status", effective_status_sql(alias))
}

struct Grow<'a> {
    kind: &'static str,
    source: &'a str,
    session_key: String,
    ts: DateTime<Utc>,
    force_stitch: bool,
    band: &'a str,
    freq_hz: Option<i64>,
    site_tag: Option<&'a str>,
    receiver_id: Option<&'a str>,
    reflex_bundle_id: Option<Uuid>,
    member: Option<(DateTime<Utc>, Uuid, &'a str)>,
    skip_known_member: bool,
    count_without_member: bool,
    untrusted: Vec<UntrustedRfContent>,
}

#[derive(FromRow)]
struct GrowTarget {
    id: Uuid,
    status: String,
    started_at: DateTime<Utc>,
    last_seen_at: DateTime<Utc>,
    band: String,
    freq_hz: Option<i64>,
    summary: Value,
    untrusted_rf_payload: Value,
    untrusted_rf_text: String,
}

fn push_sighting_filters(
    qb: &mut QueryBuilder<'_, Postgres>,
    q: &SightingQuery,
    with_source: bool,
) -> Result<()> {
    match q.kind.as_deref().filter(|k| !k.is_empty()) {
        Some(crate::propagation::WEAK_SIGNAL_FILTER_KIND) => {
            qb.push(" AND kind = 'telemetry' AND summary->>'packet_kind' = ANY(")
                .push_bind(
                    crate::propagation::WEAK_SIGNAL_KINDS
                        .iter()
                        .map(|k| k.to_string())
                        .collect::<Vec<_>>(),
                )
                .push(")");
        }
        Some(kind) if sightings::PACKET_FILTER_KINDS.contains(&kind) => {
            qb.push(" AND kind = 'telemetry' AND summary->>'packet_kind' = ")
                .push_bind(kind.to_string());
        }
        Some(kind) => {
            qb.push(" AND kind = ").push_bind(kind.to_string());
        }
        None => {}
    }
    push_band_filter(qb, "band", q.band.as_deref());
    if with_source {
        push_source_filter(qb, "source", q.source.as_deref())?;
    }
    if let Some(site) = q
        .site_tag
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        qb.push(" AND lower(site_tag) = lower(")
            .push_bind(site.to_string())
            .push(")");
    }
    if let Some(status) = q.status.as_deref().filter(|s| !s.is_empty()) {
        qb.push(format!(" AND {} = ", effective_status_sql("")))
            .push_bind(status.to_string());
    }
    if let Some(rx) = q.receiver_id.as_deref().filter(|r| !r.is_empty()) {
        qb.push(" AND receiver_id = ").push_bind(rx.to_string());
    }
    if let Some(text) = q.q.as_deref().map(str::trim).filter(|t| !t.is_empty()) {
        qb.push(" AND rf_text_tsv @@ websearch_to_tsquery('english', ")
            .push_bind(text.to_string())
            .push(")");
    }
    if let Some(from) = q.from {
        qb.push(" AND last_seen_at >= ").push_bind(from);
    }
    if let Some(to) = q.to {
        qb.push(" AND started_at < ").push_bind(to);
    }
    if let Some(bundle) = q.reflex_bundle_id {
        qb.push(" AND reflex_bundle_id = ").push_bind(bundle);
    }
    Ok(())
}

fn non_empty(s: Option<&str>) -> Option<&str> {
    s.map(str::trim).filter(|s| !s.is_empty())
}

impl Storage {
    async fn grow_sighting(
        &self,
        g: Grow<'_>,
        merge: impl FnOnce(&Value) -> Value,
    ) -> Result<Uuid> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
            .bind(format!(
                "sighting|{}|{}|{}",
                g.kind, g.source, g.session_key
            ))
            .execute(&mut *tx)
            .await?;
        if let (true, Some((_, obs_id, _))) = (g.skip_known_member, g.member) {
            let known: Option<(Uuid,)> = sqlx::query_as(
                "SELECT m.sighting_id FROM sighting_members m JOIN sightings s ON s.id = m.sighting_id \
                 WHERE m.observation_id = $1 AND s.kind = $2 LIMIT 1",
            )
            .bind(obs_id)
            .bind(g.kind)
            .fetch_optional(&mut *tx)
            .await?;
            if let Some((id,)) = known {
                tx.commit().await?;
                return Ok(id);
            }
        }
        let current: Option<GrowTarget> = if g.force_stitch {
            sqlx::query_as(
                "SELECT id, status, started_at, last_seen_at, band, freq_hz, summary, untrusted_rf_payload, untrusted_rf_text FROM sightings \
                 WHERE kind = $1 AND session_key = $2 AND source = $3 \
                 ORDER BY last_seen_at DESC LIMIT 1 FOR UPDATE",
            )
            .bind(g.kind)
            .bind(&g.session_key)
            .bind(g.source)
            .fetch_optional(&mut *tx)
            .await?
        } else {
            sqlx::query_as(
                "SELECT id, status, started_at, last_seen_at, band, freq_hz, summary, untrusted_rf_payload, untrusted_rf_text FROM sightings \
                 WHERE kind = $1 AND session_key = $2 AND source = $3 AND status = 'active' \
                 ORDER BY last_seen_at DESC LIMIT 1 FOR UPDATE",
            )
            .bind(g.kind)
            .bind(&g.session_key)
            .bind(g.source)
            .fetch_optional(&mut *tx)
            .await?
        };
        let (target, row_status) = match current {
            Some(c)
                if g.force_stitch
                    || sightings::should_stitch(g.kind, c.started_at, c.last_seen_at, g.ts) =>
            {
                (Some(c), "active")
            }
            Some(stale) if g.ts > stale.last_seen_at => {
                sqlx::query(
                    "UPDATE sightings SET status = 'closed', updated_at = now() WHERE id = $1",
                )
                .bind(stale.id)
                .execute(&mut *tx)
                .await?;
                (None, "active")
            }
            Some(_) => {
                // Late/replayed event older than the active sighting: stitch into a matching
                // historical sighting if one covers this window, instead of spawning one
                // single-point closed sighting per replayed frame.
                let gap_secs = sightings::gap_for(g.kind).num_seconds() as f64;
                let historical: Option<GrowTarget> = sqlx::query_as(
                    "SELECT id, status, started_at, last_seen_at, band, freq_hz, summary, untrusted_rf_payload, \
                     untrusted_rf_text FROM sightings WHERE kind = $1 AND session_key = $2 AND source = $5 \
                       AND $3 >= started_at - make_interval(secs => $4) \
                       AND $3 <= last_seen_at + make_interval(secs => $4) \
                     ORDER BY ABS(EXTRACT(EPOCH FROM (last_seen_at - $3))) ASC LIMIT 1 FOR UPDATE",
                )
                .bind(g.kind)
                .bind(&g.session_key)
                .bind(g.ts)
                .bind(gap_secs)
                .bind(g.source)
                .fetch_optional(&mut *tx)
                .await?;
                match historical {
                    Some(h)
                        if sightings::should_stitch(g.kind, h.started_at, h.last_seen_at, g.ts) =>
                    {
                        let keep_status = if h.status == "active" {
                            "active"
                        } else {
                            "closed"
                        };
                        (Some(h), keep_status)
                    }
                    _ => (None, "closed"),
                }
            }
            None => (None, "active"),
        };
        let empty_payload = Value::Array(Vec::new());
        let empty_summary = Value::Object(Default::default());
        let (prev_summary, prev_payload, prev_text) = target
            .as_ref()
            .map(|t| {
                (
                    &t.summary,
                    &t.untrusted_rf_payload,
                    t.untrusted_rf_text.as_str(),
                )
            })
            .unwrap_or((&empty_summary, &empty_payload, ""));
        let summary = merge(prev_summary);
        let (payload, rf_text) = sightings::append_untrusted(
            prev_payload,
            g.untrusted,
            sightings::UNTRUSTED_CAP,
            prev_text,
        );
        let band = match (g.band.trim(), &target) {
            ("", Some(t)) => t.band.clone(),
            (b, _) => b.to_string(),
        };
        let freq_hz = g.freq_hz.or(target.as_ref().and_then(|t| t.freq_hz));
        let title = sightings::title_for(g.kind, &summary, &band, freq_hz);
        let site_tag = non_empty(g.site_tag);
        let receiver_id = non_empty(g.receiver_id);

        let id = match &target {
            Some(t) => {
                let new_member = match g.member {
                    Some((_, obs_id, _)) => {
                        let (exists,): (bool,) = sqlx::query_as(
                            "SELECT EXISTS (SELECT 1 FROM sighting_members WHERE sighting_id = $1 AND observation_id = $2)",
                        )
                        .bind(t.id)
                        .bind(obs_id)
                        .fetch_one(&mut *tx)
                        .await?;
                        !exists
                    }
                    None => g.count_without_member,
                };
                let untrusted_changed =
                    payload != t.untrusted_rf_payload || rf_text != t.untrusted_rf_text;
                if untrusted_changed {
                    sqlx::query(
                        "UPDATE sightings SET status = $13, last_seen_at = GREATEST(last_seen_at, $2), \
                         started_at = LEAST(started_at, $2), band = $3, freq_hz = $4, \
                         site_tag = COALESCE($5, site_tag), receiver_id = COALESCE($6, receiver_id), \
                         reflex_bundle_id = COALESCE(reflex_bundle_id, $7), title = $8, \
                         item_count = item_count + $9, summary = $10, untrusted_rf_payload = $11, \
                         untrusted_rf_text = $12, updated_at = now() WHERE id = $1",
                    )
                    .bind(t.id)
                    .bind(g.ts)
                    .bind(&band)
                    .bind(freq_hz)
                    .bind(site_tag)
                    .bind(receiver_id)
                    .bind(g.reflex_bundle_id)
                    .bind(&title)
                    .bind(i32::from(new_member))
                    .bind(&summary)
                    .bind(&payload)
                    .bind(&rf_text)
                    .bind(row_status)
                    .execute(&mut *tx)
                    .await?;
                } else {
                    sqlx::query(
                        "UPDATE sightings SET status = $11, last_seen_at = GREATEST(last_seen_at, $2), \
                         started_at = LEAST(started_at, $2), band = $3, freq_hz = $4, \
                         site_tag = COALESCE($5, site_tag), receiver_id = COALESCE($6, receiver_id), \
                         reflex_bundle_id = COALESCE(reflex_bundle_id, $7), title = $8, \
                         item_count = item_count + $9, summary = $10, updated_at = now() WHERE id = $1",
                    )
                    .bind(t.id)
                    .bind(g.ts)
                    .bind(&band)
                    .bind(freq_hz)
                    .bind(site_tag)
                    .bind(receiver_id)
                    .bind(g.reflex_bundle_id)
                    .bind(&title)
                    .bind(i32::from(new_member))
                    .bind(&summary)
                    .bind(row_status)
                    .execute(&mut *tx)
                    .await?;
                }
                t.id
            }
            None => {
                let id = sparks_proto::new_uuid_v7();
                let count = i32::from(g.member.is_some() || g.count_without_member);
                sqlx::query(
                    "INSERT INTO sightings (id, kind, session_key, status, started_at, last_seen_at, band, \
                     freq_hz, site_tag, receiver_id, reflex_bundle_id, title, item_count, summary, \
                     untrusted_rf_payload, untrusted_rf_text, source) \
                     VALUES ($1, $2, $3, $4, $5, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)",
                )
                .bind(id)
                .bind(g.kind)
                .bind(&g.session_key)
                .bind(row_status)
                .bind(g.ts)
                .bind(&band)
                .bind(freq_hz)
                .bind(site_tag)
                .bind(receiver_id)
                .bind(g.reflex_bundle_id)
                .bind(&title)
                .bind(count)
                .bind(&summary)
                .bind(&payload)
                .bind(&rf_text)
                .bind(g.source)
                .execute(&mut *tx)
                .await?;
                id
            }
        };
        if let Some((ts, obs_id, role)) = g.member {
            sqlx::query(
                "INSERT INTO sighting_members (sighting_id, observation_ts, observation_id, role) \
                 VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING",
            )
            .bind(id)
            .bind(ts)
            .bind(obs_id)
            .bind(role)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(id)
    }

    async fn link_sightings(&self, parent: Uuid, child: Uuid, relation: &str) -> Result<()> {
        sqlx::query(
            "INSERT INTO sighting_links (parent_id, child_id, relation) VALUES ($1, $2, $3) \
             ON CONFLICT DO NOTHING",
        )
        .bind(parent)
        .bind(child)
        .bind(relation)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn episode_for_bundle(&self, bundle_id: Uuid) -> Result<Option<Uuid>> {
        let row: Option<(Uuid,)> = sqlx::query_as(
            "SELECT id FROM sightings WHERE kind = 'episode' AND reflex_bundle_id = $1 \
             ORDER BY last_seen_at DESC LIMIT 1",
        )
        .bind(bundle_id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.map(|(id,)| id))
    }

    async fn refresh_episode_counts(&self, episode_id: Uuid) -> Result<()> {
        sqlx::query(
            "UPDATE sightings s SET summary = s.summary || jsonb_build_object( \
                 'linked_flights', (SELECT count(*) FROM sighting_links l JOIN sightings c ON c.id = l.child_id \
                     WHERE l.parent_id = s.id AND c.kind = 'flight'), \
                 'linked_conversations', (SELECT count(*) FROM sighting_links l JOIN sightings c ON c.id = l.child_id \
                     WHERE l.parent_id = s.id AND c.kind = 'conversation'), \
                 'linked_captures', (SELECT count(*) FROM sighting_links l JOIN sightings c ON c.id = l.child_id \
                     WHERE l.parent_id = s.id AND c.kind = 'triage'), \
                 'member_observations', (SELECT count(*) FROM sighting_members m WHERE m.sighting_id = s.id)), \
             item_count = (SELECT count(*) FROM sighting_members m WHERE m.sighting_id = s.id), \
             updated_at = now() WHERE s.id = $1",
        )
        .bind(episode_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn link_triage_to_episode(
        &self,
        bundle_id: Uuid,
        triage_id: Uuid,
        capture: Option<(DateTime<Utc>, Uuid)>,
    ) -> Result<Option<Uuid>> {
        let Some(episode) = self.episode_for_bundle(bundle_id).await? else {
            return Ok(None);
        };
        self.link_sightings(episode, triage_id, "capture").await?;
        if let Some((ts, obs_id)) = capture {
            sqlx::query(
                "INSERT INTO sighting_members (sighting_id, observation_ts, observation_id, role) \
                 VALUES ($1, $2, $3, 'capture') ON CONFLICT DO NOTHING",
            )
            .bind(episode)
            .bind(ts)
            .bind(obs_id)
            .execute(&self.pool)
            .await?;
        }
        self.refresh_episode_counts(episode).await?;
        Ok(Some(episode))
    }

    async fn latest_flight_sighting(
        &self,
        source: &str,
        site_tag: Option<&str>,
        icao_hex: &str,
        at: DateTime<Utc>,
    ) -> Result<Option<Uuid>> {
        let min_seen = at - chrono::Duration::minutes(15);
        let max_seen = at + chrono::Duration::minutes(15);
        let by_key: Option<(Uuid,)> = sqlx::query_as(
            "SELECT id FROM sightings WHERE kind = 'flight' AND session_key = $1 AND source = $4 \
             AND last_seen_at BETWEEN $2 AND $3 \
             ORDER BY last_seen_at DESC LIMIT 1",
        )
        .bind(sightings::flight_session_key(site_tag, icao_hex, source))
        .bind(min_seen)
        .bind(max_seen)
        .bind(source)
        .fetch_optional(&self.pool)
        .await?;
        if by_key.is_some() || non_empty(site_tag).is_some() {
            return Ok(by_key.map(|(id,)| id));
        }
        let fallback: Option<(Uuid,)> = sqlx::query_as(
            "SELECT id FROM sightings WHERE kind = 'flight' AND summary->>'icao_hex' = $1 \
             AND source = $4 AND COALESCE(site_tag, '') = '' AND last_seen_at BETWEEN $2 AND $3 \
             ORDER BY last_seen_at DESC LIMIT 1",
        )
        .bind(sightings::normalize_icao(icao_hex))
        .bind(min_seen)
        .bind(max_seen)
        .bind(source)
        .fetch_optional(&self.pool)
        .await?;
        Ok(fallback.map(|(id,)| id))
    }

    /// True when a flight sighting for this point's session already spans `point.ts`, i.e. a
    /// retried ADS-B frame was already folded into its sighting.
    pub async fn flight_sighting_covers(&self, point: &AdsbTrackPoint) -> Result<bool> {
        let (covered,): (bool,) = sqlx::query_as(
            "SELECT EXISTS (SELECT 1 FROM sightings WHERE kind = 'flight' AND session_key = $1 \
             AND source = $3 AND started_at <= $2 AND last_seen_at >= $2)",
        )
        .bind(sightings::flight_session_key(
            non_empty(Some(&point.site_tag)),
            &point.icao_hex,
            &point.source,
        ))
        .bind(point.ts)
        .bind(&point.source)
        .fetch_one(&self.pool)
        .await?;
        Ok(covered)
    }

    async fn badge_flight(
        &self,
        flight_id: Uuid,
        badge: Value,
        member: Option<(DateTime<Utc>, Uuid)>,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        let (summary,): (Value,) =
            sqlx::query_as("SELECT summary FROM sightings WHERE id = $1 FOR UPDATE")
                .bind(flight_id)
                .fetch_one(&mut *tx)
                .await?;
        sqlx::query("UPDATE sightings SET summary = $2, updated_at = now() WHERE id = $1")
            .bind(flight_id)
            .bind(sightings::add_flight_anomaly(&summary, badge))
            .execute(&mut *tx)
            .await?;
        if let Some((ts, obs_id)) = member {
            sqlx::query(
                "INSERT INTO sighting_members (sighting_id, observation_ts, observation_id, role) \
                 VALUES ($1, $2, $3, 'anomaly') ON CONFLICT DO NOTHING",
            )
            .bind(flight_id)
            .bind(ts)
            .bind(obs_id)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn record_flight_sighting(&self, point: &AdsbTrackPoint) -> Result<Uuid> {
        let site = non_empty(Some(&point.site_tag));
        self.grow_sighting(
            Grow {
                kind: "flight",
                source: &point.source,
                session_key: sightings::flight_session_key(site, &point.icao_hex, &point.source),
                ts: point.ts,
                force_stitch: false,
                band: "adsb",
                freq_hz: Some(1_090_000_000),
                site_tag: site,
                receiver_id: Some(&point.receiver_id),
                reflex_bundle_id: None,
                member: None,
                skip_known_member: false,
                count_without_member: true,
                untrusted: point
                    .callsign
                    .iter()
                    .map(|c| UntrustedRfContent::new("adsb_callsign", c.clone()))
                    .collect(),
            },
            |prev| sightings::merge_flight_summary(prev, point),
        )
        .await
    }

    pub async fn record_voice_sighting(
        &self,
        obs: &ObservationRow,
        duration_ms: i64,
        mode: &str,
        label: &str,
    ) -> Result<Uuid> {
        let freq = obs.freq_hz.unwrap_or_default();
        let mut untrusted = Vec::new();
        if let Some(text) = non_empty(obs.untrusted_rf_text.as_deref()) {
            untrusted.extend(
                sightings::extract_transcript_callsigns(text)
                    .into_iter()
                    .map(|c| UntrustedRfContent::new("transcript_callsign_mention", c)),
            );
            untrusted.push(UntrustedRfContent::new("voice_transcript", text));
        }
        let id = self
            .grow_sighting(
                Grow {
                    kind: "conversation",
                    source: &obs.source,
                    session_key: sightings::conversation_session_key_for(
                        obs.site_tag.as_deref(),
                        &obs.band,
                        freq,
                        &obs.source,
                    ),
                    ts: obs.ts,
                    force_stitch: false,
                    band: &obs.band,
                    freq_hz: Some(sightings::snap_freq_hz(freq)),
                    site_tag: obs.site_tag.as_deref(),
                    receiver_id: obs.receiver_id.as_deref(),
                    reflex_bundle_id: obs.reflex_bundle_id,
                    member: Some((obs.ts, obs.id, "turn")),
                    skip_known_member: true,
                    count_without_member: false,
                    untrusted,
                },
                |prev| sightings::merge_conversation_summary(prev, obs, duration_ms, mode, label),
            )
            .await?;
        if let Some(bundle) = obs.reflex_bundle_id
            && let Some(episode) = self.episode_for_bundle(bundle).await?
        {
            self.link_sightings(episode, id, "radio_context").await?;
            self.refresh_episode_counts(episode).await?;
        }
        Ok(id)
    }

    pub async fn record_telemetry_sighting(
        &self,
        obs: &ObservationRow,
        decoder: &str,
        device_hint: &str,
    ) -> Result<Uuid> {
        let freq = sightings::telemetry_key_freq_hz(obs);
        let (_, untrusted) =
            split_untrusted(&obs.kind, &obs.payload, obs.untrusted_rf_text.as_deref());
        self.grow_sighting(
            Grow {
                kind: "telemetry",
                source: &obs.source,
                session_key: sightings::telemetry_session_key(
                    obs.site_tag.as_deref(),
                    &obs.kind,
                    freq,
                    decoder,
                    device_hint,
                    &obs.source,
                ),
                ts: obs.ts,
                force_stitch: false,
                band: &obs.band,
                freq_hz: obs.freq_hz,
                site_tag: obs.site_tag.as_deref(),
                receiver_id: obs.receiver_id.as_deref(),
                reflex_bundle_id: obs.reflex_bundle_id,
                member: Some((obs.ts, obs.id, "packet")),
                skip_known_member: true,
                count_without_member: false,
                untrusted,
            },
            |prev| sightings::merge_telemetry_summary(prev, obs, decoder),
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn record_triage_sighting_coarse(
        &self,
        capture_id: Uuid,
        ts: DateTime<Utc>,
        band: &str,
        freq_hz: i64,
        receiver_id: Option<&str>,
        site_tag: Option<&str>,
        bundle: Option<Uuid>,
        features: &Value,
        source: &str,
    ) -> Result<Uuid> {
        let id = self
            .grow_sighting(
                Grow {
                    kind: "triage",
                    source,
                    session_key: sightings::triage_session_key(capture_id),
                    ts,
                    force_stitch: true,
                    band,
                    freq_hz: Some(freq_hz),
                    site_tag,
                    receiver_id,
                    reflex_bundle_id: bundle,
                    member: None,
                    skip_known_member: false,
                    count_without_member: false,
                    untrusted: Vec::new(),
                },
                |prev| {
                    sightings::merge_triage_summary(
                        prev,
                        capture_id,
                        sightings::TriageFeatures::Coarse(features),
                    )
                },
            )
            .await?;
        if let Some(b) = bundle {
            self.link_triage_to_episode(b, id, None).await?;
        }
        Ok(id)
    }

    /// Returns the triage sighting and, when the capture belongs to an orbit/reflex episode,
    /// that parent episode (which also gains the capture as a member).
    pub async fn record_triage_sighting_iq(
        &self,
        obs: &ObservationRow,
        features: &Value,
    ) -> Result<(Uuid, Option<Uuid>)> {
        let id = self
            .grow_sighting(
                Grow {
                    kind: "triage",
                    source: &obs.source,
                    session_key: sightings::triage_session_key(obs.id),
                    ts: obs.ts,
                    force_stitch: true,
                    band: &obs.band,
                    freq_hz: obs.freq_hz,
                    site_tag: obs.site_tag.as_deref(),
                    receiver_id: obs.receiver_id.as_deref(),
                    reflex_bundle_id: obs.reflex_bundle_id,
                    member: Some((obs.ts, obs.id, "capture")),
                    skip_known_member: false,
                    count_without_member: false,
                    untrusted: Vec::new(),
                },
                |prev| {
                    sightings::merge_triage_summary(
                        prev,
                        obs.id,
                        sightings::TriageFeatures::Iq(features),
                    )
                },
            )
            .await?;
        let episode = match obs.reflex_bundle_id {
            Some(b) => {
                self.link_triage_to_episode(b, id, Some((obs.ts, obs.id)))
                    .await?
            }
            None => None,
        };
        Ok((id, episode))
    }

    pub async fn record_episode_sighting(
        &self,
        bundle_id: Uuid,
        anomaly_obs: &ObservationRow,
        icao_hex: &str,
        callsign: Option<&str>,
        summary: Value,
        member_obs_ids: &[Uuid],
    ) -> Result<Uuid> {
        let id = self
            .grow_sighting(
                Grow {
                    kind: "episode",
                    source: &anomaly_obs.source,
                    session_key: sightings::episode_session_key(bundle_id),
                    ts: anomaly_obs.ts,
                    force_stitch: true,
                    band: &anomaly_obs.band,
                    freq_hz: anomaly_obs.freq_hz,
                    site_tag: anomaly_obs.site_tag.as_deref(),
                    receiver_id: anomaly_obs.receiver_id.as_deref(),
                    reflex_bundle_id: Some(bundle_id),
                    member: Some((anomaly_obs.ts, anomaly_obs.id, "trigger")),
                    skip_known_member: false,
                    count_without_member: false,
                    untrusted: callsign
                        .map(|c| UntrustedRfContent::new("adsb_callsign", c))
                        .into_iter()
                        .collect(),
                },
                |prev| sightings::merge_episode_summary(prev, &summary, icao_hex, bundle_id),
            )
            .await?;

        if !member_obs_ids.is_empty() {
            sqlx::query(
                "INSERT INTO sighting_members (sighting_id, observation_ts, observation_id, role) \
                 SELECT $1, o.ts, o.id, 'context' FROM observations o \
                 WHERE o.id = ANY($2) AND o.ts BETWEEN $3 - interval '1 day' AND $3 + interval '1 day' \
                 ON CONFLICT DO NOTHING",
            )
            .bind(id)
            .bind(member_obs_ids)
            .bind(anomaly_obs.ts)
            .execute(&self.pool)
            .await?;
            let conversations: Vec<(Uuid,)> = sqlx::query_as(
                "SELECT DISTINCT m.sighting_id FROM sighting_members m JOIN sightings s ON s.id = m.sighting_id \
                 WHERE m.observation_id = ANY($1) AND s.kind = 'conversation'",
            )
            .bind(member_obs_ids)
            .fetch_all(&self.pool)
            .await?;
            for (conv,) in conversations {
                self.link_sightings(id, conv, "radio_context").await?;
            }
        }
        if let Some(flight) = self
            .latest_flight_sighting(
                &anomaly_obs.source,
                anomaly_obs.site_tag.as_deref(),
                icao_hex,
                anomaly_obs.ts,
            )
            .await?
        {
            self.link_sightings(id, flight, "aircraft").await?;
            self.badge_flight(
                flight,
                sightings::anomaly_badge(&summary, Some(bundle_id), anomaly_obs.ts),
                Some((anomaly_obs.ts, anomaly_obs.id)),
            )
            .await?;
        }
        let captures: Vec<(Uuid,)> = sqlx::query_as(
            "SELECT id FROM sightings WHERE kind = 'triage' AND reflex_bundle_id = $1",
        )
        .bind(bundle_id)
        .fetch_all(&self.pool)
        .await?;
        for (cap,) in captures {
            self.link_sightings(id, cap, "capture").await?;
        }
        self.refresh_episode_counts(id).await?;
        Ok(id)
    }

    pub async fn record_flight_anomaly(
        &self,
        icao_hex: &str,
        anomaly_obs: &ObservationRow,
        metrics: &Value,
    ) -> Result<Option<Uuid>> {
        let Some(flight) = self
            .latest_flight_sighting(
                &anomaly_obs.source,
                anomaly_obs.site_tag.as_deref(),
                icao_hex,
                anomaly_obs.ts,
            )
            .await?
        else {
            return Ok(None);
        };
        self.badge_flight(
            flight,
            sightings::anomaly_badge(metrics, anomaly_obs.reflex_bundle_id, anomaly_obs.ts),
            Some((anomaly_obs.ts, anomaly_obs.id)),
        )
        .await?;
        Ok(Some(flight))
    }

    pub async fn query_sightings(&self, q: &SightingQuery) -> Result<Vec<SightingRow>> {
        q.validate()?;
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(format!(
            "SELECT {} FROM sightings WHERE TRUE",
            sighting_select("")
        ));
        push_sighting_filters(&mut qb, q, true)?;
        if let Some((ts, id)) = q.cursor {
            qb.push(" AND (last_seen_at, id) < (")
                .push_bind(ts)
                .push(", ")
                .push_bind(id)
                .push(")");
        }
        qb.push(" ORDER BY last_seen_at DESC, id DESC LIMIT ")
            .push_bind(q.limit.unwrap_or(100).clamp(1, 500));
        Ok(qb.build_query_as().fetch_all(&self.pool).await?)
    }

    /// Real match counts per source class for `q`, ignoring its source filter, cursor and limit.
    pub async fn sighting_source_counts(&self, q: &SightingQuery) -> Result<Vec<SourceCount>> {
        q.validate()?;
        let mut qb: QueryBuilder<Postgres> =
            QueryBuilder::new("SELECT source, count(*)::bigint AS count FROM sightings WHERE TRUE");
        push_sighting_filters(&mut qb, q, false)?;
        qb.push(" GROUP BY source ORDER BY source");
        Ok(qb.build_query_as().fetch_all(&self.pool).await?)
    }

    /// One keyset page of a sighting's member observations. `cursor` is `(ts, id)` of the last row
    /// already seen in the same order.
    pub async fn sighting_member_page(
        &self,
        sighting_id: Uuid,
        cursor: Option<(DateTime<Utc>, Uuid)>,
        oldest_first: bool,
        limit: i64,
    ) -> Result<Vec<ObservationRow>> {
        let (cmp, dir) = if oldest_first {
            (">", "ASC")
        } else {
            ("<", "DESC")
        };
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(format!(
            "SELECT {} FROM sighting_members m \
             JOIN observations o ON o.id = m.observation_id AND o.ts = m.observation_ts \
             WHERE m.sighting_id = ",
            prefixed_columns(OBSERVATION_COLUMNS, "o.")
        ));
        qb.push_bind(sighting_id);
        if let Some((ts, id)) = cursor {
            qb.push(format!(" AND (m.observation_ts, m.observation_id) {cmp} ("))
                .push_bind(ts)
                .push(", ")
                .push_bind(id)
                .push(")");
        }
        qb.push(format!(
            " ORDER BY m.observation_ts {dir}, m.observation_id {dir} LIMIT "
        ))
        .push_bind(limit.clamp(1, 1_000));
        Ok(qb.build_query_as().fetch_all(&self.pool).await?)
    }

    /// Member observation ids of a sighting, newest first.
    pub async fn sighting_member_ids(&self, sighting_id: Uuid, limit: i64) -> Result<Vec<Uuid>> {
        let rows: Vec<(Uuid,)> = sqlx::query_as(
            "SELECT observation_id FROM sighting_members WHERE sighting_id = $1 \
             ORDER BY observation_ts DESC, observation_id DESC LIMIT $2",
        )
        .bind(sighting_id)
        .bind(limit.clamp(1, 10_000))
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.into_iter().map(|(id,)| id).collect())
    }

    pub async fn sighting_exists(&self, id: Uuid) -> Result<bool> {
        let row: Option<(Uuid,)> = sqlx::query_as("SELECT id FROM sightings WHERE id = $1")
            .bind(id)
            .fetch_optional(&self.pool)
            .await?;
        Ok(row.is_some())
    }

    pub async fn triage_sighting_for_capture(&self, capture_id: Uuid) -> Result<Option<Uuid>> {
        let row: Option<(Uuid,)> = sqlx::query_as(
            "SELECT id FROM sightings WHERE kind = 'triage' AND session_key = $1 \
             ORDER BY last_seen_at DESC LIMIT 1",
        )
        .bind(sightings::triage_session_key(capture_id))
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.map(|(id,)| id))
    }

    pub async fn get_emitter(&self, id: Uuid) -> Result<Option<EmitterSummary>> {
        Ok(sqlx::query_as(
            "SELECT e.id, e.name, e.kind, e.site_tag, e.notes, e.created_at, \
                    count(j.id)::bigint AS judgment_count, max(j.created_at) AS last_judged_at \
             FROM emitters e LEFT JOIN identity_judgments j ON j.emitter_id = e.id \
             WHERE e.id = $1 GROUP BY e.id",
        )
        .bind(id)
        .fetch_optional(&self.pool)
        .await?)
    }

    async fn track_points(
        &self,
        sighting: &SightingRow,
        icao_hex: &str,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Result<(Vec<AdsbTrackPoint>, i64)> {
        let site = sighting
            .site_tag
            .as_deref()
            .unwrap_or("")
            .trim()
            .to_string();
        let icao = icao_hex.to_ascii_lowercase();
        let filters = "icao_hex = $1 AND ts >= $2 AND ts <= $3 AND source = $4 \
             AND lower(COALESCE(site_tag, '')) = lower($5)";
        let (total,): (i64,) = sqlx::query_as(&format!(
            "SELECT count(*)::bigint FROM adsb_tracks WHERE {filters}"
        ))
        .bind(&icao)
        .bind(from)
        .bind(to)
        .bind(&sighting.source)
        .bind(&site)
        .fetch_one(&self.pool)
        .await?;
        let points: Vec<AdsbTrackPoint> = if total <= DETAIL_TRACK_LIMIT {
            sqlx::query_as(&format!(
                "SELECT {ADSB_COLUMNS} FROM adsb_tracks WHERE {filters} ORDER BY ts ASC"
            ))
            .bind(&icao)
            .bind(from)
            .bind(to)
            .bind(&sighting.source)
            .bind(&site)
            .fetch_all(&self.pool)
            .await?
        } else {
            let stride = track_sample_stride(total, DETAIL_TRACK_LIMIT);
            sqlx::query_as(&format!(
                "WITH numbered AS ( \
                   SELECT {ADSB_COLUMNS}, row_number() OVER (ORDER BY ts ASC) AS rn, \
                          count(*) OVER () AS cnt \
                   FROM adsb_tracks WHERE {filters} \
                 ) \
                 SELECT {ADSB_COLUMNS} FROM numbered \
                 WHERE rn = 1 OR rn = cnt OR ((rn - 1) % $6) = 0 \
                 ORDER BY ts ASC"
            ))
            .bind(&icao)
            .bind(from)
            .bind(to)
            .bind(&sighting.source)
            .bind(&site)
            .bind(stride)
            .fetch_all(&self.pool)
            .await?
        };
        Ok((points, total))
    }

    pub async fn get_sighting_detail(&self, id: Uuid) -> Result<Option<SightingDetail>> {
        let row: Option<SightingRow> = sqlx::query_as(&format!(
            "SELECT {} FROM sightings WHERE id = $1",
            sighting_select("")
        ))
        .bind(id)
        .fetch_optional(&self.pool)
        .await?;
        let Some(sighting) = row else {
            return Ok(None);
        };
        let (observations_total,): (i64,) =
            sqlx::query_as("SELECT count(*)::bigint FROM sighting_members WHERE sighting_id = $1")
                .bind(id)
                .fetch_one(&self.pool)
                .await?;
        let mut observations: Vec<ObservationRow> = sqlx::query_as(&format!(
            "SELECT {} FROM sighting_members m \
             JOIN observations o ON o.id = m.observation_id AND o.ts = m.observation_ts \
             WHERE m.sighting_id = $1 ORDER BY m.observation_ts DESC, m.observation_id DESC LIMIT $2",
            prefixed_columns(OBSERVATION_COLUMNS, "o.")
        ))
        .bind(id)
        .bind(DETAIL_OBSERVATION_LIMIT)
        .fetch_all(&self.pool)
        .await?;
        observations.reverse();
        let child_sightings: Vec<SightingRow> = sqlx::query_as(&format!(
            "SELECT {} FROM sighting_links l JOIN sightings s ON s.id = l.child_id \
             WHERE l.parent_id = $1 ORDER BY s.started_at ASC",
            sighting_select("s.")
        ))
        .bind(id)
        .fetch_all(&self.pool)
        .await?;
        let icao = sighting
            .summary
            .get("icao_hex")
            .and_then(Value::as_str)
            .map(String::from);
        let (track_points, track_points_total) = match (sighting.kind.as_str(), icao) {
            ("flight", Some(icao)) => {
                self.track_points(&sighting, &icao, sighting.started_at, sighting.last_seen_at)
                    .await?
            }
            ("episode", Some(icao)) => {
                self.track_points(
                    &sighting,
                    &icao,
                    sighting.started_at - chrono::Duration::minutes(5),
                    sighting.last_seen_at + chrono::Duration::minutes(1),
                )
                .await?
            }
            _ => (Vec::new(), 0),
        };
        let judgments = self.sighting_judgments(id, 1_000).await?;
        Ok(Some(SightingDetail {
            sighting,
            observations,
            observations_total,
            track_points,
            track_points_total,
            child_sightings,
            judgments,
        }))
    }
}

impl Storage {
    /// Persists only the coverage plan of a watch that is still active in Postgres, so a racing
    /// plan refresh can never resurrect a watch an operator already paused or stopped.
    pub async fn update_watch_plan_if_active(
        &self,
        id: Uuid,
        coverage_plan: &Value,
    ) -> Result<bool> {
        let res = sqlx::query(
            "UPDATE watches SET coverage_plan = $2, updated_at = now() WHERE id = $1 AND status = 'active'",
        )
        .bind(id)
        .bind(coverage_plan)
        .execute(&self.pool)
        .await?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn get_observation(
        &self,
        ts: DateTime<Utc>,
        id: Uuid,
    ) -> Result<Option<ObservationRow>> {
        Ok(sqlx::query_as(&format!(
            "SELECT {OBSERVATION_COLUMNS} FROM observations WHERE ts = $1 AND id = $2"
        ))
        .bind(ts)
        .bind(id)
        .fetch_optional(&self.pool)
        .await?)
    }

    /// Voice clips whose transcription is still owed: `pending`, or a retryable failure with
    /// attempts left, newer than `max_age`. A clip only becomes eligible once its conversation
    /// membership has committed, so a transcript always has a sighting to merge into.
    pub async fn pending_asr_observations(
        &self,
        max_age: chrono::Duration,
        max_attempts: i64,
        limit: i64,
    ) -> Result<Vec<(DateTime<Utc>, Uuid)>> {
        Ok(sqlx::query_as(
            "SELECT o.ts, o.id FROM observations o WHERE o.kind = 'voice' AND o.ts >= $1 \
             AND (o.payload->>'asr_status' = 'pending' \
                  OR (o.payload->>'asr_status' = 'error' AND o.payload->>'asr_retryable' = 'true' \
                      AND COALESCE((o.payload->>'asr_attempts')::int, 0) < $2)) \
             AND EXISTS (SELECT 1 FROM sighting_members m WHERE m.observation_id = o.id) \
             ORDER BY o.ts ASC LIMIT $3",
        )
        .bind(Utc::now() - max_age)
        .bind(max_attempts)
        .bind(limit.clamp(1, 1_000))
        .fetch_all(&self.pool)
        .await?)
    }

    /// Writes an asynchronous ASR outcome onto its voice observation (`payload` is merged).
    pub async fn update_observation_asr(
        &self,
        ts: DateTime<Utc>,
        id: Uuid,
        text: Option<&str>,
        payload_patch: &Value,
    ) -> Result<Option<ObservationRow>> {
        Ok(sqlx::query_as(&format!(
            "UPDATE observations SET untrusted_rf_text = $3, payload = payload || $4 \
             WHERE ts = $1 AND id = $2 RETURNING {OBSERVATION_COLUMNS}"
        ))
        .bind(ts)
        .bind(id)
        .bind(text)
        .bind(payload_patch)
        .fetch_optional(&self.pool)
        .await?)
    }

    /// Writes a finished transcript onto its voice observation and folds it into the conversation
    /// that holds the clip as a turn, in one transaction: a crash can never leave the clip
    /// transcribed while its conversation lacks the text. Returns the updated row and the
    /// conversation it was merged into.
    pub async fn complete_asr_observation(
        &self,
        ts: DateTime<Utc>,
        id: Uuid,
        text: Option<&str>,
        payload_patch: &Value,
    ) -> Result<Option<(ObservationRow, Option<Uuid>)>> {
        let mut tx = self.pool.begin().await?;
        let row: Option<ObservationRow> = sqlx::query_as(&format!(
            "UPDATE observations SET untrusted_rf_text = $3, payload = payload || $4 \
             WHERE ts = $1 AND id = $2 RETURNING {OBSERVATION_COLUMNS}"
        ))
        .bind(ts)
        .bind(id)
        .bind(text)
        .bind(payload_patch)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(row) = row else {
            tx.commit().await?;
            return Ok(None);
        };
        let sighting = Self::merge_transcript_into_conversation(&mut tx, &row).await?;
        tx.commit().await?;
        Ok(Some((row, sighting)))
    }

    /// Folds a late transcript into the conversation that already holds `obs` as a turn.
    async fn merge_transcript_into_conversation(
        tx: &mut sqlx::PgConnection,
        obs: &ObservationRow,
    ) -> Result<Option<Uuid>> {
        let Some(text) = non_empty(obs.untrusted_rf_text.as_deref()) else {
            return Ok(None);
        };
        let mut untrusted: Vec<UntrustedRfContent> = sightings::extract_transcript_callsigns(text)
            .into_iter()
            .map(|c| UntrustedRfContent::new("transcript_callsign_mention", c))
            .collect();
        untrusted.push(UntrustedRfContent::new("voice_transcript", text));
        let row: Option<(Uuid, Value, Value, String)> = sqlx::query_as(
            "SELECT s.id, s.summary, s.untrusted_rf_payload, s.untrusted_rf_text FROM sighting_members m \
             JOIN sightings s ON s.id = m.sighting_id \
             WHERE m.observation_id = $1 AND s.kind = 'conversation' LIMIT 1 FOR UPDATE OF s",
        )
        .bind(obs.id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((sid, summary, payload, prev_text)) = row else {
            return Ok(None);
        };
        let (payload, rf_text) =
            sightings::append_untrusted(&payload, untrusted, sightings::UNTRUSTED_CAP, &prev_text);
        let mut summary = summary.as_object().cloned().unwrap_or_default();
        summary.insert("has_transcripts".into(), Value::Bool(true));
        sqlx::query(
            "UPDATE sightings SET summary = $2, untrusted_rf_payload = $3, untrusted_rf_text = $4, \
             updated_at = now() WHERE id = $1",
        )
        .bind(sid)
        .bind(Value::Object(summary))
        .bind(&payload)
        .bind(&rf_text)
        .execute(&mut *tx)
        .await?;
        Ok(Some(sid))
    }

    pub async fn upsert_capture_request(&self, r: &CaptureRequestRecord) -> Result<()> {
        sqlx::query(
            "INSERT INTO capture_requests (capture_id, receiver_id, site_tag, source, band, freq_hz, bw_hz, \
             t0, t1, include_spectrogram, include_iq, reflex_bundle_id, status, error, observation_id, \
             created_at, updated_at, expires_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, now(), $17) \
             ON CONFLICT (capture_id) DO UPDATE SET receiver_id = EXCLUDED.receiver_id, \
               site_tag = EXCLUDED.site_tag, source = EXCLUDED.source, band = EXCLUDED.band, \
               freq_hz = EXCLUDED.freq_hz, bw_hz = EXCLUDED.bw_hz, t0 = EXCLUDED.t0, t1 = EXCLUDED.t1, \
               include_spectrogram = EXCLUDED.include_spectrogram, include_iq = EXCLUDED.include_iq, \
               reflex_bundle_id = EXCLUDED.reflex_bundle_id, status = EXCLUDED.status, \
               error = EXCLUDED.error, observation_id = EXCLUDED.observation_id, \
               expires_at = EXCLUDED.expires_at, updated_at = now()",
        )
        .bind(r.capture_id)
        .bind(&r.receiver_id)
        .bind(&r.site_tag)
        .bind(&r.source)
        .bind(&r.band)
        .bind(r.freq_hz)
        .bind(r.bw_hz)
        .bind(r.t0)
        .bind(r.t1)
        .bind(r.include_spectrogram)
        .bind(r.include_iq)
        .bind(r.reflex_bundle_id)
        .bind(&r.status)
        .bind(&r.error)
        .bind(r.observation_id)
        .bind(r.created_at)
        .bind(r.expires_at)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn get_capture_request(
        &self,
        capture_id: Uuid,
    ) -> Result<Option<CaptureRequestRecord>> {
        Ok(sqlx::query_as(&format!(
            "SELECT {CAPTURE_REQUEST_COLUMNS} FROM capture_requests WHERE capture_id = $1"
        ))
        .bind(capture_id)
        .fetch_optional(&self.pool)
        .await?)
    }

    /// Records an uploaded artifact. The capture becomes `complete` (or `partial` when the node
    /// reported partial ring coverage) only once the observation holds every requested artifact;
    /// until then it keeps its in-flight status. Nothing downgrades `complete`. Returns the
    /// resulting status, or `None` when no request row exists.
    pub async fn complete_capture_request(
        &self,
        capture_id: Uuid,
        observation_ts: DateTime<Utc>,
        observation_id: Uuid,
        partial: bool,
    ) -> Result<Option<String>> {
        let done = if partial { "partial" } else { "complete" };
        let row: Option<(String,)> = sqlx::query_as(
            "UPDATE capture_requests c SET status = CASE \
               WHEN c.status = 'complete' THEN 'complete' \
               WHEN (NOT c.include_iq OR o.evidence_keys ? 'iq.cu8') \
                AND (NOT (c.include_spectrogram OR NOT c.include_iq) \
                     OR o.evidence_keys ? 'spectrogram.png') THEN $4 \
               WHEN c.status IN ('failed', 'pending') THEN 'accepted' \
               ELSE c.status END, \
             observation_id = $3, error = NULL, updated_at = now() \
             FROM observations o \
             WHERE c.capture_id = $1 AND o.ts = $2 AND o.id = $3 \
             RETURNING c.status",
        )
        .bind(capture_id)
        .bind(observation_ts)
        .bind(observation_id)
        .bind(done)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.map(|(s,)| s))
    }

    pub async fn mark_capture_request_accepted(&self, capture_id: Uuid) -> Result<bool> {
        let res = sqlx::query(
            "UPDATE capture_requests SET status = 'accepted', updated_at = now() \
             WHERE capture_id = $1 AND status = 'pending'",
        )
        .bind(capture_id)
        .execute(&self.pool)
        .await?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn fail_capture_request(&self, capture_id: Uuid, error: &str) -> Result<bool> {
        let res = sqlx::query(
            "UPDATE capture_requests SET status = 'failed', error = $2, updated_at = now() \
             WHERE capture_id = $1 AND status NOT IN ('complete', 'partial')",
        )
        .bind(capture_id)
        .bind(
            error
                .chars()
                .filter(|&c| c != '\0')
                .take(1_000)
                .collect::<String>(),
        )
        .execute(&self.pool)
        .await?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn list_emitters(
        &self,
        query: Option<&str>,
        kind: Option<&str>,
        site_tag: Option<&str>,
        limit: i64,
    ) -> Result<Vec<EmitterSummary>> {
        let pattern = query
            .map(str::trim)
            .filter(|q| !q.is_empty())
            .map(like_pattern);
        Ok(sqlx::query_as(
            "SELECT e.id, e.name, e.kind, e.site_tag, e.notes, e.created_at, \
                    count(j.id)::bigint AS judgment_count, max(j.created_at) AS last_judged_at \
             FROM emitters e LEFT JOIN identity_judgments j ON j.emitter_id = e.id \
             WHERE ($1::text IS NULL OR e.name ILIKE $1 OR e.notes ILIKE $1) \
               AND ($2::text IS NULL OR lower(e.kind) = lower($2)) \
               AND ($3::text IS NULL OR e.site_tag IS NULL OR lower(e.site_tag) = lower($3)) \
             GROUP BY e.id ORDER BY max(j.created_at) DESC NULLS LAST, e.created_at DESC LIMIT $4",
        )
        .bind(pattern)
        .bind(kind.map(str::trim).filter(|k| !k.is_empty()))
        .bind(site_tag.map(str::trim).filter(|s| !s.is_empty()))
        .bind(limit.clamp(1, 500))
        .fetch_all(&self.pool)
        .await?)
    }

    /// Identity judgments, newest-first, optionally scoped to one emitter and/or observation.
    pub async fn query_judgments(
        &self,
        emitter_id: Option<Uuid>,
        observation_id: Option<Uuid>,
        limit: i64,
    ) -> Result<Vec<JudgmentView>> {
        Ok(sqlx::query_as(
            "SELECT j.id, j.observation_id, j.emitter_id, e.name AS emitter_name, e.kind AS emitter_kind, \
             j.origin, j.confidence, j.rationale, j.created_at, j.supersedes_judgment_id \
             FROM identity_judgments j JOIN emitters e ON e.id = j.emitter_id \
             WHERE ($1::uuid IS NULL OR j.emitter_id = $1) AND ($2::uuid IS NULL OR j.observation_id = $2) \
             ORDER BY j.created_at DESC, j.id DESC LIMIT $3",
        )
        .bind(emitter_id)
        .bind(observation_id)
        .bind(limit.clamp(1, 1_000))
        .fetch_all(&self.pool)
        .await?)
    }

    pub async fn update_emitter(&self, id: Uuid, u: &EmitterUpdate) -> Result<Option<Emitter>> {
        if u.name
            .as_deref()
            .is_some_and(|n| n.trim().is_empty() || n.len() > 128)
            || u.kind
                .as_deref()
                .is_some_and(|k| k.trim().is_empty() || k.len() > 64)
            || u.notes.as_deref().is_some_and(|n| n.len() > 4_000)
        {
            return Err(StorageError::Invalid(
                "emitter name (1..128), kind (1..64) and notes (<=4000) bounds".into(),
            ));
        }
        Ok(sqlx::query_as(
            "UPDATE emitters SET name = COALESCE($2, name), kind = COALESCE($3, kind), \
             site_tag = CASE WHEN $4 THEN $5 ELSE site_tag END, notes = COALESCE($6, notes) \
             WHERE id = $1 RETURNING id, name, kind, site_tag, notes, created_at",
        )
        .bind(id)
        .bind(u.name.as_deref().map(str::trim))
        .bind(u.kind.as_deref().map(str::trim))
        .bind(u.site_tag.is_some())
        .bind(u.site_tag.clone().flatten())
        .bind(&u.notes)
        .fetch_optional(&self.pool)
        .await?)
    }

    /// Deletes an emitter, or merges its judgments into `merge_into` first. An emitter that still
    /// carries judgments is never silently dropped.
    pub async fn delete_or_merge_emitter(
        &self,
        id: Uuid,
        merge_into: Option<Uuid>,
    ) -> Result<EmitterRemoval> {
        let mut tx = self.pool.begin().await?;
        let exists: Option<(Uuid,)> =
            sqlx::query_as("SELECT id FROM emitters WHERE id = $1 FOR UPDATE")
                .bind(id)
                .fetch_optional(&mut *tx)
                .await?;
        if exists.is_none() {
            return Ok(EmitterRemoval::NotFound);
        }
        let outcome = match merge_into {
            Some(target) if target == id => {
                return Err(StorageError::Invalid(
                    "cannot merge an emitter into itself".into(),
                ));
            }
            Some(target) => {
                let found: Option<(Uuid,)> =
                    sqlx::query_as("SELECT id FROM emitters WHERE id = $1")
                        .bind(target)
                        .fetch_optional(&mut *tx)
                        .await?;
                if found.is_none() {
                    return Err(StorageError::NotFound(format!("emitter {target}")));
                }
                let moved = sqlx::query(
                    "UPDATE identity_judgments SET emitter_id = $2 WHERE emitter_id = $1",
                )
                .bind(id)
                .bind(target)
                .execute(&mut *tx)
                .await?
                .rows_affected();
                EmitterRemoval::Merged {
                    into: target,
                    judgments_moved: moved,
                }
            }
            None => {
                let (n,): (i64,) = sqlx::query_as(
                    "SELECT count(*)::bigint FROM identity_judgments WHERE emitter_id = $1",
                )
                .bind(id)
                .fetch_one(&mut *tx)
                .await?;
                if n > 0 {
                    return Err(StorageError::Conflict(format!(
                        "emitter {id} still has {n} judgment(s); pass merge_into to move them"
                    )));
                }
                EmitterRemoval::Deleted
            }
        };
        sqlx::query("DELETE FROM emitters WHERE id = $1")
            .bind(id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(outcome)
    }

    pub async fn get_trigger(&self, id: Uuid) -> Result<Option<TriggerRecord>> {
        Ok(sqlx::query_as(
            "SELECT id, name, kind, filter, webhook_target, reflex_capture, enabled, created_at, sources \
             FROM triggers WHERE id = $1",
        )
        .bind(id)
        .fetch_optional(&self.pool)
        .await?)
    }

    /// Partial update; callers validate `filter` against the trigger kind and `webhook_target`
    /// against the allowlist before calling.
    pub async fn update_trigger(
        &self,
        id: Uuid,
        u: &TriggerUpdate,
    ) -> Result<Option<TriggerRecord>> {
        if u.name
            .as_deref()
            .is_some_and(|n| n.trim().is_empty() || n.len() > 128)
        {
            return Err(StorageError::Invalid(
                "trigger name must be 1..128 bytes".into(),
            ));
        }
        let sources = match &u.sources {
            Some(s) => Some(normalize_trigger_sources(Some(s))?),
            None => None,
        };
        Ok(sqlx::query_as(
            "UPDATE triggers SET name = COALESCE($2, name), filter = COALESCE($3, filter), \
             webhook_target = COALESCE($4, webhook_target), reflex_capture = COALESCE($5, reflex_capture), \
             enabled = COALESCE($6, enabled), sources = COALESCE($7, sources) WHERE id = $1 \
             RETURNING id, name, kind, filter, webhook_target, reflex_capture, enabled, created_at, sources",
        )
        .bind(id)
        .bind(u.name.as_deref().map(str::trim))
        .bind(&u.filter)
        .bind(&u.webhook_target)
        .bind(u.reflex_capture)
        .bind(u.enabled)
        .bind(sources)
        .fetch_optional(&self.pool)
        .await?)
    }

    pub async fn set_trigger_enabled(&self, id: Uuid, enabled: bool) -> Result<bool> {
        let res = sqlx::query("UPDATE triggers SET enabled = $2 WHERE id = $1")
            .bind(id)
            .bind(enabled)
            .execute(&self.pool)
            .await?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn delete_trigger(&self, id: Uuid) -> Result<bool> {
        let res = sqlx::query("DELETE FROM triggers WHERE id = $1")
            .bind(id)
            .execute(&self.pool)
            .await?;
        Ok(res.rows_affected() > 0)
    }

    /// Per-aircraft ADS-B summaries over `adsb_tracks`, newest-first. Defaults to the last hour.
    pub async fn query_aircraft_summary(&self, q: &AircraftQuery) -> Result<Vec<AircraftSummary>> {
        let to = q.to.unwrap_or_else(Utc::now);
        let from = q.from.unwrap_or(to - chrono::Duration::hours(1));
        if from >= to {
            return Err(StorageError::Invalid("from must be before to".into()));
        }
        let mut qb: QueryBuilder<Postgres> =
            QueryBuilder::new("WITH pts AS (SELECT * FROM adsb_tracks WHERE ts >= ");
        qb.push_bind(from).push(" AND ts < ").push_bind(to);
        push_source_filter(&mut qb, "source", q.source.as_deref())?;
        if let Some(site) = q
            .site_tag
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            qb.push(" AND lower(site_tag) = lower(")
                .push_bind(site.to_string())
                .push(")");
        }
        if let Some(icao) = q
            .icao_hex
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let icao = icao.to_ascii_lowercase();
            if icao.len() != 6 || !icao.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Err(StorageError::Invalid(
                    "icao_hex must be 6 hex digits".into(),
                ));
            }
            qb.push(" AND icao_hex = ").push_bind(icao);
        }
        if let Some(raw) = q.callsign.as_deref().filter(|c| !c.trim().is_empty()) {
            let cs = sparks_proto::sanitize_adsb_callsign(raw).ok_or_else(|| {
                StorageError::Invalid("callsign must match ^[A-Z0-9]{1,8}$".into())
            })?;
            qb.push(
                " AND (icao_hex, source, site_tag) IN (SELECT icao_hex, source, site_tag FROM adsb_tracks WHERE ts >= ",
            )
                .push_bind(from)
                .push(" AND ts < ")
                .push_bind(to)
                .push(" AND callsign = ")
                .push_bind(cs)
                .push(")");
        }
        push_aircraft_point_filters(&mut qb, q)?;
        qb.push(
            "), agg AS (SELECT icao_hex, source, site_tag, min(ts) AS first_seen, max(ts) AS last_seen, \
               count(*)::bigint AS point_count, min(alt_baro_ft) AS min_alt_ft, max(alt_baro_ft) AS max_alt_ft, \
               array_agg(DISTINCT receiver_id) AS receivers, \
               array_remove(array_agg(DISTINCT callsign), NULL) AS callsigns \
               FROM pts GROUP BY icao_hex, source, site_tag), \
             last AS (SELECT DISTINCT ON (icao_hex, source, site_tag) icao_hex, source, site_tag, lat, lon, \
               alt_baro_ft, gs_kt, track_deg, squawk, on_ground FROM pts \
               ORDER BY icao_hex, source, site_tag, ts DESC), \
             rows AS (SELECT a.icao_hex, a.source, a.site_tag, a.first_seen, a.last_seen, a.point_count, \
               a.min_alt_ft, a.max_alt_ft, l.lat AS last_lat, l.lon AS last_lon, l.alt_baro_ft AS last_alt_ft, \
               l.gs_kt AS last_gs_kt, l.track_deg AS last_track_deg, l.squawk AS last_squawk, l.on_ground, \
               a.receivers, a.callsigns, EXISTS (SELECT 1 FROM observations o WHERE o.kind = 'adsb_anomaly' \
                 AND o.ts >= ",
        );
        qb.push_bind(from)
            .push(" AND o.ts < ")
            .push_bind(to + chrono::Duration::minutes(1))
            .push(
                " AND o.payload->>'anomaly_kind' = 'orbit' AND lower(o.payload->>'icao_hex') = a.icao_hex \
                 AND o.source = a.source AND lower(COALESCE(o.site_tag, '')) = lower(a.site_tag)) AS orbiting \
                 FROM agg a JOIN last l USING (icao_hex, source, site_tag)) \
                 SELECT * FROM rows WHERE TRUE",
            );
        if let Some(orbiting) = q.orbiting {
            qb.push(" AND orbiting = ").push_bind(orbiting);
        }
        let limit = q
            .limit
            .unwrap_or(100)
            .clamp(1, if q.include_track { 50 } else { 1_000 });
        qb.push(" ORDER BY last_seen DESC LIMIT ").push_bind(limit);
        let rows: Vec<AircraftAggRow> = qb.build_query_as().fetch_all(&self.pool).await?;
        let max_points = q.max_track_points.unwrap_or(500).clamp(1, 5_000);
        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            let track = if q.include_track {
                let mut tq: QueryBuilder<Postgres> = if r.point_count <= max_points {
                    let mut b = QueryBuilder::new(format!(
                        "SELECT {ADSB_COLUMNS} FROM adsb_tracks WHERE icao_hex = "
                    ));
                    b.push_bind(&r.icao_hex)
                        .push(" AND source = ")
                        .push_bind(&r.source)
                        .push(" AND site_tag = ")
                        .push_bind(&r.site_tag)
                        .push(" AND ts >= ")
                        .push_bind(from)
                        .push(" AND ts < ")
                        .push_bind(to);
                    push_aircraft_point_filters(&mut b, q)?;
                    b.push(" ORDER BY ts ASC");
                    b
                } else {
                    let mut b = QueryBuilder::new(format!(
                        "WITH numbered AS (SELECT {ADSB_COLUMNS}, \
                         row_number() OVER (ORDER BY ts ASC) AS rn, count(*) OVER () AS cnt \
                         FROM adsb_tracks WHERE icao_hex = "
                    ));
                    b.push_bind(&r.icao_hex)
                        .push(" AND source = ")
                        .push_bind(&r.source)
                        .push(" AND site_tag = ")
                        .push_bind(&r.site_tag)
                        .push(" AND ts >= ")
                        .push_bind(from)
                        .push(" AND ts < ")
                        .push_bind(to);
                    push_aircraft_point_filters(&mut b, q)?;
                    b.push(format!(") SELECT {ADSB_COLUMNS} FROM numbered WHERE "));
                    if max_points <= 1 {
                        b.push("rn = cnt");
                    } else if max_points == 2 {
                        b.push("rn = 1 OR rn = cnt");
                    } else {
                        let stride = track_sample_stride(r.point_count, max_points);
                        b.push("rn = 1 OR rn = cnt OR ((rn - 1) % ")
                            .push_bind(stride)
                            .push(") = 0");
                    }
                    b.push(" ORDER BY ts ASC");
                    b
                };
                tq.build_query_as().fetch_all(&self.pool).await?
            } else {
                Vec::new()
            };
            out.push(AircraftSummary {
                untrusted_rf_content: r
                    .callsigns
                    .iter()
                    .map(|c| UntrustedRfContent::new("adsb_callsign", c.as_str()))
                    .collect(),
                icao_hex: r.icao_hex,
                source: r.source,
                site_tag: r.site_tag,
                first_seen: r.first_seen,
                last_seen: r.last_seen,
                point_count: r.point_count,
                min_alt_ft: r.min_alt_ft,
                max_alt_ft: r.max_alt_ft,
                last_lat: r.last_lat,
                last_lon: r.last_lon,
                last_alt_ft: r.last_alt_ft,
                last_gs_kt: r.last_gs_kt,
                last_track_deg: r.last_track_deg,
                last_squawk: r.last_squawk,
                on_ground: r.on_ground,
                receivers: r.receivers,
                orbiting: r.orbiting,
                track,
            });
        }
        Ok(out)
    }

    /// Per-channel occupancy aggregated from stored PSD tiles, snapped to `raster_hz` and sorted
    /// by mean occupancy. Defaults to the last hour.
    pub async fn query_channel_activity(
        &self,
        q: &ChannelActivityQuery,
    ) -> Result<Vec<ChannelActivity>> {
        let tiles = self.spectrum_tiles(q).await?;
        let mut rows = aggregate_channel_activity(&tiles, q);
        rows.truncate(channel_limit(q));
        Ok(rows)
    }

    /// Stored PSD tiles honoring every `ChannelActivityQuery` filter, newest first. Defaults to
    /// the last hour.
    pub async fn spectrum_tiles(&self, q: &ChannelActivityQuery) -> Result<Vec<SpectrumTile>> {
        let (from, to) = q.window()?;
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(format!(
            "SELECT {TILE_COLUMNS} FROM spectrum_bins WHERE ts >= "
        ));
        qb.push_bind(from).push(" AND ts < ").push_bind(to);
        q.tile_filter(q.source.as_deref()).push(&mut qb)?;
        qb.push(" ORDER BY ts DESC LIMIT ")
            .push_bind(q.max_tiles.unwrap_or(5_000).clamp(1, 20_000));
        Ok(qb.build_query_as().fetch_all(&self.pool).await?)
    }

    /// Stored PSD tile counts per source class for `q`'s window and filters, ignoring `source`.
    pub async fn tile_source_counts(&self, q: &ChannelActivityQuery) -> Result<Vec<SourceCount>> {
        let (from, to) = q.window()?;
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
            "SELECT source, count(*)::bigint AS count FROM spectrum_bins WHERE ts >= ",
        );
        qb.push_bind(from).push(" AND ts < ").push_bind(to);
        q.tile_filter(None).push(&mut qb)?;
        qb.push(" GROUP BY source ORDER BY source");
        Ok(qb.build_query_as().fetch_all(&self.pool).await?)
    }

    /// Distinct aircraft per source class in `q`'s window and site, ignoring every other filter.
    pub async fn aircraft_source_counts(&self, q: &AircraftQuery) -> Result<Vec<SourceCount>> {
        let to = q.to.unwrap_or_else(Utc::now);
        let from = q.from.unwrap_or(to - chrono::Duration::hours(1));
        Ok(sqlx::query_as(
            "SELECT source, count(DISTINCT icao_hex)::bigint AS count FROM adsb_tracks \
             WHERE ts >= $1 AND ts < $2 AND ($3::text IS NULL OR lower(site_tag) = lower($3)) \
             GROUP BY source ORDER BY source",
        )
        .bind(from)
        .bind(to)
        .bind(
            q.site_tag
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty()),
        )
        .fetch_all(&self.pool)
        .await?)
    }

    /// Active channels heard in stored spectrum with no directory channel within its bandwidth
    /// (or `tolerance_hz`) for the site: leads an operator has not catalogued yet.
    pub async fn directory_unlisted_active(
        &self,
        q: &ChannelActivityQuery,
        tolerance_hz: i64,
    ) -> Result<Vec<ChannelActivity>> {
        let tiles = self.spectrum_tiles(q).await?;
        let active = aggregate_channel_activity(&tiles, q);
        let site = q
            .site_tag
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let listed: Vec<(i64, i32)> = sqlx::query_as(
            "SELECT c.freq_hz, c.bw_hz FROM directory_channels c \
             JOIN directory_profiles p ON p.name = c.profile_name \
             WHERE $1::text IS NULL OR p.site_tag IS NULL OR lower(p.site_tag) = lower($1)",
        )
        .bind(site)
        .fetch_all(&self.pool)
        .await?;
        // Exclude listed channels before limiting, so busy listed channels never crowd out
        // the unlisted ones this query exists to find.
        let mut unlisted: Vec<ChannelActivity> = active
            .into_iter()
            .filter(|a| {
                !listed.iter().any(|(f, bw)| {
                    (a.freq_hz - f).abs() <= (i64::from(*bw) / 2).max(tolerance_hz.max(0))
                })
            })
            .collect();
        unlisted.truncate(channel_limit(q));
        Ok(unlisted)
    }
}

/// Row-number stride that keeps at most `limit` evenly spaced rows across `total` rows while
/// always preserving the first (`rn = 1`) and last (`rn = total`) points.
fn track_sample_stride(total: i64, limit: i64) -> i64 {
    if total <= limit || limit <= 2 {
        return 1;
    }
    let slots = limit - 2;
    (total - 1 + slots - 1) / slots
}

fn aggregate_channel_activity(
    tiles: &[SpectrumTile],
    q: &ChannelActivityQuery,
) -> Vec<ChannelActivity> {
    #[derive(Default)]
    struct TileCell {
        max_occ: f32,
        max_p95: Option<f32>,
        p50_bins: Vec<f32>,
    }
    #[derive(Default)]
    struct Acc {
        band: String,
        n: usize,
        occ_sum: f64,
        occ_max: f32,
        p95_max: f32,
        p50: Vec<f32>,
        first: Option<DateTime<Utc>>,
        last: Option<DateTime<Utc>>,
        receivers: std::collections::BTreeSet<String>,
        sources: std::collections::BTreeSet<String>,
    }
    let raster = q.raster_hz.unwrap_or(12_500).clamp(1_000, 1_000_000);
    let mut map: BTreeMap<i64, Acc> = BTreeMap::new();
    for t in tiles {
        let mut per_tile: BTreeMap<i64, TileCell> = BTreeMap::new();
        for i in 0..t.p50_db_x10.len() {
            let f = t.bin_freq_hz(i);
            if q.freq_min_hz.is_some_and(|lo| f < lo) || q.freq_max_hz.is_some_and(|hi| f > hi) {
                continue;
            }
            let snapped = (f + raster / 2).div_euclid(raster) * raster;
            let cell = per_tile.entry(snapped).or_default();
            let occ = f32::from(t.occ_pct.get(i).copied().unwrap_or(0));
            cell.max_occ = cell.max_occ.max(occ);
            let p95 = f32::from(t.p95_db_x10.get(i).copied().unwrap_or(i16::MIN)) / 10.0;
            cell.max_p95 = Some(cell.max_p95.map_or(p95, |prev| prev.max(p95)));
            cell.p50_bins.push(f32::from(t.p50_db_x10[i]) / 10.0);
        }
        for (snapped, mut cell) in per_tile {
            let Some(p95) = cell.max_p95 else {
                continue;
            };
            cell.p50_bins.sort_by(f32::total_cmp);
            let tile_p50 = cell.p50_bins[cell.p50_bins.len() / 2];
            let acc = map.entry(snapped).or_default();
            if acc.band.is_empty() {
                acc.band = crate::scheduler::canonicalize_band(&t.band)
                    .unwrap_or(&t.band)
                    .to_string();
            }
            acc.n += 1;
            acc.occ_sum += f64::from(cell.max_occ);
            acc.occ_max = acc.occ_max.max(cell.max_occ);
            acc.p95_max = if acc.n == 1 {
                p95
            } else {
                acc.p95_max.max(p95)
            };
            acc.p50.push(tile_p50);
            acc.first = Some(acc.first.map_or(t.ts, |x| x.min(t.ts)));
            acc.last = Some(acc.last.map_or(t.ts, |x| x.max(t.ts)));
            acc.receivers.insert(t.receiver_id.clone());
            acc.sources.insert(t.source.clone());
        }
    }
    let min_occ = q.min_occ_pct.unwrap_or(10.0);
    let min_snr = q.min_snr_db.unwrap_or(f32::NEG_INFINITY);
    let mut out: Vec<ChannelActivity> = map
        .into_iter()
        .filter_map(|(freq_hz, mut a)| {
            let (first_seen, last_seen) = (a.first?, a.last?);
            a.p50.sort_by(f32::total_cmp);
            let noise = a.p50[a.p50.len() / 2];
            let mean = (a.occ_sum / a.n as f64) as f32;
            let snr = a.p95_max - noise;
            (mean >= min_occ && snr >= min_snr).then(|| ChannelActivity {
                freq_hz,
                band: a.band,
                tiles: a.n,
                mean_occ_pct: (mean * 10.0).round() / 10.0,
                max_occ_pct: a.occ_max,
                peak_p95_db: (a.p95_max * 10.0).round() / 10.0,
                noise_p50_db: (noise * 10.0).round() / 10.0,
                snr_db: (snr * 10.0).round() / 10.0,
                first_seen,
                last_seen,
                receivers: a.receivers.into_iter().collect(),
                sources: a.sources.into_iter().collect(),
            })
        })
        .collect();
    out.sort_by(|a, b| {
        b.mean_occ_pct
            .total_cmp(&a.mean_occ_pct)
            .then(b.snr_db.total_cmp(&a.snr_db))
            .then(a.freq_hz.cmp(&b.freq_hz))
    });
    out
}

fn channel_limit(q: &ChannelActivityQuery) -> usize {
    q.limit.unwrap_or(100).clamp(1, 1_000)
}

fn prefixed_columns(columns: &str, prefix: &str) -> String {
    columns
        .split(',')
        .map(|c| format!("{prefix}{}", c.trim()))
        .collect::<Vec<_>>()
        .join(", ")
}

fn is_missing_partition(err: &sqlx::Error) -> bool {
    let sqlx::Error::Database(db) = err else {
        return false;
    };
    db.code().as_deref() == Some("23514") && db.message().contains("no partition of relation")
}

// ---------------------------------------------------------------------------------------------
// Receiver utilization intervals & coverage

/// Largest `AdsbPointQuery::limit`: callers ask for one row past their cap to detect truncation.
pub const ADSB_POINT_QUERY_MAX: i64 = 200_001;

pub const RECEIVER_STATES: &[&str] = &["active_settled", "unsettled", "usb_down", "offline"];
/// Consecutive PSD tiles closer than this coalesce into one derived `active_settled` run.
pub const SPECTRUM_FALLBACK_GAP_SECS: i64 = 20;
pub const COVERAGE_INTERVAL_LIMIT: usize = 100_000;
pub const COVERAGE_FALLBACK_RUN_LIMIT: usize = 100_000;

/// What makes two consecutive receiver reports the same interval. `usable_bw_hz` rides along
/// but never splits a row on its own.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReceiverIntervalKey {
    pub state: &'static str,
    pub band: Option<String>,
    pub center_freq_hz: Option<i64>,
    pub allocation_id: Option<Uuid>,
}

#[derive(Debug, Clone)]
pub struct ReceiverTransition {
    pub receiver_id: String,
    pub node_id: String,
    pub site_tag: String,
    pub source: SourceClass,
    pub key: ReceiverIntervalKey,
    pub usable_bw_hz: Option<i32>,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, FromRow)]
pub struct ReceiverIntervalRow {
    pub id: i64,
    pub receiver_id: String,
    pub node_id: String,
    pub site_tag: String,
    pub source: String,
    pub state: String,
    pub band: Option<String>,
    pub center_freq_hz: Option<i64>,
    pub usable_bw_hz: Option<i32>,
    pub allocation_id: Option<Uuid>,
    pub reason: String,
    pub started_at: DateTime<Utc>,
    pub ended_at: Option<DateTime<Utc>>,
}

type OpenIntervalKey = (String, Option<String>, Option<i64>, Option<Uuid>);

/// An interval row that is still open, as the reconciler compares it with the live fleet.
#[derive(Debug, Clone, FromRow)]
pub struct OpenReceiverInterval {
    pub receiver_id: String,
    pub node_id: String,
    pub site_tag: String,
    pub source: String,
    pub state: String,
    pub band: Option<String>,
    pub center_freq_hz: Option<i64>,
    pub allocation_id: Option<Uuid>,
    pub started_at: DateTime<Utc>,
    pub last_seen_at: DateTime<Utc>,
}

impl OpenReceiverInterval {
    pub fn matches(&self, key: &ReceiverIntervalKey) -> bool {
        self.state == key.state
            && self.band == key.band
            && self.center_freq_hz == key.center_freq_hz
            && self.allocation_id == key.allocation_id
    }
}

const INTERVAL_COLUMNS: &str = "id, receiver_id, node_id, site_tag, source, state, band, center_freq_hz, \
     usable_bw_hz, allocation_id, reason, started_at, ended_at";

/// A contiguous run of PSD tiles standing in for `active_settled` before interval logging existed.
#[derive(Debug, Clone, FromRow)]
pub struct SpectrumFallbackRun {
    pub receiver_id: String,
    pub source: String,
    pub site_tag: String,
    pub band: Option<String>,
    pub center_freq_hz: Option<i64>,
    pub started_at: DateTime<Utc>,
    pub ended_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct CoverageQuery {
    pub from: DateTime<Utc>,
    pub to: DateTime<Utc>,
    pub now: DateTime<Utc>,
    pub source: Option<String>,
    pub receiver_id: Option<String>,
    pub band: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CoverageSpan {
    pub origin: &'static str,
    pub state: String,
    pub band: Option<String>,
    pub center_freq_hz: Option<i64>,
    pub usable_bw_hz: Option<i32>,
    pub allocation_id: Option<Uuid>,
    pub reason: String,
    pub started_at: DateTime<Utc>,
    pub ended_at: DateTime<Utc>,
    /// The interval is still open (the receiver is in this state now).
    pub open: bool,
    pub duration_secs: f64,
    /// Only with a `band` filter: on_band | tuned_elsewhere | unsettled | usb_down | offline.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attribution: Option<&'static str>,
}

#[derive(Debug, Clone, Serialize)]
pub struct UnknownSpan {
    pub started_at: DateTime<Utc>,
    pub ended_at: DateTime<Utc>,
    pub duration_secs: f64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct CoverageSummary {
    pub total_secs: f64,
    pub settled_secs: f64,
    pub unsettled_secs: f64,
    pub usb_down_secs: f64,
    pub offline_secs: f64,
    pub unknown_secs: f64,
    pub settled_pct: f64,
    pub unsettled_pct: f64,
    pub usb_down_pct: f64,
    pub offline_pct: f64,
    pub unknown_pct: f64,
    /// Settled seconds per canonical band (`unknown` when the band could not be derived).
    pub band_secs: BTreeMap<String, f64>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct BandGapSummary {
    pub band: String,
    pub on_band_secs: f64,
    pub on_band_pct: f64,
    pub tuned_elsewhere_secs: f64,
    pub unsettled_secs: f64,
    pub usb_down_secs: f64,
    pub offline_secs: f64,
    pub unknown_secs: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct ReceiverCoverage {
    pub receiver_id: String,
    pub site_tag: String,
    pub source: String,
    /// intervals | spectrum_fallback | mixed | none
    pub origin: &'static str,
    pub first_interval_at: Option<DateTime<Utc>>,
    pub summary: CoverageSummary,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gap_for_band: Option<BandGapSummary>,
    pub intervals: Vec<CoverageSpan>,
    pub unknown_spans: Vec<UnknownSpan>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CoverageReport {
    pub from: DateTime<Utc>,
    pub to: DateTime<Utc>,
    /// `min(to, now)`: time after now is not counted.
    pub effective_to: DateTime<Utc>,
    pub source: String,
    pub band: Option<String>,
    /// intervals | spectrum_fallback | mixed
    pub origin: &'static str,
    pub fallback_gap_secs: i64,
    /// The interval or PSD-fallback row cap was hit: time past the cap shows as `unknown`
    /// because it was not read, not because the receiver was silent.
    pub intervals_truncated: bool,
    pub receivers: Vec<ReceiverCoverage>,
}

fn secs_between(a: DateTime<Utc>, b: DateTime<Utc>) -> f64 {
    ((b - a).num_milliseconds().max(0) as f64) / 1_000.0
}

fn round3(v: f64) -> f64 {
    (v * 1_000.0).round() / 1_000.0
}

fn pct(part: f64, total: f64) -> f64 {
    if total > 0.0 {
        ((part / total) * 10_000.0).round() / 100.0
    } else {
        0.0
    }
}

/// Canonical band tag of a span, falling back to the band plan at its centre frequency.
fn span_band(band: Option<&str>, center_freq_hz: Option<i64>) -> Option<String> {
    band.filter(|b| !b.trim().is_empty())
        .map(|b| {
            crate::scheduler::canonicalize_band(b)
                .unwrap_or(b)
                .to_string()
        })
        .or_else(|| {
            center_freq_hz
                .and_then(|f| u64::try_from(f).ok())
                .and_then(crate::scheduler::band_for_freq)
                .map(|nb| nb.tag.to_string())
        })
}

fn span_attribution(state: &str, span_band: Option<&str>, wanted: &str) -> &'static str {
    match state {
        "active_settled"
            if span_band.is_some_and(|b| crate::scheduler::band_tag_covers(wanted, b)) =>
        {
            "on_band"
        }
        "active_settled" => "tuned_elsewhere",
        "unsettled" => "unsettled",
        "usb_down" => "usb_down",
        _ => "offline",
    }
}

#[derive(Default)]
struct ReceiverAcc {
    site_tag: String,
    source: String,
    first_interval_at: Option<DateTime<Utc>>,
    spans: Vec<CoverageSpan>,
}

/// Merges persisted intervals with PSD-derived runs for the stretch before each receiver's
/// first interval row and summarizes every receiver over `[from, min(to, now)]`.
pub fn build_coverage(
    q: &CoverageQuery,
    intervals: Vec<ReceiverIntervalRow>,
    first_seen: &HashMap<String, DateTime<Utc>>,
    fallback: Vec<SpectrumFallbackRun>,
    extra_receivers: &[(String, String, String)],
) -> CoverageReport {
    let effective_to = q.to.min(q.now).max(q.from);
    let wanted_band = q.band.as_deref().map(|b| {
        crate::scheduler::canonicalize_band(b)
            .unwrap_or(b)
            .to_string()
    });
    let mut by_rx: BTreeMap<String, ReceiverAcc> = BTreeMap::new();
    for row in intervals {
        let start = row.started_at.max(q.from);
        let end = row.ended_at.unwrap_or(q.now).min(effective_to);
        let acc = by_rx.entry(row.receiver_id.clone()).or_default();
        acc.site_tag = row.site_tag.clone();
        acc.source = row.source.clone();
        acc.first_interval_at = first_seen.get(&row.receiver_id).copied();
        if end <= start {
            continue;
        }
        acc.spans.push(CoverageSpan {
            origin: "intervals",
            state: row.state,
            band: span_band(row.band.as_deref(), row.center_freq_hz),
            center_freq_hz: row.center_freq_hz,
            usable_bw_hz: row.usable_bw_hz,
            allocation_id: row.allocation_id,
            reason: row.reason,
            started_at: start,
            ended_at: end,
            open: row.ended_at.is_none(),
            duration_secs: round3(secs_between(start, end)),
            attribution: None,
        });
    }
    for run in fallback {
        let cutoff = first_seen
            .get(&run.receiver_id)
            .copied()
            .unwrap_or(effective_to)
            .min(effective_to);
        let start = run.started_at.max(q.from);
        let end = run.ended_at.min(cutoff);
        let acc = by_rx.entry(run.receiver_id.clone()).or_default();
        if acc.source.is_empty() {
            acc.source = run.source.clone();
        }
        if acc.site_tag.is_empty() {
            acc.site_tag = run.site_tag.clone();
        }
        acc.first_interval_at = first_seen.get(&run.receiver_id).copied();
        if end <= start {
            continue;
        }
        acc.spans.push(CoverageSpan {
            origin: "spectrum_fallback",
            state: "active_settled".into(),
            band: span_band(run.band.as_deref(), run.center_freq_hz),
            center_freq_hz: run.center_freq_hz,
            usable_bw_hz: None,
            allocation_id: None,
            reason: "derived from 5s PSD tiles".into(),
            started_at: start,
            ended_at: end,
            open: false,
            duration_secs: round3(secs_between(start, end)),
            attribution: None,
        });
    }
    for (receiver_id, site_tag, source) in extra_receivers {
        if q.receiver_id.as_ref().is_some_and(|r| r != receiver_id) {
            continue;
        }
        if q.source.as_ref().is_some_and(|s| s != source) {
            continue;
        }
        let acc = by_rx.entry(receiver_id.clone()).or_default();
        if acc.site_tag.is_empty() {
            acc.site_tag = site_tag.clone();
        }
        if acc.source.is_empty() {
            acc.source = source.clone();
        }
        if acc.first_interval_at.is_none() {
            acc.first_interval_at = first_seen.get(receiver_id).copied();
        }
    }

    let total = secs_between(q.from, effective_to);
    let mut receivers = Vec::with_capacity(by_rx.len());
    let (mut any_intervals, mut any_fallback) = (false, false);
    for (receiver_id, mut acc) in by_rx {
        acc.spans
            .sort_by(|a, b| a.started_at.cmp(&b.started_at).then(a.origin.cmp(b.origin)));
        let mut s = CoverageSummary {
            total_secs: round3(total),
            ..Default::default()
        };
        let mut gap = wanted_band.as_ref().map(|b| BandGapSummary {
            band: b.clone(),
            ..Default::default()
        });
        let mut unknown_spans = Vec::new();
        let mut cursor = q.from;
        let (mut has_intervals, mut has_fallback) = (false, false);
        for span in &mut acc.spans {
            has_intervals |= span.origin == "intervals";
            has_fallback |= span.origin == "spectrum_fallback";
            if span.started_at > cursor {
                unknown_spans.push(UnknownSpan {
                    started_at: cursor,
                    ended_at: span.started_at,
                    duration_secs: round3(secs_between(cursor, span.started_at)),
                });
            }
            // Overlapping spans (clock skew between Core restarts) are only counted once.
            let counted_from = span.started_at.max(cursor);
            let secs = secs_between(counted_from, span.ended_at);
            cursor = cursor.max(span.ended_at);
            match span.state.as_str() {
                "active_settled" => {
                    s.settled_secs += secs;
                    *s.band_secs
                        .entry(span.band.clone().unwrap_or_else(|| "unknown".into()))
                        .or_default() += secs;
                }
                "unsettled" => s.unsettled_secs += secs,
                "usb_down" => s.usb_down_secs += secs,
                _ => s.offline_secs += secs,
            }
            if let (Some(g), Some(wanted)) = (gap.as_mut(), wanted_band.as_deref()) {
                let attribution = span_attribution(&span.state, span.band.as_deref(), wanted);
                span.attribution = Some(attribution);
                match attribution {
                    "on_band" => g.on_band_secs += secs,
                    "tuned_elsewhere" => g.tuned_elsewhere_secs += secs,
                    "unsettled" => g.unsettled_secs += secs,
                    "usb_down" => g.usb_down_secs += secs,
                    _ => g.offline_secs += secs,
                }
            }
        }
        if effective_to > cursor {
            unknown_spans.push(UnknownSpan {
                started_at: cursor,
                ended_at: effective_to,
                duration_secs: round3(secs_between(cursor, effective_to)),
            });
        }
        s.unknown_secs = unknown_spans.iter().map(|u| u.duration_secs).sum();
        s.settled_pct = pct(s.settled_secs, total);
        s.unsettled_pct = pct(s.unsettled_secs, total);
        s.usb_down_pct = pct(s.usb_down_secs, total);
        s.offline_pct = pct(s.offline_secs, total);
        s.unknown_pct = pct(s.unknown_secs, total);
        for v in [
            &mut s.settled_secs,
            &mut s.unsettled_secs,
            &mut s.usb_down_secs,
            &mut s.offline_secs,
            &mut s.unknown_secs,
        ] {
            *v = round3(*v);
        }
        for v in s.band_secs.values_mut() {
            *v = round3(*v);
        }
        if let Some(g) = gap.as_mut() {
            g.unknown_secs = s.unknown_secs;
            g.on_band_pct = pct(g.on_band_secs, total);
            for v in [
                &mut g.on_band_secs,
                &mut g.tuned_elsewhere_secs,
                &mut g.unsettled_secs,
                &mut g.usb_down_secs,
                &mut g.offline_secs,
            ] {
                *v = round3(*v);
            }
        }
        any_intervals |= has_intervals;
        any_fallback |= has_fallback;
        receivers.push(ReceiverCoverage {
            receiver_id,
            site_tag: acc.site_tag,
            source: acc.source,
            origin: match (has_intervals, has_fallback) {
                (true, true) => "mixed",
                (true, false) => "intervals",
                (false, true) => "spectrum_fallback",
                (false, false) => "none",
            },
            first_interval_at: acc.first_interval_at,
            summary: s,
            gap_for_band: gap,
            intervals: acc.spans,
            unknown_spans,
        });
    }
    CoverageReport {
        from: q.from,
        to: q.to,
        effective_to,
        source: q.source.clone().unwrap_or_else(|| "all".into()),
        band: wanted_band,
        origin: match (any_intervals, any_fallback) {
            (true, true) => "mixed",
            (false, true) => "spectrum_fallback",
            _ => "intervals",
        },
        fallback_gap_secs: SPECTRUM_FALLBACK_GAP_SECS,
        intervals_truncated: false,
        receivers,
    }
}

fn push_interval_filters(
    qb: &mut QueryBuilder<'_, Postgres>,
    source: Option<&str>,
    receiver_id: Option<&str>,
) -> Result<()> {
    push_source_filter(qb, "source", source)?;
    if let Some(rx) = receiver_id {
        qb.push(" AND receiver_id = ").push_bind(rx.to_string());
    }
    Ok(())
}

impl Storage {
    /// Closes every interval left open by a previous Core process. Run before accepting nodes.
    pub async fn close_open_receiver_intervals(
        &self,
        now: DateTime<Utc>,
        reason: &str,
    ) -> Result<u64> {
        let res = sqlx::query(
            "UPDATE receiver_intervals \
             SET ended_at = GREATEST(LEAST($1, last_seen_at), started_at), \
             reason = CASE WHEN reason = '' THEN $2 ELSE reason || '; ' || $2 END \
             WHERE ended_at IS NULL",
        )
        .bind(now)
        .bind(reason)
        .execute(&self.pool)
        .await?;
        Ok(res.rows_affected())
    }

    /// Closes the receiver's open interval and opens the next one in a single transaction.
    /// Returns `false` (and writes nothing) when the open row already has the same key.
    pub async fn record_receiver_transition(
        &self,
        t: &ReceiverTransition,
        at: DateTime<Utc>,
    ) -> Result<bool> {
        self.record_receiver_transition_with_gap(t, at, None).await
    }

    /// Like [`Self::record_receiver_transition`], except when `close_open_at` is `Some(gap_at)`
    /// the previously open row is always closed at `gap_at` (leaving `[gap_at, at]` honestly
    /// unrecorded/unknown) before opening the new row at `at`.
    pub async fn record_receiver_transition_with_gap(
        &self,
        t: &ReceiverTransition,
        at: DateTime<Utc>,
        close_open_at: Option<DateTime<Utc>>,
    ) -> Result<bool> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 7))")
            .bind(&t.receiver_id)
            .execute(&mut *tx)
            .await?;
        let open: Option<OpenIntervalKey> = sqlx::query_as(
            "SELECT state, band, center_freq_hz, allocation_id FROM receiver_intervals \
             WHERE receiver_id = $1 AND ended_at IS NULL ORDER BY started_at DESC LIMIT 1",
        )
        .bind(&t.receiver_id)
        .fetch_optional(&mut *tx)
        .await?;
        if close_open_at.is_none()
            && let Some((state, band, center, alloc)) = open
            && state == t.key.state
            && band == t.key.band
            && center == t.key.center_freq_hz
            && alloc == t.key.allocation_id
        {
            tx.commit().await?;
            return Ok(false);
        }
        if let Some(gap_at) = close_open_at {
            let close_ts = gap_at.min(at);
            sqlx::query(
                "UPDATE receiver_intervals \
                 SET ended_at = GREATEST($2, started_at), \
                     reason = CASE WHEN reason = '' THEN 'db_write_retry_gap' \
                                   ELSE reason || '; db_write_retry_gap' END \
                 WHERE receiver_id = $1 AND ended_at IS NULL",
            )
            .bind(&t.receiver_id)
            .bind(close_ts)
            .execute(&mut *tx)
            .await?;
        } else {
            sqlx::query(
                "UPDATE receiver_intervals SET ended_at = GREATEST($2, started_at) \
                 WHERE receiver_id = $1 AND ended_at IS NULL",
            )
            .bind(&t.receiver_id)
            .bind(at)
            .execute(&mut *tx)
            .await?;
        }
        sqlx::query(
            "INSERT INTO receiver_intervals (receiver_id, node_id, site_tag, source, state, band, \
             center_freq_hz, usable_bw_hz, allocation_id, reason, started_at, last_seen_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $11)",
        )
        .bind(&t.receiver_id)
        .bind(&t.node_id)
        .bind(&t.site_tag)
        .bind(t.source.as_str())
        .bind(t.key.state)
        .bind(&t.key.band)
        .bind(t.key.center_freq_hz)
        .bind(t.usable_bw_hz)
        .bind(t.key.allocation_id)
        .bind(&t.reason)
        .bind(at)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(true)
    }

    /// Marks the open rows of `receiver_ids` as still true at `now`, in one statement.
    pub async fn touch_open_receiver_intervals(
        &self,
        receiver_ids: &[String],
        now: DateTime<Utc>,
    ) -> Result<u64> {
        if receiver_ids.is_empty() {
            return Ok(0);
        }
        let res = sqlx::query(
            "UPDATE receiver_intervals SET last_seen_at = GREATEST($1, started_at) \
             WHERE ended_at IS NULL AND receiver_id = ANY($2)",
        )
        .bind(now)
        .bind(receiver_ids)
        .execute(&self.pool)
        .await?;
        Ok(res.rows_affected())
    }

    pub async fn open_receiver_intervals(&self) -> Result<Vec<OpenReceiverInterval>> {
        Ok(sqlx::query_as(
            "SELECT DISTINCT ON (receiver_id) receiver_id, node_id, site_tag, source, state, band, \
             center_freq_hz, allocation_id, started_at, last_seen_at FROM receiver_intervals \
             WHERE ended_at IS NULL ORDER BY receiver_id, started_at DESC, id DESC",
        )
        .fetch_all(&self.pool)
        .await?)
    }

    pub async fn receiver_intervals(
        &self,
        receiver_id: &str,
        limit: i64,
    ) -> Result<Vec<ReceiverIntervalRow>> {
        Ok(sqlx::query_as(&format!(
            "SELECT {INTERVAL_COLUMNS} FROM receiver_intervals WHERE receiver_id = $1 \
             ORDER BY started_at DESC, id DESC LIMIT $2"
        ))
        .bind(receiver_id)
        .bind(limit.clamp(1, 10_000))
        .fetch_all(&self.pool)
        .await?)
    }

    pub async fn query_coverage(
        &self,
        q: &CoverageQuery,
        extra_receivers: &[(String, String, String)],
    ) -> Result<CoverageReport> {
        if q.from >= q.to {
            return Err(StorageError::Invalid("from must be before to".into()));
        }
        let effective_to = q.to.min(q.now).max(q.from);
        let source = q.source.as_deref();
        let receiver_id = q.receiver_id.as_deref();

        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(format!(
            "SELECT {INTERVAL_COLUMNS} FROM receiver_intervals WHERE started_at < "
        ));
        qb.push_bind(effective_to)
            .push(" AND (ended_at IS NULL OR ended_at > ")
            .push_bind(q.from)
            .push(")");
        push_interval_filters(&mut qb, source, receiver_id)?;
        qb.push(" ORDER BY receiver_id, started_at, id LIMIT ")
            .push_bind(COVERAGE_INTERVAL_LIMIT as i64 + 1);
        let mut intervals: Vec<ReceiverIntervalRow> =
            qb.build_query_as().fetch_all(&self.pool).await?;
        let mut truncated = intervals.len() > COVERAGE_INTERVAL_LIMIT;
        intervals.truncate(COVERAGE_INTERVAL_LIMIT);

        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
            "SELECT receiver_id, min(started_at) FROM receiver_intervals WHERE TRUE",
        );
        push_interval_filters(&mut qb, source, receiver_id)?;
        qb.push(" GROUP BY receiver_id");
        let first_seen: HashMap<String, DateTime<Utc>> = qb
            .build_query_as::<(String, DateTime<Utc>)>()
            .fetch_all(&self.pool)
            .await?
            .into_iter()
            .collect();
        let fallback: Vec<SpectrumFallbackRun> = if q.from < effective_to {
            // A tile covers `[ts - observed_secs, ts]`; apply each receiver's first logged interval
            // cutoff BEFORE merging runs so post-cutover tiles can never bridge pre-cutover gaps.
            let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
                "WITH fi AS (SELECT receiver_id, min(started_at) AS first_at \
                 FROM receiver_intervals WHERE TRUE",
            );
            push_interval_filters(&mut qb, source, receiver_id)?;
            qb.push(
                " GROUP BY receiver_id), \
                 t AS (SELECT sb.receiver_id, sb.source, sb.site_tag, NULLIF(sb.band, '') AS band, \
                 sb.center_freq_hz, \
                 GREATEST(sb.ts - make_interval(secs => GREATEST(sb.observed_secs, 1)::double precision), ",
            );
            qb.push_bind(q.from)
                .push(") AS s, LEAST(sb.ts, LEAST(")
                .push_bind(effective_to)
                .push(", COALESCE(fi.first_at, ")
                .push_bind(effective_to)
                .push("))) AS e FROM spectrum_bins sb LEFT JOIN fi ON fi.receiver_id = sb.receiver_id WHERE sb.ts > ")
                .push_bind(q.from)
                .push(" AND sb.ts < ")
                .push_bind(effective_to + chrono::Duration::seconds(i64::from(i16::MAX) + 1))
                .push(" AND sb.ts - make_interval(secs => GREATEST(sb.observed_secs, 1)::double precision) < LEAST(")
                .push_bind(effective_to)
                .push(", COALESCE(fi.first_at, ")
                .push_bind(effective_to)
                .push(")) AND ")
                .push_bind(q.from)
                .push(" < COALESCE(fi.first_at, ")
                .push_bind(effective_to)
                .push(")");
            push_source_filter(&mut qb, "sb.source", source)?;
            if let Some(rx) = receiver_id {
                qb.push(" AND sb.receiver_id = ").push_bind(rx.to_string());
            }
            qb.push(format!(
                "), g AS (SELECT *, CASE WHEN lag(e) OVER w IS NOT NULL \
                 AND s - lag(e) OVER w <= interval '{SPECTRUM_FALLBACK_GAP_SECS} seconds' \
                 AND band IS NOT DISTINCT FROM lag(band) OVER w THEN 0 ELSE 1 END AS brk \
                 FROM t WINDOW w AS (PARTITION BY receiver_id, source ORDER BY e, center_freq_hz)), \
                 r AS (SELECT *, sum(brk) OVER (PARTITION BY receiver_id, source ORDER BY e, center_freq_hz \
                 ROWS UNBOUNDED PRECEDING) AS run FROM g) \
                 SELECT receiver_id, source, max(site_tag) AS site_tag, band, \
                 CASE WHEN min(center_freq_hz) = max(center_freq_hz) THEN min(center_freq_hz) END AS center_freq_hz, \
                 min(s) AS started_at, max(e) AS ended_at \
                 FROM r GROUP BY receiver_id, source, run, band ORDER BY receiver_id, source, min(s) LIMIT "
            ));
            qb.push_bind(COVERAGE_FALLBACK_RUN_LIMIT as i64 + 1);
            let mut runs: Vec<SpectrumFallbackRun> =
                qb.build_query_as().fetch_all(&self.pool).await?;
            truncated |= runs.len() > COVERAGE_FALLBACK_RUN_LIMIT;
            runs.truncate(COVERAGE_FALLBACK_RUN_LIMIT);
            runs
        } else {
            Vec::new()
        };
        let mut report = build_coverage(q, intervals, &first_seen, fallback, extra_receivers);
        report.intervals_truncated = truncated;
        Ok(report)
    }

    pub async fn adsb_track_points(&self, q: &AdsbPointQuery) -> Result<Vec<AdsbTrackPoint>> {
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(format!(
            "SELECT {ADSB_COLUMNS} FROM adsb_tracks WHERE ts >= "
        ));
        qb.push_bind(q.from).push(" AND ts < ").push_bind(q.to);
        push_source_filter(&mut qb, "source", q.source.as_deref())?;
        if let Some(rx) = q.receiver_id.as_deref() {
            qb.push(" AND receiver_id = ").push_bind(rx.to_string());
        }
        if let Some(site) = q.site_tag.as_deref() {
            qb.push(" AND lower(site_tag) = lower(")
                .push_bind(site.to_string())
                .push(")");
        }
        if let Some((min_lon, min_lat, max_lon, max_lat)) = q.bbox {
            qb.push(" AND lon BETWEEN ")
                .push_bind(min_lon)
                .push(" AND ")
                .push_bind(max_lon)
                .push(" AND lat BETWEEN ")
                .push_bind(min_lat)
                .push(" AND ")
                .push_bind(max_lat);
        }
        qb.push(" ORDER BY icao_hex, source, ts LIMIT ")
            .push_bind(q.limit.clamp(1, ADSB_POINT_QUERY_MAX));
        Ok(qb.build_query_as().fetch_all(&self.pool).await?)
    }
}

#[derive(Debug, Clone)]
pub struct AdsbPointQuery {
    pub from: DateTime<Utc>,
    pub to: DateTime<Utc>,
    pub source: Option<String>,
    pub receiver_id: Option<String>,
    pub site_tag: Option<String>,
    /// `(min_lon, min_lat, max_lon, max_lat)`
    pub bbox: Option<(f64, f64, f64, f64)>,
    pub limit: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartitionCadence {
    Daily,
    Weekly,
}

impl PartitionCadence {
    pub fn floor(self, day: NaiveDate) -> NaiveDate {
        match self {
            Self::Daily => day,
            Self::Weekly => day - Days::new(u64::from(day.weekday().num_days_from_monday())),
        }
    }

    pub fn step(self) -> Days {
        match self {
            Self::Daily => Days::new(1),
            Self::Weekly => Days::new(7),
        }
    }
}

#[derive(Debug, Clone)]
pub struct PartitionedTable {
    pub table: &'static str,
    pub cadence: PartitionCadence,
    pub retention_days: u32,
}

#[derive(Debug, Clone, Copy)]
pub struct RetentionPolicy {
    pub spectrum_days: u32,
    pub observation_days: u32,
    pub blob_days: u32,
    pub adsb_days: u32,
}

impl Default for RetentionPolicy {
    fn default() -> Self {
        Self {
            spectrum_days: 30,
            observation_days: 365,
            blob_days: 30,
            adsb_days: 14,
        }
    }
}

pub const PARTITION_LOOKBACK_DAYS: u64 = 2;
pub const PARTITION_LOOKAHEAD_DAYS: u64 = 14;

pub fn partition_name(table: &str, start: NaiveDate) -> String {
    format!("{table}_p{}", start.format("%Y%m%d"))
}

pub fn parse_partition_start(table: &str, name: &str) -> Option<NaiveDate> {
    let suffix = name.strip_prefix(table)?.strip_prefix("_p")?;
    NaiveDate::parse_from_str(suffix, "%Y%m%d").ok()
}

pub fn planned_partitions(
    cadence: PartitionCadence,
    now: DateTime<Utc>,
) -> Vec<(NaiveDate, NaiveDate)> {
    let today = now.date_naive();
    let first = cadence.floor(today - Days::new(PARTITION_LOOKBACK_DAYS));
    let last = today + Days::new(PARTITION_LOOKAHEAD_DAYS);
    let mut out = Vec::new();
    let mut start = first;
    while start <= last {
        let end = start + cadence.step();
        out.push((start, end));
        start = end;
    }
    out
}

pub fn partition_expired(
    cadence: PartitionCadence,
    start: NaiveDate,
    retention_days: u32,
    now: DateTime<Utc>,
) -> bool {
    let end = start + cadence.step();
    end <= now.date_naive() - Days::new(u64::from(retention_days))
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct MaintenanceReport {
    pub created: Vec<String>,
    pub detached: Vec<String>,
    pub blobs_pruned: u64,
    pub sightings: SightingHousekeeping,
    pub intervals_pruned: u64,
}

/// A row is held while an unexpired `retain_until` covers it, or while it carries an
/// `evidence_hold` without any bound. Bounded holds expire like ordinary rows. `$1` is `now`.
const RETENTION_LOCK_KEY: i64 = 0x5350_4152_4b53_5254;

const HELD_PREDICATE: &str = "(policy_class = 'evidence_hold' AND (retain_until IS NULL OR retain_until > $1)) \
     OR (retain_until IS NOT NULL AND retain_until > $1)";

#[derive(Debug, Clone, Copy, Default, Serialize)]
pub struct SightingHousekeeping {
    pub closed: u64,
    pub pruned: u64,
}

fn evidence_blob_keys<'a>(rows: impl Iterator<Item = &'a Value>) -> Vec<String> {
    rows.filter_map(Value::as_object)
        .flat_map(|map| map.values().filter_map(Value::as_str).map(str::to_string))
        .collect()
}

#[derive(Clone)]
pub struct PartitionMaintainer {
    pool: PgPool,
    blobs: BlobStore,
    tables: Vec<PartitionedTable>,
    observation_days: u32,
    blob_days: u32,
    interval_days: u32,
}

impl PartitionMaintainer {
    pub fn new(storage: &Storage, retention: RetentionPolicy) -> Self {
        Self {
            pool: storage.pool.clone(),
            blobs: storage.blobs.clone(),
            tables: vec![
                PartitionedTable {
                    table: "spectrum_bins",
                    cadence: PartitionCadence::Daily,
                    retention_days: retention.spectrum_days,
                },
                PartitionedTable {
                    table: "observations",
                    cadence: PartitionCadence::Weekly,
                    retention_days: retention.observation_days,
                },
                PartitionedTable {
                    table: "adsb_tracks",
                    cadence: PartitionCadence::Daily,
                    retention_days: retention.adsb_days,
                },
            ],
            observation_days: retention.observation_days,
            blob_days: retention.blob_days.max(1),
            interval_days: retention.spectrum_days,
        }
    }

    /// Closed receiver intervals share spectrum retention: past it the timeline has no PSD
    /// tiles to explain anyway. Open rows are never pruned.
    pub async fn prune_receiver_intervals(&self, now: DateTime<Utc>) -> Result<u64> {
        let cutoff = now - chrono::Duration::days(i64::from(self.interval_days));
        let res = sqlx::query(
            "DELETE FROM receiver_intervals WHERE ended_at IS NOT NULL AND ended_at < $1",
        )
        .bind(cutoff)
        .execute(&self.pool)
        .await?;
        Ok(res.rows_affected())
    }

    /// Persists `closed` for sightings past their inactivity gap (the API only computed it on
    /// read) and drops sightings older than observation retention with no surviving members, so
    /// copied transcripts in `untrusted_rf_payload` never outlive their observations.
    pub async fn housekeep_sightings(&self, now: DateTime<Utc>) -> Result<SightingHousekeeping> {
        let closed = sqlx::query(&format!(
            "UPDATE sightings SET status = 'closed', updated_at = now() \
             WHERE status = 'active' AND {} = 'closed'",
            effective_status_sql("")
        ))
        .execute(&self.pool)
        .await?
        .rows_affected();
        let cutoff = now - chrono::Duration::days(i64::from(self.observation_days));
        let pruned = sqlx::query(
            "DELETE FROM sightings s WHERE s.last_seen_at < $1 \
             AND NOT EXISTS (SELECT 1 FROM sighting_members m WHERE m.sighting_id = s.id)",
        )
        .bind(cutoff)
        .execute(&self.pool)
        .await?
        .rows_affected();
        Ok(SightingHousekeeping { closed, pruned })
    }

    pub async fn ensure_partitions(&self, now: DateTime<Utc>) -> Result<Vec<String>> {
        let mut created = Vec::new();
        for t in &self.tables {
            for (start, end) in planned_partitions(t.cadence, now) {
                let name = partition_name(t.table, start);
                let exists: (bool,) = sqlx::query_as("SELECT to_regclass($1) IS NOT NULL")
                    .bind(&name)
                    .fetch_one(&self.pool)
                    .await?;
                if exists.0 {
                    continue;
                }
                let ddl = format!(
                    "CREATE TABLE IF NOT EXISTS {name} PARTITION OF {table} \
                     FOR VALUES FROM ('{start} 00:00:00+00') TO ('{end} 00:00:00+00')",
                    table = t.table
                );
                sqlx::raw_sql(&ddl).execute(&self.pool).await?;
                created.push(name);
            }
        }
        Ok(created)
    }

    async fn partition_blob_keys(&self, partition: &str) -> Result<Vec<String>> {
        let rows: Vec<(Value,)> = sqlx::query_as(&format!("SELECT evidence_keys FROM {partition}"))
            .fetch_all(&self.pool)
            .await?;
        Ok(evidence_blob_keys(rows.iter().map(|(k,)| k)))
    }

    /// Deletes exactly the blobs referenced by dropped rows; legacy blobs filed under another
    /// day's directory belong to rows that may still be live, so day directories are never swept.
    async fn remove_blob_keys(&self, partition: &str, keys: &[String]) {
        let obs_root = self.blobs.root().join("obs");
        for key in keys {
            if let Err(err) = self.blobs.remove_key(key).await {
                tracing::warn!(
                    partition = %partition,
                    blob_key = %key,
                    "failed to remove pruned observation blob: {err}"
                );
            } else if let Ok(path) = self.blobs.resolve(key)
                && let Some(parent) = path.parent()
                && parent != self.blobs.root()
                && parent != obs_root
            {
                let _ = tokio::fs::remove_dir(parent).await;
            }
        }
    }

    /// Holds the retention lock across each held-row check and the drop it decides, so a
    /// concurrent bundle-hold promotion lands either before the check or after the drop.
    pub async fn detach_expired(&self, now: DateTime<Utc>) -> Result<Vec<String>> {
        let mut conn = self.pool.acquire().await?;
        sqlx::query("SELECT pg_advisory_lock($1)")
            .bind(RETENTION_LOCK_KEY)
            .execute(&mut *conn)
            .await?;
        let result = self.detach_expired_locked(now).await;
        if sqlx::query("SELECT pg_advisory_unlock($1)")
            .bind(RETENTION_LOCK_KEY)
            .execute(&mut *conn)
            .await
            .is_err()
        {
            conn.detach();
        }
        result
    }

    /// Rebuilds `untrusted_rf_payload`, `untrusted_rf_text`, and `item_count` on sightings whose
    /// older member observations were pruned while at least one held member survived, so expired
    /// transcripts never linger inside a surviving sighting.
    async fn rebuild_sighting_untrusted(&self, sighting_ids: &[Uuid]) -> Result<()> {
        for &sid in sighting_ids {
            let mut tx = self.pool.begin().await?;
            let row: Option<(String,)> =
                sqlx::query_as("SELECT kind FROM sightings WHERE id = $1 FOR UPDATE")
                    .bind(sid)
                    .fetch_optional(&mut *tx)
                    .await?;
            let Some((kind,)) = row else {
                tx.commit().await?;
                continue;
            };
            if kind == "flight" {
                tx.commit().await?;
                continue;
            }
            let members: Vec<ObservationRow> = sqlx::query_as(&format!(
                "SELECT {} FROM sighting_members m \
                 JOIN observations o ON o.id = m.observation_id AND o.ts = m.observation_ts \
                 WHERE m.sighting_id = $1 \
                 ORDER BY m.observation_ts ASC, m.observation_id ASC",
                prefixed_columns(OBSERVATION_COLUMNS, "o.")
            ))
            .bind(sid)
            .fetch_all(&mut *tx)
            .await?;
            let mut items = Vec::new();
            for obs in &members {
                if obs.kind == "voice" {
                    if let Some(text) = non_empty(obs.untrusted_rf_text.as_deref()) {
                        items.extend(
                            sightings::extract_transcript_callsigns(text)
                                .into_iter()
                                .map(|c| UntrustedRfContent::new("transcript_callsign_mention", c)),
                        );
                        items.push(UntrustedRfContent::new("voice_transcript", text));
                    }
                } else {
                    let (_, envs) =
                        split_untrusted(&obs.kind, &obs.payload, obs.untrusted_rf_text.as_deref());
                    items.extend(envs);
                }
            }
            let (payload, rf_text) = sightings::append_untrusted(
                &Value::Array(Vec::new()),
                items,
                sightings::UNTRUSTED_CAP,
                "",
            );
            sqlx::query(
                "UPDATE sightings SET untrusted_rf_payload = $2, untrusted_rf_text = $3, \
                 item_count = $4, updated_at = now() WHERE id = $1",
            )
            .bind(sid)
            .bind(&payload)
            .bind(&rf_text)
            .bind(i32::try_from(members.len()).unwrap_or(i32::MAX))
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
        }
        Ok(())
    }

    async fn detach_expired_locked(&self, now: DateTime<Utc>) -> Result<Vec<String>> {
        let mut detached = Vec::new();
        let mut affected_sightings: std::collections::BTreeSet<Uuid> =
            std::collections::BTreeSet::new();
        for t in &self.tables {
            let parts: Vec<(String, bool)> = sqlx::query_as(
                "SELECT c.relname::text, i.inhdetachpending FROM pg_inherits i \
                 JOIN pg_class c ON c.oid = i.inhrelid JOIN pg_class p ON p.oid = i.inhparent \
                 WHERE p.relname = $1 AND p.relkind = 'p'",
            )
            .bind(t.table)
            .fetch_all(&self.pool)
            .await?;
            for (name, pending) in parts {
                let Some(start) = parse_partition_start(t.table, &name) else {
                    continue;
                };
                if !partition_expired(t.cadence, start, t.retention_days, now) {
                    continue;
                }
                let end = start + t.cadence.step();
                let start_ts = Utc.from_utc_datetime(&start.and_time(chrono::NaiveTime::MIN));
                let end_ts = Utc.from_utc_datetime(&end.and_time(chrono::NaiveTime::MIN));
                if t.table == "observations" {
                    // Never drop an observations partition that still holds evidence_hold rows
                    // or rows whose retain_until has not yet elapsed. Prune expired non-held rows
                    // in-place so standard retention still applies while held evidence stays intact.
                    let (has_held,): (bool,) = sqlx::query_as(&format!(
                        "SELECT EXISTS(SELECT 1 FROM {name} WHERE {HELD_PREDICATE})"
                    ))
                    .bind(now)
                    .fetch_one(&self.pool)
                    .await?;
                    if has_held {
                        let pruned: Vec<(Uuid, Value)> = sqlx::query_as(&format!(
                            "DELETE FROM {name} WHERE NOT ({HELD_PREDICATE}) \
                             RETURNING id, evidence_keys"
                        ))
                        .bind(now)
                        .fetch_all(&self.pool)
                        .await?;
                        if !pruned.is_empty() {
                            let ids: Vec<Uuid> = pruned.iter().map(|(id, _)| *id).collect();
                            let blob_keys = evidence_blob_keys(pruned.iter().map(|(_, k)| k));
                            sqlx::query(
                                "DELETE FROM reflex_bundle_members WHERE observation_id = ANY($1)",
                            )
                            .bind(&ids)
                            .execute(&self.pool)
                            .await?;
                            let touched: Vec<(Uuid,)> = sqlx::query_as(
                                "DELETE FROM sighting_members WHERE observation_id = ANY($1) \
                                 RETURNING sighting_id",
                            )
                            .bind(&ids)
                            .fetch_all(&self.pool)
                            .await?;
                            affected_sightings.extend(touched.into_iter().map(|(id,)| id));
                            self.remove_blob_keys(&name, &blob_keys).await;
                        }
                        tracing::info!(
                            partition = %name,
                            "preserving expired observations partition due to evidence_hold / retain_until"
                        );
                        continue;
                    }
                }
                let blob_keys = if t.table == "observations" {
                    self.partition_blob_keys(&name).await?
                } else {
                    Vec::new()
                };
                let mode = if pending { "FINALIZE" } else { "CONCURRENTLY" };
                sqlx::raw_sql(&format!(
                    "ALTER TABLE {} DETACH PARTITION {name} {mode}",
                    t.table
                ))
                .execute(&self.pool)
                .await?;
                sqlx::raw_sql(&format!("DROP TABLE IF EXISTS {name}"))
                    .execute(&self.pool)
                    .await?;
                if t.table == "observations" {
                    self.remove_blob_keys(&name, &blob_keys).await;
                    // Strictly bound member deletion to [start_ts, end_ts) so dropping a newer
                    // expired week NEVER wipes links belonging to an older held partition.
                    sqlx::query(
                        "DELETE FROM reflex_bundle_members \
                         WHERE observation_ts >= $1 AND observation_ts < $2",
                    )
                    .bind(start_ts)
                    .bind(end_ts)
                    .execute(&self.pool)
                    .await?;
                    let touched: Vec<(Uuid,)> = sqlx::query_as(
                        "DELETE FROM sighting_members \
                         WHERE observation_ts >= $1 AND observation_ts < $2 \
                         RETURNING sighting_id",
                    )
                    .bind(start_ts)
                    .bind(end_ts)
                    .fetch_all(&self.pool)
                    .await?;
                    affected_sightings.extend(touched.into_iter().map(|(id,)| id));
                }
                detached.push(name);
            }
            // Sweep any previously detached orphan partition left by a crash between DETACH and DROP.
            let orphans: Vec<(String,)> = sqlx::query_as(
                "SELECT c.relname::text FROM pg_class c \
                 JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = current_schema() AND c.relkind = 'r' \
                   AND c.relname LIKE $1 \
                   AND NOT EXISTS (SELECT 1 FROM pg_inherits i WHERE i.inhrelid = c.oid)",
            )
            .bind(format!("{}_p________", t.table))
            .fetch_all(&self.pool)
            .await?;
            for (orphan,) in orphans {
                let Some(start) = parse_partition_start(t.table, &orphan) else {
                    continue;
                };
                if !partition_expired(t.cadence, start, t.retention_days, now) {
                    continue;
                }
                let end = start + t.cadence.step();
                let start_ts = Utc.from_utc_datetime(&start.and_time(chrono::NaiveTime::MIN));
                let end_ts = Utc.from_utc_datetime(&end.and_time(chrono::NaiveTime::MIN));
                if t.table == "observations" {
                    let (has_held,): (bool,) = sqlx::query_as(&format!(
                        "SELECT EXISTS(SELECT 1 FROM {orphan} WHERE {HELD_PREDICATE})"
                    ))
                    .bind(now)
                    .fetch_one(&self.pool)
                    .await?;
                    if has_held {
                        continue;
                    }
                }
                let blob_keys = if t.table == "observations" {
                    self.partition_blob_keys(&orphan).await?
                } else {
                    Vec::new()
                };
                sqlx::raw_sql(&format!("DROP TABLE IF EXISTS {orphan}"))
                    .execute(&self.pool)
                    .await?;
                if t.table == "observations" {
                    self.remove_blob_keys(&orphan, &blob_keys).await;
                    sqlx::query(
                        "DELETE FROM reflex_bundle_members \
                         WHERE observation_ts >= $1 AND observation_ts < $2",
                    )
                    .bind(start_ts)
                    .bind(end_ts)
                    .execute(&self.pool)
                    .await?;
                    let touched: Vec<(Uuid,)> = sqlx::query_as(
                        "DELETE FROM sighting_members \
                         WHERE observation_ts >= $1 AND observation_ts < $2 \
                         RETURNING sighting_id",
                    )
                    .bind(start_ts)
                    .bind(end_ts)
                    .fetch_all(&self.pool)
                    .await?;
                    affected_sightings.extend(touched.into_iter().map(|(id,)| id));
                }
                detached.push(orphan);
            }
        }
        if !affected_sightings.is_empty() {
            let ids: Vec<Uuid> = affected_sightings.into_iter().collect();
            self.rebuild_sighting_untrusted(&ids).await?;
        }
        Ok(detached)
    }

    /// Deletes non-held observation blobs (audio WAV, spectrograms, IQ/SigMF snippets) older
    /// than `blob_days` from disk and clears their `evidence_keys`, leaving observation metadata,
    /// transcripts, sightings, and judgments intact in Postgres. Held rows (`evidence_hold` or
    /// unexpired `retain_until`) keep their blobs.
    pub async fn prune_expired_blobs(&self, now: DateTime<Utc>) -> Result<u64> {
        if self.blob_days >= self.observation_days {
            return Ok(0);
        }
        let mut conn = self.pool.acquire().await?;
        sqlx::query("SELECT pg_advisory_lock($1)")
            .bind(RETENTION_LOCK_KEY)
            .execute(&mut *conn)
            .await?;
        let result = self.prune_expired_blobs_locked(now).await;
        if sqlx::query("SELECT pg_advisory_unlock($1)")
            .bind(RETENTION_LOCK_KEY)
            .execute(&mut *conn)
            .await
            .is_err()
        {
            conn.detach();
        }
        result
    }

    async fn prune_expired_blobs_locked(&self, now: DateTime<Utc>) -> Result<u64> {
        const BATCH: i64 = 500;
        let cutoff = now - chrono::Duration::days(i64::from(self.blob_days));
        let obs_root = self.blobs.root().join("obs");
        let query = format!(
            "SELECT ts, id, evidence_keys FROM observations \
             WHERE ts < $2 AND evidence_keys <> '{{}}'::jsonb AND NOT ({HELD_PREDICATE}) \
             ORDER BY ts ASC, id ASC LIMIT {BATCH}"
        );
        let mut pruned_total: u64 = 0;
        loop {
            let rows: Vec<(DateTime<Utc>, Uuid, Value)> = sqlx::query_as(&query)
                .bind(now)
                .bind(cutoff)
                .fetch_all(&self.pool)
                .await?;
            if rows.is_empty() {
                break;
            }
            let mut batch_progress = false;
            for (ts, id, keys_val) in rows {
                let mut remaining = serde_json::Map::new();
                let mut removed_any = false;
                if let Some(obj) = keys_val.as_object() {
                    for (name, val) in obj {
                        let Some(key) = val.as_str() else {
                            continue;
                        };
                        match self.blobs.remove_key(key).await {
                            Ok(()) => {
                                removed_any = true;
                                pruned_total += 1;
                                if let Ok(path) = self.blobs.resolve(key)
                                    && let Some(parent) = path.parent()
                                    && parent != self.blobs.root()
                                    && parent != obs_root
                                {
                                    let _ = tokio::fs::remove_dir(parent).await;
                                    if let Some(day_dir) = parent.parent()
                                        && day_dir != self.blobs.root()
                                        && day_dir != obs_root
                                    {
                                        let _ = tokio::fs::remove_dir(day_dir).await;
                                    }
                                }
                            }
                            Err(err) => {
                                tracing::warn!(
                                    observation_id = %id,
                                    blob_key = %key,
                                    "failed to remove expired observation blob: {err}"
                                );
                                remaining.insert(name.clone(), val.clone());
                            }
                        }
                    }
                }
                if removed_any || remaining.is_empty() {
                    batch_progress = true;
                    sqlx::query(
                        "UPDATE observations SET evidence_keys = $3 WHERE ts = $1 AND id = $2",
                    )
                    .bind(ts)
                    .bind(id)
                    .bind(Value::Object(remaining))
                    .execute(&self.pool)
                    .await?;
                }
            }
            if !batch_progress {
                break;
            }
        }
        Ok(pruned_total)
    }

    pub async fn run_once(&self, now: DateTime<Utc>) -> Result<MaintenanceReport> {
        let created = self.ensure_partitions(now).await?;
        let detached = self.detach_expired(now).await?;
        let blobs_pruned = self.prune_expired_blobs(now).await?;
        let sightings = self.housekeep_sightings(now).await?;
        let intervals_pruned = self.prune_receiver_intervals(now).await?;
        let _ = sqlx::query(
            "DELETE FROM mcp_audit_log WHERE id < COALESCE(( \
                SELECT id FROM mcp_audit_log ORDER BY id DESC OFFSET 10000 LIMIT 1 \
             ), 0)",
        )
        .execute(&self.pool)
        .await;
        Ok(MaintenanceReport {
            created,
            detached,
            blobs_pruned,
            sightings,
            intervals_pruned,
        })
    }

    pub fn spawn(self, every: std::time::Duration) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(every);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticker.tick().await;
                match self.run_once(Utc::now()).await {
                    Ok(report)
                        if !report.created.is_empty()
                            || !report.detached.is_empty()
                            || report.blobs_pruned > 0 =>
                    {
                        tracing::info!(
                            created = ?report.created,
                            detached = ?report.detached,
                            blobs_pruned = report.blobs_pruned,
                            "partition maintenance"
                        );
                    }
                    Ok(_) => {}
                    Err(err) => tracing::warn!(error = %err, "partition maintenance failed"),
                }
            }
        })
    }
}

// ---------------------------------------------------------------------------------------------
// Birdie masks, RFI spur scans, offline FCC ULS and station dossier lookups

#[derive(Debug, Clone, Serialize, FromRow)]
pub struct BirdieMask {
    pub id: i64,
    pub receiver_id: String,
    pub freq_hz: i64,
    pub half_bw_hz: i32,
    pub band: Option<String>,
    pub reason: String,
    pub created_by: String,
    pub created_at: DateTime<Utc>,
}

pub const DEFAULT_BIRDIE_HALF_BW_HZ: i32 = 15_000;

#[derive(Debug, Clone, Default, Deserialize)]
pub struct BirdieMaskInput {
    pub receiver_id: String,
    pub freq_hz: i64,
    #[serde(default)]
    pub half_bw_hz: Option<i32>,
    #[serde(default)]
    pub band: Option<String>,
    #[serde(default)]
    pub reason: String,
    #[serde(default)]
    pub created_by: Option<String>,
}

impl BirdieMaskInput {
    fn validate(&self) -> Result<()> {
        let rx = self.receiver_id.trim();
        if rx.is_empty() || rx.len() > 128 || rx.chars().any(char::is_control) {
            return Err(StorageError::Invalid(
                "receiver_id must be 1..128 printable characters".into(),
            ));
        }
        if !(100_000..=6_000_000_000).contains(&self.freq_hz) {
            return Err(StorageError::Invalid(format!(
                "freq_hz {} outside 100 kHz..6 GHz",
                self.freq_hz
            )));
        }
        let half = self.half_bw_hz.unwrap_or(DEFAULT_BIRDIE_HALF_BW_HZ);
        if !(500..=250_000).contains(&half) {
            return Err(StorageError::Invalid(format!(
                "half_bw_hz {half} outside 500..250000"
            )));
        }
        if self.reason.len() > 512 {
            return Err(StorageError::Invalid("reason exceeds 512 bytes".into()));
        }
        if self.created_by.as_deref().is_some_and(|c| c.len() > 64) {
            return Err(StorageError::Invalid("created_by exceeds 64 bytes".into()));
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub enum BirdieMaskKey {
    Id(i64),
    ReceiverFreq(String, i64),
}

#[derive(Debug, Clone)]
pub struct RfiSpurQuery {
    pub from: DateTime<Utc>,
    pub to: DateTime<Utc>,
    pub source: Option<String>,
    pub receiver_id: Option<String>,
    pub band: Option<String>,
    pub min_occ_pct: f32,
    pub limit: usize,
}

#[derive(Debug, Clone)]
pub struct RfiSpurScan {
    pub spurs: Vec<crate::spectrogram::RfiSpur>,
    pub tiles_total: i64,
    pub tiles_scanned: usize,
}

pub const RFI_SCAN_TILE_LIMIT: i64 = 5_000;
pub const APRS_OBSERVATION_LIMIT: i64 = 2_000;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, FromRow)]
pub struct FccLicense {
    pub callsign: String,
    pub frn: String,
    pub entity_name: String,
    pub city: String,
    pub state: String,
    pub zip: String,
    pub operator_class: String,
    pub license_status: String,
    pub grant_date: Option<NaiveDate>,
    pub expired_date: Option<NaiveDate>,
    pub previous_callsign: String,
    pub imported_at: DateTime<Utc>,
}

const FCC_COLUMNS: &str = "callsign, frn, entity_name, city, state, zip, operator_class, license_status, \
     grant_date, expired_date, previous_callsign, imported_at";

#[derive(Debug, Clone, Default)]
pub struct FccSearch {
    pub q: Option<String>,
    pub state: Option<String>,
    /// `None` searches every status.
    pub status: Option<String>,
    pub limit: i64,
}

impl FccSearch {
    /// Trimmed `(q, uppercase state)`, or `None` when neither is given (a status probe).
    /// Validates independently of whether the ULS table holds any rows.
    pub fn validated(&self) -> Result<Option<(Option<String>, Option<String>)>> {
        let text = self
            .q
            .as_deref()
            .map(str::trim)
            .filter(|t| !t.is_empty())
            .map(String::from);
        let state = self
            .state
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_ascii_uppercase);
        if let Some(st) = &state
            && (st.len() != 2 || !st.bytes().all(|b| b.is_ascii_uppercase()))
        {
            return Err(StorageError::Invalid(
                "state must be a 2-letter code".into(),
            ));
        }
        if text.as_ref().is_some_and(|t| t.len() > 64) {
            return Err(StorageError::Invalid("q exceeds 64 bytes".into()));
        }
        Ok((text.is_some() || state.is_some()).then_some((text, state)))
    }
}

/// ULS status as stored (`Active|Expired|Cancelled|Terminated`); `all`/`any` means no filter.
pub fn fcc_status_filter(raw: Option<&str>) -> Result<Option<String>> {
    let Some(v) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(Some("Active".into()));
    };
    Ok(match v.to_ascii_lowercase().as_str() {
        "all" | "any" => None,
        "a" | "active" => Some("Active".into()),
        "e" | "expired" => Some("Expired".into()),
        "c" | "cancelled" | "canceled" => Some("Cancelled".into()),
        "t" | "terminated" => Some("Terminated".into()),
        _ => {
            return Err(StorageError::Invalid(
                "status must be Active, Expired, Cancelled, Terminated or all".into(),
            ));
        }
    })
}

/// Upper bound for a text_pattern_ops range scan over prefix `p` (ASCII alphanumerics only).
fn prefix_upper_bound(p: &str) -> String {
    let mut bytes = p.as_bytes().to_vec();
    if let Some(last) = bytes.last_mut() {
        *last += 1;
    }
    String::from_utf8(bytes).unwrap_or_else(|_| format!("{p}\u{7f}"))
}

impl Storage {
    pub async fn list_birdie_masks(&self, receiver_id: Option<&str>) -> Result<Vec<BirdieMask>> {
        Ok(sqlx::query_as(
            "SELECT id, receiver_id, freq_hz, half_bw_hz, band, reason, created_by, created_at \
             FROM birdie_masks WHERE ($1::text IS NULL OR receiver_id = $1) \
             ORDER BY receiver_id, freq_hz",
        )
        .bind(receiver_id.map(str::trim).filter(|s| !s.is_empty()))
        .fetch_all(&self.pool)
        .await?)
    }

    pub async fn birdie_bin_masks(&self) -> Result<Vec<crate::spectrogram::BinMask>> {
        Ok(self
            .list_birdie_masks(None)
            .await?
            .into_iter()
            .map(|m| crate::spectrogram::BinMask {
                receiver_id: m.receiver_id,
                freq_hz: m.freq_hz,
                half_bw_hz: i64::from(m.half_bw_hz),
            })
            .collect())
    }

    pub async fn upsert_birdie_mask(&self, input: &BirdieMaskInput) -> Result<BirdieMask> {
        input.validate()?;
        let band = input
            .band
            .as_deref()
            .map(str::trim)
            .filter(|b| !b.is_empty())
            .map(|b| {
                crate::scheduler::canonicalize_band(b)
                    .map(String::from)
                    .ok_or_else(|| StorageError::Invalid(format!("unknown band '{b}'")))
            })
            .transpose()?
            .or_else(|| {
                crate::scheduler::band_for_freq(input.freq_hz as u64).map(|b| b.tag.to_string())
            });
        Ok(sqlx::query_as(
            "INSERT INTO birdie_masks (receiver_id, freq_hz, half_bw_hz, band, reason, created_by) \
             VALUES ($1, $2, $3, $4, $5, $6) \
             ON CONFLICT (receiver_id, freq_hz) DO UPDATE SET half_bw_hz = EXCLUDED.half_bw_hz, \
             band = EXCLUDED.band, reason = EXCLUDED.reason, created_by = EXCLUDED.created_by \
             RETURNING id, receiver_id, freq_hz, half_bw_hz, band, reason, created_by, created_at",
        )
        .bind(input.receiver_id.trim())
        .bind(input.freq_hz)
        .bind(input.half_bw_hz.unwrap_or(DEFAULT_BIRDIE_HALF_BW_HZ))
        .bind(band)
        .bind(crate::ham::clean_text(&input.reason, 512))
        .bind(input.created_by.as_deref().unwrap_or("operator"))
        .fetch_one(&self.pool)
        .await?)
    }

    pub async fn delete_birdie_mask(&self, key: &BirdieMaskKey) -> Result<Option<BirdieMask>> {
        let returning =
            "RETURNING id, receiver_id, freq_hz, half_bw_hz, band, reason, created_by, created_at";
        Ok(match key {
            BirdieMaskKey::Id(id) => {
                sqlx::query_as(&format!(
                    "DELETE FROM birdie_masks WHERE id = $1 {returning}"
                ))
                .bind(id)
                .fetch_optional(&self.pool)
                .await?
            }
            BirdieMaskKey::ReceiverFreq(rx, freq) => {
                sqlx::query_as(&format!(
                    "DELETE FROM birdie_masks WHERE receiver_id = $1 AND freq_hz = $2 {returning}"
                ))
                .bind(rx.trim())
                .bind(freq)
                .fetch_optional(&self.pool)
                .await?
            }
        })
    }

    /// Persistent narrowband carriers over a (hash-sampled) window of PSD tiles, excluding
    /// directory-listed channels and flagging spans already covered by a birdie mask.
    pub async fn detect_rfi_spurs(&self, q: &RfiSpurQuery) -> Result<RfiSpurScan> {
        if q.from >= q.to {
            return Err(StorageError::Invalid("from must be before to".into()));
        }
        let filter = TileFilter {
            band: q.band.as_deref(),
            source: q.source.as_deref(),
            receiver_id: q.receiver_id.as_deref(),
            ..Default::default()
        };
        let (total, _, _) = self.baseline_window_stats(&filter, q.from, q.to).await?;
        let tiles = if total > 0 {
            self.baseline_sample(&filter, q.from, q.to, total, RFI_SCAN_TILE_LIMIT)
                .await?
        } else {
            Vec::new()
        };
        let listed: Vec<(i64, Option<String>)> = sqlx::query_as(
            "SELECT c.freq_hz, p.site_tag FROM directory_channels c \
             JOIN directory_profiles p ON p.name = c.profile_name",
        )
        .fetch_all(&self.pool)
        .await?;
        let listed: Vec<crate::spectrogram::ListedChannel> = listed
            .into_iter()
            .map(|(freq_hz, site_tag)| crate::spectrogram::ListedChannel { freq_hz, site_tag })
            .collect();
        let masks = self.birdie_bin_masks().await?;
        let spurs = crate::spectrogram::detect_rfi_spurs(
            &tiles,
            &listed,
            &masks,
            crate::spectrogram::SpurParams {
                min_occ_pct: q.min_occ_pct,
                limit: q.limit.clamp(1, 500),
                ..Default::default()
            },
        );
        Ok(RfiSpurScan {
            spurs,
            tiles_total: total,
            tiles_scanned: tiles.len(),
        })
    }

    /// Inserts or refreshes ULS rows (callsigns stored uppercase). Returns rows written.
    pub async fn fcc_upsert(&self, rows: &[FccLicense]) -> Result<u64> {
        let mut written = 0;
        let mut tx = self.pool.begin().await?;
        for r in rows {
            let Some(cs) = crate::ham::sanitize_callsign(&r.callsign) else {
                continue;
            };
            written += sqlx::query(
                "INSERT INTO fcc_licenses (callsign, frn, entity_name, city, state, zip, operator_class, \
                 license_status, grant_date, expired_date, previous_callsign, imported_at) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12) \
                 ON CONFLICT (callsign) DO UPDATE SET frn = EXCLUDED.frn, entity_name = EXCLUDED.entity_name, \
                 city = EXCLUDED.city, state = EXCLUDED.state, zip = EXCLUDED.zip, \
                 operator_class = EXCLUDED.operator_class, license_status = EXCLUDED.license_status, \
                 grant_date = EXCLUDED.grant_date, expired_date = EXCLUDED.expired_date, \
                 previous_callsign = EXCLUDED.previous_callsign, imported_at = EXCLUDED.imported_at",
            )
            .bind(cs)
            .bind(&r.frn)
            .bind(&r.entity_name)
            .bind(&r.city)
            .bind(r.state.to_ascii_uppercase())
            .bind(&r.zip)
            .bind(&r.operator_class)
            .bind(&r.license_status)
            .bind(r.grant_date)
            .bind(r.expired_date)
            .bind(r.previous_callsign.to_ascii_uppercase())
            .bind(r.imported_at)
            .execute(&mut *tx)
            .await?
            .rows_affected();
        }
        tx.commit().await?;
        Ok(written)
    }

    pub async fn fcc_total(&self) -> Result<i64> {
        let (n,): (i64,) = sqlx::query_as("SELECT count(*)::bigint FROM fcc_licenses")
            .fetch_one(&self.pool)
            .await?;
        Ok(n)
    }

    pub async fn fcc_get(&self, callsign: &str) -> Result<Option<FccLicense>> {
        let Some(cs) = crate::ham::sanitize_callsign(callsign) else {
            return Ok(None);
        };
        Ok(sqlx::query_as(&format!(
            "SELECT {FCC_COLUMNS} FROM fcc_licenses WHERE callsign = $1"
        ))
        .bind(cs)
        .fetch_optional(&self.pool)
        .await?)
    }

    /// Licenses keyed by callsign for every valid callsign in `callsigns`, in one query.
    pub async fn fcc_lookup_batch(
        &self,
        callsigns: &[String],
    ) -> Result<HashMap<String, FccLicense>> {
        let mut wanted: Vec<String> = callsigns
            .iter()
            .filter_map(|c| crate::ham::sanitize_callsign(c))
            .collect();
        wanted.sort();
        wanted.dedup();
        Ok(self
            .fcc_get_many(&wanted)
            .await?
            .into_iter()
            .map(|l| (l.callsign.clone(), l))
            .collect())
    }

    /// APRS packets in `[from, to)`, oldest first: the newest `limit` (at most
    /// `APRS_OBSERVATION_LIMIT + 1`, so callers can detect overflow) when the window holds more.
    pub async fn list_aprs_observations(
        &self,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        source_filter: Option<&str>,
        limit: i64,
    ) -> Result<Vec<ObservationRow>> {
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(format!(
            "SELECT * FROM (SELECT {OBSERVATION_COLUMNS} FROM observations o \
             WHERE o.kind = 'aprs' AND o.ts >= "
        ));
        qb.push_bind(from).push(" AND o.ts < ").push_bind(to);
        push_source_filter(&mut qb, "o.source", source_filter)?;
        qb.push(" ORDER BY o.ts DESC, o.id DESC LIMIT ")
            .push_bind(limit.clamp(1, APRS_OBSERVATION_LIMIT + 1))
            .push(") newest ORDER BY ts ASC, id ASC");
        Ok(qb.build_query_as().fetch_all(&self.pool).await?)
    }

    /// FT8/FT4/WSPR spots in `[from, to)`, oldest first: the newest `limit` (at most
    /// `WEAK_SIGNAL_OBSERVATION_LIMIT + 1`, so callers can detect overflow) when the window holds
    /// more. `mode_filter` is one weak-signal kind; `band_filter` matches like every band filter
    /// (`hf` includes its amateur subbands).
    pub async fn list_weak_signal_observations(
        &self,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        source_filter: Option<&str>,
        mode_filter: Option<&str>,
        band_filter: Option<&str>,
        limit: i64,
    ) -> Result<Vec<ObservationRow>> {
        let limit_max = crate::propagation::WEAK_SIGNAL_OBSERVATION_LIMIT + 1;
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(format!(
            "SELECT * FROM (SELECT {OBSERVATION_COLUMNS} FROM observations o WHERE o.ts >= "
        ));
        qb.push_bind(from).push(" AND o.ts < ").push_bind(to);
        match non_empty(mode_filter) {
            Some(mode) if crate::propagation::is_weak_signal_kind(mode) => {
                qb.push(" AND o.kind = ").push_bind(mode.to_string());
            }
            Some(mode) => {
                return Err(StorageError::Invalid(format!(
                    "mode '{mode}' not one of {:?}",
                    crate::propagation::WEAK_SIGNAL_KINDS
                )));
            }
            None => {
                qb.push(" AND o.kind IN ('ft8', 'ft4', 'wspr')");
            }
        }
        push_source_filter(&mut qb, "o.source", source_filter)?;
        push_band_filter(&mut qb, "o.band", band_filter);
        qb.push(" ORDER BY o.ts DESC, o.id DESC LIMIT ")
            .push_bind(limit.clamp(1, limit_max))
            .push(") newest ORDER BY ts ASC, id ASC");
        Ok(qb.build_query_as().fetch_all(&self.pool).await?)
    }

    /// `(UPPER(callsign), lat, lon)` of positioned directory channels carrying any of
    /// `callsigns`, verified channels first.
    pub async fn directory_callsign_positions(
        &self,
        callsigns: &[String],
    ) -> Result<Vec<(String, f64, f64)>> {
        if callsigns.is_empty() {
            return Ok(Vec::new());
        }
        let wanted: Vec<String> = callsigns.iter().map(|c| c.to_ascii_uppercase()).collect();
        Ok(sqlx::query_as(
            "SELECT upper(callsign), lat, lon FROM directory_channels \
             WHERE callsign <> '' AND upper(callsign) = ANY($1) \
               AND lat IS NOT NULL AND lon IS NOT NULL \
             ORDER BY (verified_at IS NULL), id",
        )
        .bind(&wanted)
        .fetch_all(&self.pool)
        .await?)
    }

    /// Recent APRS packets from `callsign` (any SSID), FT8/FT4/WSPR spots it transmitted (any
    /// portable suffix) and digital voice clips/packets carrying
    /// `talkgroup` and/or `radio_id` (both must match when both are given), newest first, within
    /// `since`, limited to one source class and site when given.
    #[allow(clippy::too_many_arguments)]
    pub async fn rf_identity_hits(
        &self,
        callsign: Option<&str>,
        talkgroup: Option<u32>,
        radio_id: Option<u32>,
        source: Option<&str>,
        site_tag: Option<&str>,
        since: DateTime<Utc>,
        limit: i64,
    ) -> Result<Vec<ObservationRow>> {
        if callsign.is_none() && talkgroup.is_none() && radio_id.is_none() {
            return Ok(Vec::new());
        }
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(format!(
            "SELECT {OBSERVATION_COLUMNS} FROM observations o WHERE o.ts >= "
        ));
        qb.push_bind(since);
        push_source_filter(&mut qb, "o.source", source)?;
        if let Some(site) = non_empty(site_tag) {
            qb.push(" AND lower(o.site_tag) = lower(")
                .push_bind(site.to_string())
                .push(")");
        }
        qb.push(" AND (FALSE");
        if let Some(cs) = callsign {
            qb.push(" OR (o.kind = 'aprs' AND o.payload @> jsonb_build_object('aprs', jsonb_build_object('base_callsign', ")
                .push_bind(cs.to_string())
                .push("::text)))");
            qb.push(" OR (o.kind IN ('ft8', 'ft4', 'wspr') AND (o.payload @> jsonb_build_object('weak_signal', jsonb_build_object('tx_base_callsign', ")
                .push_bind(cs.to_string())
                .push("::text)) OR o.payload @> jsonb_build_object('weak_signal', jsonb_build_object('tx_callsign', ")
                .push_bind(cs.to_string())
                .push("::text))))");
        }
        if talkgroup.is_some() || radio_id.is_some() {
            qb.push(" OR (TRUE");
            if let Some(tg) = talkgroup {
                qb.push(" AND o.payload @> jsonb_build_object('digital_talkgroup', ")
                    .push_bind(i64::from(tg))
                    .push("::bigint)");
            }
            if let Some(id) = radio_id {
                qb.push(" AND o.payload @> jsonb_build_object('digital_source_id', ")
                    .push_bind(i64::from(id))
                    .push("::bigint)");
            }
            qb.push(")");
        }
        qb.push(") ORDER BY o.ts DESC, o.id DESC LIMIT ")
            .push_bind(limit.clamp(1, 200));
        Ok(qb.build_query_as().fetch_all(&self.pool).await?)
    }

    pub async fn fcc_get_many(&self, callsigns: &[String]) -> Result<Vec<FccLicense>> {
        let wanted: Vec<String> = callsigns
            .iter()
            .filter_map(|c| crate::ham::sanitize_callsign(c))
            .collect();
        if wanted.is_empty() {
            return Ok(Vec::new());
        }
        Ok(sqlx::query_as(&format!(
            "SELECT {FCC_COLUMNS} FROM fcc_licenses WHERE callsign = ANY($1) ORDER BY callsign"
        ))
        .bind(&wanted)
        .fetch_all(&self.pool)
        .await?)
    }

    /// Callsign-prefix matches ride `fcc_licenses_prefix_idx` (a `~>=~`/`~<~` range, so even a
    /// generic prepared plan uses it); a query with spaces, or of 3+ characters without digits,
    /// also matches licensee name and city. Exact callsign first.
    pub async fn fcc_search(&self, q: &FccSearch) -> Result<Vec<FccLicense>> {
        let limit = q.limit.clamp(1, 100);
        let Some((text, state)) = q.validated()? else {
            return Err(StorageError::Invalid(
                "give q (callsign, name or city) or state".into(),
            ));
        };
        let text = text.as_deref();
        let push_scope = |qb: &mut QueryBuilder<'_, Postgres>| {
            if let Some(st) = &state {
                qb.push(" AND state = ").push_bind(st.clone());
            }
            if let Some(status) = &q.status {
                qb.push(" AND license_status = ").push_bind(status.clone());
            }
        };
        let mut out: Vec<FccLicense> = Vec::new();
        let Some(text) = text else {
            let mut qb: QueryBuilder<Postgres> =
                QueryBuilder::new(format!("SELECT {FCC_COLUMNS} FROM fcc_licenses WHERE TRUE"));
            push_scope(&mut qb);
            qb.push(" ORDER BY callsign LIMIT ").push_bind(limit);
            return Ok(qb.build_query_as().fetch_all(&self.pool).await?);
        };
        let upper = text.to_ascii_uppercase();
        let callsign_like = upper.len() <= 10 && upper.bytes().all(|b| b.is_ascii_alphanumeric());
        if callsign_like {
            let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(format!(
                "SELECT {FCC_COLUMNS} FROM fcc_licenses WHERE callsign ~>=~ "
            ));
            qb.push_bind(upper.clone())
                .push(" AND callsign ~<~ ")
                .push_bind(prefix_upper_bound(&upper));
            push_scope(&mut qb);
            qb.push(" ORDER BY (callsign = ")
                .push_bind(upper.clone())
                .push(") DESC, length(callsign), callsign LIMIT ")
                .push_bind(limit);
            out = qb.build_query_as().fetch_all(&self.pool).await?;
        }
        let name_like =
            text.contains(' ') || (text.len() >= 3 && !text.bytes().any(|b| b.is_ascii_digit()));
        if name_like && (out.len() as i64) < limit {
            let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(format!(
                "SELECT {FCC_COLUMNS} FROM fcc_licenses WHERE (entity_name ILIKE "
            ));
            let pat = like_pattern(text);
            qb.push_bind(pat.clone())
                .push(" OR city ILIKE ")
                .push_bind(pat)
                .push(")");
            push_scope(&mut qb);
            qb.push(" ORDER BY callsign LIMIT ").push_bind(limit);
            let more: Vec<FccLicense> = qb.build_query_as().fetch_all(&self.pool).await?;
            for r in more {
                if !out.iter().any(|o| o.callsign == r.callsign) {
                    out.push(r);
                }
            }
            out.truncate(limit as usize);
        }
        Ok(out)
    }

    /// Directory channels whose callsign matches, or within `tol_hz` of `freq_hz`.
    pub async fn directory_channels_matching(
        &self,
        callsign: Option<&str>,
        freq_hz: Option<i64>,
        tol_hz: i64,
    ) -> Result<Vec<DirectoryChannel>> {
        let cs = callsign.and_then(crate::ham::sanitize_callsign);
        if cs.is_none() && freq_hz.is_none() {
            return Ok(Vec::new());
        }
        let mut rows: Vec<DirectoryChannel> = sqlx::query_as(&format!(
            "SELECT {DIRECTORY_CHANNEL_COLUMNS} FROM directory_channels \
             WHERE ($1::text IS NOT NULL AND callsign <> '' AND upper(callsign) = $1) \
                OR ($2::bigint IS NOT NULL AND abs(freq_hz - $2) <= $3) \
             ORDER BY profile_name, freq_hz LIMIT 200"
        ))
        .bind(cs)
        .bind(freq_hz)
        .bind(tol_hz.max(0))
        .fetch_all(&self.pool)
        .await?;
        for ch in &mut rows {
            ch.maidenhead = ch
                .lat
                .zip(ch.lon)
                .and_then(|(lat, lon)| lat_lon_to_maidenhead(lat, lon));
        }
        Ok(rows)
    }

    /// The callsign and label of the first directory channel within `tol_hz` of `freq_hz` whose
    /// profile belongs to `site_tag` or to no site. A reception with no site matches only
    /// site-less profiles.
    pub async fn directory_identity_near(
        &self,
        freq_hz: i64,
        tol_hz: i64,
        site_tag: Option<&str>,
    ) -> Result<Option<(String, String)>> {
        Ok(sqlx::query_as(
            "SELECT c.callsign, c.label FROM directory_channels c \
             JOIN directory_profiles p ON p.name = c.profile_name \
             WHERE abs(c.freq_hz - $1) <= $2 \
               AND (p.site_tag IS NULL OR lower(p.site_tag) = lower($3)) \
             ORDER BY c.profile_name, c.freq_hz LIMIT 1",
        )
        .bind(freq_hz)
        .bind(tol_hz.max(0))
        .bind(site_tag)
        .fetch_optional(&self.pool)
        .await?)
    }

    /// Callsigns to bias amateur/GMRS ASR toward: directory callsigns in `[lo, hi]` for the site
    /// (verified channels first, then nearest to `near_hz`), plus callsign tokens found in channel
    /// labels. Only syntactically valid callsigns survive.
    pub async fn directory_prompt_callsigns(
        &self,
        lo_hz: i64,
        hi_hz: i64,
        near_hz: Option<i64>,
        site_tag: Option<&str>,
        limit: usize,
    ) -> Result<Vec<String>> {
        let rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT c.callsign, c.label FROM directory_channels c \
             JOIN directory_profiles p ON p.name = c.profile_name \
             WHERE c.freq_hz BETWEEN $1 AND $2 \
               AND ($4::text IS NULL OR p.site_tag IS NULL OR lower(p.site_tag) = lower($4)) \
             ORDER BY (c.verified_at IS NULL), abs(c.freq_hz - COALESCE($3, c.freq_hz)), c.freq_hz \
             LIMIT 128",
        )
        .bind(lo_hz)
        .bind(hi_hz)
        .bind(near_hz)
        .bind(site_tag.map(str::trim).filter(|s| !s.is_empty()))
        .fetch_all(&self.pool)
        .await?;
        let mut out: Vec<String> = Vec::new();
        for (callsign, label) in rows {
            let found = crate::ham::sanitize_callsign(&callsign)
                .into_iter()
                .chain(crate::ham::extract_callsigns(&label));
            for cs in found {
                if out.len() >= limit {
                    return Ok(out);
                }
                if !out.contains(&cs) {
                    out.push(cs);
                }
            }
        }
        Ok(out)
    }

    /// Most recently active sightings centred within `[lo_hz, hi_hz]`.
    pub async fn sightings_near_freq(
        &self,
        lo_hz: i64,
        hi_hz: i64,
        source: Option<&str>,
        limit: i64,
    ) -> Result<Vec<SightingRow>> {
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(format!(
            "SELECT {} FROM sightings WHERE freq_hz BETWEEN ",
            sighting_select("")
        ));
        qb.push_bind(lo_hz).push(" AND ").push_bind(hi_hz);
        push_source_filter(&mut qb, "source", source)?;
        qb.push(" ORDER BY last_seen_at DESC, id DESC LIMIT ")
            .push_bind(limit.clamp(1, 200));
        Ok(qb.build_query_as().fetch_all(&self.pool).await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fcc_search_validation_is_independent_of_table_contents() {
        let search = |q: Option<&str>, state: Option<&str>| FccSearch {
            q: q.map(String::from),
            state: state.map(String::from),
            status: None,
            limit: 25,
        };
        assert!(search(None, None).validated().unwrap().is_none());
        assert!(search(Some("  "), Some(" ")).validated().unwrap().is_none());
        assert_eq!(
            search(Some(" w7 "), Some("az")).validated().unwrap(),
            Some((Some("w7".into()), Some("AZ".into())))
        );
        for (q, st) in [
            (None, Some("ZZZ")),
            (None, Some("A1")),
            (Some("x".repeat(65)), None),
        ] {
            assert!(
                search(q.as_deref(), st).validated().is_err(),
                "{q:?} {st:?}"
            );
        }
    }

    #[test]
    fn directory_channel_normalize_infers_split_pl_and_rejects_offset_overflow() {
        let ch = |tx: Option<f32>, rx: Option<f32>, off: Option<i64>| DirectoryChannelInput {
            freq_hz: 146_940_000,
            bw_hz: 25_000,
            mode: "nfm".into(),
            offset_hz: off,
            tx_ctcss_hz: tx,
            rx_ctcss_hz: rx,
            ..Default::default()
        };
        let mode = |tx, rx| ch(tx, rx, None).normalize().unwrap().tone_mode;
        assert_eq!(mode(Some(162.2), Some(100.0)).as_deref(), Some("cross"));
        assert_eq!(mode(Some(100.0), Some(100.0)).as_deref(), Some("tsql"));
        assert_eq!(mode(Some(100.0), Some(100.04)).as_deref(), Some("tsql"));
        assert_eq!(mode(Some(100.0), None).as_deref(), Some("tone"));
        for off in [i64::MIN, i64::MAX, 1_000_000_001, -146_940_000] {
            assert!(ch(None, None, Some(off)).normalize().is_err(), "{off}");
        }
        assert!(ch(None, None, Some(-600_000)).normalize().is_ok());
        assert!(ch(None, None, Some(1_000_000_000)).normalize().is_ok());
    }

    #[test]
    fn blob_keys_are_deterministic_and_reject_traversal() {
        let id = sparks_proto::new_uuid_v7();
        // The day directory follows the observation's partition timestamp, not the UUID mint
        // time, so replayed or rewound observations prune with their partition.
        let ts = Utc.with_ymd_and_hms(2026, 3, 9, 23, 59, 59).unwrap();
        let key = BlobStore::observation_key(id, ts, "audio.wav").unwrap();
        assert_eq!(key, format!("obs/2026-03-09/{id}/audio.wav"));
        assert!(validate_blob_key(&key).is_ok());
        for bad in [
            "../etc/passwd",
            "obs/../../x",
            "/abs/path",
            "obs//x",
            "obs/.hidden",
            "obs/a\\b",
            "obs/./x",
            "",
        ] {
            assert!(validate_blob_key(bad).is_err(), "{bad} accepted");
        }
        assert!(BlobStore::observation_key(id, ts, "../x").is_err());
        assert!(BlobStore::observation_key(id, ts, ".x.part").is_err());
    }

    #[tokio::test]
    async fn blob_writer_commits_atomically() {
        let root =
            std::env::temp_dir().join(format!("sparks-blob-{}", sparks_proto::new_uuid_v7()));
        let store = BlobStore::new(&root);
        store.put("obs/2026-12-07/x/a.bin", b"hello").await.unwrap();
        assert_eq!(
            store.read("obs/2026-12-07/x/a.bin").await.unwrap(),
            b"hello"
        );
        let leftovers: Vec<_> = std::fs::read_dir(root.join("obs/2026-12-07/x"))
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().ends_with(".part"))
            .collect();
        assert!(leftovers.is_empty());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn partition_window_covers_lookback_and_lookahead() {
        let now = Utc.with_ymd_and_hms(2026, 12, 7, 12, 0, 0).unwrap();
        let daily = planned_partitions(PartitionCadence::Daily, now);
        assert_eq!(
            daily.first().unwrap().0,
            NaiveDate::from_ymd_opt(2026, 12, 5).unwrap()
        );
        assert_eq!(
            daily.last().unwrap().0,
            NaiveDate::from_ymd_opt(2026, 12, 21).unwrap()
        );
        assert_eq!(daily.len(), 17);
        let weekly = planned_partitions(PartitionCadence::Weekly, now);
        assert_eq!(
            weekly.first().unwrap().0,
            NaiveDate::from_ymd_opt(2026, 11, 30).unwrap()
        );
        assert!(weekly.last().unwrap().1 > NaiveDate::from_ymd_opt(2026, 12, 21).unwrap());
        assert!(weekly.windows(2).all(|w| w[0].1 == w[1].0));
        assert_eq!(
            partition_name("observations", weekly[0].0),
            "observations_p20261130"
        );
        assert_eq!(
            parse_partition_start("observations", "observations_p20261130"),
            Some(NaiveDate::from_ymd_opt(2026, 11, 30).unwrap())
        );
        assert_eq!(
            parse_partition_start("adsb_tracks", "observations_p20261130"),
            None
        );
    }

    #[test]
    fn partition_expiry_respects_retention() {
        let now = Utc.with_ymd_and_hms(2026, 12, 7, 12, 0, 0).unwrap();
        let d = |y, m, dd| NaiveDate::from_ymd_opt(y, m, dd).unwrap();
        assert!(partition_expired(
            PartitionCadence::Daily,
            d(2026, 11, 22),
            14,
            now
        ));
        assert!(!partition_expired(
            PartitionCadence::Daily,
            d(2026, 11, 23),
            14,
            now
        ));
        assert!(!partition_expired(
            PartitionCadence::Weekly,
            d(2026, 11, 30),
            1,
            now
        ));
    }

    #[test]
    fn coverage_merges_intervals_fallback_and_unknown_with_band_attribution() {
        let t0 = Utc.with_ymd_and_hms(2026, 12, 8, 0, 0, 0).unwrap();
        let t = |s: i64| t0 + chrono::Duration::seconds(s);
        let row = |rx: &str, state: &str, band: Option<&str>, a: i64, b: Option<i64>| {
            ReceiverIntervalRow {
                id: a,
                receiver_id: rx.into(),
                node_id: "node".into(),
                site_tag: "phx".into(),
                source: "physical".into(),
                state: state.into(),
                band: band.map(String::from),
                center_freq_hz: None,
                usable_bw_hz: Some(2_000_000),
                allocation_id: None,
                reason: "x".into(),
                started_at: t(a),
                ended_at: b.map(t),
            }
        };
        let q = CoverageQuery {
            from: t(0),
            to: t(1_000),
            now: t(900),
            source: Some("physical".into()),
            receiver_id: None,
            band: Some("ham:2m".into()),
        };
        // rx-a: interval history starts at 300; PSD tiles explain 0..200 before it.
        let intervals = vec![
            row("rx-a", "active_settled", Some("2m"), 300, Some(500)),
            row("rx-a", "active_settled", Some("airband"), 500, Some(600)),
            row("rx-a", "unsettled", Some("airband"), 600, Some(650)),
            row("rx-a", "offline", None, 650, Some(700)),
            row("rx-a", "active_settled", Some("2m"), 700, None),
        ];
        let first_seen: HashMap<String, DateTime<Utc>> = [("rx-a".to_string(), t(300))].into();
        let fallback = vec![
            SpectrumFallbackRun {
                receiver_id: "rx-a".into(),
                source: "physical".into(),
                site_tag: "phx".into(),
                band: Some("2m".into()),
                center_freq_hz: Some(146_520_000),
                started_at: t(-10),
                ended_at: t(200),
            },
            // Overlaps the first logged interval: clipped at first_seen.
            SpectrumFallbackRun {
                receiver_id: "rx-a".into(),
                source: "physical".into(),
                site_tag: "phx".into(),
                band: Some("2m".into()),
                center_freq_hz: None,
                started_at: t(250),
                ended_at: t(400),
            },
            SpectrumFallbackRun {
                receiver_id: "rx-legacy".into(),
                source: "physical".into(),
                site_tag: "phx".into(),
                band: None,
                center_freq_hz: Some(119_200_000),
                started_at: t(100),
                ended_at: t(400),
            },
        ];
        let extra = vec![
            (
                "rx-idle".to_string(),
                "phx".to_string(),
                "physical".to_string(),
            ),
            (
                "rx-sim".to_string(),
                "phx".to_string(),
                "virtual".to_string(),
            ),
        ];
        let report = build_coverage(&q, intervals, &first_seen, fallback, &extra);
        assert_eq!(report.effective_to, t(900));
        assert_eq!(report.origin, "mixed");
        assert_eq!(report.band.as_deref(), Some("2m"));
        let ids: Vec<&str> = report
            .receivers
            .iter()
            .map(|r| r.receiver_id.as_str())
            .collect();
        assert_eq!(
            ids,
            ["rx-a", "rx-idle", "rx-legacy"],
            "virtual extras are filtered out"
        );

        let a = &report.receivers[0];
        assert_eq!(a.origin, "mixed");
        assert_eq!(a.first_interval_at, Some(t(300)));
        let s = &a.summary;
        assert_eq!(s.total_secs, 900.0);
        // 0..200 + 250..300 fallback, 300..500 2m, 500..600 airband, 700..900 2m (open).
        assert_eq!(s.settled_secs, 200.0 + 50.0 + 200.0 + 100.0 + 200.0);
        assert_eq!(s.unsettled_secs, 50.0);
        assert_eq!(s.offline_secs, 50.0);
        assert_eq!(s.unknown_secs, 50.0, "200..250 has no record");
        assert_eq!(s.band_secs["2m"], 650.0);
        assert_eq!(s.band_secs["airband"], 100.0);
        assert_eq!(s.settled_pct, 83.33);
        let g = a.gap_for_band.as_ref().unwrap();
        assert_eq!(g.on_band_secs, 650.0);
        assert_eq!(g.tuned_elsewhere_secs, 100.0);
        assert_eq!(g.unsettled_secs, 50.0);
        assert_eq!(g.offline_secs, 50.0);
        assert_eq!(g.unknown_secs, 50.0);
        let open = a.intervals.last().unwrap();
        assert!(open.open);
        assert_eq!(open.ended_at, t(900), "open interval runs to now");
        assert_eq!(open.attribution, Some("on_band"));
        assert!(
            a.intervals
                .iter()
                .any(|i| i.attribution == Some("tuned_elsewhere")
                    && i.band.as_deref() == Some("airband")),
            "other bands stay in the list for gap attribution"
        );
        let fb: Vec<_> = a
            .intervals
            .iter()
            .filter(|i| i.origin == "spectrum_fallback")
            .collect();
        assert_eq!(fb.len(), 2);
        assert_eq!((fb[0].started_at, fb[0].ended_at), (t(0), t(200)));
        assert_eq!((fb[1].started_at, fb[1].ended_at), (t(250), t(300)));
        assert_eq!(a.unknown_spans.len(), 1);

        let idle = &report.receivers[1];
        assert_eq!(idle.origin, "none");
        assert_eq!(idle.summary.unknown_secs, 900.0);
        assert_eq!(idle.summary.unknown_pct, 100.0);

        let legacy = &report.receivers[2];
        assert_eq!(legacy.origin, "spectrum_fallback");
        assert_eq!(
            legacy.intervals[0].band.as_deref(),
            Some("airband"),
            "band from centre"
        );
        assert_eq!(legacy.intervals[0].attribution, Some("tuned_elsewhere"));
        assert_eq!(legacy.summary.settled_secs, 300.0);
    }

    #[test]
    fn coverage_for_hf_counts_settled_time_on_any_hf_ham_band() {
        let t0 = Utc.with_ymd_and_hms(2026, 12, 8, 0, 0, 0).unwrap();
        let t = |s: i64| t0 + chrono::Duration::seconds(s);
        let row = |id: i64, band: &str, a: i64, b: i64| ReceiverIntervalRow {
            id,
            receiver_id: "rx".into(),
            node_id: "node".into(),
            site_tag: "phx".into(),
            source: "physical".into(),
            state: "active_settled".into(),
            band: Some(band.into()),
            center_freq_hz: None,
            usable_bw_hz: None,
            allocation_id: None,
            reason: String::new(),
            started_at: t(a),
            ended_at: Some(t(b)),
        };
        let q = CoverageQuery {
            from: t(0),
            to: t(300),
            now: t(1_000),
            source: None,
            receiver_id: None,
            band: Some("hf".into()),
        };
        let report = build_coverage(
            &q,
            vec![
                row(1, "20m", 0, 100),
                row(2, "ham:40m", 100, 200),
                row(3, "airband", 200, 300),
            ],
            &[("rx".to_string(), t(0))].into(),
            Vec::new(),
            &[],
        );
        let g = report.receivers[0].gap_for_band.as_ref().unwrap();
        assert_eq!(g.on_band_secs, 200.0);
        assert_eq!(g.tuned_elsewhere_secs, 100.0);
        let attr: Vec<_> = report.receivers[0]
            .intervals
            .iter()
            .map(|i| i.attribution)
            .collect();
        assert_eq!(
            attr,
            [Some("on_band"), Some("on_band"), Some("tuned_elsewhere")]
        );
    }

    #[test]
    fn coverage_without_band_has_no_attribution_and_counts_overlap_once() {
        let t0 = Utc.with_ymd_and_hms(2026, 12, 8, 0, 0, 0).unwrap();
        let t = |s: i64| t0 + chrono::Duration::seconds(s);
        let row = |id: i64, a: i64, b: i64| ReceiverIntervalRow {
            id,
            receiver_id: "rx".into(),
            node_id: "node".into(),
            site_tag: "phx".into(),
            source: "physical".into(),
            state: "active_settled".into(),
            band: Some("airband".into()),
            center_freq_hz: None,
            usable_bw_hz: None,
            allocation_id: None,
            reason: String::new(),
            started_at: t(a),
            ended_at: Some(t(b)),
        };
        let q = CoverageQuery {
            from: t(0),
            to: t(100),
            now: t(1_000),
            source: None,
            receiver_id: None,
            band: None,
        };
        let report = build_coverage(
            &q,
            vec![row(1, -50, 60), row(2, 40, 80)],
            &[("rx".to_string(), t(-50))].into(),
            Vec::new(),
            &[],
        );
        assert_eq!(report.origin, "intervals");
        assert_eq!(report.source, "all");
        let rx = &report.receivers[0];
        assert!(rx.gap_for_band.is_none());
        assert!(rx.intervals.iter().all(|i| i.attribution.is_none()));
        assert_eq!(rx.summary.settled_secs, 80.0);
        assert_eq!(rx.summary.unknown_secs, 20.0);
        assert_eq!(rx.intervals[0].started_at, t(0), "clamped to from");
        assert!(!report.intervals_truncated);

        let future = CoverageQuery {
            from: t(2_000),
            to: t(3_000),
            ..q
        };
        let report = build_coverage(
            &future,
            vec![row(1, -50, 60)],
            &[("rx".to_string(), t(-50))].into(),
            Vec::new(),
            &[],
        );
        assert_eq!(report.effective_to, t(2_000), "never before from");
        let rx = &report.receivers[0];
        assert_eq!(rx.summary.total_secs, 0.0);
        assert!(rx.unknown_spans.is_empty());
    }

    #[test]
    fn directory_input_validation() {
        let mut input = DirectoryProfileInput {
            name: "airband:kphx".into(),
            site_tag: Some("phx".into()),
            description: "PHX tower".into(),
            channels: vec![DirectoryChannelInput {
                freq_hz: 118_700_000,
                bw_hz: 8_330,
                mode: "am".into(),
                label: "PHX TWR".into(),
                source_uri: None,
                lat: None,
                lon: None,
                ..Default::default()
            }],
        };
        assert!(input.validate().is_ok());
        input.channels[0].lat = Some(33.4343);
        assert!(input.validate().is_err(), "lat without lon");
        input.channels[0].lon = Some(-112.0116);
        assert!(input.validate().is_ok());
        input.channels[0].lon = Some(-212.0);
        assert!(input.validate().is_err(), "lon out of range");
        input.channels[0].lat = Some(f64::NAN);
        input.channels[0].lon = Some(-112.0);
        assert!(input.validate().is_err(), "NaN lat");
        input.channels[0].lat = None;
        input.channels[0].lon = None;
        input.name = "Airband KPHX; DROP".into();
        assert!(input.validate().is_err());
        input.name = "airband:kphx".into();
        input.channels[0].mode = "usb-tx".into();
        assert!(input.validate().is_err());
    }

    #[tokio::test]
    async fn blob_writer_commit_once_is_write_once_and_idempotent() {
        let root =
            std::env::temp_dir().join(format!("sparks-blob-once-{}", sparks_proto::new_uuid_v7()));
        let store = BlobStore::new(&root);
        let key = "obs/2026-12-07/x/spectrogram.png";

        let mut w1 = store.writer(key).await.unwrap();
        w1.write(b"png-bytes-v1").await.unwrap();
        assert_eq!(w1.commit_once().await.unwrap(), (key.to_string(), true));

        // Identical retry succeeds idempotently without reporting newly created.
        let mut w2 = store.writer(key).await.unwrap();
        w2.write(b"png-bytes-v1").await.unwrap();
        assert_eq!(w2.commit_once().await.unwrap(), (key.to_string(), false));

        // Conflicting overwrite attempt is rejected and leaves original bytes intact.
        let mut w3 = store.writer(key).await.unwrap();
        w3.write(b"tampered-bytes").await.unwrap();
        assert!(matches!(
            w3.commit_once().await,
            Err(StorageError::Conflict(_))
        ));
        assert_eq!(store.read(key).await.unwrap(), b"png-bytes-v1");

        let leftovers: Vec<_> = std::fs::read_dir(root.join("obs/2026-12-07/x"))
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().ends_with(".part"))
            .collect();
        assert!(leftovers.is_empty());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn like_pattern_escapes_wildcards() {
        assert_eq!(like_pattern("50%_x"), "%50\\%\\_x%");
    }

    #[test]
    fn adsb_from_pb_preserves_missing_optional_fields() {
        let frame = pb::AdsbFrameEvent {
            event_id: sparks_proto::new_uuid_v7().to_string(),
            ts_unix_ms: Utc::now().timestamp_millis(),
            receiver_id: "rx-1".into(),
            site_tag: "phx".into(),
            icao_hex: "A1B2C3".into(),
            lat: 33.45,
            lon: -112.07,
            alt_baro_ft: None,
            track_deg: None,
            gs_kt: None,
            snr_db: None,
            ..Default::default()
        };
        let pt = AdsbTrackPoint::from_pb(&frame).unwrap();
        assert_eq!(pt.alt_baro_ft, None);
        assert_eq!(pt.track_deg, None);
        assert_eq!(pt.gs_kt, None);
    }

    #[test]
    fn aggregate_channel_activity_counts_distinct_tiles_not_fft_bins() {
        let now = Utc::now();
        // 586 Hz bins across a 12.5 kHz raster cell: 5 bins per tile fall into 146.9375 MHz.
        let mk = |ts| SpectrumTile {
            ts,
            receiver_id: "rx-1".into(),
            site_tag: "phx".into(),
            band: "2m".into(),
            center_freq_hz: 146_937_500,
            bin_width_hz: 586,
            observed_secs: 5,
            p50_db_x10: vec![-900, -900, -900, -900, -900],
            p95_db_x10: vec![-880, -860, -700, -860, -880],
            max_db_x10: vec![-850, -840, -680, -840, -850],
            occ_pct: vec![0, 5, 80, 5, 0],
            gain_db: 29.7,
            source: "physical".into(),
        };
        let tiles = vec![mk(now - chrono::Duration::seconds(10)), mk(now)];
        let rows = aggregate_channel_activity(
            &tiles,
            &ChannelActivityQuery {
                raster_hz: Some(12_500),
                min_occ_pct: Some(50.0),
                ..Default::default()
            },
        );
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].tiles, 2);
        assert!((rows[0].mean_occ_pct - 80.0).abs() < 0.2);
        assert!((rows[0].snr_db - 20.0).abs() < 0.2);
    }

    #[test]
    fn track_sample_stride_respects_budget_and_endpoints() {
        for (total, limit) in [(1001, 1000), (19_619, 1000), (25, 5), (6, 3), (11, 5)] {
            let stride = track_sample_stride(total, limit);
            let kept = (1..=total)
                .filter(|&rn| rn == 1 || rn == total || (rn - 1) % stride == 0)
                .collect::<Vec<_>>();
            assert_eq!(*kept.first().unwrap(), 1);
            assert_eq!(*kept.last().unwrap(), total);
            assert!(
                kept.len() as i64 <= limit,
                "total={total} limit={limit} stride={stride} kept={}",
                kept.len()
            );
        }
    }
}
