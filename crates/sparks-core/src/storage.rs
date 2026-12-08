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

use crate::sightings;
use crate::views::split_untrusted;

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

    pub fn observation_key(
        observation_id: Uuid,
        fallback_ts: DateTime<Utc>,
        artifact: &str,
    ) -> Result<String> {
        let artifact = sanitize_artifact_name(artifact)?;
        let day = sparks_proto::uuidv7_timestamp(observation_id)
            .filter(|_| observation_id.get_version_num() == 7)
            .unwrap_or(fallback_ts)
            .format("%Y-%m-%d");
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

    pub async fn remove_observation_day(&self, day: NaiveDate) -> Result<()> {
        let dir = self
            .root
            .join("obs")
            .join(day.format("%Y-%m-%d").to_string());
        match tokio::fs::remove_dir_all(&dir).await {
            Ok(()) => Ok(()),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(err) => Err(err.into()),
        }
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
}

const OBSERVATION_COLUMNS: &str = "ts, id, kind, band, freq_hz, bw_hz, snr_db, gain_db, adc_clip_pct, \
     receiver_id, site_tag, watch_id, reflex_bundle_id, payload, untrusted_rf_text, evidence_keys, \
     policy_class, retain_until";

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
}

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
}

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
        })
    }
}

pub const DIRECTORY_MODES: &[&str] = &["am", "nfm", "wfm", "wfm_mpx", "raw_adsb", "raw_iq"];

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct DirectoryChannelInput {
    pub freq_hz: i64,
    #[serde(default = "default_channel_bw")]
    pub bw_hz: i32,
    pub mode: String,
    #[serde(default)]
    pub label: String,
    #[serde(default)]
    pub source_uri: Option<String>,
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
            if !(100_000..=6_000_000_000).contains(&ch.freq_hz) {
                return Err(StorageError::Invalid(format!(
                    "channel freq_hz {} outside 100 kHz..6 GHz",
                    ch.freq_hz
                )));
            }
            if !(1..=10_000_000).contains(&ch.bw_hz) {
                return Err(StorageError::Invalid(format!(
                    "channel bw_hz {} outside 1 Hz..10 MHz",
                    ch.bw_hz
                )));
            }
            if !DIRECTORY_MODES.contains(&ch.mode.as_str()) {
                return Err(StorageError::Invalid(format!(
                    "channel mode '{}' not one of {DIRECTORY_MODES:?}",
                    ch.mode
                )));
            }
            if ch.label.len() > 128 || ch.source_uri.as_ref().is_some_and(|s| s.len() > 512) {
                return Err(StorageError::Invalid(
                    "channel label/source_uri too long".into(),
                ));
            }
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
}

#[derive(Debug, Clone)]
pub struct BaselineDiffQuery<'a> {
    pub band: Option<&'a str>,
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
        sqlx::raw_sql(&ddl).execute(&self.pool).await?;
        tracing::info!(table, partition = %name, "created missing partition on demand");
        Ok(())
    }

    pub async fn insert_spectrum_tile(&self, tile: &SpectrumTile) -> Result<bool> {
        for attempt in 0..2 {
            let res = sqlx::query(
                "INSERT INTO spectrum_bins (ts, receiver_id, site_tag, band, center_freq_hz, bin_width_hz, \
                 observed_secs, gain_db, p50_db_x10, p95_db_x10, max_db_x10, occ_pct) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12) \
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

    pub async fn heatmap(
        &self,
        band: Option<&str>,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        freq_range: Option<(i64, i64)>,
        limit: i64,
    ) -> Result<Vec<SpectrumTile>> {
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
            "SELECT ts, receiver_id, site_tag, band, center_freq_hz, bin_width_hz, observed_secs, gain_db, \
             p50_db_x10, p95_db_x10, max_db_x10, occ_pct FROM spectrum_bins WHERE ts >= ",
        );
        qb.push_bind(from).push(" AND ts < ").push_bind(to);
        if let Some(band) = band.filter(|b| !b.is_empty() && *b != "all") {
            qb.push(" AND band = ").push_bind(band.to_string());
        }
        if let Some((lo, hi)) = freq_range {
            qb.push(" AND center_freq_hz BETWEEN ")
                .push_bind(lo - 3_000_000)
                .push(" AND ")
                .push_bind(hi + 3_000_000);
        }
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
                 policy_class, retain_until) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18) \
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

    pub async fn attach_artifact(&self, obs: &NewObservation) -> Result<()> {
        for attempt in 0..2 {
            let res = sqlx::query(
                "INSERT INTO observations (ts, id, kind, band, freq_hz, bw_hz, receiver_id, site_tag, \
                 reflex_bundle_id, payload, evidence_keys, policy_class) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12) \
                 ON CONFLICT (ts, id) DO UPDATE SET evidence_keys = observations.evidence_keys || EXCLUDED.evidence_keys",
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
        qb.build().execute(&self.pool).await?;
        Ok(())
    }

    pub async fn query_take(&self, q: &TakeQuery) -> Result<Vec<ObservationRow>> {
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(format!(
            "SELECT {OBSERVATION_COLUMNS} FROM observations o WHERE TRUE"
        ));
        if let Some(band) = q.band.as_deref().filter(|b| !b.is_empty() && *b != "all") {
            qb.push(" AND o.band = ").push_bind(band.to_string());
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
        if let Some(kind) = q.kind.as_deref().filter(|k| !k.is_empty()) {
            qb.push(" AND o.kind = ").push_bind(kind.to_string());
        }
        if let Some(rx) = q.receiver_id.as_deref().filter(|r| !r.is_empty()) {
            qb.push(" AND o.receiver_id = ").push_bind(rx.to_string());
        }
        if let Some(raw) = q.callsign.as_deref().filter(|c| !c.is_empty()) {
            let callsign = sparks_proto::sanitize_adsb_callsign(raw).ok_or_else(|| {
                StorageError::Invalid("callsign must match ^[A-Z0-9]{1,8}$".into())
            })?;
            qb.push(" AND o.payload @> jsonb_build_object('callsign', ")
                .push_bind(callsign)
                .push("::text)");
        }
        if let Some(bundle) = q.reflex_bundle_id {
            qb.push(" AND (o.reflex_bundle_id = ")
                .push_bind(bundle)
                .push(" OR o.id IN (SELECT observation_id FROM reflex_bundle_members WHERE bundle_id = ")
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
        qb.push(" ORDER BY o.ts DESC LIMIT ")
            .push_bind(q.limit.unwrap_or(200).clamp(1, 1_000));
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
                 track_deg, gs_kt, squawk, on_ground) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12) \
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
        limit: i64,
    ) -> Result<Vec<AdsbTrackPoint>> {
        Ok(sqlx::query_as(
            "SELECT ts, icao_hex, callsign, receiver_id, site_tag, lat, lon, alt_baro_ft, track_deg, gs_kt, \
             squawk, on_ground FROM adsb_tracks WHERE ts >= $1 AND ts < $2 ORDER BY icao_hex, ts LIMIT $3",
        )
        .bind(from)
        .bind(to)
        .bind(limit.clamp(1, 200_000))
        .fetch_all(&self.pool)
        .await?)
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
             AND ($2::text IS NULL OR p.site_tag IS NULL OR p.site_tag = $2) \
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
            sqlx::query_as(
                "SELECT id, profile_name, freq_hz, bw_hz, mode, label, source_uri, updated_by, verified_at, \
                 last_heard_snr_db FROM directory_channels WHERE profile_name = ANY($1) \
                 ORDER BY profile_name, freq_hz",
            )
            .bind(&names)
            .fetch_all(&self.pool)
            .await?
        };
        let mut by_profile: HashMap<String, Vec<DirectoryChannel>> = HashMap::new();
        for ch in channels {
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
        let freqs: Vec<i64> = input.channels.iter().map(|c| c.freq_hz).collect();
        let modes: Vec<String> = input.channels.iter().map(|c| c.mode.clone()).collect();
        sqlx::query(
            "DELETE FROM directory_channels d WHERE d.profile_name = $1 AND NOT EXISTS ( \
             SELECT 1 FROM UNNEST($2::bigint[], $3::text[]) AS k(f, m) WHERE k.f = d.freq_hz AND k.m = d.mode)",
        )
        .bind(&input.name)
        .bind(&freqs)
        .bind(&modes)
        .execute(&mut *tx)
        .await?;
        for ch in &input.channels {
            sqlx::query(
                "INSERT INTO directory_channels (profile_name, freq_hz, bw_hz, mode, label, source_uri, updated_by) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7) ON CONFLICT (profile_name, freq_hz, mode) DO UPDATE SET \
                 bw_hz = EXCLUDED.bw_hz, label = EXCLUDED.label, source_uri = EXCLUDED.source_uri, \
                 updated_by = EXCLUDED.updated_by",
            )
            .bind(&input.name)
            .bind(ch.freq_hz)
            .bind(ch.bw_hz)
            .bind(&ch.mode)
            .bind(&ch.label)
            .bind(&ch.source_uri)
            .bind(updated_by)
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
             AND ($3::text IS NULL OR p.site_tag IS NULL OR lower(p.site_tag) = lower($3))",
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
                 confidence, rationale) VALUES ($1, $2, $3, $4, $5, $6, $7) \
                 RETURNING id, observation_id, observation_ts, emitter_id, origin, confidence, rationale, created_at",
            )
            .bind(sparks_proto::new_uuid_v7())
            .bind(obs_id)
            .bind(obs_ts)
            .bind(emitter.id)
            .bind(&input.origin)
            .bind(input.confidence)
            .bind(&input.rationale)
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
             j.origin, j.confidence, j.rationale, j.created_at FROM identity_judgments j \
             JOIN emitters e ON e.id = j.emitter_id WHERE j.observation_id = ANY($1) ORDER BY j.created_at",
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
            "INSERT INTO triggers (id, name, kind, filter, webhook_target, reflex_capture, enabled, created_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
        )
        .bind(t.id)
        .bind(&t.name)
        .bind(&t.kind)
        .bind(&t.filter)
        .bind(&t.webhook_target)
        .bind(t.reflex_capture)
        .bind(t.enabled)
        .bind(t.created_at)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn list_triggers(&self, enabled_only: bool) -> Result<Vec<TriggerRecord>> {
        Ok(sqlx::query_as(
            "SELECT id, name, kind, filter, webhook_target, reflex_capture, enabled, created_at FROM triggers \
             WHERE NOT $1 OR enabled ORDER BY created_at",
        )
        .bind(enabled_only)
        .fetch_all(&self.pool)
        .await?)
    }

    pub async fn heatmap_recent(
        &self,
        band: Option<&str>,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        limit: i64,
    ) -> Result<Vec<SpectrumTile>> {
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
            "SELECT ts, receiver_id, site_tag, band, center_freq_hz, bin_width_hz, observed_secs, gain_db, \
             p50_db_x10, p95_db_x10, max_db_x10, occ_pct FROM spectrum_bins WHERE ts >= ",
        );
        qb.push_bind(from).push(" AND ts < ").push_bind(to);
        if let Some(band) = band.filter(|b| !b.is_empty() && *b != "all") {
            qb.push(" AND band = ").push_bind(band.to_string());
        }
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
        band: Option<&str>,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Result<(i64, Option<DateTime<Utc>>, Option<DateTime<Utc>>)> {
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
            "SELECT count(*)::bigint, min(ts), max(ts) FROM spectrum_bins WHERE ts >= ",
        );
        qb.push_bind(from).push(" AND ts < ").push_bind(to);
        if let Some(band) = band.filter(|b| !b.is_empty() && *b != "all") {
            qb.push(" AND band = ").push_bind(band.to_string());
        }
        Ok(qb.build_query_as().fetch_one(&self.pool).await?)
    }

    async fn baseline_sample(
        &self,
        band: Option<&str>,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        total_tiles: i64,
        limit: i64,
    ) -> Result<Vec<SpectrumTile>> {
        let limit = limit.clamp(1, 5_000);
        if total_tiles <= limit {
            return self.heatmap_recent(band, from, to, limit).await;
        }
        // Aim slightly below `limit` so the hash sample spans the entire baseline window
        // without truncating the oldest tail and without aliasing periodic multi-receiver cycles.
        let target = ((limit * 9) / 10).max(1);
        let stride = ((total_tiles + target - 1) / target).max(1);
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
            "SELECT ts, receiver_id, site_tag, band, center_freq_hz, bin_width_hz, \
                    observed_secs, gain_db, p50_db_x10, p95_db_x10, max_db_x10, occ_pct \
             FROM spectrum_bins WHERE ts >= ",
        );
        qb.push_bind(from).push(" AND ts < ").push_bind(to);
        if let Some(band) = band.filter(|b| !b.is_empty() && *b != "all") {
            qb.push(" AND band = ").push_bind(band.to_string());
        }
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
        let (total_baseline, min_ts, max_ts) = self
            .baseline_window_stats(q.band, q.baseline_from, q.recent_from)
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
            .heatmap_recent(q.band, q.recent_from, q.recent_to, 2_500)
            .await?;
        let baseline = if total_baseline > 0 {
            self.baseline_sample(
                q.band,
                q.baseline_from,
                q.recent_from,
                total_baseline,
                5_000,
            )
            .await?
        } else {
            Vec::new()
        };
        Ok(crate::spectrogram::compute_baseline_diff_report(
            &recent,
            &baseline,
            Some(total_baseline_usize),
            Some(span_hours),
            requested_hours,
            q.min_delta_occ_pct,
            q.min_delta_db,
            q.min_baseline_tiles,
            q.require_mature,
            q.limit.clamp(1, 200),
        ))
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
}

impl SightingQuery {
    pub fn validate(&self) -> Result<()> {
        if let Some(kind) = self.kind.as_deref().filter(|k| !k.is_empty())
            && !sightings::KINDS.contains(&kind)
        {
            return Err(StorageError::Invalid(format!(
                "sighting kind must be one of {:?}",
                sightings::KINDS
            )));
        }
        if let Some(status) = self.status.as_deref().filter(|s| !s.is_empty())
            && !sightings::STATUSES.contains(&status)
        {
            return Err(StorageError::Invalid(
                "sighting status must be active | closed".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct SightingDetail {
    pub sighting: SightingRow,
    pub observations: Vec<ObservationRow>,
    pub track_points: Vec<AdsbTrackPoint>,
    pub child_sightings: Vec<SightingRow>,
    pub judgments: Vec<JudgmentView>,
}

const SIGHTING_BASE_COLUMNS: &str = "id, kind, session_key, started_at, last_seen_at, band, freq_hz, site_tag, \
     receiver_id, reflex_bundle_id, title, item_count, summary, untrusted_rf_payload, created_at, updated_at";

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
            .bind(format!("sighting|{}|{}", g.kind, g.session_key))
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
                "SELECT id, status, started_at, last_seen_at, band, freq_hz, summary, untrusted_rf_payload FROM sightings \
                 WHERE kind = $1 AND session_key = $2 \
                 ORDER BY last_seen_at DESC LIMIT 1 FOR UPDATE",
            )
            .bind(g.kind)
            .bind(&g.session_key)
            .fetch_optional(&mut *tx)
            .await?
        } else {
            sqlx::query_as(
                "SELECT id, status, started_at, last_seen_at, band, freq_hz, summary, untrusted_rf_payload FROM sightings \
                 WHERE kind = $1 AND session_key = $2 AND status = 'active' \
                 ORDER BY last_seen_at DESC LIMIT 1 FOR UPDATE",
            )
            .bind(g.kind)
            .bind(&g.session_key)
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
                    "SELECT id, status, started_at, last_seen_at, band, freq_hz, summary, untrusted_rf_payload \
                     FROM sightings WHERE kind = $1 AND session_key = $2 \
                       AND $3 >= started_at - make_interval(secs => $4) \
                       AND $3 <= last_seen_at + make_interval(secs => $4) \
                     ORDER BY ABS(EXTRACT(EPOCH FROM (last_seen_at - $3))) ASC LIMIT 1 FOR UPDATE",
                )
                .bind(g.kind)
                .bind(&g.session_key)
                .bind(g.ts)
                .bind(gap_secs)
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
        let (prev_summary, prev_payload) = target
            .as_ref()
            .map(|t| (&t.summary, &t.untrusted_rf_payload))
            .unwrap_or((&empty_summary, &empty_payload));
        let summary = merge(prev_summary);
        let (payload, rf_text) =
            sightings::append_untrusted(prev_payload, g.untrusted, sightings::UNTRUSTED_CAP);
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
                let untrusted_changed = payload != t.untrusted_rf_payload;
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
                     untrusted_rf_payload, untrusted_rf_text) \
                     VALUES ($1, $2, $3, $4, $5, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)",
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

    async fn episode_for_bundle(&self, bundle_id: Uuid) -> Result<Option<Uuid>> {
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

    async fn link_triage_to_episode(&self, bundle_id: Uuid, triage_id: Uuid) -> Result<()> {
        if let Some(episode) = self.episode_for_bundle(bundle_id).await? {
            self.link_sightings(episode, triage_id, "capture").await?;
            self.refresh_episode_counts(episode).await?;
        }
        Ok(())
    }

    async fn latest_flight_sighting(
        &self,
        site_tag: Option<&str>,
        icao_hex: &str,
        at: DateTime<Utc>,
    ) -> Result<Option<Uuid>> {
        let min_seen = at - chrono::Duration::minutes(15);
        let max_seen = at + chrono::Duration::minutes(15);
        let by_key: Option<(Uuid,)> = sqlx::query_as(
            "SELECT id FROM sightings WHERE kind = 'flight' AND session_key = $1 \
             AND last_seen_at BETWEEN $2 AND $3 \
             ORDER BY last_seen_at DESC LIMIT 1",
        )
        .bind(sightings::flight_session_key(site_tag, icao_hex))
        .bind(min_seen)
        .bind(max_seen)
        .fetch_optional(&self.pool)
        .await?;
        if by_key.is_some() || non_empty(site_tag).is_some() {
            return Ok(by_key.map(|(id,)| id));
        }
        let fallback: Option<(Uuid,)> = sqlx::query_as(
            "SELECT id FROM sightings WHERE kind = 'flight' AND summary->>'icao_hex' = $1 \
             AND last_seen_at BETWEEN $2 AND $3 \
             ORDER BY last_seen_at DESC LIMIT 1",
        )
        .bind(sightings::normalize_icao(icao_hex))
        .bind(min_seen)
        .bind(max_seen)
        .fetch_optional(&self.pool)
        .await?;
        Ok(fallback.map(|(id,)| id))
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
                session_key: sightings::flight_session_key(site, &point.icao_hex),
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
        is_virtual: bool,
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
                    session_key: sightings::conversation_session_key_for(
                        obs.site_tag.as_deref(),
                        &obs.band,
                        freq,
                        is_virtual,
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
        let freq = obs.freq_hz.unwrap_or_default();
        let (_, untrusted) =
            split_untrusted(&obs.kind, &obs.payload, obs.untrusted_rf_text.as_deref());
        self.grow_sighting(
            Grow {
                kind: "telemetry",
                session_key: sightings::telemetry_session_key(
                    obs.site_tag.as_deref(),
                    &obs.kind,
                    freq,
                    decoder,
                    device_hint,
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
            |prev| sightings::merge_telemetry_summary(prev, &obs.kind, decoder, obs.snr_db),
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
    ) -> Result<Uuid> {
        let id = self
            .grow_sighting(
                Grow {
                    kind: "triage",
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
            self.link_triage_to_episode(b, id).await?;
        }
        Ok(id)
    }

    pub async fn record_triage_sighting_iq(
        &self,
        obs: &ObservationRow,
        features: &Value,
    ) -> Result<Uuid> {
        let id = self
            .grow_sighting(
                Grow {
                    kind: "triage",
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
        if let Some(b) = obs.reflex_bundle_id {
            self.link_triage_to_episode(b, id).await?;
        }
        Ok(id)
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
            .latest_flight_sighting(anomaly_obs.site_tag.as_deref(), icao_hex, anomaly_obs.ts)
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
            .latest_flight_sighting(anomaly_obs.site_tag.as_deref(), icao_hex, anomaly_obs.ts)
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
        let status_expr = effective_status_sql("");
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(format!(
            "SELECT {} FROM sightings WHERE TRUE",
            sighting_select("")
        ));
        if let Some(kind) = q.kind.as_deref().filter(|k| !k.is_empty()) {
            qb.push(" AND kind = ").push_bind(kind.to_string());
        }
        if let Some(band) = q.band.as_deref().filter(|b| !b.is_empty() && *b != "all") {
            qb.push(" AND band = ").push_bind(band.to_string());
        }
        if let Some(status) = q.status.as_deref().filter(|s| !s.is_empty()) {
            qb.push(format!(" AND {status_expr} = "))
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
        qb.push(" ORDER BY last_seen_at DESC, id DESC LIMIT ")
            .push_bind(q.limit.unwrap_or(100).clamp(1, 500));
        Ok(qb.build_query_as().fetch_all(&self.pool).await?)
    }

    async fn track_points(
        &self,
        icao_hex: &str,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Result<Vec<AdsbTrackPoint>> {
        let mut points: Vec<AdsbTrackPoint> = sqlx::query_as(
            "SELECT ts, icao_hex, callsign, receiver_id, site_tag, lat, lon, alt_baro_ft, track_deg, gs_kt, \
             squawk, on_ground FROM adsb_tracks WHERE icao_hex = $1 AND ts >= $2 AND ts <= $3 \
             ORDER BY ts DESC LIMIT 1000",
        )
        .bind(icao_hex.to_ascii_lowercase())
        .bind(from)
        .bind(to)
        .fetch_all(&self.pool)
        .await?;
        points.reverse();
        Ok(points)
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
        let observations: Vec<ObservationRow> = sqlx::query_as(&format!(
            "SELECT {OBSERVATION_COLUMNS} FROM sighting_members m \
             JOIN observations o ON o.id = m.observation_id AND o.ts = m.observation_ts \
             WHERE m.sighting_id = $1 ORDER BY m.observation_ts ASC LIMIT 200"
        ))
        .bind(id)
        .fetch_all(&self.pool)
        .await?;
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
        let track_points = match (sighting.kind.as_str(), icao) {
            ("flight", Some(icao)) => {
                self.track_points(&icao, sighting.started_at, sighting.last_seen_at)
                    .await?
            }
            ("episode", Some(icao)) => {
                self.track_points(
                    &icao,
                    sighting.started_at - chrono::Duration::minutes(5),
                    sighting.last_seen_at + chrono::Duration::minutes(1),
                )
                .await?
            }
            _ => Vec::new(),
        };
        let ids: Vec<Uuid> = observations.iter().map(|o| o.id).collect();
        let mut judgments: Vec<JudgmentView> = self
            .judgments_for(&ids)
            .await?
            .into_values()
            .flatten()
            .collect();
        judgments.sort_by_key(|j| j.created_at);
        Ok(Some(SightingDetail {
            sighting,
            observations,
            track_points,
            child_sightings,
            judgments,
        }))
    }
}

fn is_missing_partition(err: &sqlx::Error) -> bool {
    let sqlx::Error::Database(db) = err else {
        return false;
    };
    db.code().as_deref() == Some("23514") && db.message().contains("no partition of relation")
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
    pub adsb_days: u32,
}

impl Default for RetentionPolicy {
    fn default() -> Self {
        Self {
            spectrum_days: 30,
            observation_days: 365,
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
}

#[derive(Clone)]
pub struct PartitionMaintainer {
    pool: PgPool,
    blobs: BlobStore,
    tables: Vec<PartitionedTable>,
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
        }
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

    pub async fn detach_expired(&self, now: DateTime<Utc>) -> Result<Vec<String>> {
        let mut detached = Vec::new();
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
                        "SELECT EXISTS(SELECT 1 FROM {name} \
                         WHERE policy_class = 'evidence_hold' \
                            OR (retain_until IS NOT NULL AND retain_until > $1))"
                    ))
                    .bind(now)
                    .fetch_one(&self.pool)
                    .await?;
                    if has_held {
                        let pruned: Vec<(Uuid, Value)> = sqlx::query_as(&format!(
                            "DELETE FROM {name} \
                             WHERE policy_class <> 'evidence_hold' \
                               AND (retain_until IS NULL OR retain_until <= $1) \
                             RETURNING id, evidence_keys"
                        ))
                        .bind(now)
                        .fetch_all(&self.pool)
                        .await?;
                        if !pruned.is_empty() {
                            let mut ids = Vec::with_capacity(pruned.len());
                            let mut blob_keys = Vec::new();
                            for (id, evidence_keys) in pruned {
                                ids.push(id);
                                if let Some(map) = evidence_keys.as_object() {
                                    for val in map.values() {
                                        if let Some(key) = val.as_str() {
                                            blob_keys.push(key.to_string());
                                        }
                                    }
                                }
                            }
                            sqlx::query(
                                "DELETE FROM reflex_bundle_members WHERE observation_id = ANY($1)",
                            )
                            .bind(&ids)
                            .execute(&self.pool)
                            .await?;
                            sqlx::query(
                                "DELETE FROM sighting_members WHERE observation_id = ANY($1)",
                            )
                            .bind(&ids)
                            .execute(&self.pool)
                            .await?;
                            let obs_root = self.blobs.root().join("obs");
                            for key in &blob_keys {
                                if let Err(err) = self.blobs.remove_key(key).await {
                                    tracing::warn!(
                                        partition = %name,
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
                        tracing::info!(
                            partition = %name,
                            "preserving expired observations partition due to evidence_hold / retain_until"
                        );
                        continue;
                    }
                }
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
                    let mut day = start;
                    while day < end {
                        self.blobs.remove_observation_day(day).await?;
                        day = day + Days::new(1);
                    }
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
                    sqlx::query(
                        "DELETE FROM sighting_members \
                         WHERE observation_ts >= $1 AND observation_ts < $2",
                    )
                    .bind(start_ts)
                    .bind(end_ts)
                    .execute(&self.pool)
                    .await?;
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
                        "SELECT EXISTS(SELECT 1 FROM {orphan} \
                         WHERE policy_class = 'evidence_hold' \
                            OR (retain_until IS NOT NULL AND retain_until > $1))"
                    ))
                    .bind(now)
                    .fetch_one(&self.pool)
                    .await?;
                    if has_held {
                        continue;
                    }
                }
                sqlx::raw_sql(&format!("DROP TABLE IF EXISTS {orphan}"))
                    .execute(&self.pool)
                    .await?;
                if t.table == "observations" {
                    let mut day = start;
                    while day < end {
                        self.blobs.remove_observation_day(day).await?;
                        day = day + Days::new(1);
                    }
                    sqlx::query(
                        "DELETE FROM reflex_bundle_members \
                         WHERE observation_ts >= $1 AND observation_ts < $2",
                    )
                    .bind(start_ts)
                    .bind(end_ts)
                    .execute(&self.pool)
                    .await?;
                    sqlx::query(
                        "DELETE FROM sighting_members \
                         WHERE observation_ts >= $1 AND observation_ts < $2",
                    )
                    .bind(start_ts)
                    .bind(end_ts)
                    .execute(&self.pool)
                    .await?;
                }
                detached.push(orphan);
            }
        }
        Ok(detached)
    }

    pub async fn run_once(&self, now: DateTime<Utc>) -> Result<MaintenanceReport> {
        let created = self.ensure_partitions(now).await?;
        let detached = self.detach_expired(now).await?;
        let _ = sqlx::query(
            "DELETE FROM mcp_audit_log WHERE id < COALESCE(( \
                SELECT id FROM mcp_audit_log ORDER BY id DESC OFFSET 10000 LIMIT 1 \
             ), 0)",
        )
        .execute(&self.pool)
        .await;
        Ok(MaintenanceReport { created, detached })
    }

    pub fn spawn(self, every: std::time::Duration) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(every);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticker.tick().await;
                match self.run_once(Utc::now()).await {
                    Ok(report) if !report.created.is_empty() || !report.detached.is_empty() => {
                        tracing::info!(created = ?report.created, detached = ?report.detached, "partition maintenance");
                    }
                    Ok(_) => {}
                    Err(err) => tracing::warn!(error = %err, "partition maintenance failed"),
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blob_keys_are_deterministic_and_reject_traversal() {
        let id = sparks_proto::new_uuid_v7();
        let ts = sparks_proto::uuidv7_timestamp(id).unwrap();
        let key = BlobStore::observation_key(id, Utc::now(), "audio.wav").unwrap();
        assert_eq!(key, format!("obs/{}/{id}/audio.wav", ts.format("%Y-%m-%d")));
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
            }],
        };
        assert!(input.validate().is_ok());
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
}
