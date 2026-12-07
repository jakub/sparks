use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};

use chrono::{DateTime, Datelike, Days, NaiveDate, TimeZone, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sparks_proto::pb;
use sqlx::postgres::PgPool;
use sqlx::{FromRow, Postgres, QueryBuilder};
use thiserror::Error;
use tokio::io::AsyncWriteExt;
use uuid::Uuid;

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
            alt_baro_ft: Some(frame.alt_baro_ft),
            track_deg: frame.track_deg.is_finite().then_some(frame.track_deg),
            gs_kt: frame.gs_kt.is_finite().then_some(frame.gs_kt),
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
}

impl Storage {
    pub fn new(pool: PgPool, blobs: BlobStore) -> Self {
        Self { pool, blobs }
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

    pub async fn insert_spectrum_tile(&self, tile: &SpectrumTile) -> Result<bool> {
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
        .await?;
        Ok(res.rows_affected() == 1)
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
        qb.push(" ORDER BY ts ASC, center_freq_hz ASC LIMIT ")
            .push_bind(limit.clamp(1, 20_000));
        Ok(qb.build_query_as().fetch_all(&self.pool).await?)
    }

    pub async fn insert_observation(&self, obs: &NewObservation) -> Result<bool> {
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
        .await?;
        Ok(res.rows_affected() == 1)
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
        sqlx::query(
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
        .await?;
        Ok(())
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
        .await?;
        Ok(res.rows_affected() == 1)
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
            "UPDATE directory_channels c SET verified_at = now(), last_heard_snr_db = $2 \
             FROM directory_profiles p WHERE p.name = c.profile_name \
             AND abs(c.freq_hz - $1) <= greatest(c.bw_hz / 2, 2500) \
             AND ($3::text IS NULL OR p.site_tag IS NULL OR p.site_tag = $3)",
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
                    let end = start + t.cadence.step();
                    let mut day = start;
                    while day < end {
                        self.blobs.remove_observation_day(day).await?;
                        day = day + Days::new(1);
                    }
                    sqlx::query("DELETE FROM reflex_bundle_members WHERE observation_ts < $1")
                        .bind(Utc.from_utc_datetime(&end.and_time(chrono::NaiveTime::MIN)))
                        .execute(&self.pool)
                        .await?;
                }
                detached.push(name);
            }
        }
        Ok(detached)
    }

    pub async fn run_once(&self, now: DateTime<Utc>) -> Result<MaintenanceReport> {
        Ok(MaintenanceReport {
            created: self.ensure_partitions(now).await?,
            detached: self.detach_expired(now).await?,
        })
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

    #[test]
    fn like_pattern_escapes_wildcards() {
        assert_eq!(like_pattern("50%_x"), "%50\\%\\_x%");
    }
}
