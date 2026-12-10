//! Persistence for the emissions ledger: `emissions` and `emission_observations`.

use std::collections::{HashMap, VecDeque};

use chrono::{DateTime, Utc};
use sqlx::FromRow;
use sqlx::types::Json;
use uuid::Uuid;

use crate::emissions::{EmissionRecord, EmissionStatus, IDENTITY_SOURCE_JUDGMENT, SaveState};
use crate::storage::{Result, SourceClass, Storage, StorageError};

const RESTORED_OBSERVATION_IDS: usize = 128;

#[derive(FromRow)]
struct EmissionRow {
    id: Uuid,
    source: String,
    site_tag: String,
    receiver_id: String,
    freq_hz: i64,
    bw_hz: i32,
    band: String,
    modulation_hint: String,
    confidence: f32,
    symbol_rate_sps: Option<f32>,
    deviation_hz: Option<f32>,
    ctcss_hz: Option<f32>,
    burst_duration_ms: Option<f32>,
    burst_interval_s: Option<f32>,
    snr_db: Option<f32>,
    peak_power_dbfs: Option<f32>,
    status: String,
    identity_label: String,
    identity_source: String,
    cluster_id: Option<Uuid>,
    hit_count: i64,
    first_seen_at: DateTime<Utc>,
    last_seen_at: DateTime<Utc>,
    revision: i64,
    burst_times_ms: Vec<i64>,
    hint_votes: Json<Vec<(String, f32, u32)>>,
    family_spacing_hz: Option<i64>,
    power_samples: i64,
    snr_samples: i64,
    duration_samples: i64,
}

#[derive(FromRow)]
struct LinkRow {
    emission_id: Uuid,
    observation_id: Uuid,
    observation_ts: DateTime<Utc>,
}

fn status_str(status: EmissionStatus) -> &'static str {
    match status {
        EmissionStatus::Identified => "identified",
        EmissionStatus::Unknown => "unknown",
    }
}

/// Writes `e`'s row unless the stored one is newer, and folds the emissions it absorbed into it.
async fn upsert_emission(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    e: &EmissionRecord,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO emissions (id, site_tag, receiver_id, freq_hz, bw_hz, band, modulation_hint, \
         confidence, symbol_rate_sps, deviation_hz, ctcss_hz, burst_duration_ms, burst_interval_s, \
         snr_db, peak_power_dbfs, status, identity_label, identity_source, cluster_id, hit_count, \
         first_seen_at, last_seen_at, source, revision, burst_times_ms, hint_votes, family_spacing_hz, \
         power_samples, snr_samples, duration_samples) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, \
         $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30) \
         ON CONFLICT (id) DO UPDATE SET site_tag = EXCLUDED.site_tag, \
         receiver_id = EXCLUDED.receiver_id, freq_hz = EXCLUDED.freq_hz, bw_hz = EXCLUDED.bw_hz, \
         band = EXCLUDED.band, modulation_hint = EXCLUDED.modulation_hint, \
         confidence = EXCLUDED.confidence, symbol_rate_sps = EXCLUDED.symbol_rate_sps, \
         deviation_hz = EXCLUDED.deviation_hz, ctcss_hz = EXCLUDED.ctcss_hz, \
         burst_duration_ms = EXCLUDED.burst_duration_ms, \
         burst_interval_s = EXCLUDED.burst_interval_s, snr_db = EXCLUDED.snr_db, \
         peak_power_dbfs = EXCLUDED.peak_power_dbfs, status = EXCLUDED.status, \
         identity_label = EXCLUDED.identity_label, identity_source = EXCLUDED.identity_source, \
         cluster_id = EXCLUDED.cluster_id, hit_count = EXCLUDED.hit_count, \
         first_seen_at = EXCLUDED.first_seen_at, last_seen_at = EXCLUDED.last_seen_at, \
         revision = EXCLUDED.revision, burst_times_ms = EXCLUDED.burst_times_ms, \
         hint_votes = EXCLUDED.hint_votes, family_spacing_hz = EXCLUDED.family_spacing_hz, \
         power_samples = EXCLUDED.power_samples, snr_samples = EXCLUDED.snr_samples, \
         duration_samples = EXCLUDED.duration_samples \
         WHERE emissions.revision < EXCLUDED.revision",
    )
    .bind(e.id)
    .bind(&e.site_tag)
    .bind(&e.receiver_id)
    .bind(e.freq_hz as i64)
    .bind(e.bw_hz as i32)
    .bind(&e.band)
    .bind(&e.modulation_hint)
    .bind(e.confidence)
    .bind(e.symbol_rate_sps)
    .bind(e.deviation_hz)
    .bind(e.ctcss_hz)
    .bind(e.burst_duration_ms)
    .bind(e.burst_interval_s)
    .bind(e.snr_db.is_finite().then_some(e.snr_db))
    .bind(e.peak_power_dbfs.is_finite().then_some(e.peak_power_dbfs))
    .bind(status_str(e.status))
    .bind(&e.identity_label)
    .bind(&e.identity_source)
    .bind(e.cluster_id)
    .bind(e.hit_count as i64)
    .bind(e.first_seen_at)
    .bind(e.last_seen_at)
    .bind(e.source.as_str())
    .bind(i64::try_from(e.revision).unwrap_or(i64::MAX))
    .bind(e.burst_times_ms.iter().copied().collect::<Vec<i64>>())
    .bind(Json(&e.hint_votes))
    .bind(e.family_spacing_hz.map(|s| s as i64))
    .bind(i64::try_from(e.power_samples).unwrap_or(i64::MAX))
    .bind(i64::try_from(e.snr_samples).unwrap_or(i64::MAX))
    .bind(i64::try_from(e.duration_samples).unwrap_or(i64::MAX))
    .execute(&mut **tx)
    .await?;
    if !e.absorbed_ids.is_empty() {
        sqlx::query(
            "INSERT INTO emission_absorptions (absorbed_id, into_id) \
             SELECT a, $1 FROM unnest($2::uuid[]) AS a \
             ON CONFLICT (absorbed_id) DO UPDATE SET into_id = EXCLUDED.into_id",
        )
        .bind(e.id)
        .bind(&e.absorbed_ids)
        .execute(&mut **tx)
        .await?;
        sqlx::query("UPDATE emission_absorptions SET into_id = $1 WHERE into_id = ANY($2)")
            .bind(e.id)
            .bind(&e.absorbed_ids)
            .execute(&mut **tx)
            .await?;
        sqlx::query(
            "INSERT INTO emission_observations (emission_id, observation_id, observation_ts) \
             SELECT $1, observation_id, observation_ts FROM emission_observations \
             WHERE emission_id = ANY($2) ON CONFLICT DO NOTHING",
        )
        .bind(e.id)
        .bind(&e.absorbed_ids)
        .execute(&mut **tx)
        .await?;
        sqlx::query("DELETE FROM emissions WHERE id = ANY($1)")
            .bind(&e.absorbed_ids)
            .execute(&mut **tx)
            .await?;
    }
    Ok(())
}

/// Writes `e` and its links inside a transaction holding its advisory locks.
async fn write_emission(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    e: &EmissionRecord,
    observation: Option<(Uuid, DateTime<Utc>)>,
) -> Result<()> {
    let absorbed_into: Option<(Uuid,)> =
        sqlx::query_as("SELECT into_id FROM emission_absorptions WHERE absorbed_id = $1")
            .bind(e.id)
            .fetch_optional(&mut **tx)
            .await?;
    let link_to = match absorbed_into {
        Some((into,)) => into,
        None => {
            upsert_emission(tx, e).await?;
            e.id
        }
    };
    let (ids, ts): (Vec<Uuid>, Vec<DateTime<Utc>>) = e.links().chain(observation).unzip();
    sqlx::query(
        "INSERT INTO emission_observations (emission_id, observation_id, observation_ts) \
         SELECT $1, o, t FROM unnest($2::uuid[], $3::timestamptz[]) AS l(o, t) \
         ON CONFLICT DO NOTHING",
    )
    .bind(link_to)
    .bind(&ids)
    .bind(&ts)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

impl Storage {
    /// Upserts one emission, links `observation`, every observation `e` lists and every one it
    /// counts that no committed save has linked, and folds any emissions it absorbed into it:
    /// their observation links move over, their rows are deleted and each leaves a tombstone.
    /// The row changes only when `e` is newer than it by revision, so concurrent saves never roll
    /// it back. Linking everything the snapshot counts means a hit a later save already counted
    /// is never counted again when it is retried. A snapshot of an emission another one already
    /// absorbed only adds its links to the absorbing emission. After the commit the ledger's
    /// record learns which of its observations are linked.
    pub async fn save_emission(
        &self,
        e: &EmissionRecord,
        observation: Option<(Uuid, DateTime<Utc>)>,
    ) -> Result<()> {
        self.save_family(e, &[], observation).await
    }

    /// [`Self::save_emission`] for `e` and the other teeth of its interference family, in one
    /// transaction: a link that marks a hit done never commits without the family it formed.
    pub async fn save_family(
        &self,
        e: &EmissionRecord,
        siblings: &[EmissionRecord],
        observation: Option<(Uuid, DateTime<Utc>)>,
    ) -> Result<()> {
        let mut tx = self.pool().begin().await?;
        let mut locked: Vec<Uuid> = siblings
            .iter()
            .chain(std::iter::once(e))
            .flat_map(|r| std::iter::once(r.id).chain(r.absorbed_ids.iter().copied()))
            .collect();
        locked.sort_unstable();
        locked.dedup();
        for id in &locked {
            sqlx::query(
                "SELECT pg_advisory_xact_lock(hashtextextended('emission:' || $1::text, 0))",
            )
            .bind(id)
            .execute(&mut *tx)
            .await?;
        }
        for sibling in siblings {
            write_emission(&mut tx, sibling, None).await?;
        }
        write_emission(&mut tx, e, observation).await?;
        tx.commit().await?;
        for record in siblings.iter().chain(std::iter::once(e)) {
            record.mark_saved();
        }
        Ok(())
    }

    /// Emissions linked to any of `observation_ids`.
    pub async fn emissions_for_observations(&self, observation_ids: &[Uuid]) -> Result<Vec<Uuid>> {
        let rows: Vec<(Uuid,)> = sqlx::query_as(
            "SELECT DISTINCT emission_id FROM emission_observations WHERE observation_id = ANY($1)",
        )
        .bind(observation_ids)
        .fetch_all(self.pool())
        .await?;
        Ok(rows.into_iter().map(|(id,)| id).collect())
    }

    /// Identifies a stored emission by an operator or agent judgment, for an emission the
    /// in-memory ledger no longer holds.
    pub async fn judge_emission_row(&self, emission_id: Uuid, label: &str) -> Result<()> {
        sqlx::query(
            "UPDATE emissions SET status = 'identified', identity_label = $2, \
             identity_source = $3 WHERE id = $1",
        )
        .bind(emission_id)
        .bind(label)
        .bind(IDENTITY_SOURCE_JUDGMENT)
        .execute(self.pool())
        .await?;
        Ok(())
    }

    /// For each emission `observation_id` is linked to, the label of the newest judgment on any
    /// observation linked to that emission.
    pub async fn newest_judgments_sharing_emission(
        &self,
        observation_id: Uuid,
    ) -> Result<Vec<(Uuid, String)>> {
        Ok(sqlx::query_as(
            "SELECT DISTINCT ON (l.emission_id) l.emission_id, m.name \
             FROM emission_observations own \
             JOIN emission_observations l ON l.emission_id = own.emission_id \
             JOIN identity_judgments j ON j.observation_id = l.observation_id \
             JOIN emitters m ON m.id = j.emitter_id \
             WHERE own.observation_id = $1 \
             ORDER BY l.emission_id, j.created_at DESC, j.id DESC",
        )
        .bind(observation_id)
        .fetch_all(self.pool())
        .await?)
    }

    /// The label of the newest judgment on any observation linked to `emission_id`.
    pub async fn newest_judgment_for_emission(&self, emission_id: Uuid) -> Result<Option<String>> {
        let row: Option<(String,)> = sqlx::query_as(
            "SELECT m.name FROM emission_observations l \
             JOIN identity_judgments j ON j.observation_id = l.observation_id \
             JOIN emitters m ON m.id = j.emitter_id \
             WHERE l.emission_id = $1 \
             ORDER BY j.created_at DESC, j.id DESC LIMIT 1",
        )
        .bind(emission_id)
        .fetch_optional(self.pool())
        .await?;
        Ok(row.map(|(name,)| name))
    }

    /// Whether `observation_id` is linked to an emission, which ingest writes last.
    pub async fn emission_link_exists(&self, observation_id: Uuid) -> Result<bool> {
        let (exists,): (bool,) = sqlx::query_as(
            "SELECT EXISTS (SELECT 1 FROM emission_observations WHERE observation_id = $1)",
        )
        .bind(observation_id)
        .fetch_one(self.pool())
        .await?;
        Ok(exists)
    }

    /// The `limit` most recently seen emissions of each source class with their latest
    /// observation links, ready for [`crate::emissions::EmissionStore::restore`]. A newer replay
    /// row never takes a physical one's place.
    pub async fn load_emissions(&self, limit: i64) -> Result<Vec<EmissionRecord>> {
        let rows: Vec<EmissionRow> = sqlx::query_as(
            "SELECT e.* FROM unnest($1::text[]) AS c(source) CROSS JOIN LATERAL \
             (SELECT id, source, site_tag, receiver_id, freq_hz, bw_hz, band, modulation_hint, \
             confidence, symbol_rate_sps, deviation_hz, ctcss_hz, burst_duration_ms, \
             burst_interval_s, snr_db, peak_power_dbfs, status, identity_label, identity_source, \
             cluster_id, hit_count, first_seen_at, last_seen_at, revision, burst_times_ms, \
             hint_votes, family_spacing_hz, power_samples, snr_samples, duration_samples \
             FROM emissions WHERE source = c.source \
             ORDER BY last_seen_at DESC LIMIT $2) e \
             ORDER BY e.last_seen_at DESC",
        )
        .bind(SourceClass::ALL.map(SourceClass::as_str).to_vec())
        .bind(limit)
        .fetch_all(self.pool())
        .await?;
        let ids: Vec<Uuid> = rows.iter().map(|r| r.id).collect();
        let links: Vec<LinkRow> = sqlx::query_as(
            "SELECT l.emission_id, l.observation_id, l.observation_ts FROM unnest($1::uuid[]) AS e(id) \
             CROSS JOIN LATERAL (SELECT emission_id, observation_id, observation_ts FROM emission_observations \
             WHERE emission_id = e.id ORDER BY observation_ts DESC, observation_id DESC LIMIT $2) l",
        )
        .bind(&ids)
        .bind(RESTORED_OBSERVATION_IDS as i64)
        .fetch_all(self.pool())
        .await?;
        let mut by_emission: HashMap<Uuid, Vec<(Uuid, DateTime<Utc>)>> = HashMap::new();
        for link in links {
            by_emission
                .entry(link.emission_id)
                .or_default()
                .push((link.observation_id, link.observation_ts));
        }

        rows.into_iter()
            .map(|r| {
                let source = SourceClass::parse(&r.source).ok_or_else(|| {
                    StorageError::Invalid(format!("emission {} has source '{}'", r.id, r.source))
                })?;
                let mut linked = by_emission.remove(&r.id).unwrap_or_default();
                linked.reverse();
                let (observation_ids, observation_ts) = linked.into_iter().unzip();
                Ok(EmissionRecord {
                    id: r.id,
                    source,
                    site_tag: r.site_tag,
                    receiver_id: r.receiver_id,
                    freq_hz: r.freq_hz.max(0) as u64,
                    bw_hz: r.bw_hz.max(0) as u32,
                    band: r.band,
                    modulation_hint: r.modulation_hint,
                    confidence: r.confidence,
                    symbol_rate_sps: r.symbol_rate_sps,
                    deviation_hz: r.deviation_hz,
                    ctcss_hz: r.ctcss_hz,
                    burst_duration_ms: r.burst_duration_ms,
                    burst_interval_s: r.burst_interval_s,
                    snr_db: r.snr_db.unwrap_or(f32::NAN),
                    peak_power_dbfs: r.peak_power_dbfs.unwrap_or(f32::NAN),
                    power_samples: r.power_samples.max(0) as u64,
                    snr_samples: r.snr_samples.max(0) as u64,
                    duration_samples: r.duration_samples.max(0) as u64,
                    status: if r.status == "identified" {
                        EmissionStatus::Identified
                    } else {
                        EmissionStatus::Unknown
                    },
                    identity_label: r.identity_label,
                    identity_source: r.identity_source,
                    family_spacing_hz: r.family_spacing_hz.map(|s| s.max(0) as u64),
                    cluster_id: r.cluster_id,
                    observation_ids,
                    observation_ts,
                    unsaved: Vec::new(),
                    saved: SaveState::committed(r.revision.max(0) as u64),
                    linked: VecDeque::new(),
                    hit_count: r.hit_count.max(0) as u64,
                    first_seen_at: r.first_seen_at,
                    last_seen_at: r.last_seen_at,
                    revision: r.revision.max(0) as u64,
                    absorbed_ids: Vec::new(),
                    burst_times_ms: VecDeque::from(r.burst_times_ms),
                    hint_votes: r.hint_votes.0,
                })
            })
            .collect()
    }
}
