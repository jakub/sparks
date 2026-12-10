//! Persistence for the emissions ledger: `emissions` and `emission_observations`.

use std::collections::{HashMap, VecDeque};

use chrono::{DateTime, Utc};
use sqlx::FromRow;
use sqlx::types::Json;
use uuid::Uuid;

use crate::emissions::{EmissionRecord, EmissionStatus, IDENTITY_SOURCE_JUDGMENT};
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

/// Tooth spacing of a restored family: the smallest gap between its members.
fn family_spacing(freqs: &mut [u64]) -> Option<u64> {
    freqs.sort_unstable();
    freqs
        .windows(2)
        .map(|w| w[1] - w[0])
        .filter(|&gap| gap > 0)
        .min()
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
             first_seen_at, last_seen_at, source, revision, burst_times_ms, hint_votes) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, \
             $19, $20, $21, $22, $23, $24, $25, $26) \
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
             hint_votes = EXCLUDED.hint_votes \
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

impl Storage {
    /// Upserts one emission, links `observation` and every observation `e` counts and still
    /// lists, and folds any emissions it absorbed into it: their observation links move over,
    /// their rows are deleted and each leaves a tombstone. The row changes only when `e` is newer
    /// than it by revision, so concurrent saves never roll it back. Linking what the snapshot
    /// counts means a hit a later save already counted is never counted again when it is
    /// retried. A snapshot of an emission another one already absorbed only adds its links to
    /// the absorbing emission.
    pub async fn save_emission(
        &self,
        e: &EmissionRecord,
        observation: Option<(Uuid, DateTime<Utc>)>,
    ) -> Result<()> {
        let mut tx = self.pool().begin().await?;
        let mut locked: Vec<Uuid> = std::iter::once(e.id)
            .chain(e.absorbed_ids.iter().copied())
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
        let absorbed_into: Option<(Uuid,)> =
            sqlx::query_as("SELECT into_id FROM emission_absorptions WHERE absorbed_id = $1")
                .bind(e.id)
                .fetch_optional(&mut *tx)
                .await?;
        let link_to = match absorbed_into {
            Some((into,)) => into,
            None => {
                upsert_emission(&mut tx, e).await?;
                e.id
            }
        };
        let (ids, ts): (Vec<Uuid>, Vec<DateTime<Utc>>) =
            e.observations().chain(observation).unzip();
        sqlx::query(
            "INSERT INTO emission_observations (emission_id, observation_id, observation_ts) \
             SELECT $1, o, t FROM unnest($2::uuid[], $3::timestamptz[]) AS l(o, t) \
             ON CONFLICT DO NOTHING",
        )
        .bind(link_to)
        .bind(&ids)
        .bind(&ts)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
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

    /// The `limit` most recently seen emissions with their latest observation links, ready for
    /// [`crate::emissions::EmissionStore::restore`].
    pub async fn load_emissions(&self, limit: i64) -> Result<Vec<EmissionRecord>> {
        let rows: Vec<EmissionRow> = sqlx::query_as(
            "SELECT id, source, site_tag, receiver_id, freq_hz, bw_hz, band, modulation_hint, confidence, \
             symbol_rate_sps, deviation_hz, ctcss_hz, burst_duration_ms, burst_interval_s, snr_db, \
             peak_power_dbfs, status, identity_label, identity_source, cluster_id, hit_count, \
             first_seen_at, last_seen_at, revision, burst_times_ms, hint_votes \
             FROM emissions ORDER BY last_seen_at DESC LIMIT $1",
        )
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

        let mut family_freqs: HashMap<Uuid, Vec<u64>> = HashMap::new();
        for r in &rows {
            if let Some(cluster) = r.cluster_id {
                family_freqs
                    .entry(cluster)
                    .or_default()
                    .push(r.freq_hz.max(0) as u64);
            }
        }
        let spacings: HashMap<Uuid, u64> = family_freqs
            .into_iter()
            .filter(|(_, freqs)| freqs.len() > 1)
            .filter_map(|(cluster, mut freqs)| family_spacing(&mut freqs).map(|s| (cluster, s)))
            .collect();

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
                    status: if r.status == "identified" {
                        EmissionStatus::Identified
                    } else {
                        EmissionStatus::Unknown
                    },
                    identity_label: r.identity_label,
                    identity_source: r.identity_source,
                    family_spacing_hz: r.cluster_id.and_then(|c| spacings.get(&c).copied()),
                    cluster_id: r.cluster_id,
                    sigmf_meta: None,
                    observation_ids,
                    observation_ts,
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn restored_family_spacing_is_the_smallest_tooth_gap() {
        let mut freqs = vec![146_305_000, 145_385_000, 147_226_000, 145_847_000];
        assert_eq!(family_spacing(&mut freqs), Some(458_000));
        assert_eq!(family_spacing(&mut [146_520_000]), None);
    }
}
