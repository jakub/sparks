//! Persistence for measured receiver merit, merit health findings, folded survey revisions and
//! cross-receiver power offsets (`receiver_merit_estimates`, `receiver_health_findings`,
//! `receiver_survey_revisions`, `receiver_power_offsets`).

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde_json::Value;

use crate::emissions::PowerCalibration;
use crate::merit::{HealthFinding, MERIT_FINDING_KINDS, MeritEstimate, MeritSnapshot};
use crate::scheduler::FleetState;
use crate::storage::{Result, Storage};

type EstimateRow = (String, i64, i64, f32, f32, i32, Value, DateTime<Utc>);
type FindingRow = (
    String,
    String,
    String,
    String,
    Option<i64>,
    f32,
    String,
    DateTime<Utc>,
);

fn to_i64(v: u64) -> i64 {
    i64::try_from(v).unwrap_or(i64::MAX)
}

fn to_u64(v: i64) -> u64 {
    u64::try_from(v).unwrap_or(0)
}

impl Storage {
    /// Replaces the persisted merit state with `snap` in one transaction. Health findings of
    /// kinds the merit store does not raise are left alone.
    pub async fn save_merit(&self, snap: &MeritSnapshot) -> Result<()> {
        let mut tx = self.pool().begin().await?;
        sqlx::query("DELETE FROM receiver_merit_estimates")
            .execute(&mut *tx)
            .await?;
        for (rx, est) in &snap.estimates {
            sqlx::query(
                "INSERT INTO receiver_merit_estimates \
                 (receiver_id, cell_start_hz, cell_end_hz, mean_db, uncertainty_db, sample_count, sources, updated_at) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
            )
            .bind(rx)
            .bind(to_i64(est.start_hz))
            .bind(to_i64(est.end_hz))
            .bind(est.mean_db)
            .bind(est.uncertainty_db)
            .bind(i32::try_from(est.sample_count).unwrap_or(i32::MAX))
            .bind(serde_json::to_value(&est.sources).unwrap_or(Value::Null))
            .bind(est.updated_at)
            .execute(&mut *tx)
            .await?;
        }
        let kinds: Vec<String> = MERIT_FINDING_KINDS.iter().map(|k| k.to_string()).collect();
        sqlx::query("DELETE FROM receiver_health_findings WHERE kind = ANY($1)")
            .bind(&kinds)
            .execute(&mut *tx)
            .await?;
        for f in &snap.findings {
            sqlx::query(
                "INSERT INTO receiver_health_findings \
                 (receiver_id, kind, site_tag, severity, freq_hz, delta_db, summary, detected_at) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
            )
            .bind(&f.receiver_id)
            .bind(&f.kind)
            .bind(&f.site_tag)
            .bind(&f.severity)
            .bind(f.freq_hz.map(to_i64))
            .bind(f.delta_db)
            .bind(&f.summary)
            .bind(f.detected_at)
            .execute(&mut *tx)
            .await?;
        }
        sqlx::query("DELETE FROM receiver_survey_revisions")
            .execute(&mut *tx)
            .await?;
        for (rx, rev) in &snap.survey_revisions {
            sqlx::query(
                "INSERT INTO receiver_survey_revisions (receiver_id, survey_revision) VALUES ($1, $2)",
            )
            .bind(rx)
            .bind(to_i64(*rev))
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn load_merit(&self) -> Result<MeritSnapshot> {
        let estimates: Vec<EstimateRow> = sqlx::query_as(
            "SELECT receiver_id, cell_start_hz, cell_end_hz, mean_db, uncertainty_db, sample_count, sources, updated_at \
             FROM receiver_merit_estimates ORDER BY receiver_id, cell_start_hz, cell_end_hz",
        )
        .fetch_all(self.pool())
        .await?;
        let kinds: Vec<String> = MERIT_FINDING_KINDS.iter().map(|k| k.to_string()).collect();
        let findings: Vec<FindingRow> = sqlx::query_as(
            "SELECT receiver_id, kind, site_tag, severity, freq_hz, delta_db, summary, detected_at \
             FROM receiver_health_findings WHERE kind = ANY($1) ORDER BY receiver_id, kind",
        )
        .bind(&kinds)
        .fetch_all(self.pool())
        .await?;
        let revisions: Vec<(String, i64)> = sqlx::query_as(
            "SELECT receiver_id, survey_revision FROM receiver_survey_revisions ORDER BY receiver_id",
        )
        .fetch_all(self.pool())
        .await?;
        Ok(MeritSnapshot {
            estimates: estimates
                .into_iter()
                .map(
                    |(rx, start, end, mean_db, uncertainty_db, samples, sources, updated_at)| {
                        (
                            rx,
                            MeritEstimate {
                                start_hz: to_u64(start),
                                end_hz: to_u64(end),
                                mean_db,
                                uncertainty_db,
                                sample_count: u32::try_from(samples).unwrap_or(0),
                                sources: serde_json::from_value(sources).unwrap_or_default(),
                                updated_at,
                            },
                        )
                    },
                )
                .collect(),
            findings: findings
                .into_iter()
                .map(
                    |(
                        receiver_id,
                        kind,
                        site_tag,
                        severity,
                        freq_hz,
                        delta_db,
                        summary,
                        detected_at,
                    )| {
                        HealthFinding {
                            receiver_id,
                            site_tag,
                            kind,
                            severity,
                            freq_hz: freq_hz.map(to_u64),
                            delta_db,
                            summary,
                            detected_at,
                        }
                    },
                )
                .collect(),
            survey_revisions: revisions
                .into_iter()
                .map(|(rx, rev)| (rx, to_u64(rev)))
                .collect(),
        })
    }

    /// Upserts learned cross-receiver power offsets.
    pub async fn save_power_offsets(&self, offsets: &[PowerCalibration]) -> Result<()> {
        let mut tx = self.pool().begin().await?;
        for c in offsets {
            sqlx::query(
                "INSERT INTO receiver_power_offsets \
                 (site_tag, receiver_a, receiver_b, offset_db, sample_count, updated_at) \
                 VALUES ($1, $2, $3, $4, $5, $6) \
                 ON CONFLICT (site_tag, receiver_a, receiver_b) DO UPDATE SET \
                 offset_db = EXCLUDED.offset_db, sample_count = EXCLUDED.sample_count, \
                 updated_at = EXCLUDED.updated_at",
            )
            .bind(&c.site_tag)
            .bind(&c.receiver_a)
            .bind(&c.receiver_b)
            .bind(c.offset_db)
            .bind(to_i64(c.sample_count))
            .bind(c.updated_at)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn load_power_offsets(&self) -> Result<Vec<PowerCalibration>> {
        let rows: Vec<(String, String, String, f32, i64, DateTime<Utc>)> = sqlx::query_as(
            "SELECT site_tag, receiver_a, receiver_b, offset_db, sample_count, updated_at \
             FROM receiver_power_offsets ORDER BY site_tag, receiver_a, receiver_b",
        )
        .fetch_all(self.pool())
        .await?;
        Ok(rows
            .into_iter()
            .map(
                |(site_tag, receiver_a, receiver_b, offset_db, sample_count, updated_at)| {
                    PowerCalibration {
                        site_tag,
                        receiver_a,
                        receiver_b,
                        offset_db,
                        sample_count: to_u64(sample_count),
                        updated_at,
                    }
                },
            )
            .collect())
    }
}

/// Loads persisted merit into `fleet`. Returns the number of restored merit cells.
pub async fn restore_fleet_merit(storage: &Storage, fleet: &FleetState) -> Result<usize> {
    let snap = storage.load_merit().await?;
    let cells = snap.estimates.len();
    fleet.restore_merit(snap);
    Ok(cells)
}

/// Saves the fleet's merit state and learned power offsets.
pub async fn persist_fleet_merit(storage: &Storage, fleet: &FleetState) -> Result<()> {
    storage.save_merit(&fleet.merit_snapshot()).await?;
    storage
        .save_power_offsets(&fleet.power_calibrations())
        .await
}

/// Saves merit state every `period` until the process exits.
pub fn spawn_merit_persister(
    storage: Storage,
    fleet: Arc<FleetState>,
    period: Duration,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(period);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        interval.tick().await;
        loop {
            interval.tick().await;
            if let Err(err) = persist_fleet_merit(&storage, &fleet).await {
                tracing::warn!(error = %err, "persisting receiver merit failed");
            }
        }
    })
}
