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

/// Transaction-scoped advisory lock that serializes merit saves, so one save's DELETE never
/// misses rows another save inserted after the DELETE's snapshot.
const MERIT_SAVE_LOCK: i64 = 0x5350_4b4d_4552_4954;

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
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(MERIT_SAVE_LOCK)
            .execute(&mut *tx)
            .await?;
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

impl Storage {
    /// Replaces the persisted `power_drift` findings with `findings`.
    pub async fn save_drift_findings(&self, findings: &[HealthFinding]) -> Result<()> {
        let mut tx = self.pool().begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(MERIT_SAVE_LOCK)
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM receiver_health_findings WHERE kind = $1")
            .bind(POWER_DRIFT_KIND)
            .execute(&mut *tx)
            .await?;
        for f in findings.iter().filter(|f| f.kind == POWER_DRIFT_KIND) {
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
        tx.commit().await?;
        Ok(())
    }

    pub async fn load_drift_findings(&self) -> Result<Vec<HealthFinding>> {
        let rows: Vec<FindingRow> = sqlx::query_as(
            "SELECT receiver_id, kind, site_tag, severity, freq_hz, delta_db, summary, detected_at \
                 FROM receiver_health_findings WHERE kind = $1",
        )
        .bind(POWER_DRIFT_KIND)
        .fetch_all(self.pool())
        .await?;
        Ok(rows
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
            .collect())
    }
}

const POWER_DRIFT_KIND: &str = "power_drift";

/// Loads persisted merit and power-drift findings into `fleet`. Returns the number of restored
/// merit cells.
pub async fn restore_fleet_merit(storage: &Storage, fleet: &FleetState) -> Result<usize> {
    let snap = storage.load_merit().await?;
    let cells = snap.estimates.len();
    fleet.restore_merit(snap);
    fleet.restore_drift_findings(storage.load_drift_findings().await?);
    Ok(cells)
}

/// Saves the fleet's merit state, learned power offsets and power-drift findings.
pub async fn persist_fleet_merit(storage: &Storage, fleet: &FleetState) -> Result<()> {
    storage.save_merit(&fleet.merit_snapshot()).await?;
    storage
        .save_power_offsets(&fleet.power_calibrations())
        .await?;
    storage
        .save_drift_findings(&fleet.power_drift_findings())
        .await
}

/// Saves merit state every `period` until `shutdown` turns true. The task ends after any save
/// in progress commits, so awaiting it before the final save keeps an older periodic snapshot
/// from landing after the final one.
pub fn spawn_merit_persister(
    storage: Storage,
    fleet: Arc<FleetState>,
    period: Duration,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(period);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        interval.tick().await;
        loop {
            tokio::select! {
                _ = interval.tick() => {}
                _ = shutdown.wait_for(|&stopped| stopped) => return,
            }
            if let Err(err) = persist_fleet_merit(&storage, &fleet).await {
                tracing::warn!(error = %err, "persisting receiver merit failed");
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use chrono::{SubsecRound, Utc};
    use sqlx::postgres::{PgPool, PgPoolOptions};
    use uuid::Uuid;

    use super::*;
    use crate::merit::MeritObservation;
    use crate::storage::BlobStore;

    struct TestDb {
        admin: PgPool,
        name: String,
        blobs: std::path::PathBuf,
        storage: Storage,
    }

    impl TestDb {
        async fn cleanup(self) {
            self.storage.pool().close().await;
            sqlx::raw_sql(&format!("DROP DATABASE {} WITH (FORCE)", self.name))
                .execute(&self.admin)
                .await
                .expect("drop db");
            let _ = std::fs::remove_dir_all(&self.blobs);
        }
    }

    async fn fresh_db() -> Option<TestDb> {
        let Ok(admin_url) = std::env::var("SPARKS_TEST_DATABASE_URL") else {
            eprintln!("SPARKS_TEST_DATABASE_URL unset; skipping Postgres test");
            return None;
        };
        let admin = PgPool::connect(&admin_url).await.expect("admin connect");
        let db = format!("sparks_merit_{}", Uuid::now_v7().simple());
        sqlx::raw_sql(&format!("CREATE DATABASE {db}"))
            .execute(&admin)
            .await
            .expect("create db");
        let (base, _) = admin_url.rsplit_once('/').expect("url has a database path");
        let pool = PgPoolOptions::new()
            .max_connections(16)
            .connect(&format!("{base}/{db}"))
            .await
            .expect("db connect");
        let blobs = std::env::temp_dir().join(format!("sparks-merit-{db}"));
        let storage = Storage::new(pool, BlobStore::new(&blobs));
        storage.migrate().await.expect("migrate");
        Some(TestDb {
            admin,
            name: db,
            blobs,
            storage,
        })
    }

    fn fleet_with_cells(cells: u64, mean_db: f32) -> FleetState {
        let fleet = FleetState::new(sparks_proto::BandPolicy::default_rx_only());
        for i in 0..cells {
            fleet.observe_merit_cell(MeritObservation {
                receiver_id: "rx-1",
                site_tag: "PHX",
                start_hz: 100_000_000 + i * 1_000_000,
                end_hz: 101_000_000 + i * 1_000_000,
                obs_db: mean_db,
                obs_uncertainty_db: 2.0,
                source: "gain_ladder",
                now: Utc::now().trunc_subsecs(6),
            });
        }
        fleet
    }

    #[tokio::test]
    async fn power_drift_findings_survive_a_core_restart() {
        let Some(db) = fresh_db().await else {
            return;
        };
        let storage = db.storage.clone();
        let fleet = FleetState::new(sparks_proto::BandPolicy::default_rx_only());
        let finding = HealthFinding {
            receiver_id: "rx-1".into(),
            site_tag: "PHX".into(),
            kind: POWER_DRIFT_KIND.into(),
            severity: "warning".into(),
            freq_hz: Some(162_550_000),
            delta_db: -11.9,
            summary: "relative power fell".into(),
            detected_at: Utc::now().trunc_subsecs(6),
        };
        fleet.restore_drift_findings(vec![finding.clone()]);
        persist_fleet_merit(&storage, &fleet).await.unwrap();

        let restarted = FleetState::new(sparks_proto::BandPolicy::default_rx_only());
        restore_fleet_merit(&storage, &restarted).await.unwrap();
        let restored = restarted.power_drift_findings();
        assert_eq!(restored.len(), 1);
        assert_eq!(restored[0].receiver_id, finding.receiver_id);
        assert_eq!(restored[0].delta_db, finding.delta_db);
        assert_eq!(restored[0].detected_at, finding.detected_at);
        db.cleanup().await;
    }

    #[tokio::test]
    async fn concurrent_merit_saves_all_commit() {
        let Some(db) = fresh_db().await else {
            return;
        };
        let storage = db.storage.clone();
        let fleet = Arc::new(fleet_with_cells(200, 1.0));
        persist_fleet_merit(&storage, &fleet).await.unwrap();

        let saves: Vec<_> = (0..12)
            .map(|_| {
                let (storage, fleet) = (storage.clone(), fleet.clone());
                tokio::spawn(async move { persist_fleet_merit(&storage, &fleet).await })
            })
            .collect();
        for save in saves {
            save.await.unwrap().expect("a concurrent merit save failed");
        }
        assert_eq!(storage.load_merit().await.unwrap(), fleet.merit_snapshot());
        db.cleanup().await;
    }

    #[tokio::test]
    async fn the_persister_stops_before_the_final_save() {
        let Some(db) = fresh_db().await else {
            return;
        };
        let storage = db.storage.clone();
        let fleet = Arc::new(fleet_with_cells(200, 1.0));
        let (stop, shutdown) = tokio::sync::watch::channel(false);
        let persister = spawn_merit_persister(
            storage.clone(),
            fleet.clone(),
            Duration::from_millis(1),
            shutdown,
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
        stop.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(10), persister)
            .await
            .expect("persister stops on shutdown")
            .unwrap();

        fleet.observe_merit_cell(MeritObservation {
            receiver_id: "rx-2",
            site_tag: "PHX",
            start_hz: 144_000_000,
            end_hz: 148_000_000,
            obs_db: 4.0,
            obs_uncertainty_db: 2.0,
            source: "gain_ladder",
            now: Utc::now().trunc_subsecs(6),
        });
        persist_fleet_merit(&storage, &fleet).await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(storage.load_merit().await.unwrap(), fleet.merit_snapshot());
        db.cleanup().await;
    }
}
