//! SigMF IQ snippets of unknown emissions: core asks the node that heard a hit to rewind its
//! tune-epoch ring around it, the node answers with IQ channelized to the emission and its
//! `.sigmf-meta`, and the capture is linked to the emission so the snippet can be read back.

use chrono::{DateTime, Duration, Utc};
use serde_json::{Value, json};
use sparks_proto::pb;
use uuid::Uuid;

use crate::scheduler::{CaptureRecord, Outbound};
use crate::state::AppState;
use crate::storage::{SourceClass, StorageError};

/// IQ kept on either side of a burst.
const SNIPPET_PAD_MS: i64 = 100;
/// The longest stretch of a burst a snippet keeps.
const SNIPPET_MAX_BURST_MS: i64 = 2_000;
/// The latest stretch of a steady signal a snippet keeps.
const SNIPPET_STEADY_MS: i64 = 1_000;
/// A snippet that failed or never arrived is asked for again after this long.
pub const SNIPPET_RETRY: Duration = Duration::minutes(10);
pub const SNIPPET_ARTIFACT: &str = "iq.cu8";

/// The capture that snippets `hit`: a burst with a little IQ either side, or the latest second
/// of a steady signal, which may have started before the ring's oldest sample.
pub fn snippet_request(hit: &pb::RfHitEvent) -> pb::CaptureRequest {
    let end = hit.ts_unix_ms + i64::from(hit.duration_ms);
    let (t0, t1) = if hit.is_burst {
        (
            hit.ts_unix_ms - SNIPPET_PAD_MS,
            hit.ts_unix_ms + i64::from(hit.duration_ms).min(SNIPPET_MAX_BURST_MS) + SNIPPET_PAD_MS,
        )
    } else {
        (
            (end - SNIPPET_STEADY_MS).max(hit.ts_unix_ms),
            end.max(hit.ts_unix_ms + 1),
        )
    };
    pb::CaptureRequest {
        capture_id: sparks_proto::new_uuid_v7().to_string(),
        receiver_id: hit.receiver_id.clone(),
        freq_hz: hit.freq_hz,
        bw_hz: hit.bw_hz,
        t0_unix_ms: t0,
        t1_unix_ms: t1,
        include_iq: true,
        include_spectrogram: false,
        reflex_bundle_id: String::new(),
        snippet: true,
    }
}

/// The newest snippet capture linked to an emission, a delivered one whose IQ is still stored
/// first.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct SnippetCapture {
    pub capture_id: Uuid,
    pub status: String,
    pub error: Option<String>,
    pub observation_id: Option<Uuid>,
    pub created_at: DateTime<Utc>,
    /// Whether the capture's observation, which holds the IQ, is still stored.
    pub retained: bool,
}

/// Where a snippet capture is at `now`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnippetState {
    /// Asked for and still within [`SNIPPET_RETRY`].
    Pending,
    /// Delivered and still stored.
    Delivered,
    /// Never delivered within [`SNIPPET_RETRY`]: the node lost the command or its reply.
    TimedOut,
    Failed,
    /// Delivered, then removed by observation retention.
    Expired,
}

impl SnippetCapture {
    pub fn state(&self, now: DateTime<Utc>) -> SnippetState {
        match self.status.as_str() {
            "complete" | "partial" if self.retained => SnippetState::Delivered,
            "complete" | "partial" => SnippetState::Expired,
            "failed" => SnippetState::Failed,
            _ if now - self.created_at >= SNIPPET_RETRY => SnippetState::TimedOut,
            _ => SnippetState::Pending,
        }
    }

    /// The lifecycle name an agent reads, `get_capture`'s names plus `expired`.
    pub fn status_name(&self, now: DateTime<Utc>) -> &str {
        match self.state(now) {
            SnippetState::Delivered => &self.status,
            SnippetState::Pending => "pending",
            SnippetState::TimedOut => "timeout",
            SnippetState::Failed => "failed",
            SnippetState::Expired => "expired",
        }
    }

    /// Whether another snippet should replace this one: it timed out or its IQ is gone, or it
    /// failed at least [`SNIPPET_RETRY`] ago.
    fn replaceable(&self, now: DateTime<Utc>) -> bool {
        match self.state(now) {
            SnippetState::Pending | SnippetState::Delivered => false,
            SnippetState::TimedOut | SnippetState::Expired => true,
            SnippetState::Failed => now - self.created_at >= SNIPPET_RETRY,
        }
    }
}

async fn latest_snippet_in<'e>(
    db: impl sqlx::PgExecutor<'e>,
    emission_id: Uuid,
) -> Result<Option<SnippetCapture>, StorageError> {
    Ok(sqlx::query_as(
        "SELECT * FROM (SELECT c.capture_id, c.status, c.error, c.observation_id, c.created_at, \
           EXISTS (SELECT 1 FROM observations o \
                   WHERE o.ts = l.observation_ts AND o.id = c.observation_id) AS retained \
         FROM emission_observations l JOIN capture_requests c ON c.capture_id = l.observation_id \
         WHERE l.emission_id = $1 AND c.include_iq) s \
         ORDER BY (s.status IN ('complete', 'partial') AND s.retained) DESC, s.created_at DESC \
         LIMIT 1",
    )
    .bind(emission_id)
    .fetch_optional(db)
    .await?)
}

pub async fn latest_snippet(
    state: &AppState,
    emission_id: Uuid,
) -> Result<Option<SnippetCapture>, StorageError> {
    latest_snippet_in(state.storage.pool(), emission_id).await
}

/// Asks the receiver that heard `hit` for a snippet of it, for the emission it landed in, when
/// that emission is unknown and has no snippet delivered, pending or failed within
/// [`SNIPPET_RETRY`]. The check, the capture request row and its link to the emission commit
/// under one lock per emission, so simultaneous hits ask once. The request expires after
/// [`SNIPPET_RETRY`]. A replacement expires the requests it replaces and revokes their grants,
/// so a late upload of one never outranks the newest request. Returns the capture and the
/// command the caller must send.
pub async fn claim_snippet(
    state: &AppState,
    emission_id: Uuid,
    hit: &pb::RfHitEvent,
    band: &str,
) -> Result<Option<(Uuid, Outbound)>, StorageError> {
    let mut tx = state.storage.pool().begin().await?;
    let target: Option<(Uuid, String)> = sqlx::query_as(
        "SELECT id, status FROM emissions WHERE id = COALESCE( \
           (SELECT into_id FROM emission_absorptions WHERE absorbed_id = $1), $1)",
    )
    .bind(emission_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((emission_id, _)) = target.filter(|(_, status)| status == "unknown") else {
        return Ok(None);
    };
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('snippet:' || $1::text, 0))")
        .bind(emission_id)
        .execute(&mut *tx)
        .await?;
    let now = Utc::now();
    if latest_snippet_in(&mut *tx, emission_id)
        .await?
        .is_some_and(|c| !c.replaceable(now))
    {
        return Ok(None);
    }
    let Some((grant, outbound)) = state.fleet.request_capture(snippet_request(hit), band) else {
        return Ok(None);
    };
    let recorded = match expire_replaced(&mut tx, emission_id, now).await {
        Ok(replaced) => record_claim(&mut tx, emission_id, &grant, now)
            .await
            .map(|capture_id| (capture_id, replaced)),
        Err(err) => Err(err),
    };
    let committed = match recorded {
        Ok(claimed) => tx
            .commit()
            .await
            .map(|()| claimed)
            .map_err(StorageError::from),
        Err(err) => Err(err),
    };
    match committed {
        Ok((capture_id, replaced)) => {
            for old in replaced {
                state.fleet.cancel_capture(&old.to_string());
            }
            Ok(Some((capture_id, outbound)))
        }
        Err(err) => {
            state.fleet.cancel_capture(&grant.capture_id);
            Err(err)
        }
    }
}

/// Expires every undelivered snippet request of `emission_id` at `now`, so the node's late upload
/// for one finds no grant. Returns their capture ids.
async fn expire_replaced(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    emission_id: Uuid,
    now: DateTime<Utc>,
) -> Result<Vec<Uuid>, StorageError> {
    let rows: Vec<(Uuid,)> = sqlx::query_as(
        "UPDATE capture_requests c SET expires_at = LEAST(c.expires_at, $2) \
         FROM emission_observations l \
         WHERE l.emission_id = $1 AND c.capture_id = l.observation_id AND c.include_iq \
           AND c.status NOT IN ('complete', 'partial') \
         RETURNING c.capture_id",
    )
    .bind(emission_id)
    .bind(now)
    .fetch_all(&mut **tx)
    .await?;
    Ok(rows.into_iter().map(|(id,)| id).collect())
}

async fn record_claim(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    emission_id: Uuid,
    grant: &CaptureRecord,
    now: DateTime<Utc>,
) -> Result<Uuid, StorageError> {
    let capture_id = Uuid::parse_str(&grant.capture_id).map_err(|_| {
        StorageError::Invalid(format!("capture_id '{}' is not a UUID", grant.capture_id))
    })?;
    let source = if grant.is_virtual {
        SourceClass::Virtual
    } else {
        SourceClass::Physical
    };
    sqlx::query(
        "INSERT INTO capture_requests (capture_id, receiver_id, site_tag, source, band, freq_hz, \
         bw_hz, t0, t1, include_spectrogram, include_iq, status, created_at, updated_at, expires_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, 'pending', $12, $12, $13)",
    )
    .bind(capture_id)
    .bind(&grant.receiver_id)
    .bind(&grant.site_tag)
    .bind(source.as_str())
    .bind(&grant.band)
    .bind(i64::try_from(grant.freq_hz).unwrap_or(i64::MAX))
    .bind(i32::try_from(grant.bw_hz).unwrap_or(i32::MAX))
    .bind(grant.t0)
    .bind(grant.t1)
    .bind(grant.include_spectrogram)
    .bind(grant.include_iq)
    .bind(now)
    .bind(now + SNIPPET_RETRY)
    .execute(&mut **tx)
    .await?;
    sqlx::query(
        "INSERT INTO emission_observations (emission_id, observation_id, observation_ts) \
         VALUES ($1, $2, $3)",
    )
    .bind(emission_id)
    .bind(capture_id)
    .bind(grant.t0)
    .execute(&mut **tx)
    .await?;
    Ok(capture_id)
}

/// What an agent or operator reads for an emission's snippet: its capture's lifecycle and, once
/// delivered, the `.sigmf-meta` with the emission annotated and the URL of the `.sigmf-data`.
pub async fn snippet_view(
    state: &AppState,
    emission_id: Uuid,
) -> Result<Option<Value>, StorageError> {
    let Some(capture) = latest_snippet(state, emission_id).await? else {
        return Ok(None);
    };
    let now = Utc::now();
    let mut view = json!({
        "emission_id": emission_id,
        "capture_id": capture.capture_id,
        "status": capture.status_name(now),
        "error": capture.error,
        "requested_at": capture.created_at,
    });
    let delivered = capture.state(now) == SnippetState::Delivered;
    let Some(observation_id) = capture.observation_id.filter(|_| delivered) else {
        return Ok(Some(view));
    };
    let Some(ts) = state.storage.locate_observation(observation_id).await? else {
        return Ok(Some(view));
    };
    let Some(obs) = state.storage.get_observation(ts, observation_id).await? else {
        return Ok(Some(view));
    };
    let Some(key) = obs
        .evidence_keys
        .get(SNIPPET_ARTIFACT)
        .and_then(Value::as_str)
    else {
        return Ok(Some(view));
    };
    let mut meta = obs.payload["node_metadata"]["sigmf_meta"].clone();
    if let Some(e) = state
        .fleet
        .emissions(usize::MAX)
        .into_iter()
        .find(|e| e.id == emission_id)
        && let Some(annotation) = meta["annotations"].get_mut(0)
    {
        annotation["core:label"] = json!(if e.identity_label.is_empty() {
            e.modulation_hint.clone()
        } else {
            e.identity_label.clone()
        });
        annotation["sparks:emission_id"] = json!(e.id);
        annotation["sparks:status"] = json!(e.status);
        annotation["sparks:modulation_hint"] = json!(e.modulation_hint);
        annotation["sparks:burst_interval_s"] = json!(e.burst_interval_s);
    }
    view["sigmf_meta"] = meta;
    view["sigmf_data_url"] = json!(crate::views::artifact_url(&state.config.public_url, key));
    view["sigmf_data_key"] = json!(key);
    Ok(Some(view))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hit(is_burst: bool, ts: i64, duration_ms: u32) -> pb::RfHitEvent {
        pb::RfHitEvent {
            receiver_id: "rx-1".into(),
            freq_hz: 162_719_000,
            bw_hz: 1_758,
            ts_unix_ms: ts,
            duration_ms,
            is_burst,
            ..Default::default()
        }
    }

    #[test]
    fn a_burst_snippet_brackets_the_burst_and_a_steady_one_takes_its_latest_second() {
        let burst = snippet_request(&hit(true, 10_000, 120));
        assert!(burst.snippet && burst.include_iq && !burst.include_spectrogram);
        assert!(burst.t0_unix_ms < 10_000 && burst.t1_unix_ms > 10_120);
        assert!(burst.t1_unix_ms - burst.t0_unix_ms < 1_000);

        let long = snippet_request(&hit(true, 10_000, 30_000));
        assert!(long.t1_unix_ms - long.t0_unix_ms <= SNIPPET_MAX_BURST_MS + 2 * SNIPPET_PAD_MS);

        let steady = snippet_request(&hit(false, 10_000, 55_000));
        assert_eq!(steady.t1_unix_ms, 65_000);
        assert_eq!(steady.t1_unix_ms - steady.t0_unix_ms, SNIPPET_STEADY_MS);
    }
}
