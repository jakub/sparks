//! SigMF IQ snippets of unknown emissions: core asks the node that heard a hit to rewind its
//! tune-epoch ring around it, the node answers with IQ channelized to the emission and its
//! `.sigmf-meta`, and the capture is linked to the emission so the snippet can be read back.

use chrono::{DateTime, Duration, Utc};
use serde_json::{Value, json};
use sparks_proto::pb;
use uuid::Uuid;

use crate::state::AppState;
use crate::storage::StorageError;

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

/// The newest snippet capture linked to `emission_id`, a delivered one first.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct SnippetCapture {
    pub capture_id: Uuid,
    pub status: String,
    pub error: Option<String>,
    pub observation_id: Option<Uuid>,
    pub created_at: DateTime<Utc>,
}

impl SnippetCapture {
    pub fn delivered(&self) -> bool {
        matches!(self.status.as_str(), "complete" | "partial")
    }
}

pub async fn latest_snippet(
    state: &AppState,
    emission_id: Uuid,
) -> Result<Option<SnippetCapture>, StorageError> {
    Ok(sqlx::query_as(
        "SELECT c.capture_id, c.status, c.error, c.observation_id, c.created_at \
         FROM emission_observations l JOIN capture_requests c ON c.capture_id = l.observation_id \
         WHERE l.emission_id = $1 AND c.include_iq \
         ORDER BY c.status IN ('complete', 'partial') DESC, c.created_at DESC LIMIT 1",
    )
    .bind(emission_id)
    .fetch_optional(state.storage.pool())
    .await?)
}

/// Whether `emission_id` still needs a snippet: none was asked for, or the last one failed or
/// never arrived within [`SNIPPET_RETRY`].
pub async fn wants_snippet(state: &AppState, emission_id: Uuid) -> Result<bool, StorageError> {
    Ok(match latest_snippet(state, emission_id).await? {
        None => true,
        Some(c) => !c.delivered() && Utc::now() - c.created_at >= SNIPPET_RETRY,
    })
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
    let mut view = json!({
        "emission_id": emission_id,
        "capture_id": capture.capture_id,
        "status": capture.status,
        "error": capture.error,
        "requested_at": capture.created_at,
    });
    let Some(observation_id) = capture.observation_id.filter(|_| capture.delivered()) else {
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
