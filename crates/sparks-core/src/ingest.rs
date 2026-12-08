use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration as StdDuration, Instant};

use chrono::{Duration, Utc};
use serde_json::{Value, json};
use sparks_proto::{UntrustedRfContent, pb};
use uuid::Uuid;

use crate::asr::clip_audio;
use crate::orbit::{AdsbEvent, EmergencySquawk, OrbitAnomaly, TriggerEvent};
use crate::scheduler::{band_for_freq, dispatch, named_band};
use crate::state::{AppState, TriggerContext};
use crate::storage::{
    AdsbTrackPoint, NewObservation, SpectrumTile, StorageError, TakeQuery, ms_to_datetime,
};
use crate::views::dashboard_url;

const REFLEX_LOOKBACK: Duration = Duration::minutes(5);
const REFLEX_CAPTURE_SECS: i64 = 60;
const ADSB_FREQ_HZ: i64 = 1_090_000_000;
const DIRECTORY_VERIFY_COOLDOWN: StdDuration = StdDuration::from_secs(60);
const FLIGHT_TRIGGER_CHECK_COOLDOWN: StdDuration = StdDuration::from_secs(5);
const MAX_VERIFY_CACHE_ENTRIES: usize = 4_096;
const DEFAULT_REFLEX_BW_HZ: u32 = 25_000;
const MIN_REFLEX_BW_HZ: u32 = 10_000;

fn is_corpus_replay_receiver(receiver_id: Option<&str>) -> bool {
    receiver_id.is_some_and(|id| id.to_ascii_lowercase().contains("corpus"))
}

#[derive(Debug, thiserror::Error)]
pub enum IngestError {
    #[error("invalid event: {0}")]
    Invalid(String),
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error("audio: {0}")]
    Audio(String),
}

impl IngestError {
    pub fn is_permanent(&self) -> bool {
        match self {
            Self::Invalid(_) | Self::Audio(_) | Self::Storage(StorageError::Invalid(_)) => true,
            // Postgres data exceptions (22xxx, e.g. NUL bytes) and constraint violations (23xxx)
            // are deterministic payload failures and must not hot-loop in the node spool.
            Self::Storage(StorageError::Db(sqlx::Error::Database(db))) => db
                .code()
                .is_some_and(|c| c.starts_with("22") || c.starts_with("23")),
            _ => false,
        }
    }
}

pub fn event_uuid(event_id: &str) -> Result<Uuid, IngestError> {
    Uuid::parse_str(event_id.trim())
        .map_err(|_| IngestError::Invalid(format!("event_id '{event_id}' is not a UUID")))
}

pub fn validate_event_ts(ms: i64) -> Result<chrono::DateTime<Utc>, IngestError> {
    // Reject epoch-0 / pre-2020 (e.g., RTC-less Pi pre-NTP) and far-future timestamps as invalid
    // so bad clocks don't poison partitions or tracks.
    const MIN_VALID_MS: i64 = 1_577_836_800_000; // 2020-01-01T00:00:00Z
    let max_valid_ms = (Utc::now() + Duration::days(1)).timestamp_millis();
    if ms < MIN_VALID_MS || ms > max_valid_ms {
        return Err(IngestError::Invalid(format!(
            "event timestamp {ms} ms is outside valid range"
        )));
    }
    Ok(ms_to_datetime(ms))
}

fn opt_uuid(s: &str) -> Option<Uuid> {
    Uuid::parse_str(s.trim()).ok()
}

fn opt_str(s: &str) -> Option<String> {
    let t = s.trim();
    (!t.is_empty()).then(|| t.to_string())
}

pub(crate) fn band_or_infer(band: &str, freq_hz: u64) -> String {
    let inferred = (freq_hz > 0).then(|| band_for_freq(freq_hz)).flatten();
    match opt_str(band) {
        Some(given) => {
            if let Some(nb) = inferred
                && let Some(given_nb) = named_band(&given)
                && !(given_nb.start_hz..=given_nb.end_hz).contains(&freq_hz)
            {
                return nb.tag.to_string();
            }
            given
        }
        None => inferred.map(|b| b.tag.to_string()).unwrap_or_default(),
    }
}

pub fn device_hint(decoded: Option<&Value>) -> String {
    let Some(Value::Object(m)) = decoded else {
        return String::new();
    };
    let primary: Vec<String> = ["model", "id", "channel"]
        .iter()
        .filter_map(|k| m.get(*k))
        .map(|v| match v {
            Value::String(s) => s.clone(),
            other => other.to_string(),
        })
        .collect();
    if !primary.is_empty() {
        return primary.join("|");
    }
    // FM RDS (`redsea`) packets identify stations by 16-bit PI code (strictly 4 hex digits).
    if let Some(pi) = m.get("pi").and_then(Value::as_str) {
        let trimmed = pi.trim();
        let hex = trimmed
            .strip_prefix("0x")
            .or_else(|| trimmed.strip_prefix("0X"))
            .unwrap_or(trimmed);
        if hex.len() == 4 && hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            return format!("rds:{}", hex.to_ascii_uppercase());
        }
    }
    String::new()
}

fn item_event_id(item: &pb::TelemetryItem) -> String {
    use pb::telemetry_item::Item;
    match &item.item {
        Some(Item::PsdTile(t)) => t.event_id.clone(),
        Some(Item::VoiceClip(v)) => v.event_id.clone(),
        Some(Item::AdsbFrame(a)) => a.event_id.clone(),
        Some(Item::DecodedPacket(p)) => p.event_id.clone(),
        Some(Item::Gap(g)) => g.event_id.clone(),
        None => String::new(),
    }
}

fn select_reflex_target(
    receiver_id: &str,
    center_hz: u64,
    rate_hz: u32,
    candidates: &[(Option<&str>, u64, u32)],
) -> (u64, u32) {
    let half_span = u64::from(rate_hz) / 2;
    let in_span = |freq: u64| freq > 0 && freq.abs_diff(center_hz) <= half_span;
    let chosen = candidates
        .iter()
        .find(|(rx, freq, _)| rx.is_some_and(|id| id == receiver_id) && in_span(*freq))
        .or_else(|| candidates.iter().find(|(_, freq, _)| in_span(*freq)));
    match chosen {
        Some(&(_, freq, bw)) => {
            let bw = if bw == 0 { DEFAULT_REFLEX_BW_HZ } else { bw };
            (freq, bw.clamp(MIN_REFLEX_BW_HZ.min(rate_hz), rate_hz))
        }
        None => (center_hz, rate_hz),
    }
}

type VerifyCache = Arc<Mutex<HashMap<(i64, Option<String>), Instant>>>;
type FlightTriggerCache = Arc<Mutex<HashMap<String, (String, Instant)>>>;

#[derive(Clone)]
pub struct Ingestor {
    state: AppState,
    verify_last: VerifyCache,
    flight_trigger_last: FlightTriggerCache,
}

impl Ingestor {
    pub fn new(state: AppState) -> Self {
        Self {
            state,
            verify_last: Arc::new(Mutex::new(HashMap::new())),
            flight_trigger_last: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    fn should_check_flight_trigger(&self, icao_hex: &str, callsign: &str, now: Instant) -> bool {
        let mut cache = self
            .flight_trigger_last
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some((prev_cs, prev_at)) = cache.get(icao_hex)
            && prev_cs == callsign
            && now.duration_since(*prev_at) < FLIGHT_TRIGGER_CHECK_COOLDOWN
        {
            return false;
        }
        if cache.len() >= MAX_VERIFY_CACHE_ENTRIES {
            cache.retain(|_, (_, at)| now.duration_since(*at) < FLIGHT_TRIGGER_CHECK_COOLDOWN);
            if cache.len() >= MAX_VERIFY_CACHE_ENTRIES {
                cache.clear();
            }
        }
        cache.insert(icao_hex.to_string(), (callsign.to_string(), now));
        true
    }

    fn should_verify_throttled(&self, freq_hz: i64, site_tag: Option<&str>, now: Instant) -> bool {
        let mut last = self.verify_last.lock().unwrap_or_else(|e| e.into_inner());
        let key = (freq_hz, site_tag.map(|s| s.to_ascii_lowercase()));
        if let Some(&prev) = last.get(&key)
            && now.duration_since(prev) < DIRECTORY_VERIFY_COOLDOWN
        {
            return false;
        }
        if last.len() >= MAX_VERIFY_CACHE_ENTRIES {
            last.retain(|_, ts| now.duration_since(*ts) < DIRECTORY_VERIFY_COOLDOWN);
            if last.len() >= MAX_VERIFY_CACHE_ENTRIES {
                last.clear();
            }
        }
        last.insert(key, now);
        true
    }

    async fn mark_directory_verified(
        &self,
        receiver_id: Option<&str>,
        freq_hz: i64,
        snr_db: Option<f32>,
        site_tag: Option<&str>,
    ) {
        if freq_hz <= 0
            || is_corpus_replay_receiver(receiver_id)
            || receiver_id.is_some_and(|id| self.state.fleet.is_virtual_receiver(id))
        {
            return;
        }
        if let Err(err) = self
            .state
            .storage
            .directory_mark_verified(freq_hz, snr_db, site_tag)
            .await
        {
            tracing::warn!(freq_hz, error = %err, "directory verify stamp failed");
        }
    }

    pub async fn process_batch(&self, batch: pb::TelemetryBatch) -> pb::TelemetryAck {
        let mut ack = pb::TelemetryAck {
            batch_seq: batch.batch_seq,
            ..Default::default()
        };
        let mut errors = Vec::new();
        for item in batch.items {
            let event_id = item_event_id(&item);
            match self.process_item(item).await {
                Ok(()) => ack.committed_event_ids.push(event_id),
                Err(err) if err.is_permanent() => {
                    tracing::warn!(node_id = %batch.node_id, %event_id, error = %err, "telemetry item rejected");
                    errors.push(format!("{event_id}: {err}"));
                    ack.rejected_event_ids.push(event_id);
                }
                Err(err) => {
                    // Retryable storage / IO failures stay unsettled so the node spool requeues them.
                    tracing::warn!(node_id = %batch.node_id, %event_id, error = %err, "telemetry item failed (retryable)");
                    errors.push(format!("{event_id}: {err}"));
                }
            }
        }
        ack.error = errors.join("; ");
        ack
    }

    pub async fn process_item(&self, item: pb::TelemetryItem) -> Result<(), IngestError> {
        use pb::telemetry_item::Item;
        match item.item {
            Some(Item::PsdTile(t)) => self.psd(t).await,
            Some(Item::VoiceClip(v)) => self.voice(v).await,
            Some(Item::AdsbFrame(a)) => self.adsb(a).await,
            Some(Item::DecodedPacket(p)) => self.packet(p).await,
            Some(Item::Gap(g)) => self.gap(g).await,
            None => Err(IngestError::Invalid("empty telemetry item".into())),
        }
    }

    async fn psd(&self, tile: pb::PsdTile) -> Result<(), IngestError> {
        event_uuid(&tile.event_id)?;
        validate_event_ts(tile.ts_unix_ms)?;
        let n = tile.p50_db_x10.len();
        if n == 0
            || n > 8_192
            || tile.p95_db_x10.len() != n
            || tile.max_db_x10.len() != n
            || tile.occ_pct.len() != n
        {
            return Err(IngestError::Invalid(
                "psd tile arrays must be equal length 1..8192".into(),
            ));
        }
        let mut row = SpectrumTile::from_pb(&tile);
        row.band = band_or_infer(&tile.band, tile.center_freq_hz);
        self.state.storage.insert_spectrum_tile(&row).await?;
        Ok(())
    }

    async fn voice(&self, clip: pb::VoiceClipEvent) -> Result<(), IngestError> {
        let id = event_uuid(&clip.event_id)?;
        let ts = validate_event_ts(clip.start_unix_ms)?;
        let audio = clip_audio(&clip).map_err(|e| IngestError::Audio(e.to_string()))?;
        let band = band_or_infer(&clip.band, clip.freq_hz);
        let needs_whisper = clip.precomputed_transcript.trim().is_empty()
            && self.state.asr.enabled()
            && audio.is_some();
        let clip_is_virtual = self.state.fleet.is_virtual_receiver(&clip.receiver_id);
        let callsigns: Vec<String> =
            if needs_whisper && band.trim().eq_ignore_ascii_case(crate::asr::PROMPT_BAND) {
                let now = Utc::now();
                let orbit = self.state.orbit();
                // Omit live flight prompt bias for delayed/replayed clips outside the live tracking horizon.
                if now - ts <= orbit.config().stale_after {
                    let location = self.state.fleet.receiver_location(&clip.receiver_id);
                    orbit
                        .active_flights(now, location, usize::MAX)
                        .into_iter()
                        .filter(|f| {
                            self.state.fleet.is_virtual_receiver(&f.receiver_id) == clip_is_virtual
                        })
                        .take(crate::asr::MAX_PROMPT_CALLSIGNS)
                        .map(|f| f.callsign)
                        .collect()
                } else {
                    Vec::new()
                }
            } else {
                Vec::new()
            };
        let (transcript, asr_error) = match self
            .state
            .asr
            .transcribe(&clip, audio.as_ref(), &band, &callsigns)
            .await
        {
            Ok(t) => (t, None),
            Err(err) => {
                tracing::warn!(event_id = %clip.event_id, error = %err, "asr failed; committing clip without transcript");
                (None, Some(err.to_string()))
            }
        };
        let mode = pb::DemodMode::try_from(clip.mode)
            .map(|m| m.as_str_name().to_string())
            .unwrap_or_default();
        let mut obs = NewObservation::new(id, ts, "voice");
        obs.band = band.clone();
        obs.freq_hz = Some(clip.freq_hz as i64);
        obs.bw_hz = Some(clip.bw_hz as i32);
        obs.snr_db = Some(clip.snr_db);
        obs.gain_db = Some(clip.gain_db);
        obs.adc_clip_pct = Some(clip.adc_clip_pct);
        obs.receiver_id = opt_str(&clip.receiver_id);
        obs.site_tag = opt_str(&clip.site_tag);
        obs.watch_id = opt_uuid(&clip.watch_id);
        obs.reflex_bundle_id = opt_uuid(&clip.reflex_bundle_id);
        obs.payload = json!({
            "mode": mode,
            "label": clip.label,
            "end_ts": ms_to_datetime(clip.end_unix_ms),
            "duration_ms": clip.end_unix_ms.saturating_sub(clip.start_unix_ms).max(0),
            "audio_format": clip.audio_format,
            "transcript_source": transcript.as_ref().map(|t| t.source),
            "asr_prompt_callsigns": transcript.as_ref().map(|t| t.prompt_callsigns),
            "asr_filtered": transcript.as_ref().map(|t| t.filtered),
            "asr_latency_ms": transcript.as_ref().and_then(|t| t.latency_ms),
            "asr_avg_no_speech_prob": transcript.as_ref().and_then(|t| t.avg_no_speech_prob),
            "asr_conditioned": transcript.as_ref().is_some_and(|t| t.conditioned),
            "asr_error": asr_error,
        });
        obs.untrusted_rf_text = transcript.as_ref().and_then(|t| t.text.clone());
        let artifacts = audio
            .map(|a| vec![(a.artifact.to_string(), a.bytes)])
            .unwrap_or_default();
        let obs = self
            .state
            .storage
            .commit_observation(obs, artifacts)
            .await?;
        if let Some(bundle) = obs.reflex_bundle_id {
            self.state
                .storage
                .add_bundle_members(bundle, &[(obs.ts, obs.id, "reflex_audio")])
                .await?;
        }
        let sighting_id = self
            .state
            .storage
            .record_voice_sighting(
                &obs.to_row(),
                clip.end_unix_ms.saturating_sub(clip.start_unix_ms).max(0),
                &mode,
                &clip.label,
                clip_is_virtual,
            )
            .await?;
        self.state
            .notify_sighting_updated(sighting_id, "conversation");
        if let Some(text) = transcript.as_ref().and_then(|t| t.text.as_deref()) {
            self.mark_directory_verified(
                obs.receiver_id.as_deref(),
                clip.freq_hz as i64,
                Some(clip.snr_db),
                obs.site_tag.as_deref(),
            )
            .await;
            let event = TriggerEvent::Transcript {
                band: &band,
                freq_hz: clip.freq_hz,
                text,
            };
            let ctx = TriggerContext {
                event: "keyword",
                observation_id: Some(obs.id),
                reflex_bundle_id: obs.reflex_bundle_id,
                summary: json!({ "band": band, "freq_hz": clip.freq_hz, "snr_db": clip.snr_db, "receiver_id": clip.receiver_id }),
                untrusted: vec![UntrustedRfContent::new(
                    "voice_transcript",
                    text.to_string(),
                )],
                dashboard_url: dashboard_url(
                    &self.state.config.public_url,
                    "take",
                    &TakeQuery {
                        band: Some(band.clone()),
                        from: Some(ts - Duration::minutes(5)),
                        to: Some(ts + Duration::minutes(1)),
                        ..Default::default()
                    },
                ),
            };
            let fired = self.state.fire_triggers(&event, ctx).await;
            if fired.iter().any(|t| t.reflex_capture) {
                let targets = [(
                    obs.receiver_id.as_deref(),
                    clip.freq_hz,
                    clip.bw_hz.max(MIN_REFLEX_BW_HZ),
                )];
                self.reflex_capture(
                    &band,
                    sparks_proto::new_uuid_v7(),
                    ts,
                    &targets,
                    obs.site_tag.as_deref(),
                    Some(clip_is_virtual),
                )
                .await;
            }
        }
        Ok(())
    }

    async fn adsb(&self, frame: pb::AdsbFrameEvent) -> Result<(), IngestError> {
        event_uuid(&frame.event_id)?;
        validate_event_ts(frame.ts_unix_ms)?;
        let point = AdsbTrackPoint::from_pb(&frame)
            .ok_or_else(|| IngestError::Invalid("malformed ADS-B frame".into()))?;
        let inserted = self.state.storage.insert_adsb_point(&point).await?;
        if inserted {
            let sighting_id = self.state.storage.record_flight_sighting(&point).await?;
            self.state.notify_sighting_updated(sighting_id, "flight");
            let site = opt_str(&point.site_tag);
            let rx = opt_str(&point.receiver_id);
            if !is_corpus_replay_receiver(rx.as_deref())
                && self.should_verify_throttled(ADSB_FREQ_HZ, site.as_deref(), Instant::now())
            {
                let snr = frame.snr_db.filter(|s| s.is_finite() && *s != 0.0);
                self.mark_directory_verified(rx.as_deref(), ADSB_FREQ_HZ, snr, site.as_deref())
                    .await;
            }
            if let Some(cs) = point.callsign.as_deref()
                && self.should_check_flight_trigger(&point.icao_hex, cs, Instant::now())
            {
                let ctx = TriggerContext {
                    event: "callsign_match",
                    observation_id: None,
                    reflex_bundle_id: None,
                    summary: json!({
                        "icao_hex": point.icao_hex,
                        "receiver_id": point.receiver_id,
                        "site_tag": point.site_tag,
                        "lat": point.lat,
                        "lon": point.lon,
                        "alt_baro_ft": point.alt_baro_ft,
                        "gs_kt": point.gs_kt,
                        "track_deg": point.track_deg,
                    }),
                    untrusted: vec![UntrustedRfContent::new("adsb_callsign", cs.to_string())],
                    dashboard_url: dashboard_url(
                        &self.state.config.public_url,
                        "adsb",
                        &TakeQuery {
                            from: Some(point.ts - Duration::minutes(10)),
                            to: Some(point.ts + Duration::minutes(1)),
                            ..Default::default()
                        },
                    ),
                };
                let fired = self
                    .state
                    .fire_triggers(&TriggerEvent::Flight(&point), ctx)
                    .await;
                if fired.iter().any(|t| t.reflex_capture) {
                    let is_virt = self.state.fleet.is_virtual_receiver(&point.receiver_id);
                    self.reflex_capture(
                        "airband",
                        sparks_proto::new_uuid_v7(),
                        point.ts,
                        &[],
                        opt_str(&point.site_tag).as_deref(),
                        Some(is_virt),
                    )
                    .await;
                }
            }
        }
        let point_is_virtual = self.state.fleet.is_virtual_receiver(&point.receiver_id);
        let events = self
            .state
            .orbit()
            .ingest_scoped(point.clone(), point_is_virtual);
        for event in events {
            match event {
                AdsbEvent::Orbit(anomaly) => {
                    if let Err(err) = self.orbit_anomaly(&anomaly).await {
                        self.state.orbit().clear_orbit_alert(&anomaly.icao_hex);
                        return Err(err);
                    }
                }
                AdsbEvent::Emergency(e) => self.emergency(&e).await?,
            }
        }
        Ok(())
    }

    async fn orbit_anomaly(&self, a: &OrbitAnomaly) -> Result<(), IngestError> {
        let bundle = sparks_proto::new_uuid_v7();
        let mut obs =
            NewObservation::new(sparks_proto::new_uuid_v7(), a.detected_at, "adsb_anomaly");
        let orbit_site = opt_str(&a.site_tag);
        let orbit_is_virtual = self.state.fleet.is_virtual_receiver(&a.receiver_id);
        let recent: Vec<_> =
            self.state
                .storage
                .query_take(&TakeQuery {
                    kind: Some("voice".into()),
                    band: Some("airband".into()),
                    from: Some(a.detected_at - REFLEX_LOOKBACK),
                    to: Some(a.detected_at + Duration::seconds(1)),
                    limit: Some(200),
                    ..Default::default()
                })
                .await?
                .into_iter()
                .filter(|o| {
                    let site_ok = match (&orbit_site, o.site_tag.as_deref()) {
                        (Some(a_site), Some(o_site)) => a_site.eq_ignore_ascii_case(o_site),
                        _ => true,
                    };
                    let source_ok = o.receiver_id.as_deref().is_none_or(|r| {
                        self.state.fleet.is_virtual_receiver(r) == orbit_is_virtual
                    });
                    site_ok && source_ok
                })
                .collect();
        obs.band = "adsb".into();
        obs.freq_hz = Some(1_090_000_000);
        obs.receiver_id = opt_str(&a.receiver_id);
        obs.site_tag = orbit_site.clone();
        obs.reflex_bundle_id = Some(bundle);
        obs.policy_class = "evidence_hold".into();
        let mut payload = json!({
            "anomaly_kind": "orbit",
            "icao_hex": a.icao_hex,
            "cumulative_turn_deg": a.cumulative_turn_deg,
            "turns": a.turns,
            "direction": a.direction,
            "bbox_km": a.bbox_km,
            "centroid_lat": a.centroid_lat,
            "centroid_lon": a.centroid_lon,
            "min_alt_ft": a.min_alt_ft,
            "max_alt_ft": a.max_alt_ft,
            "mean_gs_kt": a.mean_gs_kt,
            "points": a.points,
            "window_start": a.window_start,
            "linked_observation_ids": recent.iter().map(|o| o.id).collect::<Vec<_>>(),
        });
        if let Some(cs) = &a.callsign {
            payload["callsign"] = Value::String(cs.clone());
        }
        obs.payload = payload.clone();
        self.state.storage.insert_observation(&obs).await?;
        let mut members: Vec<(chrono::DateTime<Utc>, Uuid, &str)> =
            vec![(obs.ts, obs.id, "trigger")];
        members.extend(recent.iter().map(|o| (o.ts, o.id, "airband_context")));
        self.state
            .storage
            .add_bundle_members(bundle, &members)
            .await?;
        let mut summary = payload;
        if let Value::Object(m) = &mut summary {
            m.remove("callsign");
            m.remove("linked_observation_ids");
            m.insert("linked_observations".into(), json!(recent.len()));
        }
        let recent_ids: Vec<Uuid> = recent.iter().map(|o| o.id).collect();
        let ep_id = self
            .state
            .storage
            .record_episode_sighting(
                bundle,
                &obs.to_row(),
                &a.icao_hex,
                a.callsign.as_deref(),
                summary.clone(),
                &recent_ids,
            )
            .await?;
        self.state.notify_sighting_updated(ep_id, "episode");
        tracing::info!(icao = %a.icao_hex, turns = a.turns, bbox_km = a.bbox_km, %bundle, "ADS-B orbit anomaly");

        let targets: Vec<(Option<&str>, u64, u32)> = recent
            .iter()
            .filter_map(|o| {
                let freq = u64::try_from(o.freq_hz?).ok()?;
                let bw = o
                    .bw_hz
                    .and_then(|b| u32::try_from(b).ok())
                    .filter(|&b| b > 0)
                    .unwrap_or(DEFAULT_REFLEX_BW_HZ);
                Some((o.receiver_id.as_deref(), freq, bw))
            })
            .collect();
        self.reflex_capture(
            "airband",
            bundle,
            a.detected_at,
            &targets,
            orbit_site.as_deref(),
            Some(orbit_is_virtual),
        )
        .await;
        let ctx = TriggerContext {
            event: "adsb_orbit",
            observation_id: Some(obs.id),
            reflex_bundle_id: Some(bundle),
            summary,
            untrusted: a
                .callsign
                .iter()
                .map(|c| UntrustedRfContent::new("adsb_callsign", c.clone()))
                .collect(),
            dashboard_url: dashboard_url(
                &self.state.config.public_url,
                "take",
                &TakeQuery {
                    reflex_bundle_id: Some(bundle),
                    ..Default::default()
                },
            ),
        };
        self.state.fire_triggers(&TriggerEvent::Orbit(a), ctx).await;
        Ok(())
    }

    async fn emergency(&self, e: &EmergencySquawk) -> Result<(), IngestError> {
        let mut obs =
            NewObservation::new(sparks_proto::new_uuid_v7(), e.detected_at, "adsb_anomaly");
        obs.band = "adsb".into();
        obs.freq_hz = Some(1_090_000_000);
        obs.receiver_id = opt_str(&e.receiver_id);
        obs.site_tag = opt_str(&e.site_tag);
        let mut payload = json!({
            "anomaly_kind": "emergency_squawk",
            "icao_hex": e.icao_hex,
            "squawk": e.squawk,
            "meaning": e.meaning,
            "lat": e.lat,
            "lon": e.lon,
            "alt_baro_ft": e.alt_baro_ft,
        });
        if let Some(cs) = &e.callsign {
            payload["callsign"] = Value::String(cs.clone());
        }
        obs.payload = payload.clone();
        self.state.storage.insert_observation(&obs).await?;
        if let Value::Object(m) = &mut payload {
            m.remove("callsign");
        }
        self.state
            .storage
            .record_flight_anomaly(&e.icao_hex, &obs.to_row(), &payload)
            .await?;
        let ctx = TriggerContext {
            event: "emergency_squawk",
            observation_id: Some(obs.id),
            reflex_bundle_id: None,
            summary: payload,
            untrusted: e
                .callsign
                .iter()
                .map(|c| UntrustedRfContent::new("adsb_callsign", c.clone()))
                .collect(),
            dashboard_url: dashboard_url(
                &self.state.config.public_url,
                "adsb",
                &TakeQuery {
                    from: Some(e.detected_at - Duration::minutes(10)),
                    to: Some(e.detected_at + Duration::minutes(1)),
                    ..Default::default()
                },
            ),
        };
        let fired = self
            .state
            .fire_triggers(&TriggerEvent::Emergency(e), ctx)
            .await;
        if fired.iter().any(|t| t.reflex_capture) {
            let is_virt = self.state.fleet.is_virtual_receiver(&e.receiver_id);
            self.reflex_capture(
                "airband",
                sparks_proto::new_uuid_v7(),
                e.detected_at,
                &[],
                opt_str(&e.site_tag).as_deref(),
                Some(is_virt),
            )
            .await;
        }
        Ok(())
    }

    async fn reflex_capture(
        &self,
        band: &str,
        bundle: Uuid,
        at: chrono::DateTime<Utc>,
        targets: &[(Option<&str>, u64, u32)],
        site_tag: Option<&str>,
        is_virtual: Option<bool>,
    ) {
        let mut outbound = Vec::new();
        for (receiver_id, center, rate) in self
            .state
            .fleet
            .band_receivers_scoped(band, site_tag, is_virtual)
        {
            let (freq_hz, bw_hz) = select_reflex_target(&receiver_id, center, rate, targets);
            let req = pb::CaptureRequest {
                capture_id: sparks_proto::new_uuid_v7().to_string(),
                receiver_id,
                freq_hz,
                bw_hz,
                t0_unix_ms: (at - Duration::seconds(REFLEX_CAPTURE_SECS)).timestamp_millis(),
                t1_unix_ms: at.timestamp_millis(),
                include_iq: false,
                include_spectrogram: true,
                reflex_bundle_id: bundle.to_string(),
            };
            if let Some((_, out)) = self.state.fleet.request_capture(req, band) {
                outbound.push(out);
            }
        }
        if !outbound.is_empty() {
            self.state.notify_fleet_changed("reflex_capture");
        }
        dispatch(outbound).await;
    }

    async fn packet(&self, p: pb::DecodedPacketEvent) -> Result<(), IngestError> {
        let id = event_uuid(&p.event_id)?;
        let kind = p.kind.trim().to_ascii_lowercase();
        let kind = if kind.is_empty()
            || kind.len() > 32
            || !kind.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        {
            "packet".to_string()
        } else {
            kind
        };
        if p.payload_json.len() > 64 * 1024 || p.untrusted_text.len() > 16 * 1024 {
            return Err(IngestError::Invalid(
                "decoded packet exceeds size limits".into(),
            ));
        }
        let decoded = opt_str(&p.payload_json)
            .map(|raw| serde_json::from_str::<Value>(&raw).unwrap_or(Value::String(raw)));
        let hint = device_hint(decoded.as_ref());
        let mut obs = NewObservation::new(id, validate_event_ts(p.ts_unix_ms)?, kind);
        obs.band = band_or_infer(&p.band, p.freq_hz);
        obs.freq_hz = Some(p.freq_hz as i64);
        obs.bw_hz = Some(p.bw_hz as i32);
        obs.snr_db = Some(p.snr_db);
        obs.gain_db = Some(p.gain_db);
        obs.receiver_id = opt_str(&p.receiver_id);
        obs.site_tag = opt_str(&p.site_tag);
        obs.watch_id = opt_uuid(&p.watch_id);
        obs.payload = json!({
            "decoder": p.decoder,
            "untrusted": decoded.map(|d| json!({ "decoded_payload": d })).unwrap_or_else(|| json!({})),
        });
        obs.untrusted_rf_text = opt_str(&p.untrusted_text);
        self.state.storage.insert_observation(&obs).await?;
        let sighting_id = self
            .state
            .storage
            .record_telemetry_sighting(&obs.to_row(), &p.decoder, &hint)
            .await?;
        self.state.notify_sighting_updated(sighting_id, "telemetry");
        if !is_corpus_replay_receiver(obs.receiver_id.as_deref())
            && self.should_verify_throttled(
                p.freq_hz as i64,
                obs.site_tag.as_deref(),
                Instant::now(),
            )
        {
            let snr = (p.snr_db.is_finite() && p.snr_db != 0.0).then_some(p.snr_db);
            self.mark_directory_verified(
                obs.receiver_id.as_deref(),
                p.freq_hz as i64,
                snr,
                obs.site_tag.as_deref(),
            )
            .await;
        }
        Ok(())
    }

    async fn gap(&self, g: pb::GapEvent) -> Result<(), IngestError> {
        let id = event_uuid(&g.event_id)?;
        let mut obs = NewObservation::new(id, validate_event_ts(g.start_unix_ms)?, "gap");
        obs.receiver_id = opt_str(&g.receiver_id);
        obs.payload = json!({
            "reason": g.reason,
            "dropped_events": g.dropped_events,
            "end_ts": ms_to_datetime(g.end_unix_ms),
        });
        self.state.storage.insert_observation(&obs).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reflex_target_prefers_receiver_local_channel_in_span_and_falls_back_to_wideband() {
        let candidates = [
            (Some("phx-sim-01"), 119_200_000, 25_000),
            (Some("phx-v4-01"), 118_700_000, 25_000),
        ];
        assert_eq!(
            select_reflex_target("phx-sim-01", 119_687_500, 2_400_000, &candidates),
            (119_200_000, 25_000)
        );
        assert_eq!(
            select_reflex_target("phx-v4-01", 118_950_000, 2_400_000, &candidates),
            (118_700_000, 25_000)
        );
        // Another airband receiver without its own recent clip inherits the newest in-span channel.
        assert_eq!(
            select_reflex_target("phx-other", 119_687_500, 2_400_000, &candidates),
            (119_200_000, 25_000)
        );
        // Out-of-span candidates fall back to the receiver's wideband center/rate.
        let out_of_span = [(Some("phx-sim-01"), 146_940_000, 12_500)];
        assert_eq!(
            select_reflex_target("phx-sim-01", 119_687_500, 2_400_000, &out_of_span),
            (119_687_500, 2_400_000)
        );
    }

    #[test]
    fn band_or_infer_fixes_cross_band_mismatch_and_preserves_aliases() {
        assert_eq!(band_or_infer("airband", 146_730_000), "2m");
        assert_eq!(band_or_infer("ham_2m", 146_520_000), "ham_2m");
        assert_eq!(band_or_infer("airband", 119_200_000), "airband");
        assert_eq!(band_or_infer("ism433", 433_920_000), "ism433");
        assert_eq!(band_or_infer("70cm", 433_920_000), "70cm");
        assert_eq!(band_or_infer("", 433_920_000), "ism433");
        assert_eq!(band_or_infer("", 146_940_000), "2m");
    }

    #[test]
    fn validate_event_ts_and_error_classification() {
        let now_ms = Utc::now().timestamp_millis();
        assert!(validate_event_ts(now_ms).is_ok());
        assert!(validate_event_ts(now_ms - 3_600_000).is_ok());
        assert!(validate_event_ts(0).is_err());
        assert!(validate_event_ts(1_577_836_799_000).is_err());
        assert!(validate_event_ts(now_ms + 3 * 86_400_000).is_err());

        assert!(IngestError::Invalid("bad".into()).is_permanent());
        assert!(IngestError::Audio("bad wav".into()).is_permanent());
        assert!(IngestError::Storage(StorageError::Invalid("no partition".into())).is_permanent());
        assert!(
            !IngestError::Storage(StorageError::Io(std::io::Error::other("disk full")))
                .is_permanent()
        );
    }
}
