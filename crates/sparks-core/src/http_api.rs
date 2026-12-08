use std::collections::{BTreeMap, HashSet};
use std::convert::Infallible;
use std::path::{Path, PathBuf};

use axum::Json;
use axum::Router;
use axum::body::Body;
use axum::extract::{Path as AxPath, Query, Request, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::io::ReaderStream;
use uuid::Uuid;

use crate::mcp;
use crate::state::{AppState, StreamEvent};
use crate::storage::{
    AdsbTrackPoint, SightingQuery, StorageError, TakeQuery, source_filter, validate_blob_key,
};
use crate::views::{
    ObservationView, UNTRUSTED_NOTICE, observation_view, sighting_detail_view, sighting_view,
};
use sparks_proto::UntrustedRfContent;

#[derive(Debug)]
pub struct ApiError(StatusCode, String);

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(json!({ "error": self.1 }))).into_response()
    }
}

impl From<StorageError> for ApiError {
    fn from(err: StorageError) -> Self {
        match err {
            StorageError::Invalid(m) | StorageError::InvalidKey(m) => {
                Self(StatusCode::BAD_REQUEST, m)
            }
            StorageError::NotFound(m) => Self(StatusCode::NOT_FOUND, m),
            StorageError::Conflict(m) => Self(StatusCode::CONFLICT, m),
            other => {
                tracing::warn!(error = %other, "api storage error");
                Self(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "storage unavailable".into(),
                )
            }
        }
    }
}

type ApiResult<T> = Result<T, ApiError>;

fn bad_request(msg: impl Into<String>) -> ApiError {
    ApiError(StatusCode::BAD_REQUEST, msg.into())
}

fn parse_time(raw: Option<&str>, name: &str) -> ApiResult<Option<DateTime<Utc>>> {
    raw.map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| {
            DateTime::parse_from_rfc3339(s)
                .map(|d| d.with_timezone(&Utc))
                .map_err(|_| bad_request(format!("{name} must be an RFC 3339 timestamp")))
        })
        .transpose()
}

fn window(
    from: Option<&str>,
    to: Option<&str>,
    default: Duration,
    max: Duration,
) -> ApiResult<(DateTime<Utc>, DateTime<Utc>)> {
    let to = parse_time(to, "to")?.unwrap_or_else(Utc::now);
    let from = parse_time(from, "from")?.unwrap_or(to - default);
    if from >= to {
        return Err(bad_request("from must be before to"));
    }
    if to - from > max {
        return Err(bad_request(format!(
            "time window exceeds {} hours",
            max.num_hours()
        )));
    }
    Ok((from, to))
}

#[derive(Debug, Default, Deserialize)]
pub struct WindowParams {
    pub band: Option<String>,
    pub from: Option<String>,
    pub to: Option<String>,
    pub source: Option<String>,
}

/// HTTP reads default to every source so existing dashboards keep working; `?source=` narrows.
fn source_param(raw: Option<&str>) -> ApiResult<Option<String>> {
    Ok(source_filter(raw)?.map(|s| s.as_str().to_string()))
}

#[derive(Debug, Default, Deserialize)]
pub struct TakeParams {
    pub band: Option<String>,
    pub from: Option<String>,
    pub to: Option<String>,
    pub q: Option<String>,
    pub kind: Option<String>,
    pub callsign: Option<String>,
    pub receiver_id: Option<String>,
    pub reflex_bundle_id: Option<String>,
    pub limit: Option<i64>,
    pub source: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
pub struct SightingParams {
    pub kind: Option<String>,
    pub band: Option<String>,
    pub status: Option<String>,
    pub receiver_id: Option<String>,
    pub q: Option<String>,
    pub from: Option<String>,
    pub to: Option<String>,
    pub since_minutes: Option<i64>,
    pub reflex_bundle_id: Option<String>,
    pub limit: Option<i64>,
    pub source: Option<String>,
}

fn non_empty(v: Option<String>) -> Option<String> {
    v.map(|s| s.trim().to_string()).filter(|s| !s.is_empty())
}

pub fn sighting_query(p: SightingParams) -> ApiResult<SightingQuery> {
    let bundle = p
        .reflex_bundle_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| Uuid::parse_str(s).map_err(|_| bad_request("reflex_bundle_id must be a UUID")))
        .transpose()?;
    let raw_from = non_empty(p.from);
    let raw_to = non_empty(p.to);
    let (from, to) = if bundle.is_some() && raw_from.is_none() && raw_to.is_none() {
        (None, None)
    } else if raw_to.is_none() {
        let f = match parse_time(raw_from.as_deref(), "from")? {
            Some(t) => t,
            None => {
                Utc::now()
                    - Duration::minutes(p.since_minutes.unwrap_or(1_440).clamp(1, 60 * 24 * 90))
            }
        };
        (Some(f), None)
    } else {
        let default = Duration::minutes(p.since_minutes.unwrap_or(1_440).clamp(1, 60 * 24 * 90));
        let (f, t) = window(
            raw_from.as_deref(),
            raw_to.as_deref(),
            default,
            Duration::days(90),
        )?;
        (Some(f), Some(t))
    };
    let q = SightingQuery {
        kind: non_empty(p.kind),
        band: non_empty(p.band),
        status: non_empty(p.status),
        receiver_id: non_empty(p.receiver_id),
        q: non_empty(p.q),
        from,
        to,
        reflex_bundle_id: bundle,
        limit: Some(p.limit.unwrap_or(100).clamp(1, 500)),
        source: source_param(p.source.as_deref())?,
        site_tag: None,
        cursor: None,
    };
    q.validate()?;
    Ok(q)
}

#[derive(Debug, Default, Deserialize)]
pub struct AuditParams {
    pub limit: Option<i64>,
}

#[derive(Debug, Default, Deserialize)]
pub struct BaselineDiffParams {
    pub band: Option<String>,
    pub source: Option<String>,
    pub recent_minutes: Option<i64>,
    pub baseline_hours: Option<i64>,
    pub limit: Option<usize>,
}

pub fn host_allowed(host_header: &str, public_url: &str) -> bool {
    let raw = host_header.trim();
    if raw.is_empty() {
        return true;
    }
    let host = if let Some(rest) = raw.strip_prefix('[') {
        rest.split(']').next().unwrap_or_default()
    } else {
        raw.split(':').next().unwrap_or_default()
    };
    let lower = host.to_ascii_lowercase();
    if lower.is_empty() {
        return false;
    }
    // Check IP literals FIRST (bracketed IPv6 has no '.', so it must not fall into single-label hostname checks).
    if let Ok(ip) = lower.parse::<std::net::IpAddr>() {
        return match ip {
            std::net::IpAddr::V4(v4) => {
                let [a, b, _, _] = v4.octets();
                v4.is_loopback()
                    || v4.is_private()
                    || v4.is_link_local()
                    || (a == 100 && (64..=127).contains(&b)) // Tailscale / CGNAT 100.64.0.0/10
            }
            std::net::IpAddr::V6(v6) => {
                v6.is_loopback()
                    || (v6.segments()[0] & 0xfe00) == 0xfc00
                    || (v6.segments()[0] & 0xffc0) == 0xfe80
            }
        };
    }
    if lower == "localhost"
        || lower == "host.docker.internal"
        || (!lower.contains('.') && !lower.contains(':'))
        || [".local", ".ts.net", ".lan", ".home.arpa"]
            .iter()
            .any(|sfx| lower.ends_with(sfx) && lower.len() > sfx.len())
    {
        return true;
    }
    reqwest::Url::parse(public_url)
        .ok()
        .and_then(|u| u.host_str().map(|h| h.to_ascii_lowercase()))
        .is_some_and(|h| h == lower)
}

async fn reject_untrusted_host(
    State(state): State<AppState>,
    req: Request,
    next: Next,
) -> Response {
    if let Some(host) = req
        .headers()
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        && !host_allowed(host, &state.config.public_url)
    {
        return (
            StatusCode::MISDIRECTED_REQUEST,
            Json(json!({ "error": "untrusted Host header" })),
        )
            .into_response();
    }
    next.run(req).await
}

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/api/v1/fleet", get(fleet))
        .route("/api/v1/stream", get(stream))
        .route("/api/v1/audit", get(audit))
        .route("/api/v1/baseline-diff", get(baseline_diff))
        .route("/api/v1/heatmap", get(heatmap))
        .route("/api/v1/take", get(take))
        .route("/api/v1/sightings", get(sightings))
        .route("/api/v1/sightings/{id}", get(sighting_detail))
        .route("/api/v1/adsb/tracks", get(adsb_tracks))
        .route("/api/v1/directory", get(directory))
        .route("/api/v1/artifacts/{*key}", get(artifact))
        .route("/api/v1/webhooks/local-sink", post(local_webhook_sink))
        .route("/mcp", get(mcp::mcp_get).post(mcp::mcp_post))
        .route("/", get(index))
        .route("/assets/{*path}", get(asset))
        .fallback(fallback)
        .layer(middleware::from_fn_with_state(
            state.clone(),
            reject_untrusted_host,
        ))
        .with_state(state)
}

async fn local_webhook_sink() -> Json<Value> {
    Json(json!({ "status": "received" }))
}

async fn healthz(State(state): State<AppState>) -> Response {
    let db = state.storage.ping().await;
    let status = if db {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (
        status,
        Json(json!({ "status": if db { "ok" } else { "degraded" }, "database": db })),
    )
        .into_response()
}

async fn fleet(State(state): State<AppState>) -> ApiResult<Json<Value>> {
    let (nodes, receivers) = state.fleet.snapshot();
    let triggers = state.storage.list_triggers(false).await?;
    let fleet_generation: u64 = receivers
        .iter()
        .filter_map(|r| r.status.as_ref().map(|s| s.receiver_generation))
        .sum();
    Ok(Json(json!({
        "fleet_generation": fleet_generation,
        "nodes": nodes,
        "receivers": receivers,
        "watches": state.fleet.watches(),
        "triggers": triggers,
        "webhook_targets": state.webhooks.target_ids(),
    })))
}

async fn stream(
    State(state): State<AppState>,
) -> Sse<impl tokio_stream::Stream<Item = Result<Event, Infallible>>> {
    let mut rx = state.subscribe();
    let mut shutdown = state.shutdown_rx();
    let (tx, out_rx) = tokio::sync::mpsc::channel::<Result<Event, Infallible>>(32);
    tokio::spawn(async move {
        loop {
            let next = tokio::select! {
                _ = tx.closed() => break,
                _ = async { let _ = shutdown.wait_for(|&stopped| stopped).await; } => break,
                msg = rx.recv() => msg,
            };
            let event = match next {
                Ok(ev) => {
                    let name = match &ev {
                        StreamEvent::FleetChanged { .. } => "fleet_changed",
                        StreamEvent::SightingUpdated { .. } => "sighting_updated",
                        StreamEvent::AuditLogged { .. } => "audit_logged",
                    };
                    match serde_json::to_string(&ev) {
                        Ok(data) => Event::default().event(name).data(data),
                        Err(_) => continue,
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                    let resync = json!({ "type": "resync", "ts": Utc::now() });
                    Event::default().event("resync").data(resync.to_string())
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            };
            let sent = tokio::select! {
                _ = async { let _ = shutdown.wait_for(|&stopped| stopped).await; } => false,
                res = tx.send(Ok(event)) => res.is_ok(),
            };
            if !sent {
                break;
            }
        }
    });
    Sse::new(ReceiverStream::new(out_rx)).keep_alive(
        KeepAlive::new()
            .interval(std::time::Duration::from_secs(15))
            .text("keepalive"),
    )
}

async fn audit(
    State(state): State<AppState>,
    Query(p): Query<AuditParams>,
) -> ApiResult<Json<Value>> {
    let entries = state
        .storage
        .list_mcp_audit(p.limit.unwrap_or(40).clamp(1, 200))
        .await?;
    Ok(Json(json!({
        "untrusted_notice": UNTRUSTED_NOTICE,
        "count": entries.len(),
        "entries": entries,
    })))
}

async fn baseline_diff(
    State(state): State<AppState>,
    Query(p): Query<BaselineDiffParams>,
) -> ApiResult<Json<Value>> {
    let now = Utc::now();
    let recent_minutes = p.recent_minutes.unwrap_or(15).clamp(1, 24 * 60);
    let baseline_hours = p.baseline_hours.unwrap_or(24).clamp(1, 24 * 14);
    let limit = p.limit.unwrap_or(25).clamp(1, 200);
    let recent_from = now - Duration::minutes(recent_minutes);
    let baseline_from = recent_from - Duration::hours(baseline_hours);
    let source = source_param(p.source.as_deref())?;
    let classes: Vec<crate::storage::SourceClass> = match source
        .as_deref()
        .and_then(crate::storage::SourceClass::parse)
    {
        Some(class) => vec![class],
        None => crate::storage::SourceClass::ALL.to_vec(),
    };
    let reports = state
        .storage
        .baseline_diff_by_source(
            &crate::storage::BaselineDiffQuery {
                band: p.band.as_deref(),
                source: None,
                receiver_id: None,
                site_tag: None,
                freq_min_hz: None,
                freq_max_hz: None,
                recent_from,
                recent_to: now,
                baseline_from,
                min_delta_occ_pct: 10.0,
                min_delta_db: 6.0,
                min_baseline_tiles: crate::spectrogram::DEFAULT_MIN_BASELINE_BIN_TILES,
                require_mature: true,
                limit,
            },
            &classes,
        )
        .await?;
    let mut anomalies: Vec<Value> = Vec::new();
    let mut baselines = serde_json::Map::new();
    let mut notes: Vec<String> = Vec::new();
    let (mut recent_tiles, mut baseline_tiles) = (0usize, 0usize);
    for (class, report) in &reports {
        recent_tiles += report.recent_tiles;
        baseline_tiles += report.baseline_tiles;
        if let Some(n) = &report.note {
            notes.push(if reports.len() > 1 {
                format!("{}: {n}", class.as_str())
            } else {
                n.clone()
            });
        }
        baselines.insert(
            class.as_str().into(),
            json!({
                "recent_tiles": report.recent_tiles,
                "baseline_tiles": report.baseline_tiles,
                "baseline_span_hours": report.baseline_span_hours,
                "baseline_mature": report.baseline_mature,
            }),
        );
        for a in &report.anomalies {
            let mut v = serde_json::to_value(a).unwrap_or(Value::Null);
            v["source"] = json!(class.as_str());
            anomalies.push(v);
        }
    }
    anomalies.sort_by(|a, b| {
        let d = |v: &Value| v["delta_occ_pct"].as_f64().unwrap_or(0.0);
        d(b).total_cmp(&d(a))
    });
    anomalies.truncate(limit);
    let mut body = json!({
        "band": p.band,
        "source": source.as_deref().unwrap_or("all"),
        "recent_from": recent_from,
        "recent_to": now,
        "baseline_from": baseline_from,
        "recent_tiles": recent_tiles,
        "baseline_tiles": baseline_tiles,
        "baseline_span_hours": reports.iter().map(|(_, r)| r.baseline_span_hours).fold(0.0, f64::max),
        "baseline_mature": !reports.is_empty() && reports.iter().all(|(_, r)| r.baseline_mature),
        "baselines": baselines,
        "count": anomalies.len(),
        "anomalies": anomalies,
    });
    if !notes.is_empty() {
        body["note"] = Value::String(notes.join("; "));
    }
    Ok(Json(body))
}

async fn heatmap(
    State(state): State<AppState>,
    Query(p): Query<WindowParams>,
) -> ApiResult<Json<Value>> {
    let (from, to) = window(
        p.from.as_deref(),
        p.to.as_deref(),
        Duration::hours(1),
        Duration::days(7),
    )?;
    let source = source_param(p.source.as_deref())?;
    let tiles = state
        .storage
        .heatmap(p.band.as_deref(), source.as_deref(), from, to, None, 20_000)
        .await?;
    Ok(Json(
        json!({ "from": from, "to": to, "band": p.band, "source": source.as_deref().unwrap_or("all"), "tiles": tiles }),
    ))
}

async fn observation_views(state: &AppState, q: &TakeQuery) -> ApiResult<Vec<ObservationView>> {
    let rows = state.storage.query_take(q).await?;
    let ids: Vec<Uuid> = rows.iter().map(|r| r.id).collect();
    let mut judgments = state.storage.judgments_for(&ids).await?;
    Ok(rows
        .into_iter()
        .map(|r| observation_view(r, &mut judgments, ""))
        .collect())
}

async fn take(
    State(state): State<AppState>,
    Query(p): Query<TakeParams>,
) -> ApiResult<Json<Value>> {
    let bundle = p
        .reflex_bundle_id
        .as_deref()
        .filter(|s| !s.is_empty())
        .map(|s| Uuid::parse_str(s).map_err(|_| bad_request("reflex_bundle_id must be a UUID")))
        .transpose()?;
    let (from, to) = if bundle.is_some() && p.from.is_none() && p.to.is_none() {
        (None, None)
    } else {
        let (f, t) = window(
            p.from.as_deref(),
            p.to.as_deref(),
            Duration::hours(24),
            Duration::days(90),
        )?;
        (Some(f), Some(t))
    };
    let q = TakeQuery {
        band: p.band,
        from,
        to,
        q: p.q,
        kind: p.kind,
        callsign: p.callsign,
        receiver_id: non_empty(p.receiver_id),
        reflex_bundle_id: bundle,
        limit: Some(p.limit.unwrap_or(500).clamp(1, 1_000)),
        source: source_param(p.source.as_deref())?,
        ..Default::default()
    };
    Ok(Json(
        json!({ "observations": observation_views(&state, &q).await? }),
    ))
}

async fn sightings(
    State(state): State<AppState>,
    Query(p): Query<SightingParams>,
) -> ApiResult<Json<Value>> {
    let q = sighting_query(p)?;
    let now = Utc::now();
    let rows: Vec<_> = state
        .storage
        .query_sightings(&q)
        .await?
        .into_iter()
        .map(|r| sighting_view(r, now))
        .collect();
    Ok(Json(json!({
        "untrusted_notice": UNTRUSTED_NOTICE,
        "count": rows.len(),
        "filters": q,
        "sightings": rows,
    })))
}

async fn sighting_detail(
    State(state): State<AppState>,
    AxPath(id): AxPath<String>,
) -> ApiResult<Json<Value>> {
    let id = Uuid::parse_str(id.trim()).map_err(|_| bad_request("sighting id must be a UUID"))?;
    let detail = state
        .storage
        .get_sighting_detail(id)
        .await?
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, format!("sighting {id} not found")))?;
    Ok(Json(json!({
        "untrusted_notice": UNTRUSTED_NOTICE,
        "sighting": sighting_detail_view(detail, Utc::now(), ""),
    })))
}

#[derive(Debug, Serialize)]
pub struct TrackPointView {
    pub ts: DateTime<Utc>,
    pub lat: f64,
    pub lon: f64,
    pub alt_baro_ft: Option<i32>,
    pub track_deg: Option<f32>,
    pub gs_kt: Option<f32>,
    pub on_ground: bool,
    pub receiver_id: String,
}

/// One aircraft per (ICAO, source). Callsigns are RF-derived and only appear inside
/// `untrusted_rf_content`, most recent last.
#[derive(Debug, Serialize)]
pub struct AircraftView {
    pub icao_hex: String,
    pub source: String,
    pub squawk: Option<String>,
    pub orbiting: bool,
    pub points: Vec<TrackPointView>,
    pub untrusted_rf_content: Vec<UntrustedRfContent>,
}

pub fn group_tracks(
    points: Vec<AdsbTrackPoint>,
    orbiting: &HashSet<(String, String)>,
) -> Vec<AircraftView> {
    let mut by_icao: BTreeMap<(String, String), AircraftView> = BTreeMap::new();
    for p in points {
        let key = (p.icao_hex.clone(), p.source.clone());
        let entry = by_icao.entry(key.clone()).or_insert_with(|| AircraftView {
            icao_hex: p.icao_hex.clone(),
            source: p.source.clone(),
            squawk: None,
            orbiting: orbiting.contains(&key),
            points: Vec::new(),
            untrusted_rf_content: Vec::new(),
        });
        if let Some(cs) = p.callsign.as_deref()
            && entry
                .untrusted_rf_content
                .last()
                .is_none_or(|e| e.text != cs)
        {
            entry.untrusted_rf_content.retain(|e| e.text != cs);
            entry
                .untrusted_rf_content
                .push(UntrustedRfContent::new("adsb_callsign", cs));
        }
        if p.squawk.is_some() {
            entry.squawk = p.squawk.clone();
        }
        entry.points.push(TrackPointView {
            ts: p.ts,
            lat: p.lat,
            lon: p.lon,
            alt_baro_ft: p.alt_baro_ft,
            track_deg: p.track_deg,
            gs_kt: p.gs_kt,
            on_ground: p.on_ground,
            receiver_id: p.receiver_id,
        });
    }
    by_icao.into_values().collect()
}

async fn adsb_tracks(
    State(state): State<AppState>,
    Query(p): Query<WindowParams>,
) -> ApiResult<Json<Value>> {
    let (from, to) = window(
        p.from.as_deref(),
        p.to.as_deref(),
        Duration::minutes(30),
        Duration::hours(24),
    )?;
    let source = source_param(p.source.as_deref())?;
    let anomalies = observation_views(
        &state,
        &TakeQuery {
            kind: Some("adsb_anomaly".into()),
            from: Some(from),
            to: Some(to),
            limit: Some(1_000),
            source: source.clone(),
            ..Default::default()
        },
    )
    .await?;
    let orbiting: HashSet<(String, String)> = anomalies
        .iter()
        .filter(|a| a.metadata.get("anomaly_kind").and_then(Value::as_str) == Some("orbit"))
        .filter_map(|a| {
            a.metadata
                .get("icao_hex")
                .and_then(Value::as_str)
                .map(|icao| (icao.to_ascii_lowercase(), a.source.clone()))
        })
        .collect();
    let points = state
        .storage
        .adsb_points(from, to, source.as_deref(), 200_000)
        .await?;
    Ok(Json(json!({
        "untrusted_notice": UNTRUSTED_NOTICE,
        "from": from,
        "to": to,
        "source": source.as_deref().unwrap_or("all"),
        "aircraft": group_tracks(points, &orbiting),
        "anomalies": anomalies,
    })))
}

async fn directory(State(state): State<AppState>) -> ApiResult<Json<Value>> {
    Ok(Json(
        json!({ "profiles": state.storage.directory_list().await? }),
    ))
}

pub fn content_type_for(path: &str) -> &'static str {
    let ext = path
        .rsplit_once('.')
        .map(|(_, e)| e.to_ascii_lowercase())
        .unwrap_or_default();
    match ext.as_str() {
        "wav" => "audio/wav",
        "opus" | "ogg" => "audio/ogg",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "svg" => "image/svg+xml",
        "json" => "application/json",
        "html" => "text/html; charset=utf-8",
        "js" | "mjs" => "text/javascript; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "map" => "application/json",
        "wasm" => "application/wasm",
        "woff2" => "font/woff2",
        "ico" => "image/x-icon",
        "txt" => "text/plain; charset=utf-8",
        _ => "application/octet-stream",
    }
}

fn parse_byte_range(raw: &str, len: u64) -> Option<(u64, u64)> {
    if len == 0 {
        return None;
    }
    let (unit, spec) = raw.trim().split_once('=')?;
    if !unit.eq_ignore_ascii_case("bytes") {
        return None;
    }
    if spec.contains(',') {
        return None;
    }
    let (start_s, end_s) = spec.split_once('-')?;
    if start_s.is_empty() {
        let suffix: u64 = end_s.trim().parse().ok()?;
        if suffix == 0 {
            return None;
        }
        let start = len.saturating_sub(suffix);
        Some((start, len - 1))
    } else {
        let start: u64 = start_s.trim().parse().ok()?;
        if start >= len {
            return None;
        }
        let end = if end_s.trim().is_empty() {
            len - 1
        } else {
            end_s.trim().parse::<u64>().ok()?.min(len - 1)
        };
        (start <= end).then_some((start, end))
    }
}

async fn artifact(
    State(state): State<AppState>,
    AxPath(key): AxPath<String>,
    req_headers: HeaderMap,
) -> ApiResult<Response> {
    validate_blob_key(&key).map_err(|_| bad_request("invalid artifact key"))?;
    let (mut file, len) = state.storage.blobs().open(&key).await?;
    let content_type = content_type_for(&key);

    let (status, body, content_len, content_range) =
        if let Some(range_raw) = req_headers.get(header::RANGE).and_then(|v| v.to_str().ok()) {
            let Some((start, end)) = parse_byte_range(range_raw, len) else {
                let mut resp = Response::new(Body::empty());
                *resp.status_mut() = StatusCode::RANGE_NOT_SATISFIABLE;
                resp.headers_mut().insert(
                    header::CONTENT_RANGE,
                    HeaderValue::from_str(&format!("bytes */{len}"))
                        .unwrap_or_else(|_| HeaderValue::from_static("bytes */0")),
                );
                resp.headers_mut()
                    .insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
                return Ok(resp);
            };
            file.seek(std::io::SeekFrom::Start(start))
                .await
                .map_err(|_| ApiError(StatusCode::INTERNAL_SERVER_ERROR, "seek failed".into()))?;
            let count = end - start + 1;
            let stream = ReaderStream::new(file.take(count));
            (
                StatusCode::PARTIAL_CONTENT,
                Body::from_stream(stream),
                count,
                Some(format!("bytes {start}-{end}/{len}")),
            )
        } else {
            (
                StatusCode::OK,
                Body::from_stream(ReaderStream::new(file)),
                len,
                None,
            )
        };

    let mut resp = Response::new(body);
    *resp.status_mut() = status;
    let headers = resp.headers_mut();
    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    headers.insert(header::CONTENT_LENGTH, HeaderValue::from(content_len));
    headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    if let Some(cr) = content_range
        && let Ok(v) = HeaderValue::from_str(&cr)
    {
        headers.insert(header::CONTENT_RANGE, v);
    }
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, max-age=31536000, immutable"),
    );
    headers.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static("default-src 'none'; sandbox"),
    );
    if content_type == "application/octet-stream" {
        headers.insert(
            header::CONTENT_DISPOSITION,
            HeaderValue::from_static("attachment"),
        );
    }
    Ok(resp)
}

pub fn safe_join(root: &Path, rel: &str) -> Option<PathBuf> {
    if rel.is_empty() || rel.len() > 512 || rel.contains('\\') || rel.contains('\0') {
        return None;
    }
    let mut out = root.to_path_buf();
    for seg in rel.split('/') {
        if seg.is_empty() || seg.starts_with('.') {
            return None;
        }
        out.push(seg);
    }
    Some(out)
}

const FALLBACK_HTML: &str = r#"<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>SPARKS core</title>
<style>body{font:15px/1.5 system-ui,sans-serif;max-width:46rem;margin:3rem auto;padding:0 1rem;color:#ddd;background:#111}
code{background:#222;padding:.1rem .3rem;border-radius:3px}a{color:#7cf}</style></head>
<body><h1>SPARKS core</h1><p>The dashboard bundle was not found in the configured <code>--web-dir</code>.
The API is live:</p><ul>
<li><a href="/healthz">/healthz</a></li><li><a href="/api/v1/fleet">/api/v1/fleet</a></li>
<li><a href="/api/v1/take">/api/v1/take</a></li><li><a href="/api/v1/heatmap">/api/v1/heatmap</a></li>
<li><a href="/api/v1/adsb/tracks">/api/v1/adsb/tracks</a></li><li><a href="/api/v1/directory">/api/v1/directory</a></li>
<li>MCP: <code>POST /mcp</code></li></ul></body></html>"#;

const WEB_CSP: &str = "default-src 'self'; base-uri 'self'; form-action 'self'; frame-ancestors 'none'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; media-src 'self'; connect-src 'self'";

async fn serve_index(web_dir: &Path) -> Response {
    match tokio::fs::read(web_dir.join("index.html")).await {
        Ok(bytes) => (
            [
                (header::CONTENT_TYPE, "text/html; charset=utf-8"),
                (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
                (header::CONTENT_SECURITY_POLICY, WEB_CSP),
            ],
            bytes,
        )
            .into_response(),
        Err(_) => (
            [
                (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
                (header::CONTENT_SECURITY_POLICY, WEB_CSP),
            ],
            Html(FALLBACK_HTML),
        )
            .into_response(),
    }
}

async fn index(State(state): State<AppState>) -> Response {
    serve_index(&state.config.web_dir).await
}

async fn asset(State(state): State<AppState>, AxPath(path): AxPath<String>) -> Response {
    let Some(full) = safe_join(&state.config.web_dir.join("assets"), &path) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    match tokio::fs::read(&full).await {
        Ok(bytes) => (
            [
                (header::CONTENT_TYPE, content_type_for(&path)),
                (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            ],
            bytes,
        )
            .into_response(),
        Err(_) => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn fallback(State(state): State<AppState>, uri: axum::http::Uri) -> Response {
    let path = uri.path();
    if path.starts_with("/api/") || path == "/mcp" {
        return ApiError(StatusCode::NOT_FOUND, format!("no route for {path}")).into_response();
    }
    let rel = path.trim_start_matches('/');
    if let Some(full) = safe_join(&state.config.web_dir, rel)
        && let Ok(bytes) = tokio::fs::read(&full).await
    {
        let ct = content_type_for(rel);
        if ct.starts_with("text/html") {
            return (
                [
                    (header::CONTENT_TYPE, ct),
                    (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
                    (header::CONTENT_SECURITY_POLICY, WEB_CSP),
                ],
                bytes,
            )
                .into_response();
        }
        return (
            [
                (header::CONTENT_TYPE, ct),
                (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            ],
            bytes,
        )
            .into_response();
    }
    serve_index(&state.config.web_dir).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mcp::tests::test_state;
    use chrono::TimeZone;

    #[test]
    fn safe_join_rejects_traversal() {
        let root = Path::new("/srv/web");
        assert_eq!(
            safe_join(root, "app.js"),
            Some(PathBuf::from("/srv/web/app.js"))
        );
        for bad in ["../etc/passwd", "a/../../b", ".env", "a//b", "a\\b", ""] {
            assert!(safe_join(root, bad).is_none(), "{bad}");
        }
    }

    #[test]
    fn content_types() {
        assert_eq!(content_type_for("obs/x/audio.wav"), "audio/wav");
        assert_eq!(content_type_for("obs/x/spectrogram.png"), "image/png");
        assert_eq!(content_type_for("obs/x/iq.zst"), "application/octet-stream");
    }

    #[test]
    fn tracks_group_by_aircraft() {
        let p = |icao: &str, t: i64, cs: Option<&str>| AdsbTrackPoint {
            ts: Utc.timestamp_opt(1_765_000_000 + t, 0).unwrap(),
            icao_hex: icao.into(),
            callsign: cs.map(String::from),
            receiver_id: "noo2".into(),
            site_tag: "phx".into(),
            lat: 33.4,
            lon: -112.0,
            alt_baro_ft: Some(1_000),
            track_deg: Some(90.0),
            gs_kt: Some(70.0),
            squawk: None,
            on_ground: false,
            source: "physical".into(),
        };
        let orbiting: HashSet<(String, String)> =
            [("a1b2c3".to_string(), "physical".to_string())].into();
        let mut sim = p("a1b2c3", 2, Some("SIM1"));
        sim.source = "virtual".into();
        let tracks = group_tracks(
            vec![
                p("a1b2c3", 0, None),
                p("a1b2c3", 1, Some("N623PD")),
                p("abc123", 0, None),
                sim,
            ],
            &orbiting,
        );
        assert_eq!(
            tracks.len(),
            3,
            "same ICAO from another source is its own aircraft"
        );
        assert_eq!(tracks[0].icao_hex, "a1b2c3");
        assert_eq!(tracks[0].source, "physical");
        assert!(tracks[0].orbiting);
        assert_eq!(tracks[0].untrusted_rf_content.len(), 1);
        assert_eq!(tracks[0].untrusted_rf_content[0].text, "N623PD");
        assert_eq!(
            tracks[0].untrusted_rf_content[0].source_kind,
            "adsb_callsign"
        );
        assert_eq!(tracks[0].points.len(), 2);
        assert_eq!(tracks[1].source, "virtual");
        assert!(!tracks[1].orbiting);
        let json = serde_json::to_value(&tracks[0]).unwrap();
        assert!(json.get("callsign").is_none());
        assert!(!tracks[2].orbiting);
    }

    #[tokio::test]
    async fn artifact_route_rejects_traversal_and_serves_blobs() {
        use axum::body::to_bytes;
        let state = test_state(None);
        state
            .storage
            .blobs()
            .put("obs/2026-12-07/abc/audio.wav", b"RIFFdata")
            .await
            .unwrap();
        let ok = artifact(
            State(state.clone()),
            AxPath("obs/2026-12-07/abc/audio.wav".into()),
            HeaderMap::new(),
        )
        .await
        .unwrap();
        assert_eq!(ok.headers()[header::CONTENT_TYPE], "audio/wav");
        assert_eq!(ok.headers()[header::ACCEPT_RANGES], "bytes");
        assert_eq!(
            to_bytes(ok.into_body(), 1024).await.unwrap().as_ref(),
            b"RIFFdata"
        );
        let mut rh = HeaderMap::new();
        rh.insert(header::RANGE, HeaderValue::from_static("bytes=0-3"));
        let partial = artifact(
            State(state.clone()),
            AxPath("obs/2026-12-07/abc/audio.wav".into()),
            rh,
        )
        .await
        .unwrap();
        assert_eq!(partial.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(partial.headers()[header::CONTENT_RANGE], "bytes 0-3/8");
        assert_eq!(
            to_bytes(partial.into_body(), 1024).await.unwrap().as_ref(),
            b"RIFF"
        );
        for bad in ["../../etc/passwd", "obs/../x", "obs/.x.part"] {
            let err = artifact(State(state.clone()), AxPath(bad.into()), HeaderMap::new())
                .await
                .err()
                .unwrap();
            assert_eq!(err.0, StatusCode::BAD_REQUEST, "{bad}");
        }
        let missing = artifact(
            State(state.clone()),
            AxPath("obs/2026-12-07/abc/none.png".into()),
            HeaderMap::new(),
        )
        .await
        .err()
        .unwrap();
        assert_eq!(missing.0, StatusCode::NOT_FOUND);
        let _ = std::fs::remove_dir_all(state.storage.blobs().root());
    }

    #[test]
    fn sighting_params_validate() {
        let q = sighting_query(SightingParams {
            kind: Some("conversation".into()),
            status: Some("active".into()),
            since_minutes: Some(30),
            limit: Some(9_999),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(q.limit, Some(500));
        let f = q.from.unwrap();
        assert!(q.to.is_none());
        assert!((Utc::now() - f).num_minutes().abs_diff(30) <= 1);
        let b = sparks_proto::new_uuid_v7();
        let q = sighting_query(SightingParams {
            reflex_bundle_id: Some(b.to_string()),
            ..Default::default()
        })
        .unwrap();
        assert!(q.from.is_none() && q.to.is_none());
        for bad in [
            SightingParams {
                kind: Some("voice".into()),
                ..Default::default()
            },
            SightingParams {
                status: Some("stale".into()),
                ..Default::default()
            },
            SightingParams {
                reflex_bundle_id: Some("nope".into()),
                ..Default::default()
            },
        ] {
            assert_eq!(sighting_query(bad).unwrap_err().0, StatusCode::BAD_REQUEST);
        }
    }

    #[tokio::test]
    async fn sighting_detail_rejects_invalid_uuid() {
        let state = test_state(None);
        let err = sighting_detail(State(state), AxPath("not-a-uuid".into()))
            .await
            .unwrap_err();
        assert_eq!(err.0, StatusCode::BAD_REQUEST);
    }

    #[test]
    fn window_validation() {
        assert!(
            window(
                Some("2026-12-07T10:00:00Z"),
                Some("2026-12-07T09:00:00Z"),
                Duration::hours(1),
                Duration::days(1)
            )
            .is_err()
        );
        assert!(window(Some("garbage"), None, Duration::hours(1), Duration::days(1)).is_err());
        let (f, t) = window(
            None,
            Some("2026-12-07T10:00:00Z"),
            Duration::hours(1),
            Duration::days(1),
        )
        .unwrap();
        assert_eq!((t - f).num_hours(), 1);
    }

    #[test]
    fn byte_range_parsing_handles_standard_and_edge_cases() {
        assert_eq!(parse_byte_range("bytes=0-9", 100), Some((0, 9)));
        assert_eq!(parse_byte_range("bytes=10-", 100), Some((10, 99)));
        assert_eq!(parse_byte_range("bytes=-16", 100), Some((84, 99)));
        assert_eq!(parse_byte_range("bytes=0-999", 100), Some((0, 99)));
        assert_eq!(parse_byte_range("bytes=100-110", 100), None);
        assert_eq!(parse_byte_range("bytes=20-10", 100), None);
        assert_eq!(parse_byte_range("bytes=-0", 100), None);
        assert_eq!(parse_byte_range("bytes=0-5,10-15", 100), None);
        assert_eq!(parse_byte_range("bytes=0-0", 0), None);
    }

    #[test]
    fn host_allowed_protects_against_dns_rebinding() {
        let pub_url = "http://10.0.0.10:8080";
        for good in [
            "localhost:8080",
            "127.0.0.1:8080",
            "[::1]:8080",
            "10.0.0.10:8080",
            "192.168.1.50:8080",
            "100.64.0.10:8080",
            "sparks-core:8080",
            "myhost.local:8080",
            "node.example-tailnet.ts.net:8080",
            "host.docker.internal:8080",
            "[fd7a:115c:a1e0::1]:8080",
        ] {
            assert!(host_allowed(good, pub_url), "{good} should be allowed");
        }
        assert!(host_allowed(
            "sparks.example.net:8080",
            "https://sparks.example.net"
        ));
        for bad in [
            "evil.example:8080",
            "rebind.attacker.com",
            "1.2.3.4:8080",
            "100.128.0.1:8080",
            "[2001:db8::1]:8080",
        ] {
            assert!(!host_allowed(bad, pub_url), "{bad} should be rejected");
        }
    }
}
