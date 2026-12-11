use std::collections::{BTreeMap, HashSet};
use std::convert::Infallible;
use std::path::{Path, PathBuf};

use axum::Json;
use axum::Router;
use axum::body::Body;
use axum::extract::rejection::QueryRejection;
use axum::extract::ws::WebSocketUpgrade;
use axum::extract::ws::rejection::WebSocketUpgradeRejection;
use axum::extract::{Path as AxPath, Query, Request, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, header};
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
use tower_http::compression::CompressionLayer;
use tower_http::compression::predicate::{DefaultPredicate, NotForContentType, Predicate};
use uuid::Uuid;

use crate::aprs;
use crate::mcp;
use crate::state::{AppState, StreamEvent};
use crate::storage::{
    APRS_OBSERVATION_LIMIT, AdsbPointQuery, AdsbTrackPoint, CoverageQuery, DirectoryChannel,
    FccSearch, RfiSpurQuery, SightingQuery, SpectrumTile, StorageError, TakeQuery,
    fcc_status_filter, source_filter, validate_blob_key,
};
use crate::views::{
    ObservationView, UNTRUSTED_NOTICE, destination_point, haversine_km, initial_bearing_deg,
    lat_lon_to_maidenhead, observation_view, sighting_detail_view, sighting_view,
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
        || [".local", ".ts.net", ".lan", ".home.arpa", ".svc"]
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
        .route("/readyz", get(healthz))
        .route("/livez", get(livez))
        .route("/api/v1/fleet", get(fleet))
        .route("/api/v1/bandplan", get(bandplan))
        .route("/api/v1/health/findings", get(health_findings))
        .route("/api/v1/activity", get(activity_map))
        .route("/api/v1/emissions", get(list_emissions))
        .route("/api/v1/emissions/unknowns", get(list_unknown_emissions))
        .route("/api/v1/emissions/{id}/snippet", get(emission_snippet))
        .route(
            "/api/v1/emissions/{id}/snippet.sigmf-meta",
            get(emission_snippet_meta),
        )
        .route(
            "/api/v1/emissions/{id}/snippet.sigmf-data",
            get(emission_snippet_data),
        )
        .route("/api/v1/calibration/power", get(power_calibrations))
        .route("/api/v1/stream", get(stream))
        .route("/api/v1/live-audio", get(live_audio))
        .route("/api/v1/audit", get(audit))
        .route("/api/v1/baseline-diff", get(baseline_diff))
        .route("/api/v1/heatmap", get(heatmap))
        .route("/api/v1/take", get(take))
        .route("/api/v1/sightings", get(sightings))
        .route("/api/v1/sightings/{id}", get(sighting_detail))
        .route("/api/v1/adsb/tracks", get(adsb_tracks))
        .route("/api/v1/coverage", get(coverage))
        .route("/api/v1/map/config", get(map_config))
        .route("/api/v1/map/assets/{*path}", get(map_asset))
        .route("/api/v1/map/overlays", get(map_overlays))
        .route("/api/v1/map/aprs", get(aprs_map))
        .route("/api/v1/map/propagation", get(propagation_map))
        .route("/api/v1/directory", get(directory))
        .route(
            "/api/v1/directory/export.chirp.csv",
            get(directory_chirp_csv),
        )
        .route("/api/v1/rfi/spurs", get(rfi_spurs))
        .route("/api/v1/rfi/birdies", get(rfi_birdies))
        .route("/api/v1/fcc/search", get(fcc_search))
        .route("/api/v1/fcc/callsign/{callsign}", get(fcc_callsign))
        .route("/api/v1/stations/dossier", get(station_dossier))
        .route("/api/v1/artifacts/{*key}", get(artifact))
        .route("/api/v1/webhooks/local-sink", post(local_webhook_sink))
        .route("/mcp", get(mcp::mcp_get).post(mcp::mcp_post))
        .route("/", get(index))
        .route("/assets/{*path}", get(asset))
        .route("/vendor/{*path}", get(vendor_asset))
        .route("/data/{*path}", get(data_asset))
        .fallback(fallback)
        .layer(middleware::from_fn_with_state(
            state.clone(),
            reject_untrusted_host,
        ))
        .layer(
            CompressionLayer::new()
                .gzip(true)
                .compress_when(compression_predicate()),
        )
        .with_state(state)
}

/// Gzip for JSON, HTML, JS, CSS, GeoJSON and CSV. SSE must stream unbuffered; PNG, PMTiles,
/// protobuf glyphs, WOFF2 fonts and audio are already compressed (and audio needs byte ranges
/// for seeking).
pub fn compression_predicate() -> impl Predicate {
    let not_informational =
        |status: StatusCode, _: _, _: &HeaderMap, _: &_| !status.is_informational();
    DefaultPredicate::new()
        .and(not_informational)
        .and(NotForContentType::const_new("application/octet-stream"))
        .and(NotForContentType::const_new("font/woff2"))
        .and(NotForContentType::const_new("application/x-protobuf"))
        .and(NotForContentType::const_new("audio/"))
        .and(NotForContentType::const_new("video/"))
}

/// Every query, BandPolicy, receiver and capacity check runs before the upgrade is accepted, so
/// a refused listener gets a plain JSON error instead of a socket that closes at once.
async fn live_audio(
    State(state): State<AppState>,
    headers: HeaderMap,
    query: Result<Query<crate::live_audio::LiveAudioParams>, QueryRejection>,
    ws: Result<WebSocketUpgrade, WebSocketUpgradeRejection>,
) -> Response {
    if let Some(origin) = headers.get(header::ORIGIN) {
        let host = headers.get(header::HOST).and_then(|v| v.to_str().ok());
        if !ws_origin_allowed(origin, host, &state.config.public_url) {
            return (
                StatusCode::FORBIDDEN,
                Json(json!({ "error": "cross-origin live audio is not allowed" })),
            )
                .into_response();
        }
    }
    let params = match query {
        Ok(Query(p)) => p,
        Err(e) => return bad_request(e.body_text()).into_response(),
    };
    let (settings, target) = match crate::live_audio::validate(&state.fleet, &params, None) {
        Ok(v) => v,
        Err(e) => return e.into_response(),
    };
    let session =
        match state
            .live_audio
            .reserve(&target.node_id, target.conn_id, &settings.receiver_id)
        {
            Ok(s) => s,
            Err(e) => return e.into_response(),
        };
    match ws {
        Ok(ws) => ws
            .max_message_size(4096)
            .max_frame_size(4096)
            .on_upgrade(move |socket| {
                crate::live_audio::serve_socket(socket, state, session, settings)
            }),
        Err(rejection) => rejection.into_response(),
    }
}

/// Browsers always send `Origin` on a WebSocket handshake and never enforce CORS on it, so a
/// present `Origin` must be this server: the already-vetted `Host` the request came in on, or
/// the configured public URL.
pub fn ws_origin_allowed(origin: &HeaderValue, host: Option<&str>, public_url: &str) -> bool {
    let Some(origin) = origin
        .to_str()
        .ok()
        .and_then(|raw| reqwest::Url::parse(raw).ok())
        .filter(|u| matches!(u.scheme(), "http" | "https") && u.host_str().is_some())
    else {
        return false;
    };
    let same = |u: &reqwest::Url| {
        u.scheme() == origin.scheme()
            && u.host_str() == origin.host_str()
            && u.port_or_known_default() == origin.port_or_known_default()
    };
    host.and_then(|h| reqwest::Url::parse(&format!("{}://{h}", origin.scheme())).ok())
        .is_some_and(|u| same(&u))
        || reqwest::Url::parse(public_url).is_ok_and(|u| same(&u))
}

async fn local_webhook_sink() -> Json<Value> {
    Json(json!({ "status": "received" }))
}

async fn livez() -> Response {
    (
        StatusCode::OK,
        Json(json!({ "status": "ok", "version": env!("CARGO_PKG_VERSION") })),
    )
        .into_response()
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
        Json(json!({
            "status": if db { "ok" } else { "degraded" },
            "database": db,
            "version": env!("CARGO_PKG_VERSION"),
        })),
    )
        .into_response()
}

async fn bandplan() -> Json<Value> {
    let plan = crate::scheduler::active_band_plan();
    let allocations: Vec<Value> = plan
        .allocations
        .iter()
        .map(|a| {
            json!({
                "name": a.name,
                "tag": a.tag,
                "start_hz": a.start_hz,
                "end_hz": a.end_hz,
                "mode": crate::scheduler::TapMode::from_pb(a.default_mode),
                "channel_bw_hz": a.channel_bw_hz,
                "raster_hz": a.raster_hz,
                "service": a.service,
            })
        })
        .collect();
    Json(json!({
        "region": plan.region.as_str(),
        "aprs_freq_hz": plan.aprs_freq_hz,
        "ft8_dials_hz": plan.ft8_dials_hz,
        "ft4_dials_hz": plan.ft4_dials_hz,
        "wspr_dials_hz": plan.wspr_dials_hz,
        "allocations": allocations,
    }))
}

async fn health_findings(State(state): State<AppState>) -> Json<Value> {
    Json(json!({
        "findings": state.fleet.health_findings(),
    }))
}

async fn activity_map(State(state): State<AppState>) -> Json<Value> {
    Json(json!({
        "activity": state.fleet.activity_summary(100),
    }))
}

#[derive(Debug, Default, Deserialize)]
pub struct EmissionParams {
    pub source: Option<String>,
}

async fn list_emissions(
    State(state): State<AppState>,
    Query(p): Query<EmissionParams>,
) -> ApiResult<Json<Value>> {
    let want = source_filter(p.source.as_deref())?;
    let emissions: Vec<_> = state
        .fleet
        .emissions(usize::MAX)
        .into_iter()
        .filter(|e| want.is_none_or(|w| e.source == w))
        .take(200)
        .collect();
    Ok(Json(json!({ "emissions": emissions })))
}

async fn list_unknown_emissions(
    State(state): State<AppState>,
    Query(p): Query<EmissionParams>,
) -> ApiResult<Json<Value>> {
    let want = source_filter(p.source.as_deref())?;
    let unknowns: Vec<_> = state
        .fleet
        .unknown_emissions(usize::MAX)
        .into_iter()
        .filter(|u| want.is_none_or(|w| u.source == w))
        .take(100)
        .collect();
    Ok(Json(json!({ "unknowns": unknowns })))
}

/// An emission's SigMF snippet: the capture's lifecycle and, once delivered, its `.sigmf-meta`
/// and the URL of its `.sigmf-data`.
async fn emission_snippet(
    State(state): State<AppState>,
    AxPath(id): AxPath<Uuid>,
) -> ApiResult<Json<Value>> {
    crate::snippets::snippet_view(&state, id)
        .await?
        .map(Json)
        .ok_or_else(|| {
            ApiError(
                StatusCode::NOT_FOUND,
                format!("emission {id} has no snippet"),
            )
        })
}

async fn delivered_snippet(state: &AppState, id: Uuid) -> ApiResult<Value> {
    let view = crate::snippets::snippet_view(state, id)
        .await?
        .ok_or_else(|| {
            ApiError(
                StatusCode::NOT_FOUND,
                format!("emission {id} has no snippet"),
            )
        })?;
    if view.get("sigmf_data_key").is_none() {
        return Err(ApiError(
            StatusCode::NOT_FOUND,
            format!("the snippet of emission {id} is {}", view["status"]),
        ));
    }
    Ok(view)
}

async fn emission_snippet_meta(
    State(state): State<AppState>,
    AxPath(id): AxPath<Uuid>,
) -> ApiResult<Json<Value>> {
    let mut view = delivered_snippet(&state, id).await?;
    Ok(Json(view["sigmf_meta"].take()))
}

async fn emission_snippet_data(
    State(state): State<AppState>,
    AxPath(id): AxPath<Uuid>,
    method: Method,
    req_headers: HeaderMap,
) -> ApiResult<Response> {
    let view = delivered_snippet(&state, id).await?;
    let key = view["sigmf_data_key"]
        .as_str()
        .unwrap_or_default()
        .to_owned();
    artifact(State(state), AxPath(key), method, req_headers).await
}

async fn power_calibrations(State(state): State<AppState>) -> Json<Value> {
    Json(json!({
        "calibrations": state.fleet.active_power_calibrations(),
    }))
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
        "health_findings": state.fleet.health_findings(),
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

#[derive(Debug, Default, Deserialize)]
pub struct HeatmapParams {
    pub band: Option<String>,
    pub from: Option<String>,
    pub to: Option<String>,
    pub source: Option<String>,
    pub receiver_id: Option<String>,
    pub max_tiles: Option<usize>,
}

pub const HEATMAP_RAW_TILE_LIMIT: usize = 20_000;

/// Uniform time-stride down to at most `max` tiles. Each `(receiver_id, center_freq_hz)` row of
/// the waterfall keeps its earliest and latest tile and a share of the budget proportional to its
/// size; with more rows than `max / 2` the whole set is strided chronologically instead.
pub fn stride_tiles(tiles: Vec<SpectrumTile>, max: usize) -> Vec<SpectrumTile> {
    let raw = tiles.len();
    if raw <= max || max < 2 {
        return tiles;
    }
    let mut groups: BTreeMap<(String, i64), Vec<SpectrumTile>> = BTreeMap::new();
    for t in tiles {
        groups
            .entry((t.receiver_id.clone(), t.center_freq_hz))
            .or_default()
            .push(t);
    }
    let mut out: Vec<SpectrumTile> = if groups.len() * 2 > max {
        let mut all: Vec<SpectrumTile> = groups.into_values().flatten().collect();
        all.sort_by(|a, b| {
            a.ts.cmp(&b.ts)
                .then(a.center_freq_hz.cmp(&b.center_freq_hz))
        });
        stride_evenly(all, max)
    } else {
        let groups: Vec<Vec<SpectrumTile>> = groups.into_values().collect();
        let base: usize = groups.iter().map(|g| g.len().min(2)).sum();
        let spare = max - base;
        let rest = raw - base;
        // Largest-remainder apportionment, so the strided set fills the budget exactly.
        let mut budgets: Vec<(usize, usize, usize)> = groups
            .iter()
            .enumerate()
            .map(|(i, g)| {
                let extra = (g.len() - g.len().min(2)) * spare;
                (i, g.len().min(2) + extra / rest, extra % rest)
            })
            .collect();
        let mut left = max - budgets.iter().map(|b| b.1).sum::<usize>();
        budgets.sort_by(|a, b| b.2.cmp(&a.2).then(a.0.cmp(&b.0)));
        for b in &mut budgets {
            if left == 0 {
                break;
            }
            if b.1 < groups[b.0].len() {
                b.1 += 1;
                left -= 1;
            }
        }
        budgets.sort_by_key(|b| b.0);
        groups
            .into_iter()
            .zip(budgets)
            .flat_map(|(mut g, (_, budget, _))| {
                g.sort_by_key(|t| t.ts);
                stride_evenly(g, budget)
            })
            .collect()
    };
    out.sort_by(|a, b| {
        a.ts.cmp(&b.ts)
            .then(a.center_freq_hz.cmp(&b.center_freq_hz))
            .then(a.receiver_id.cmp(&b.receiver_id))
    });
    out
}

async fn heatmap(
    State(state): State<AppState>,
    Query(p): Query<HeatmapParams>,
) -> ApiResult<Json<Value>> {
    let (from, to) = window(
        p.from.as_deref(),
        p.to.as_deref(),
        Duration::hours(1),
        Duration::days(7),
    )?;
    let source = source_param(p.source.as_deref())?;
    let receiver_id = non_empty(p.receiver_id);
    let max_tiles = p
        .max_tiles
        .unwrap_or(HEATMAP_RAW_TILE_LIMIT)
        .clamp(100, HEATMAP_RAW_TILE_LIMIT);
    let tiles = state
        .storage
        .heatmap(
            p.band.as_deref(),
            source.as_deref(),
            receiver_id.as_deref(),
            from,
            to,
            None,
            HEATMAP_RAW_TILE_LIMIT as i64,
        )
        .await?;
    let raw_tiles = tiles.len();
    let tiles = stride_tiles(tiles, max_tiles);
    Ok(Json(json!({
        "from": from,
        "to": to,
        "band": p.band,
        "source": source.as_deref().unwrap_or("all"),
        "receiver_id": receiver_id,
        "max_tiles": max_tiles,
        "raw_tiles": raw_tiles,
        "returned_tiles": tiles.len(),
        "strided": tiles.len() < raw_tiles,
        "tiles": tiles,
    })))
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

pub const GAP_BREAK_SECS: i64 = 120;
pub const DEFAULT_TRACK_POINTS_PER_AIRCRAFT: i64 = 500;
/// Decodes past this distance from the receiver are beyond 1090 MHz line of sight and are
/// treated as bad position decodes rather than reception range.
pub const MAX_ADSB_RANGE_KM: f64 = 650.0;
const ENVELOPE_SECTORS: usize = 36;
pub const TRACK_POINT_LIMIT: usize = 200_000;

#[derive(Debug, Default, Deserialize)]
pub struct TrackParams {
    pub from: Option<String>,
    pub to: Option<String>,
    pub source: Option<String>,
    pub receiver_id: Option<String>,
    pub site_tag: Option<String>,
    pub bbox: Option<String>,
    pub max_points_per_aircraft: Option<i64>,
}

/// `minLon,minLat,maxLon,maxLat` in WGS84 degrees; antimeridian-crossing boxes are rejected.
pub fn parse_bbox(raw: &str) -> ApiResult<(f64, f64, f64, f64)> {
    let parts: Vec<f64> = raw
        .split(',')
        .map(|p| p.trim().parse::<f64>())
        .collect::<Result<_, _>>()
        .map_err(|_| bad_request("bbox must be minLon,minLat,maxLon,maxLat"))?;
    let [min_lon, min_lat, max_lon, max_lat] = parts[..] else {
        return Err(bad_request("bbox must be minLon,minLat,maxLon,maxLat"));
    };
    let lon_ok = |v: f64| v.is_finite() && (-180.0..=180.0).contains(&v);
    let lat_ok = |v: f64| v.is_finite() && (-90.0..=90.0).contains(&v);
    if !(lon_ok(min_lon) && lon_ok(max_lon) && lat_ok(min_lat) && lat_ok(max_lat)) {
        return Err(bad_request("bbox coordinates outside WGS84 bounds"));
    }
    if min_lon >= max_lon || min_lat >= max_lat {
        return Err(bad_request("bbox min must be below max on both axes"));
    }
    Ok((min_lon, min_lat, max_lon, max_lat))
}

/// Keeps at most `max` items, evenly strided, always including the first and last.
pub fn stride_evenly<T>(items: Vec<T>, max: usize) -> Vec<T> {
    let n = items.len();
    if n <= max || max < 2 {
        return items;
    }
    let mut keep = vec![false; n];
    for i in 0..max {
        keep[i * (n - 1) / (max - 1)] = true;
    }
    items
        .into_iter()
        .zip(keep)
        .filter_map(|(item, k)| k.then_some(item))
        .collect()
}

#[derive(Debug, Clone, Serialize)]
pub struct EnvelopeSector {
    pub bearing_deg: f64,
    pub max_km: f64,
    pub lat: f64,
    pub lon: f64,
}

/// Measured reception reach: the farthest decoded position per 10 degree bearing sector, drawn
/// as a polygon vertex at the sector centre. Empty sectors collapse onto the QTH.
#[derive(Debug, Clone, Serialize)]
pub struct CoverageEnvelope {
    pub receiver_id: String,
    pub site_tag: String,
    pub source: String,
    pub qth_lat: f64,
    pub qth_lon: f64,
    pub max_range_km: f64,
    pub point_count: usize,
    pub sectors: Vec<EnvelopeSector>,
}

pub fn coverage_envelopes(
    points: &[AdsbTrackPoint],
    qth: impl Fn(&str) -> Option<(f64, f64)>,
) -> Vec<CoverageEnvelope> {
    struct Acc {
        site_tag: String,
        source: String,
        qth: (f64, f64),
        count: usize,
        max_km: [f64; ENVELOPE_SECTORS],
    }
    let mut by_rx: BTreeMap<String, Option<Acc>> = BTreeMap::new();
    for p in points {
        let entry = by_rx.entry(p.receiver_id.clone()).or_insert_with(|| {
            qth(&p.receiver_id).map(|q| Acc {
                site_tag: p.site_tag.clone(),
                source: p.source.clone(),
                qth: q,
                count: 0,
                max_km: [0.0; ENVELOPE_SECTORS],
            })
        });
        let Some(acc) = entry else {
            continue;
        };
        let km = haversine_km(acc.qth.0, acc.qth.1, p.lat, p.lon);
        if !km.is_finite() || km > MAX_ADSB_RANGE_KM {
            continue;
        }
        let bearing = initial_bearing_deg(acc.qth.0, acc.qth.1, p.lat, p.lon);
        let sector = ((bearing / 10.0).floor() as usize).min(ENVELOPE_SECTORS - 1);
        acc.max_km[sector] = acc.max_km[sector].max(km);
        acc.count += 1;
    }
    by_rx
        .into_iter()
        .filter_map(|(receiver_id, acc)| {
            let acc = acc.filter(|a| a.count > 0)?;
            let sectors = acc
                .max_km
                .iter()
                .enumerate()
                .map(|(i, &km)| {
                    let bearing_deg = i as f64 * 10.0 + 5.0;
                    let (lat, lon) = destination_point(acc.qth.0, acc.qth.1, bearing_deg, km);
                    EnvelopeSector {
                        bearing_deg,
                        max_km: (km * 100.0).round() / 100.0,
                        lat,
                        lon,
                    }
                })
                .collect();
            Some(CoverageEnvelope {
                receiver_id,
                site_tag: acc.site_tag,
                source: acc.source,
                qth_lat: acc.qth.0,
                qth_lon: acc.qth.1,
                max_range_km: (acc.max_km.iter().copied().fold(0.0, f64::max) * 100.0).round()
                    / 100.0,
                point_count: acc.count,
                sectors,
            })
        })
        .collect()
}

async fn adsb_tracks(
    State(state): State<AppState>,
    Query(p): Query<TrackParams>,
) -> ApiResult<Json<Value>> {
    let (from, to) = window(
        p.from.as_deref(),
        p.to.as_deref(),
        Duration::minutes(30),
        Duration::hours(24),
    )?;
    let source = source_param(p.source.as_deref())?;
    let receiver_id = non_empty(p.receiver_id);
    let site_tag = non_empty(p.site_tag);
    let bbox = non_empty(p.bbox).as_deref().map(parse_bbox).transpose()?;
    let max_points = p
        .max_points_per_aircraft
        .unwrap_or(DEFAULT_TRACK_POINTS_PER_AIRCRAFT)
        .clamp(10, 2_000) as usize;
    let anomalies = observation_views(
        &state,
        &TakeQuery {
            kind: Some("adsb_anomaly".into()),
            from: Some(from),
            to: Some(to),
            limit: Some(1_000),
            source: source.clone(),
            receiver_id: receiver_id.clone(),
            site_tag: site_tag.clone(),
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
        .adsb_track_points(&AdsbPointQuery {
            from,
            to,
            source: source.clone(),
            receiver_id,
            site_tag,
            bbox,
            limit: TRACK_POINT_LIMIT as i64 + 1,
        })
        .await?;
    let mut points = points;
    let sql_truncated = points.len() > TRACK_POINT_LIMIT;
    points.truncate(TRACK_POINT_LIMIT);
    let raw_points = points.len();
    let envelopes = coverage_envelopes(&points, |rx| state.fleet.receiver_location(rx));
    let mut aircraft = group_tracks(points, &orbiting);
    for a in &mut aircraft {
        a.points = stride_evenly(std::mem::take(&mut a.points), max_points);
    }
    let returned_points: usize = aircraft.iter().map(|a| a.points.len()).sum();
    Ok(Json(json!({
        "untrusted_notice": UNTRUSTED_NOTICE,
        "from": from,
        "to": to,
        "source": source.as_deref().unwrap_or("all"),
        "aircraft": aircraft,
        "anomalies": anomalies,
        "raw_points": raw_points,
        "returned_points": returned_points,
        "sql_truncated": sql_truncated,
        "points_downsampled": returned_points < raw_points,
        "points_truncated": sql_truncated || returned_points < raw_points,
        "max_points_per_aircraft": max_points,
        "gap_break_secs": GAP_BREAK_SECS,
        "coverage_envelopes": envelopes,
    })))
}

#[derive(Debug, Default, Deserialize)]
pub struct AprsMapParams {
    pub from: Option<String>,
    pub to: Option<String>,
    pub source: Option<String>,
}

/// APRS stations heard in the window (default last 6 h), their movement tracks and the
/// station -> digipeater -> receiver arcs of their latest packets. Callsigns and paths are
/// validated tokens; comments stay inside `untrusted_comment` envelopes.
async fn aprs_map(
    State(state): State<AppState>,
    Query(p): Query<AprsMapParams>,
) -> ApiResult<Json<Value>> {
    let (from, to) = window(
        p.from.as_deref(),
        p.to.as_deref(),
        Duration::hours(6),
        Duration::hours(24),
    )?;
    let source = source_param(p.source.as_deref())?;
    let mut rows = state
        .storage
        .list_aprs_observations(from, to, source.as_deref(), APRS_OBSERVATION_LIMIT + 1)
        .await?;
    let truncated = aprs::cap_observations(&mut rows, APRS_OBSERVATION_LIMIT as usize);
    let total_packets = rows.len();
    let mut stations = aprs::aggregate_stations(&rows);
    let bases: Vec<String> = stations
        .iter()
        .filter_map(|s| s.base_callsign.clone())
        .collect();
    let licenses = state.storage.fcc_lookup_batch(&bases).await?;
    aprs::enrich_fcc(&mut stations, &licenses);
    let directory = state
        .storage
        .directory_callsign_positions(&aprs::digipeater_names(&stations))
        .await?;
    let tracks = aprs::tracks(&stations);
    let hop_arcs = aprs::hop_arcs(&stations, &directory, |rx| {
        state.fleet.receiver_location(rx)
    });
    let positioned = stations.iter().filter(|s| s.lat.is_some()).count();
    Ok(Json(json!({
        "untrusted_notice": UNTRUSTED_NOTICE,
        "from": from,
        "to": to,
        "source": source.as_deref().unwrap_or("all"),
        "truncated": truncated,
        "stats": {
            "total_packets": total_packets,
            "unique_stations": stations.len(),
            "positioned_stations": positioned,
            "hop_arcs": hop_arcs.len(),
        },
        "stations": stations,
        "tracks": tracks,
        "hop_arcs": hop_arcs,
    })))
}

#[derive(Debug, Default, Deserialize)]
pub struct PropagationMapParams {
    pub from: Option<String>,
    pub to: Option<String>,
    pub source: Option<String>,
    pub mode: Option<String>,
    pub band: Option<String>,
}

/// FT8/FT4/WSPR spots heard in the window (default last 6 h, at most 24 h), transmitter ->
/// receiver arcs per `(tx_callsign, tx_grid, mode, band, receiver_id, source)` and window stats.
/// Every spot keeps its RF, dial, audio-offset and tuner frequencies separately; decoded
/// messages stay inside `untrusted_message` envelopes.
async fn propagation_map(
    State(state): State<AppState>,
    Query(p): Query<PropagationMapParams>,
) -> ApiResult<Json<Value>> {
    use crate::propagation::{self, WEAK_SIGNAL_KINDS, WEAK_SIGNAL_OBSERVATION_LIMIT};
    let (from, to) = window(
        p.from.as_deref(),
        p.to.as_deref(),
        Duration::hours(6),
        Duration::hours(24),
    )?;
    let source = source_param(p.source.as_deref())?;
    let mode = match non_empty(p.mode).map(|m| m.to_ascii_lowercase()) {
        None => None,
        Some(m) if m == "all" => None,
        Some(m) if propagation::is_weak_signal_kind(&m) => Some(m),
        Some(m) => {
            return Err(bad_request(format!(
                "mode '{m}' must be one of {WEAK_SIGNAL_KINDS:?} or all"
            )));
        }
    };
    let band = match non_empty(p.band) {
        None => None,
        Some(b) if b.eq_ignore_ascii_case("all") => None,
        Some(b) => Some(
            crate::scheduler::canonicalize_band(&b)
                .map(String::from)
                .ok_or_else(|| bad_request(format!("unknown band '{b}'")))?,
        ),
    };
    let mut rows = state
        .storage
        .list_weak_signal_observations(
            from,
            to,
            source.as_deref(),
            mode.as_deref(),
            band.as_deref(),
            WEAK_SIGNAL_OBSERVATION_LIMIT + 1,
        )
        .await?;
    let truncated =
        propagation::cap_observations(&mut rows, WEAK_SIGNAL_OBSERVATION_LIMIT as usize);
    let licenses = state
        .storage
        .fcc_lookup_batch(&propagation::spot_base_callsigns(&rows))
        .await?;
    let map = propagation::build_propagation_map(&rows, &licenses, |rx| {
        state.fleet.receiver_location(rx)
    });
    Ok(Json(json!({
        "untrusted_notice": UNTRUSTED_NOTICE,
        "from": from,
        "to": to,
        "source": source.as_deref().unwrap_or("all"),
        "mode": mode.as_deref().unwrap_or("all"),
        "band": band.as_deref().unwrap_or("all"),
        "truncated": truncated,
        "limit": WEAK_SIGNAL_OBSERVATION_LIMIT,
        "spots": map.spots,
        "arcs": map.arcs,
        "stats": map.stats,
    })))
}

#[derive(Debug, Default, Deserialize)]
pub struct CoverageParams {
    pub from: Option<String>,
    pub to: Option<String>,
    pub source: Option<String>,
    pub receiver_id: Option<String>,
    pub band: Option<String>,
}

pub fn coverage_query(p: CoverageParams, now: DateTime<Utc>) -> ApiResult<CoverageQuery> {
    let (from, to) = window(
        p.from.as_deref(),
        p.to.as_deref(),
        Duration::hours(6),
        Duration::days(14),
    )?;
    let band = non_empty(p.band)
        .map(|b| {
            crate::scheduler::canonicalize_band(&b)
                .map(String::from)
                .ok_or_else(|| bad_request(format!("unknown band '{b}'")))
        })
        .transpose()?;
    Ok(CoverageQuery {
        from,
        to,
        now,
        source: source_param(p.source.as_deref())?,
        receiver_id: non_empty(p.receiver_id),
        band,
    })
}

async fn coverage(
    State(state): State<AppState>,
    Query(p): Query<CoverageParams>,
) -> ApiResult<Json<Value>> {
    let q = coverage_query(p, Utc::now())?;
    let report = state.coverage(&q).await?;
    Ok(Json(serde_json::to_value(report).unwrap_or(Value::Null)))
}

/// Phoenix city centre, used when no receiver reports a position.
pub const DEFAULT_SITE_CENTER: (f64, f64) = (33.4484, -112.074);
pub const DEFAULT_MAP_ZOOM: f64 = 9.5;
const MAX_OVERLAY_FILE_BYTES: u64 = 4 * 1024 * 1024;
const MAX_OVERLAY_TOTAL_BYTES: u64 = 16 * 1024 * 1024;
const MAX_OVERLAY_FILES: usize = 16;
const MAX_MANIFEST_BYTES: u64 = 256 * 1024;
const MAP_ASSETS_PREFIX: &str = "/api/v1/map/assets";

/// Mean position of receivers with a known QTH, preferring connected physical ones.
fn site_center(state: &AppState) -> Value {
    let (_, receivers) = state.fleet.snapshot();
    let located: Vec<_> = receivers
        .iter()
        .filter(|r| r.lat.is_finite() && r.lon.is_finite() && (r.lat != 0.0 || r.lon != 0.0))
        .collect();
    let preferred: Vec<_> = located
        .iter()
        .filter(|r| r.connected && !r.is_virtual)
        .copied()
        .collect();
    let pool = if preferred.is_empty() {
        located
    } else {
        preferred
    };
    if pool.is_empty() {
        return json!({
            "lat": Value::Null,
            "lon": Value::Null,
            "origin": "unknown",
            "receiver_count": 0,
        });
    }
    let n = pool.len() as f64;
    json!({
        "lat": pool.iter().map(|r| r.lat).sum::<f64>() / n,
        "lon": pool.iter().map(|r| r.lon).sum::<f64>() / n,
        "origin": "receivers",
        "receiver_count": pool.len(),
    })
}

/// Resolves `rel` under `root` and requires the canonical result to stay inside the canonical
/// root, so a symlink cannot point a request outside it. `None` for bad or missing paths.
pub async fn resolve_within(root: &Path, rel: &str) -> Option<PathBuf> {
    let joined = safe_join(root, rel)?;
    let root = tokio::fs::canonicalize(root).await.ok()?;
    let full = tokio::fs::canonicalize(&joined).await.ok()?;
    full.starts_with(&root).then_some(full)
}

async fn resolve_file(root: &Path, rel: &str) -> Option<PathBuf> {
    let full = resolve_within(root, rel).await?;
    tokio::fs::metadata(&full)
        .await
        .is_ok_and(|m| m.is_file())
        .then_some(full)
}

async fn resolve_dir(root: &Path, rel: &str) -> Option<PathBuf> {
    let full = resolve_within(root, rel).await?;
    tokio::fs::metadata(&full)
        .await
        .is_ok_and(|m| m.is_dir())
        .then_some(full)
}

/// A sprite sheet is either `sprites.json` (+`.png`) at the root or the first `*.json` sheet
/// inside `sprites/`. MapLibre appends `.json` / `.png` / `@2x` to the returned base URL.
async fn sprite_base(map_dir: &Path) -> Option<String> {
    if resolve_file(map_dir, "sprites.json").await.is_some() {
        return Some(format!("{MAP_ASSETS_PREFIX}/sprites"));
    }
    let dir = resolve_dir(map_dir, "sprites").await?;
    let mut entries = tokio::fs::read_dir(&dir).await.ok()?;
    let mut stems = Vec::new();
    while let Ok(Some(entry)) = entries.next_entry().await {
        let name = entry.file_name().to_string_lossy().to_string();
        if let Some(stem) = name.strip_suffix(".json")
            && !stem.ends_with("@2x")
            && !stem.starts_with('.')
        {
            stems.push(stem.to_string());
        }
    }
    stems.sort();
    stems
        .into_iter()
        .next()
        .map(|stem| format!("{MAP_ASSETS_PREFIX}/sprites/{stem}"))
}

async fn read_json_capped(path: &Path, max: u64) -> Result<(Value, u64), String> {
    let file = tokio::fs::File::open(path)
        .await
        .map_err(|e| e.to_string())?;
    let mut bytes = Vec::new();
    file.take(max.saturating_add(1))
        .read_to_end(&mut bytes)
        .await
        .map_err(|e| e.to_string())?;
    if (bytes.len() as u64) > max {
        return Err(format!("larger than {max} bytes"));
    }
    let val = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
    Ok((val, bytes.len() as u64))
}

pub async fn map_config_value(state: &AppState) -> Value {
    let dir = &state.config.map_dir;
    let pmtiles = resolve_file(dir, "basemap.pmtiles").await.is_some();
    let glyphs = resolve_dir(dir, "glyphs").await.is_some();
    let sprites_url = sprite_base(dir).await;
    let manifest = match resolve_file(dir, "manifest.json").await {
        Some(path) => read_json_capped(&path, MAX_MANIFEST_BYTES)
            .await
            .ok()
            .map(|(v, _)| v),
        None => None,
    };
    json!({
        "pmtiles_available": pmtiles,
        "pmtiles_url": format!("{MAP_ASSETS_PREFIX}/basemap.pmtiles"),
        "glyphs_available": glyphs,
        "glyphs_url": format!("{MAP_ASSETS_PREFIX}/glyphs/{{fontstack}}/{{range}}.pbf"),
        "sprites_available": sprites_url.is_some(),
        "sprites_url": sprites_url,
        "manifest": manifest,
        "style_mode": if pmtiles { "pmtiles" } else { "fallback" },
        "site_center": site_center(state),
        "default_zoom": DEFAULT_MAP_ZOOM,
    })
}

async fn map_config(State(state): State<AppState>) -> Json<Value> {
    Json(map_config_value(&state).await)
}

/// MapLibre asks for comma-joined font stacks (`Noto Sans Regular,Arial Unicode MS Regular`);
/// serve the first font of the stack that exists on disk. Every path in the `glyphs/` namespace
/// must resolve inside the canonical `glyphs/` directory, not merely inside `map_dir`.
async fn resolve_map_asset(map_dir: &Path, rel: &str) -> Option<PathBuf> {
    if rel == "glyphs" || rel.starts_with("glyphs/") {
        let glyphs_root = resolve_dir(map_dir, "glyphs").await?;
        let confined = |found: PathBuf| found.starts_with(&glyphs_root).then_some(found);
        if let Some(found) = resolve_file(map_dir, rel).await {
            return confined(found);
        }
        let mut segs = rel.splitn(3, '/');
        let (Some("glyphs"), Some(stack), Some(range)) = (segs.next(), segs.next(), segs.next())
        else {
            return None;
        };
        if !stack.contains(',') {
            return None;
        }
        for font in stack.split(',').map(str::trim).filter(|f| !f.is_empty()) {
            if let Some(found) = resolve_file(map_dir, &format!("glyphs/{font}/{range}"))
                .await
                .and_then(confined)
            {
                return Some(found);
            }
        }
        return None;
    }
    resolve_file(map_dir, rel).await
}

/// Builds a full or `206 Partial Content` file response for an optional `Range` header.
/// `HEAD` ignores `Range` (RFC 9110 §14.2) and always describes the whole file.
async fn ranged_file_response(
    mut file: tokio::fs::File,
    len: u64,
    content_type: &'static str,
    method: &Method,
    req_headers: &HeaderMap,
) -> ApiResult<Response> {
    let range = (method != Method::HEAD)
        .then(|| req_headers.get(header::RANGE).and_then(|v| v.to_str().ok()))
        .flatten();
    let (status, body, content_len, content_range) = if let Some(range_raw) = range {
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
        (
            StatusCode::PARTIAL_CONTENT,
            Body::from_stream(ReaderStream::new(file.take(count))),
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
    Ok(resp)
}

async fn map_asset(
    State(state): State<AppState>,
    AxPath(path): AxPath<String>,
    method: Method,
    req_headers: HeaderMap,
) -> ApiResult<Response> {
    if safe_join(&state.config.map_dir, &path).is_none() {
        return Err(bad_request("invalid map asset path"));
    }
    let full = resolve_map_asset(&state.config.map_dir, &path)
        .await
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "map asset not found".into()))?;
    let file = tokio::fs::File::open(&full)
        .await
        .map_err(|_| ApiError(StatusCode::NOT_FOUND, "map asset not found".into()))?;
    let len = file
        .metadata()
        .await
        .map_err(|_| ApiError(StatusCode::NOT_FOUND, "map asset not found".into()))?
        .len();
    let mut resp =
        ranged_file_response(file, len, content_type_for(&path), &method, &req_headers).await?;
    resp.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("public, max-age=3600"),
    );
    Ok(resp)
}

/// Merges every readable FeatureCollection/Feature into one FeatureCollection and reports what
/// each file contributed; unreadable files are listed with their error, never fatal.
async fn aviation_overlays(state: &AppState) -> (Value, Vec<Value>) {
    let mut candidates: Vec<(String, PathBuf)> = Vec::new();
    if let Some(bundled) = resolve_file(&state.config.web_dir, "data/aviation-phx.geojson").await {
        candidates.push(("web:data/aviation-phx.geojson".into(), bundled));
    }
    let extra_limit = MAX_OVERLAY_FILES.saturating_sub(candidates.len());
    if extra_limit > 0
        && let Some(dir) = resolve_dir(&state.config.map_dir, "overlays").await
        && let Ok(mut entries) = tokio::fs::read_dir(&dir).await
    {
        let mut names = Vec::new();
        while let Ok(Some(entry)) = entries.next_entry().await {
            let name = entry.file_name().to_string_lossy().to_string();
            if name.ends_with(".geojson") && !name.starts_with('.') {
                names.push(name);
            }
        }
        names.sort();
        for name in names.into_iter().take(extra_limit) {
            if let Some(path) =
                resolve_file(&state.config.map_dir, &format!("overlays/{name}")).await
            {
                candidates.push((format!("map:overlays/{name}"), path));
            }
        }
    }
    let mut features = Vec::new();
    let mut files = Vec::new();
    let mut budget_used: u64 = 0;
    for (name, path) in candidates {
        let remaining = MAX_OVERLAY_TOTAL_BYTES.saturating_sub(budget_used);
        let parsed: Result<Value, String> = match tokio::fs::File::open(&path).await {
            Err(err) => Err(err.to_string()),
            Ok(file) => {
                let len = file.metadata().await.map(|m| m.len()).unwrap_or(0);
                if len > MAX_OVERLAY_FILE_BYTES {
                    Err(format!("larger than {MAX_OVERLAY_FILE_BYTES} bytes"))
                } else if len > remaining || remaining == 0 {
                    Err("total overlay byte budget exceeded".to_string())
                } else {
                    let cap = MAX_OVERLAY_FILE_BYTES.min(remaining);
                    let mut bytes = Vec::new();
                    match file
                        .take(cap.saturating_add(1))
                        .read_to_end(&mut bytes)
                        .await
                    {
                        Err(err) => Err(err.to_string()),
                        Ok(_) if (bytes.len() as u64) > MAX_OVERLAY_FILE_BYTES => {
                            Err(format!("larger than {MAX_OVERLAY_FILE_BYTES} bytes"))
                        }
                        Ok(_) if (bytes.len() as u64) > remaining => {
                            Err("total overlay byte budget exceeded".to_string())
                        }
                        Ok(_) => {
                            budget_used = budget_used.saturating_add(bytes.len() as u64);
                            serde_json::from_slice(&bytes).map_err(|e| e.to_string())
                        }
                    }
                }
            }
        };
        let mut added = 0usize;
        let error = match parsed {
            Ok(v) => {
                let items = match v.get("type").and_then(Value::as_str) {
                    Some("FeatureCollection") => v
                        .get("features")
                        .and_then(Value::as_array)
                        .cloned()
                        .unwrap_or_default(),
                    Some("Feature") => vec![v],
                    _ => Vec::new(),
                };
                for mut f in items {
                    if f.get("type").and_then(Value::as_str) != Some("Feature") {
                        continue;
                    }
                    if !f.get("properties").is_some_and(Value::is_object) {
                        f["properties"] = json!({});
                    }
                    f["properties"]["overlay_source"] = json!(name);
                    features.push(f);
                    added += 1;
                }
                (added == 0).then(|| "no GeoJSON features".to_string())
            }
            Err(e) => Some(e),
        };
        files.push(json!({ "name": name, "features": added, "error": error }));
    }
    (
        json!({ "type": "FeatureCollection", "features": features }),
        files,
    )
}

async fn map_overlays(State(state): State<AppState>) -> ApiResult<Json<Value>> {
    let (_, fleet) = state.fleet.snapshot();
    let receivers: Vec<Value> = fleet
        .iter()
        .map(|r| {
            let located = r.lat.is_finite() && r.lon.is_finite() && (r.lat != 0.0 || r.lon != 0.0);
            json!({
                "receiver_id": r.receiver_id,
                "node_id": r.node_id,
                "site_tag": r.site_tag,
                "lat": located.then_some(r.lat),
                "lon": located.then_some(r.lon),
                "maidenhead": located.then(|| lat_lon_to_maidenhead(r.lat, r.lon)).flatten(),
                "antenna_desc": r.antenna_desc,
                "ppm": r.ppm,
                "is_virtual": r.is_virtual,
                "source": crate::ingest::classify_source(&state.fleet, Some(&r.receiver_id)).as_str(),
                "connected": r.connected,
                "state": r.state,
                "supported_bands": r.supported_bands,
                "status": r.status,
                "bias_t_enabled": r.bias_t_enabled,
                "tuner_bw_hz": r.tuner_bw_hz,
                "rtl_agc_enabled": r.rtl_agc_enabled,
                "direct_sampling_mode": r.direct_sampling_mode,
                "supported_sample_rates_hz": r.supported_sample_rates_hz,
                "upconverter_offset_hz": r.upconverter_offset_hz,
                "tuner_freq_hz": r.status.as_ref().and_then(|s| s.tuner_freq_hz),
                "hf_frontend_mode": r.status.as_ref().and_then(|s| s.hf_frontend_mode.as_deref()),
            })
        })
        .collect();
    let directory_pins: Vec<Value> = state
        .storage
        .directory_list()
        .await?
        .into_iter()
        .flat_map(|p| {
            let site_tag = p.site_tag.clone();
            p.channels.into_iter().filter_map(move |c| {
                let (lat, lon) = c.lat.zip(c.lon)?;
                Some(json!({
                    "channel_id": c.id,
                    "profile_name": c.profile_name,
                    "site_tag": site_tag,
                    "freq_hz": c.freq_hz,
                    "bw_hz": c.bw_hz,
                    "mode": c.mode,
                    "label": c.label,
                    "lat": lat,
                    "lon": lon,
                    "maidenhead": c.maidenhead,
                    "verified_at": c.verified_at,
                    "last_heard_snr_db": c.last_heard_snr_db,
                    "offset_hz": c.offset_hz,
                    "tone_mode": c.tone_mode,
                    "tx_ctcss_hz": c.tx_ctcss_hz,
                    "rx_ctcss_hz": c.rx_ctcss_hz,
                    "dcs_code": c.dcs_code,
                    "callsign": c.callsign,
                    "sponsor": c.sponsor,
                }))
            })
        })
        .collect();
    let exclusion_polygons: Vec<Value> = state
        .orbit()
        .config()
        .exclusions
        .iter()
        .map(|poly| {
            json!({
                "name": poly.name,
                "vertices": poly.points.iter().map(|(lat, lon)| [*lon, *lat]).collect::<Vec<_>>(),
            })
        })
        .collect();
    let (aviation, files) = aviation_overlays(&state).await;
    Ok(Json(json!({
        "receivers": receivers,
        "directory_pins": directory_pins,
        "exclusion_polygons": exclusion_polygons,
        "aviation_overlays": aviation,
        "aviation_overlay_files": files,
    })))
}

async fn directory(State(state): State<AppState>) -> ApiResult<Json<Value>> {
    Ok(Json(
        json!({ "profiles": state.storage.directory_list().await? }),
    ))
}

#[derive(Debug, Default, Deserialize)]
pub struct ChirpExportParams {
    pub profile: Option<String>,
    pub band: Option<String>,
}

async fn directory_chirp_csv(
    State(state): State<AppState>,
    Query(p): Query<ChirpExportParams>,
) -> ApiResult<Response> {
    let band = match non_empty(p.band) {
        Some(b) => Some(
            crate::scheduler::named_band(&b)
                .ok_or_else(|| bad_request(format!("unknown band '{b}'")))?,
        ),
        None => None,
    };
    let profiles = match non_empty(p.profile) {
        Some(name) => vec![state.storage.directory_get(&name).await?.ok_or_else(|| {
            ApiError(StatusCode::NOT_FOUND, format!("profile '{name}' not found"))
        })?],
        None => state.storage.directory_list().await?,
    };
    let mut channels: Vec<DirectoryChannel> = profiles
        .into_iter()
        .flat_map(|p| p.channels)
        .filter(|c| {
            band.is_none_or(|nb| (nb.start_hz..=nb.end_hz).contains(&(c.freq_hz.max(0) as u64)))
        })
        .collect();
    channels.sort_by(|a, b| {
        a.freq_hz
            .cmp(&b.freq_hz)
            .then(a.profile_name.cmp(&b.profile_name))
    });
    Ok((
        [
            (header::CONTENT_TYPE, "text/csv; charset=utf-8"),
            (
                header::CONTENT_DISPOSITION,
                "attachment; filename=\"sparks-chirp.csv\"",
            ),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        crate::ham::chirp_csv(&channels),
    )
        .into_response())
}

#[derive(Debug, Default, Deserialize)]
pub struct RfiParams {
    pub from: Option<String>,
    pub to: Option<String>,
    pub source: Option<String>,
    pub receiver_id: Option<String>,
    pub band: Option<String>,
    pub min_occ_pct: Option<f32>,
    pub limit: Option<usize>,
}

/// `source` for station/RFI reads: physical unless the caller asks otherwise (`all` widens).
fn physical_default_source(raw: Option<&str>) -> ApiResult<Option<String>> {
    let raw = raw
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("physical");
    source_param(Some(raw))
}

async fn rfi_spurs(
    State(state): State<AppState>,
    Query(p): Query<RfiParams>,
) -> ApiResult<Json<Value>> {
    let (from, to) = window(
        p.from.as_deref(),
        p.to.as_deref(),
        Duration::hours(6),
        Duration::days(7),
    )?;
    let source = physical_default_source(p.source.as_deref())?;
    let band = match non_empty(p.band) {
        Some(b) => Some(
            crate::scheduler::canonicalize_band(&b)
                .ok_or_else(|| bad_request(format!("unknown band '{b}'")))?
                .to_string(),
        ),
        None => None,
    };
    let min_occ_pct = p.min_occ_pct.unwrap_or(80.0);
    if !min_occ_pct.is_finite() || !(1.0..=100.0).contains(&min_occ_pct) {
        return Err(bad_request("min_occ_pct must be within 1..100"));
    }
    let scan = state
        .storage
        .detect_rfi_spurs(&RfiSpurQuery {
            from,
            to,
            source: source.clone(),
            receiver_id: non_empty(p.receiver_id),
            band: band.clone(),
            min_occ_pct,
            limit: p.limit.unwrap_or(50).clamp(1, 200),
        })
        .await?;
    Ok(Json(json!({
        "from": from,
        "to": to,
        "source": source.as_deref().unwrap_or("all"),
        "band": band,
        "min_occ_pct": min_occ_pct,
        "tiles_total": scan.tiles_total,
        "tiles_scanned": scan.tiles_scanned,
        "count": scan.spurs.len(),
        "spurs": scan.spurs,
    })))
}

#[derive(Debug, Default, Deserialize)]
pub struct BirdieParams {
    pub receiver_id: Option<String>,
}

async fn rfi_birdies(
    State(state): State<AppState>,
    Query(p): Query<BirdieParams>,
) -> ApiResult<Json<Value>> {
    let birdies = state
        .storage
        .list_birdie_masks(non_empty(p.receiver_id).as_deref())
        .await?;
    Ok(Json(json!({ "count": birdies.len(), "birdies": birdies })))
}

#[derive(Debug, Default, Deserialize)]
pub struct FccSearchParams {
    pub q: Option<String>,
    pub state: Option<String>,
    pub status: Option<String>,
    pub limit: Option<i64>,
}

async fn fcc_search(
    State(state): State<AppState>,
    Query(p): Query<FccSearchParams>,
) -> ApiResult<Json<Value>> {
    let total_records = state.storage.fcc_total().await?;
    let search = FccSearch {
        q: non_empty(p.q),
        state: non_empty(p.state),
        status: fcc_status_filter(p.status.as_deref())?,
        limit: p.limit.unwrap_or(25).clamp(1, 100),
    };
    let results = if search.validated()?.is_none() {
        Vec::new()
    } else if total_records > 0 {
        state.storage.fcc_search(&search).await?
    } else {
        Vec::new()
    };
    Ok(Json(json!({
        "available": total_records > 0,
        "total_records": total_records,
        "count": results.len(),
        "results": results,
    })))
}

async fn fcc_callsign(
    State(state): State<AppState>,
    AxPath(callsign): AxPath<String>,
) -> ApiResult<Json<Value>> {
    let cs = crate::ham::sanitize_callsign(&callsign)
        .ok_or_else(|| bad_request("callsign must be an amateur or GMRS callsign"))?;
    let total_records = state.storage.fcc_total().await?;
    let license = state.storage.fcc_get(&cs).await?.ok_or_else(|| {
        ApiError(
            StatusCode::NOT_FOUND,
            format!("{cs} not in offline FCC ULS"),
        )
    })?;
    Ok(Json(json!({
        "available": total_records > 0,
        "license": license,
    })))
}

#[derive(Debug, Default, Deserialize)]
pub struct DossierParams {
    pub callsign: Option<String>,
    pub freq_hz: Option<i64>,
    pub emitter_id: Option<String>,
    pub source: Option<String>,
}

pub const DOSSIER_FREQ_TOL_HZ: i64 = 12_500;
const DOSSIER_LOOKBACK_DAYS: i64 = 30;
const DOSSIER_OBS_LIMIT: i64 = 25;
const FM_BROADCAST_HZ: (i64, i64) = (87_500_000, 108_000_000);

async fn station_dossier(
    State(state): State<AppState>,
    Query(p): Query<DossierParams>,
) -> ApiResult<Json<Value>> {
    let raw_callsign = non_empty(p.callsign);
    let callsign = raw_callsign
        .as_deref()
        .and_then(crate::ham::sanitize_callsign);
    if let Some(f) = p.freq_hz
        && !(100_000..=6_000_000_000).contains(&f)
    {
        return Err(bad_request("freq_hz outside 100 kHz..6 GHz"));
    }
    let emitter_id = non_empty(p.emitter_id)
        .map(|s| Uuid::parse_str(&s).map_err(|_| bad_request("emitter_id must be a UUID")))
        .transpose()?;
    if p.freq_hz.is_none() && emitter_id.is_none() {
        match (&raw_callsign, &callsign) {
            (None, _) => return Err(bad_request("give callsign, freq_hz or emitter_id")),
            (Some(_), None) => {
                return Err(bad_request(
                    "callsign must be an amateur or GMRS callsign (give freq_hz or emitter_id for broadcast stations)",
                ));
            }
            (Some(_), Some(_)) => {}
        }
    }
    let callsign_note = (raw_callsign.is_some() && callsign.is_none())
        .then_some("callsign is not an amateur or GMRS callsign; FCC amateur lookup skipped");
    let source = physical_default_source(p.source.as_deref())?;
    let storage = &state.storage;

    let fcc_license = match &callsign {
        Some(cs) => storage.fcc_get(cs).await?,
        None => None,
    };
    let emitter =
        match emitter_id {
            Some(id) => Some(storage.get_emitter(id).await?.ok_or_else(|| {
                ApiError(StatusCode::NOT_FOUND, format!("emitter {id} not found"))
            })?),
            None => None,
        };
    let directory_channels = storage
        .directory_channels_matching(callsign.as_deref(), p.freq_hz, DOSSIER_FREQ_TOL_HZ)
        .await?;
    let mut freqs: Vec<i64> = p.freq_hz.into_iter().collect();
    for c in &directory_channels {
        if freqs.len() >= 4 {
            break;
        }
        if !freqs
            .iter()
            .any(|f| (f - c.freq_hz).abs() <= DOSSIER_FREQ_TOL_HZ)
        {
            freqs.push(c.freq_hz);
        }
    }

    let now = Utc::now();
    let since = now - Duration::days(DOSSIER_LOOKBACK_DAYS);
    let mut rows = Vec::new();
    let base = TakeQuery {
        from: Some(since),
        to: Some(now),
        source: source.clone(),
        limit: Some(DOSSIER_OBS_LIMIT),
        ..Default::default()
    };
    for f in &freqs {
        rows.extend(
            storage
                .query_take(&TakeQuery {
                    freq_min_hz: Some(f - DOSSIER_FREQ_TOL_HZ),
                    freq_max_hz: Some(f + DOSSIER_FREQ_TOL_HZ),
                    ..base.clone()
                })
                .await?,
        );
    }
    let emitter_judgments = match emitter_id {
        Some(id) => storage.query_judgments(Some(id), None, 50).await?,
        None => Vec::new(),
    };
    for j in emitter_judgments.iter().take(DOSSIER_OBS_LIMIT as usize) {
        if rows.iter().any(|r| r.id == j.observation_id) {
            continue;
        }
        if let Some(ts) = storage.locate_observation(j.observation_id).await?
            && let Some(row) = storage.get_observation(ts, j.observation_id).await?
            && source.as_deref().is_none_or(|s| s == row.source)
        {
            rows.push(row);
        }
    }
    rows.sort_by(|a, b| b.ts.cmp(&a.ts).then(b.id.cmp(&a.id)));
    rows.dedup_by_key(|r| r.id);
    rows.truncate(DOSSIER_OBS_LIMIT as usize * 2);
    let ids: Vec<Uuid> = rows.iter().map(|r| r.id).collect();
    let mut by_obs = storage.judgments_for(&ids).await?;
    let mut judgments: Vec<crate::storage::JudgmentView> = emitter_judgments;
    for list in by_obs.values() {
        for j in list {
            if !judgments.iter().any(|x| x.id == j.id) {
                judgments.push(j.clone());
            }
        }
    }
    judgments.sort_by(|a, b| b.created_at.cmp(&a.created_at).then(b.id.cmp(&a.id)));
    let recent_observations: Vec<ObservationView> = rows
        .into_iter()
        .map(|r| observation_view(r, &mut by_obs, ""))
        .collect();

    let mut sightings = Vec::new();
    for f in &freqs {
        for row in storage
            .sightings_near_freq(
                f - DOSSIER_FREQ_TOL_HZ,
                f + DOSSIER_FREQ_TOL_HZ,
                source.as_deref(),
                10,
            )
            .await?
        {
            if !sightings
                .iter()
                .any(|s: &crate::views::SightingView| s.id == row.id)
            {
                sightings.push(sighting_view(row, now));
            }
        }
    }

    let fm: Vec<i64> = freqs
        .iter()
        .copied()
        .filter(|f| (FM_BROADCAST_HZ.0..=FM_BROADCAST_HZ.1).contains(f))
        .collect();
    let rbds_summary = if fm.is_empty() {
        Value::Null
    } else {
        let mut rds = Vec::new();
        for f in &fm {
            rds.extend(
                storage
                    .query_take(&TakeQuery {
                        kind: Some("rds".into()),
                        freq_min_hz: Some(f - 100_000),
                        freq_max_hz: Some(f + 100_000),
                        limit: Some(100),
                        ..base.clone()
                    })
                    .await?,
            );
        }
        rds.sort_by(|a, b| b.ts.cmp(&a.ts).then(b.id.cmp(&a.id)));
        rds.dedup_by_key(|r| r.id);
        let first_seen = rds.iter().map(|r| r.ts).min();
        let last_seen = rds.iter().map(|r| r.ts).max();
        let mut envelopes: Vec<UntrustedRfContent> = Vec::new();
        for r in rds.iter() {
            let (_, env) =
                crate::views::split_untrusted(&r.kind, &r.payload, r.untrusted_rf_text.as_deref());
            for e in env {
                if envelopes.len() < 12 && !envelopes.iter().any(|x| x.text == e.text) {
                    envelopes.push(e);
                }
            }
        }
        if rds.is_empty() {
            Value::Null
        } else {
            json!({
                "observations": rds.len(),
                "first_seen": first_seen,
                "last_seen": last_seen,
                "untrusted_rf_content": envelopes,
            })
        }
    };

    Ok(Json(json!({
        "untrusted_notice": UNTRUSTED_NOTICE,
        "query": {
            "callsign": callsign,
            "callsign_note": callsign_note,
            "freq_hz": p.freq_hz,
            "emitter_id": emitter_id,
            "source": source.as_deref().unwrap_or("all"),
        },
        "resolved_freqs_hz": freqs,
        "fcc_license": fcc_license,
        "emitter": emitter,
        "directory_channels": directory_channels,
        "sightings": sightings,
        "recent_observations": recent_observations,
        "judgments": judgments,
        "rbds_summary": rbds_summary,
    })))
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
        "geojson" => "application/geo+json",
        "pbf" => "application/x-protobuf",
        "pmtiles" => "application/octet-stream",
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
    method: Method,
    req_headers: HeaderMap,
) -> ApiResult<Response> {
    validate_blob_key(&key).map_err(|_| bad_request("invalid artifact key"))?;
    let (file, len) = state.storage.blobs().open(&key).await?;
    let content_type = content_type_for(&key);
    let mut resp = ranged_file_response(file, len, content_type, &method, &req_headers).await?;
    if resp.status() == StatusCode::RANGE_NOT_SATISFIABLE {
        return Ok(resp);
    }
    let headers = resp.headers_mut();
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
<title>Sparks core</title>
<style>body{font:15px/1.5 system-ui,sans-serif;max-width:46rem;margin:3rem auto;padding:0 1rem;color:#ddd;background:#111}
code{background:#222;padding:.1rem .3rem;border-radius:3px}a{color:#7cf}</style></head>
<body><h1>Sparks core</h1><p>The dashboard bundle was not found in the configured <code>--web-dir</code>.
The API is live:</p><ul>
<li><a href="/healthz">/healthz</a></li><li><a href="/api/v1/fleet">/api/v1/fleet</a></li>
<li><a href="/api/v1/take">/api/v1/take</a></li><li><a href="/api/v1/heatmap">/api/v1/heatmap</a></li>
<li><a href="/api/v1/adsb/tracks">/api/v1/adsb/tracks</a></li><li><a href="/api/v1/directory">/api/v1/directory</a></li>
<li>MCP: <code>POST /mcp</code></li></ul></body></html>"#;

pub const WEB_CSP: &str = "default-src 'self'; base-uri 'self'; form-action 'self'; frame-ancestors 'none'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; media-src 'self'; connect-src 'self'; worker-src 'self' blob:";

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

/// Extensions that are never pages: a miss is a 404, not the SPA shell, so a broken module
/// import fails loudly instead of parsing `index.html` as JavaScript.
pub fn is_asset_path(path: &str) -> bool {
    let ext = path
        .rsplit('/')
        .next()
        .and_then(|name| name.rsplit_once('.'))
        .map(|(_, e)| e.to_ascii_lowercase())
        .unwrap_or_default();
    matches!(
        ext.as_str(),
        "js" | "mjs"
            | "css"
            | "json"
            | "geojson"
            | "map"
            | "pbf"
            | "pmtiles"
            | "png"
            | "jpg"
            | "jpeg"
            | "svg"
            | "ico"
            | "woff2"
            | "wasm"
            | "txt"
    )
}

async fn static_file(root: &Path, rel: &str) -> Response {
    if safe_join(root, rel).is_none() {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let Some(full) = resolve_file(root, rel).await else {
        return StatusCode::NOT_FOUND.into_response();
    };
    match tokio::fs::read(&full).await {
        Ok(bytes) => {
            let ct = content_type_for(rel);
            let mut resp = (
                [
                    (header::CONTENT_TYPE, ct),
                    (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
                ],
                bytes,
            )
                .into_response();
            if ct.starts_with("text/html") {
                resp.headers_mut().insert(
                    header::CONTENT_SECURITY_POLICY,
                    HeaderValue::from_static(WEB_CSP),
                );
            }
            resp
        }
        Err(_) => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn asset(State(state): State<AppState>, AxPath(path): AxPath<String>) -> Response {
    static_file(&state.config.web_dir.join("assets"), &path).await
}

async fn vendor_asset(State(state): State<AppState>, AxPath(path): AxPath<String>) -> Response {
    static_file(&state.config.web_dir.join("vendor"), &path).await
}

async fn data_asset(State(state): State<AppState>, AxPath(path): AxPath<String>) -> Response {
    static_file(&state.config.web_dir.join("data"), &path).await
}

async fn fallback(State(state): State<AppState>, uri: axum::http::Uri) -> Response {
    let path = uri.path();
    if path.starts_with("/api/") || path == "/mcp" {
        return ApiError(StatusCode::NOT_FOUND, format!("no route for {path}")).into_response();
    }
    let rel = path.trim_start_matches('/');
    if resolve_file(&state.config.web_dir, rel).await.is_some() {
        return static_file(&state.config.web_dir, rel).await;
    }
    if is_asset_path(rel) {
        return StatusCode::NOT_FOUND.into_response();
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
            Method::GET,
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
            Method::GET,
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
            let err = artifact(
                State(state.clone()),
                AxPath(bad.into()),
                Method::GET,
                HeaderMap::new(),
            )
            .await
            .err()
            .unwrap();
            assert_eq!(err.0, StatusCode::BAD_REQUEST, "{bad}");
        }
        let missing = artifact(
            State(state.clone()),
            AxPath("obs/2026-12-07/abc/none.png".into()),
            Method::GET,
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
        let aprs = sighting_query(SightingParams {
            kind: Some("aprs".into()),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(aprs.kind.as_deref(), Some("aprs"));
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
    fn bbox_stride_and_csp() {
        assert_eq!(
            parse_bbox("-113.5, 32.5,-111,34").unwrap(),
            (-113.5, 32.5, -111.0, 34.0)
        );
        for bad in [
            "1,2,3",
            "a,b,c,d",
            "-111,32,-113,34",
            "-113,34,-111,32",
            "-200,0,0,1",
            "0,0,1,95",
        ] {
            assert!(parse_bbox(bad).is_err(), "{bad}");
        }
        let v: Vec<u32> = (0..1_000).collect();
        let s = stride_evenly(v.clone(), 10);
        assert_eq!(s.len(), 10);
        assert_eq!((s[0], s[9]), (0, 999), "endpoints kept");
        assert!(
            s.windows(2)
                .all(|w| w[1] - w[0] >= 110 && w[1] - w[0] <= 111)
        );
        assert_eq!(stride_evenly(v[..5].to_vec(), 10).len(), 5);
        assert!(WEB_CSP.contains("worker-src 'self' blob:"));
        assert!(WEB_CSP.contains("img-src 'self' data: blob:"));
        assert!(!WEB_CSP.contains("http"), "no external origins");
        assert_eq!(
            content_type_for("data/aviation-phx.geojson"),
            "application/geo+json"
        );
        assert_eq!(
            content_type_for("glyphs/a/0-255.pbf"),
            "application/x-protobuf"
        );
        assert_eq!(
            content_type_for("basemap.pmtiles"),
            "application/octet-stream"
        );
        for asset in [
            "state.js",
            "vendor/x.css",
            "a/b.geojson",
            "x.map",
            "g/0-255.pbf",
        ] {
            assert!(is_asset_path(asset), "{asset}");
        }
        for page in ["", "spectrum", "map/view", "v1.2/page"] {
            assert!(!is_asset_path(page), "{page}");
        }
    }

    #[test]
    fn envelopes_bin_by_bearing_and_drop_impossible_ranges() {
        let qth = (33.4484, -112.074);
        let pt = |rx: &str, bearing: f64, km: f64| {
            let (lat, lon) = destination_point(qth.0, qth.1, bearing, km);
            AdsbTrackPoint {
                ts: Utc::now(),
                icao_hex: "a1b2c3".into(),
                callsign: None,
                receiver_id: rx.into(),
                site_tag: "phx".into(),
                lat,
                lon,
                alt_baro_ft: None,
                track_deg: None,
                gs_kt: None,
                squawk: None,
                on_ground: false,
                source: "physical".into(),
            }
        };
        let points = vec![
            pt("rx", 2.0, 100.0),
            pt("rx", 8.0, 150.0),
            pt("rx", 95.0, 40.0),
            pt("rx", 200.0, 900.0),
            pt("no-qth", 10.0, 10.0),
        ];
        let env = coverage_envelopes(&points, |rx| (rx == "rx").then_some(qth));
        assert_eq!(env.len(), 1, "receivers without a QTH get no envelope");
        let e = &env[0];
        assert_eq!(e.sectors.len(), 36);
        assert_eq!(e.point_count, 3, "900 km decode dropped");
        assert!((e.sectors[0].max_km - 150.0).abs() < 0.01);
        assert_eq!(e.sectors[0].bearing_deg, 5.0);
        assert!((e.sectors[9].max_km - 40.0).abs() < 0.01);
        assert_eq!(e.sectors[20].max_km, 0.0);
        assert!(
            (e.sectors[20].lat - qth.0).abs() < 1e-9,
            "empty sectors sit on the QTH"
        );
        assert!((e.max_range_km - 150.0).abs() < 0.01);
        let reach = haversine_km(qth.0, qth.1, e.sectors[0].lat, e.sectors[0].lon);
        assert!((reach - 150.0).abs() < 0.01);
    }

    #[test]
    fn coverage_params_validate() {
        let now = Utc::now();
        let q = coverage_query(
            CoverageParams {
                band: Some("ham:2m".into()),
                source: Some("physical".into()),
                ..Default::default()
            },
            now,
        )
        .unwrap();
        assert_eq!(q.band.as_deref(), Some("2m"));
        assert_eq!(q.source.as_deref(), Some("physical"));
        assert_eq!((q.to - q.from).num_hours(), 6);
        for bad in [
            CoverageParams {
                band: Some("nope".into()),
                ..Default::default()
            },
            CoverageParams {
                source: Some("fake".into()),
                ..Default::default()
            },
            CoverageParams {
                from: Some("2026-11-01T00:00:00Z".into()),
                to: Some("2026-11-20T00:00:00Z".into()),
                ..Default::default()
            },
        ] {
            assert_eq!(
                coverage_query(bad, now).unwrap_err().0,
                StatusCode::BAD_REQUEST
            );
        }
    }

    fn static_fixture() -> (std::path::PathBuf, AppState) {
        let root =
            std::env::temp_dir().join(format!("sparks-static-{}", sparks_proto::new_uuid_v7()));
        let web = root.join("web");
        let maps = root.join("maps");
        for d in [
            web.join("vendor"),
            web.join("data"),
            maps.join("glyphs/Noto Sans Regular"),
            maps.join("sprites"),
            maps.join("overlays"),
            root.join("outside"),
        ] {
            std::fs::create_dir_all(d).unwrap();
        }
        std::fs::write(
            web.join("index.html"),
            "<!doctype html><title>shell</title>",
        )
        .unwrap();
        std::fs::write(web.join("state.js"), "export const x = 1;").unwrap();
        std::fs::write(web.join("vendor/maplibre-gl.js"), "/* vendored */").unwrap();
        std::fs::write(
            web.join("data/aviation-phx.geojson"),
            r#"{"type":"FeatureCollection","features":[{"type":"Feature","properties":{"name":"KPHX"},"geometry":{"type":"Point","coordinates":[-112.0116,33.4343]}}]}"#,
        )
        .unwrap();
        let pm: Vec<u8> = (0..1024u32).map(|i| (i % 251) as u8).collect();
        std::fs::write(maps.join("basemap.pmtiles"), &pm).unwrap();
        std::fs::write(maps.join("glyphs/Noto Sans Regular/0-255.pbf"), b"glyphs").unwrap();
        std::fs::write(maps.join("sprites/sprite.json"), "{}").unwrap();
        std::fs::write(maps.join("sprites/sprite@2x.json"), "{}").unwrap();
        std::fs::write(maps.join("manifest.json"), r#"{"region":"central-az"}"#).unwrap();
        std::fs::write(
            maps.join("overlays/custom.geojson"),
            r#"{"type":"Feature","geometry":{"type":"Point","coordinates":[-112,33]}}"#,
        )
        .unwrap();
        std::fs::write(maps.join("overlays/broken.geojson"), "{nope").unwrap();
        std::fs::write(root.join("outside/secret.txt"), "secret").unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(root.join("outside/secret.txt"), maps.join("escape.pmtiles"))
            .unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(maps.join("sprites"), maps.join("glyphs/Leak")).unwrap();
        let mut state = test_state(None);
        let mut cfg = (*state.config).clone();
        cfg.web_dir = web;
        cfg.map_dir = maps;
        state.config = std::sync::Arc::new(cfg);
        (root, state)
    }

    #[tokio::test]
    async fn static_modules_vendor_data_and_map_assets_over_http() {
        let (root, state) = static_fixture();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = router(state.clone());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let http = reqwest::Client::new();
        let url = |p: &str| format!("http://{addr}{p}");

        let js = http.get(url("/state.js")).send().await.unwrap();
        assert_eq!(js.status(), 200);
        assert_eq!(
            js.headers()["content-type"],
            "text/javascript; charset=utf-8"
        );
        assert_eq!(js.headers()["x-content-type-options"], "nosniff");
        let missing = http.get(url("/timeline.js")).send().await.unwrap();
        assert_eq!(
            missing.status(),
            404,
            "missing modules never fall back to index.html"
        );
        assert_eq!(
            http.get(url("/map.css")).send().await.unwrap().status(),
            404
        );
        let shell = http.get(url("/spectrum")).send().await.unwrap();
        assert_eq!(shell.status(), 200);
        let csp = shell.headers()["content-security-policy"]
            .to_str()
            .unwrap()
            .to_string();
        assert!(csp.contains("worker-src 'self' blob:"), "{csp}");
        assert!(shell.text().await.unwrap().contains("shell"));

        let vendor = http
            .get(url("/vendor/maplibre-gl.js"))
            .send()
            .await
            .unwrap();
        assert_eq!(vendor.status(), 200);
        assert_eq!(
            vendor.headers()["content-type"],
            "text/javascript; charset=utf-8"
        );
        assert_eq!(
            http.get(url("/vendor/nope.js"))
                .send()
                .await
                .unwrap()
                .status(),
            404
        );
        let data = http
            .get(url("/data/aviation-phx.geojson"))
            .send()
            .await
            .unwrap();
        assert_eq!(data.headers()["content-type"], "application/geo+json");

        let ranged = http
            .get(url("/api/v1/map/assets/basemap.pmtiles"))
            .header("range", "bytes=0-9")
            .send()
            .await
            .unwrap();
        assert_eq!(ranged.status(), 206);
        assert_eq!(ranged.headers()["content-range"], "bytes 0-9/1024");
        assert_eq!(ranged.headers()["accept-ranges"], "bytes");
        assert_eq!(ranged.headers()["content-type"], "application/octet-stream");
        assert_eq!(
            ranged.bytes().await.unwrap().as_ref(),
            &(0u8..10).collect::<Vec<_>>()[..]
        );
        let head = http
            .head(url("/api/v1/map/assets/basemap.pmtiles"))
            .send()
            .await
            .unwrap();
        assert_eq!(head.status(), 200);
        assert_eq!(head.headers()["content-length"], "1024");
        assert!(head.bytes().await.unwrap().is_empty());
        let head_ranged = http
            .head(url("/api/v1/map/assets/basemap.pmtiles"))
            .header("range", "bytes=0-9")
            .send()
            .await
            .unwrap();
        assert_eq!(head_ranged.status(), 200, "HEAD ignores Range");
        assert_eq!(head_ranged.headers()["content-length"], "1024");
        assert_eq!(head_ranged.headers()["accept-ranges"], "bytes");
        assert!(head_ranged.headers().get("content-range").is_none());
        let head_unsat = http
            .head(url("/api/v1/map/assets/basemap.pmtiles"))
            .header("range", "bytes=5000-")
            .send()
            .await
            .unwrap();
        assert_eq!(head_unsat.status(), 200, "HEAD never answers 416");
        let unsat = http
            .get(url("/api/v1/map/assets/basemap.pmtiles"))
            .header("range", "bytes=5000-")
            .send()
            .await
            .unwrap();
        assert_eq!(unsat.status(), 416);
        let glyph = http
            .get(url(
                "/api/v1/map/assets/glyphs/Noto%20Sans%20Regular,Arial%20Unicode%20MS%20Regular/0-255.pbf",
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(glyph.status(), 200, "first font of a comma stack is served");
        assert_eq!(glyph.headers()["content-type"], "application/x-protobuf");
        let escape = http
            .get(url("/api/v1/map/assets/escape.pmtiles"))
            .send()
            .await
            .unwrap();
        assert_eq!(escape.status(), 404, "symlink outside map_dir is refused");
        #[cfg(unix)]
        for leak in [
            "/api/v1/map/assets/glyphs/Missing,Leak/sprite.json",
            "/api/v1/map/assets/glyphs/Leak/sprite.json",
        ] {
            let resp = http.get(url(leak)).send().await.unwrap();
            assert_eq!(resp.status(), 404, "{leak} escapes glyphs/ via a symlink");
        }
        for bad in [
            "../outside/secret.txt",
            "glyphs/../../outside/secret.txt",
            ".hidden",
        ] {
            let err = map_asset(
                State(state.clone()),
                AxPath(bad.into()),
                Method::GET,
                HeaderMap::new(),
            )
            .await
            .unwrap_err();
            assert_eq!(err.0, StatusCode::BAD_REQUEST, "{bad}");
        }

        let cfg: Value = http
            .get(url("/api/v1/map/config"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(cfg["pmtiles_available"], true);
        assert_eq!(cfg["pmtiles_url"], "/api/v1/map/assets/basemap.pmtiles");
        assert_eq!(cfg["glyphs_available"], true);
        assert_eq!(
            cfg["glyphs_url"],
            "/api/v1/map/assets/glyphs/{fontstack}/{range}.pbf"
        );
        assert_eq!(cfg["sprites_available"], true);
        assert_eq!(cfg["sprites_url"], "/api/v1/map/assets/sprites/sprite");
        assert_eq!(cfg["manifest"]["region"], "central-az");
        assert_eq!(cfg["style_mode"], "pmtiles");
        assert_eq!(cfg["site_center"]["origin"], "unknown");
        assert!(cfg["site_center"]["lat"].is_null());
        assert_eq!(cfg["default_zoom"], DEFAULT_MAP_ZOOM);

        let (aviation, files) = aviation_overlays(&state).await;
        assert_eq!(aviation["type"], "FeatureCollection");
        assert_eq!(aviation["features"].as_array().unwrap().len(), 2);
        assert_eq!(
            aviation["features"][1]["properties"]["overlay_source"],
            "map:overlays/custom.geojson"
        );
        assert_eq!(files.len(), 3);
        assert!(
            files
                .iter()
                .any(|f| f["name"] == "map:overlays/broken.geojson" && f["error"].is_string())
        );

        let mut empty = (*state.config).clone();
        empty.map_dir = root.join("no-such-maps");
        let mut bare = state.clone();
        bare.config = std::sync::Arc::new(empty);
        let cfg = map_config_value(&bare).await;
        assert_eq!(cfg["style_mode"], "fallback");
        assert_eq!(cfg["pmtiles_available"], false);
        assert_eq!(cfg["sprites_url"], Value::Null);
        let (aviation, _) = aviation_overlays(&bare).await;
        assert_eq!(aviation["features"].as_array().unwrap().len(), 1);

        let feature = r#"{"type":"FeatureCollection","features":[{"type":"Feature","geometry":{"type":"Point","coordinates":[-112,33]}}]}"#;
        let padded = |bytes: usize| format!("{feature}{}", " ".repeat(bytes - feature.len()));
        let overlays = state.config.map_dir.join("overlays");
        for i in 0..5 {
            std::fs::write(
                overlays.join(format!("zz-big-{i}.geojson")),
                padded(3_500_000),
            )
            .unwrap();
        }
        std::fs::write(overlays.join("zz-huge.geojson"), padded(5 * 1024 * 1024)).unwrap();
        let (aviation, files) = aviation_overlays(&state).await;
        let error_of = |name: &str| {
            files
                .iter()
                .find(|f| f["name"] == format!("map:overlays/{name}"))
                .map(|f| f["error"].clone())
                .unwrap()
        };
        for i in 0..4 {
            assert_eq!(error_of(&format!("zz-big-{i}.geojson")), Value::Null);
        }
        assert_eq!(
            error_of("zz-big-4.geojson"),
            "total overlay byte budget exceeded"
        );
        assert!(
            error_of("zz-huge.geojson")
                .as_str()
                .unwrap()
                .starts_with("larger than"),
            "per-file cap applies before the total budget"
        );
        assert_eq!(aviation["features"].as_array().unwrap().len(), 2 + 4);

        let _ = std::fs::remove_dir_all(&root);
        let _ = std::fs::remove_dir_all(state.storage.blobs().root());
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
            "sparks-core.sparks.svc:8080",
            "sparks-core.sparks.svc.cluster.local:8080",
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

    fn heat_tile(rx: &str, center: i64, minute: i64) -> SpectrumTile {
        SpectrumTile {
            ts: Utc.timestamp_opt(1_765_000_000 + minute * 60, 0).unwrap(),
            receiver_id: rx.into(),
            site_tag: "PHX".into(),
            band: "2m".into(),
            center_freq_hz: center,
            bin_width_hz: 25_000,
            observed_secs: 5,
            gain_db: 29.7,
            p50_db_x10: vec![-800; 4],
            p95_db_x10: vec![-790; 4],
            max_db_x10: vec![-780; 4],
            occ_pct: vec![0; 4],
            source: "physical".into(),
        }
    }

    #[test]
    fn heatmap_stride_keeps_each_rows_span_and_budget() {
        let mut tiles = Vec::new();
        for m in 0..100 {
            tiles.push(heat_tile("phx-v4-01", 146_000_000, m));
            tiles.push(heat_tile("phx-v4-01", 148_000_000, m));
            tiles.push(heat_tile("pi-01", 146_000_000, m));
        }
        tiles.extend((0..10).map(|m| heat_tile("pi-02", 433_000_000, m * 10)));
        let raw = tiles.len();
        let out = stride_tiles(tiles.clone(), 100);
        assert_eq!(out.len(), 100);
        assert!(out.windows(2).all(|w| w[0].ts <= w[1].ts), "chronological");
        for (rx, center, first, last) in [
            ("phx-v4-01", 146_000_000, 0, 99),
            ("phx-v4-01", 148_000_000, 0, 99),
            ("pi-01", 146_000_000, 0, 99),
            ("pi-02", 433_000_000, 0, 90),
        ] {
            let row: Vec<&SpectrumTile> = out
                .iter()
                .filter(|t| t.receiver_id == rx && t.center_freq_hz == center)
                .collect();
            assert!(row.len() >= 2, "{rx}@{center}");
            assert_eq!(row.first().unwrap().ts, heat_tile(rx, center, first).ts);
            assert_eq!(row.last().unwrap().ts, heat_tile(rx, center, last).ts);
        }
        assert_eq!(stride_tiles(tiles.clone(), raw).len(), raw);

        let many: Vec<SpectrumTile> = (0..60)
            .flat_map(|g| (0..5).map(move |m| heat_tile("rx", 100_000_000 + g * 2_000_000, m)))
            .collect();
        let out = stride_tiles(many, 100);
        assert_eq!(out.len(), 100);
        assert_eq!(out.first().unwrap().ts, heat_tile("rx", 0, 0).ts);
        assert_eq!(out.last().unwrap().ts, heat_tile("rx", 0, 4).ts);
    }

    #[tokio::test]
    async fn gzip_compresses_text_but_not_sse_or_binaries() {
        let (root, state) = static_fixture();
        let big_js = format!(
            "export const rows = [{}];",
            "\"W7ARA 146.940\",".repeat(400)
        );
        std::fs::write(state.config.web_dir.join("big.js"), &big_js).unwrap();
        let state_web_dir = state.config.web_dir.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, router(state)).await.unwrap() });
        let http = reqwest::Client::new();
        let url = |p: &str| format!("http://{addr}{p}");
        let gz = |p: &str| http.get(url(p)).header("accept-encoding", "gzip");

        let js = gz("/big.js").send().await.unwrap();
        assert_eq!(js.status(), 200);
        assert_eq!(js.headers()["content-encoding"], "gzip");
        assert!(
            js.headers()["vary"]
                .to_str()
                .unwrap()
                .to_ascii_lowercase()
                .contains("accept-encoding")
        );
        let body = js.bytes().await.unwrap();
        assert_eq!(&body[..2], &[0x1f, 0x8b]);
        assert!(
            body.len() < big_js.len() / 4,
            "{} vs {}",
            body.len(),
            big_js.len()
        );

        let plain = http.get(url("/big.js")).send().await.unwrap();
        assert!(plain.headers().get("content-encoding").is_none());
        assert_eq!(plain.text().await.unwrap(), big_js);

        let geo = gz("/data/aviation-phx.geojson").send().await.unwrap();
        assert_eq!(geo.headers()["content-encoding"], "gzip");

        let pm = gz("/api/v1/map/assets/basemap.pmtiles")
            .send()
            .await
            .unwrap();
        assert_eq!(pm.status(), 200);
        assert!(
            pm.headers().get("content-encoding").is_none(),
            "pmtiles stays raw"
        );
        assert_eq!(pm.bytes().await.unwrap().len(), 1024);

        let ranged = gz("/api/v1/map/assets/basemap.pmtiles")
            .header("range", "bytes=0-9")
            .send()
            .await
            .unwrap();
        assert_eq!(ranged.status(), 206);
        assert!(
            ranged.headers().get("content-encoding").is_none(),
            "a byte range must never be gzipped"
        );
        assert_eq!(ranged.headers()["content-range"], "bytes 0-9/1024");
        assert_eq!(
            ranged.bytes().await.unwrap().as_ref(),
            &(0u8..10).collect::<Vec<_>>()[..]
        );

        std::fs::write(state_web_dir.join("font.woff2"), vec![b'w'; 4096]).unwrap();
        let font = gz("/font.woff2").send().await.unwrap();
        assert_eq!(font.status(), 200);
        assert_eq!(font.headers()["content-type"], "font/woff2");
        assert!(
            font.headers().get("content-encoding").is_none(),
            "woff2 is already brotli-compressed"
        );
        assert_eq!(font.bytes().await.unwrap().len(), 4096);

        let sse = gz("/api/v1/stream").send().await.unwrap();
        assert!(
            sse.headers()["content-type"]
                .to_str()
                .unwrap()
                .starts_with("text/event-stream")
        );
        assert!(
            sse.headers().get("content-encoding").is_none(),
            "SSE is never buffered by gzip"
        );
        drop(sse);
        let _ = std::fs::remove_dir_all(root);
    }

    /// Just enough RFC 6455 client to drive the endpoint over a real socket without adding a
    /// WebSocket client dependency.
    mod ws_client {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpStream;

        #[derive(Debug, PartialEq)]
        pub enum Frame {
            Text(String),
            Binary(Vec<u8>),
            Close(u16, String),
            Other(u8),
        }

        pub struct Ws {
            stream: TcpStream,
        }

        pub async fn connect(addr: std::net::SocketAddr, path: &str) -> (String, Option<Ws>) {
            let host = addr.to_string();
            let origin = format!("http://{addr}");
            connect_as(addr, path, &host, Some(&origin)).await
        }

        pub async fn connect_as(
            addr: std::net::SocketAddr,
            path: &str,
            host: &str,
            origin: Option<&str>,
        ) -> (String, Option<Ws>) {
            let mut stream = TcpStream::connect(addr).await.unwrap();
            let origin = origin.map_or(String::new(), |o| format!("Origin: {o}\r\n"));
            let req = format!(
                "GET {path} HTTP/1.1\r\nHost: {host}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nAccept-Encoding: gzip\r\n{origin}\r\n"
            );
            stream.write_all(req.as_bytes()).await.unwrap();
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") {
                head.push(stream.read_u8().await.unwrap());
            }
            let head = String::from_utf8(head).unwrap().to_ascii_lowercase();
            let upgraded = head.starts_with("http/1.1 101");
            (head, upgraded.then_some(Ws { stream }))
        }

        impl Ws {
            pub async fn recv(&mut self) -> Frame {
                let b0 = self.stream.read_u8().await.unwrap();
                let b1 = self.stream.read_u8().await.unwrap();
                assert_eq!(b0 & 0x80, 0x80, "server frames are unfragmented");
                assert_eq!(b1 & 0x80, 0, "server frames are unmasked");
                let len = match b1 & 0x7f {
                    126 => u64::from(self.stream.read_u16().await.unwrap()),
                    127 => self.stream.read_u64().await.unwrap(),
                    n => u64::from(n),
                };
                let mut payload = vec![0u8; len as usize];
                self.stream.read_exact(&mut payload).await.unwrap();
                match b0 & 0x0f {
                    1 => Frame::Text(String::from_utf8(payload).unwrap()),
                    2 => Frame::Binary(payload),
                    8 => {
                        let code = u16::from_be_bytes([payload[0], payload[1]]);
                        Frame::Close(code, String::from_utf8(payload[2..].to_vec()).unwrap())
                    }
                    op => Frame::Other(op),
                }
            }

            pub async fn send(&mut self, opcode: u8, payload: &[u8]) {
                let key = [0x37u8, 0xfa, 0x21, 0x3d];
                let mut out = vec![0x80 | opcode];
                match payload.len() {
                    n if n < 126 => out.push(0x80 | n as u8),
                    n => {
                        out.push(0x80 | 126);
                        out.extend_from_slice(&(n as u16).to_be_bytes());
                    }
                }
                out.extend_from_slice(&key);
                out.extend(payload.iter().enumerate().map(|(i, b)| b ^ key[i % 4]));
                self.stream.write_all(&out).await.unwrap();
            }

            pub async fn send_text(&mut self, body: &str) {
                self.send(1, body.as_bytes()).await;
            }
        }
    }

    async fn ws_recv(ws: &mut ws_client::Ws) -> ws_client::Frame {
        tokio::time::timeout(std::time::Duration::from_secs(5), ws.recv())
            .await
            .expect("websocket frame")
    }

    async fn ws_json(ws: &mut ws_client::Ws) -> Value {
        match ws_recv(ws).await {
            ws_client::Frame::Text(t) => serde_json::from_str(&t).unwrap(),
            other => panic!("expected text frame, got {other:?}"),
        }
    }

    async fn next_command(
        rx: &mut tokio::sync::mpsc::Receiver<sparks_proto::pb::ControlCommand>,
    ) -> sparks_proto::pb::control_command::Payload {
        tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .expect("control command")
            .unwrap()
            .payload
            .unwrap()
    }

    #[tokio::test]
    async fn live_audio_refuses_bad_requests_before_upgrade() {
        use crate::live_audio::tests::fake_node;
        let state = test_state(None);
        let (_conn_a, _node_a) = fake_node(&state.fleet, "node-a", "rx1");
        let (conn_b, _node_b) = fake_node(&state.fleet, "node-b", "rx2");
        state.fleet.disconnect_node("node-b", conn_b);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(axum::serve(listener, router(state.clone())).into_future());
        let http = reqwest::Client::new();
        let get = |q: &str| {
            http.get(format!("http://{addr}/api/v1/live-audio?{q}"))
                .send()
        };
        let expect = async |q: &str, code: u16, needle: &str| {
            let resp = get(q).await.unwrap();
            assert_eq!(resp.status(), code, "{q}");
            let body: Value = resp.json().await.unwrap();
            let err = body["error"].as_str().unwrap();
            assert!(err.contains(needle), "{q}: {err}");
        };
        expect("receiver_id=rx1&freq_hz=850000000", 400, "BandPolicy").await;
        expect(
            "receiver_id=rx1&freq_hz=930000000&mode=am",
            400,
            "pocsag_flex_929",
        )
        .await;
        expect(
            "receiver_id=ghost&freq_hz=880000000",
            400,
            "cellular_850_dl",
        )
        .await;
        expect("receiver_id=rx1&freq_hz=abc", 400, "freq_hz").await;
        expect("receiver_id=rx1&freq_hz=162550000&mode=dstar", 400, "mode").await;
        expect("receiver_id=rx1&freq_hz=5000000", 400, "range").await;
        expect("freq_hz=162550000", 400, "receiver_id").await;
        expect(
            "receiver_id=ghost&freq_hz=162550000",
            404,
            "unknown receiver",
        )
        .await;
        expect("receiver_id=rx2&freq_hz=162550000", 409, "offline").await;

        let nil = Uuid::nil();
        let mut held: Vec<_> = (0..2)
            .map(|_| state.live_audio.reserve("node-a", nil, "rx1").unwrap())
            .collect();
        expect("receiver_id=rx1&freq_hz=162550000", 429, "rx1").await;
        let more: Vec<_> = ["rx7", "rx8"]
            .iter()
            .map(|r| state.live_audio.reserve("node-x", nil, r).unwrap())
            .collect();
        held.pop();
        assert_eq!(state.live_audio.len(), 3);
        let _fourth = state.live_audio.reserve("node-x", nil, "rx9").unwrap();
        expect("receiver_id=rx1&freq_hz=162550000", 429, "4 concurrent").await;
        drop(more);
        drop(held);
        drop(_fourth);
        assert!(state.live_audio.is_empty());

        // A valid request that is not a WebSocket upgrade is refused and leaves no session.
        let plain = get("receiver_id=rx1&freq_hz=162550000").await.unwrap();
        assert!(plain.status().is_client_error(), "{}", plain.status());
        assert!(state.live_audio.is_empty());
    }

    #[tokio::test]
    async fn live_audio_websocket_streams_pcm_meters_tunes_and_tears_down() {
        use crate::live_audio::tests::fake_node;
        use sparks_proto::pb;
        use sparks_proto::pb::control_command::Payload;
        use ws_client::Frame;

        let state = test_state(None);
        let (conn, mut node) = fake_node(&state.fleet, "node-a", "rx1");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(axum::serve(listener, router(state.clone())).into_future());

        let (head, ws) = ws_client::connect(
            addr,
            "/api/v1/live-audio?receiver_id=rx1&freq_hz=119700000&mode=am&squelch_open=true",
        )
        .await;
        let mut ws = ws.unwrap_or_else(|| panic!("no upgrade: {head}"));
        assert!(head.contains("upgrade: websocket"), "{head}");
        assert!(
            !head.contains("content-encoding"),
            "gzip never touches a 101 upgrade: {head}"
        );

        let started = ws_json(&mut ws).await;
        assert_eq!(started["type"], "started");
        assert_eq!(started["receiver_id"], "rx1");
        assert_eq!(started["freq_hz"], 119_700_000);
        assert_eq!(started["mode"], "am");
        assert_eq!(started["bw_hz"], 10_000);
        assert_eq!(started["sample_rate_hz"], 16_000);
        assert_eq!(started["squelch_open"], true);
        assert_eq!(started["deemphasis"], false);
        let session_id = started["session_id"].as_str().unwrap().to_string();
        assert_eq!(Uuid::parse_str(&session_id).unwrap().get_version_num(), 7);
        assert_eq!(state.live_audio.len(), 1);

        let Payload::LiveAudioStart(spec) = next_command(&mut node).await else {
            panic!("expected LiveAudioStart");
        };
        assert_eq!(spec.session_id, session_id);
        assert_eq!(spec.receiver_id, "rx1");
        assert_eq!(spec.freq_hz, 119_700_000);
        assert_eq!(spec.bw_hz, 10_000);
        assert_eq!(spec.mode, pb::DemodMode::Am as i32);
        assert!(spec.squelch_open);

        let (uplink_tx, uplink_rx) = tokio::sync::mpsc::channel(8);
        let pump = {
            let hub = state.live_audio.clone();
            let shutdown = state.shutdown_rx();
            tokio::spawn(async move {
                crate::live_audio::pump_uplink(
                    &hub,
                    tokio_stream::wrappers::ReceiverStream::new(uplink_rx),
                    shutdown,
                )
                .await
            })
        };
        let frame = |seq: u64| pb::LiveAudioFrame {
            session_id: session_id.clone(),
            node_id: "node-a".into(),
            receiver_id: "rx1".into(),
            seq,
            ts_unix_ms: 1_765_000_000_000,
            sample_rate_hz: 16_000,
            pcm_s16le: vec![0x10, 0x00, 0xf0, 0xff],
            in_span: true,
            receiver_center_hz: 119_000_000,
            receiver_sample_rate_hz: 2_400_000,
            freq_hz: 119_700_000,
            level_dbfs: -42.5,
            noise_floor_dbfs: -64.0,
            snr_db: 21.5,
            squelch_open: true,
            ctcss_hz: None,
            ctcss_confidence: None,
            status_reason: String::new(),
        };
        uplink_tx.send(Ok(frame(0))).await.unwrap();
        assert_eq!(
            ws_recv(&mut ws).await,
            Frame::Binary(vec![0x10, 0x00, 0xf0, 0xff])
        );
        let meter = ws_json(&mut ws).await;
        assert_eq!(meter["type"], "meter");
        assert_eq!(meter["session_id"], session_id.as_str());
        assert_eq!(meter["in_span"], true);
        assert_eq!(meter["receiver_center_hz"], 119_000_000);
        assert_eq!(meter["receiver_sample_rate_hz"], 2_400_000);
        assert_eq!(meter["mode"], "am");
        assert_eq!(meter["bw_hz"], 10_000);
        assert_eq!(meter["level_dbfs"], -42.5);
        assert_eq!(meter["snr_db"], 21.5);
        assert!(meter["ctcss_hz"].is_null());
        assert_eq!(meter["status_reason"], "");

        // Same state inside 100 ms: PCM only, no meter. A squelch change forces a meter.
        uplink_tx.send(Ok(frame(1))).await.unwrap();
        assert!(matches!(ws_recv(&mut ws).await, Frame::Binary(_)));
        let mut closed_sq = frame(2);
        closed_sq.squelch_open = false;
        closed_sq.pcm_s16le.clear();
        uplink_tx.send(Ok(closed_sq)).await.unwrap();
        let meter = ws_json(&mut ws).await;
        assert_eq!(meter["squelch_open"], false);

        ws.send_text(r#"{"type":"tune","freq_hz":120000000,"squelch_snr_db":12}"#)
            .await;
        let tuned = ws_json(&mut ws).await;
        assert_eq!(tuned["type"], "tuned");
        assert_eq!(tuned["session_id"], session_id.as_str());
        assert_eq!(tuned["freq_hz"], 120_000_000);
        assert_eq!(tuned["mode"], "am");
        assert_eq!(tuned["squelch_snr_db"], 12.0);
        let Payload::LiveAudioStart(retune) = next_command(&mut node).await else {
            panic!("expected re-issued LiveAudioStart");
        };
        assert_eq!(retune.session_id, session_id);
        assert_eq!(retune.freq_hz, 120_000_000);

        ws.send_text(r#"{"type":"tune","freq_hz":851000000}"#).await;
        let refused = ws_json(&mut ws).await;
        assert_eq!(refused["type"], "error");
        assert!(
            refused["error"].as_str().unwrap().contains("BandPolicy"),
            "{refused}"
        );
        ws.send_text("not json").await;
        assert_eq!(ws_json(&mut ws).await["type"], "error");
        assert!(node.try_recv().is_err(), "a refused tune reaches no node");

        // Still alive after the refused tunes.
        uplink_tx.send(Ok(frame(3))).await.unwrap();
        assert!(matches!(ws_recv(&mut ws).await, Frame::Binary(_)));

        ws.send(8, &1000u16.to_be_bytes()).await;
        let Payload::LiveAudioStop(stop) = next_command(&mut node).await else {
            panic!("expected LiveAudioStop");
        };
        assert_eq!(stop.session_id, session_id);
        assert_eq!(stop.receiver_id, "rx1");
        assert!(state.live_audio.is_empty());
        drop(ws);

        // The idle uplink notices the listener left without waiting for another frame.
        let ack = tokio::time::timeout(std::time::Duration::from_secs(5), pump)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(ack.reason, "listener_closed");
        assert_eq!(ack.session_id, session_id);
        assert_eq!(ack.frames_received, 4);
        drop(uplink_tx);

        // A node dropping its ControlStream closes its listeners with a status notice.
        let path = "/api/v1/live-audio?receiver_id=rx1&freq_hz=162550000";
        let (_, ws) = ws_client::connect(addr, path).await;
        let mut ws = ws.unwrap();
        let started = ws_json(&mut ws).await;
        assert!(matches!(
            next_command(&mut node).await,
            Payload::LiveAudioStart(_)
        ));
        assert_eq!(
            state
                .live_audio
                .close_node_conn("node-a", conn, "node_disconnected"),
            1
        );
        let notice = ws_json(&mut ws).await;
        assert_eq!(notice["type"], "closed");
        assert_eq!(notice["reason"], "node_disconnected");
        assert_eq!(notice["session_id"], started["session_id"]);
        assert_eq!(
            ws_recv(&mut ws).await,
            Frame::Close(1000, "node_disconnected".into())
        );
        assert!(matches!(
            next_command(&mut node).await,
            Payload::LiveAudioStop(_)
        ));
        assert!(state.live_audio.is_empty());

        // A node rejecting the start closes the listener instead of leaving it connecting.
        let (_, ws) = ws_client::connect(addr, path).await;
        let mut ws = ws.unwrap();
        let started = ws_json(&mut ws).await;
        let start = node.recv().await.unwrap();
        assert!(matches!(start.payload, Some(Payload::LiveAudioStart(_))));
        let rejection = pb::CommandResult {
            command_id: start.command_id,
            accepted: false,
            error: "live audio session limit reached".into(),
            ..Default::default()
        };
        assert_eq!(
            state.live_audio.command_result("node-a", &rejection),
            started["session_id"].as_str().map(String::from)
        );
        let notice = ws_json(&mut ws).await;
        assert_eq!(notice["type"], "closed");
        assert_eq!(notice["reason"], "node_rejected");
        assert_eq!(
            ws_recv(&mut ws).await,
            Frame::Close(1000, "node_rejected".into())
        );
        assert!(matches!(
            next_command(&mut node).await,
            Payload::LiveAudioStop(_)
        ));

        // An uplink that ends while the listener is still there closes it too.
        let (_, ws) = ws_client::connect(addr, path).await;
        let mut ws = ws.unwrap();
        let started = ws_json(&mut ws).await;
        assert!(matches!(
            next_command(&mut node).await,
            Payload::LiveAudioStart(_)
        ));
        let sid = started["session_id"].as_str().unwrap().to_string();
        let one = pb::LiveAudioFrame {
            session_id: sid.clone(),
            node_id: "node-a".into(),
            receiver_id: "rx1".into(),
            ..Default::default()
        };
        let ack = crate::live_audio::pump_uplink(
            &state.live_audio,
            tokio_stream::iter(vec![Ok(one)]),
            state.shutdown_rx(),
        )
        .await
        .unwrap();
        assert_eq!(ack.reason, "stream_ended");
        // The delivered frame's meter may race ahead of the close notice.
        let mut notice = ws_json(&mut ws).await;
        if notice["type"] == "meter" {
            notice = ws_json(&mut ws).await;
        }
        assert_eq!(notice["type"], "closed");
        assert_eq!(notice["reason"], "uplink_closed");
        assert_eq!(notice["session_id"], sid.as_str());
        assert_eq!(
            ws_recv(&mut ws).await,
            Frame::Close(1000, "uplink_closed".into())
        );
        assert!(matches!(
            next_command(&mut node).await,
            Payload::LiveAudioStop(_)
        ));
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !state.live_audio.is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        // Core shutdown closes listeners too.
        let (_, ws) = ws_client::connect(addr, path).await;
        let mut ws = ws.unwrap();
        assert_eq!(ws_json(&mut ws).await["type"], "started");
        state.signal_shutdown();
        let notice = ws_json(&mut ws).await;
        assert_eq!(notice["type"], "closed");
        assert_eq!(notice["reason"], "core_shutdown");
        assert_eq!(
            ws_recv(&mut ws).await,
            Frame::Close(1001, "core_shutdown".into())
        );
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !state.live_audio.is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }

    #[test]
    fn websocket_origin_must_be_this_server() {
        let public = "https://sparks.example.org";
        let ok = |origin: &str, host: Option<&str>| {
            ws_origin_allowed(&HeaderValue::from_str(origin).unwrap(), host, public)
        };
        let lan = Some("10.0.0.10:8080");
        let tailnet = Some("node.example-tailnet.ts.net:8443");
        assert!(ok("http://10.0.0.10:8080", lan));
        assert!(ok("https://node.example-tailnet.ts.net:8443", tailnet));
        assert!(ok("https://NODE.example-tailnet.ts.net:8443", tailnet));
        assert!(
            ok("https://sparks.example.org", lan),
            "configured public URL"
        );
        assert!(ok("https://sparks.example.org:443", None));
        assert!(ok("http://localhost", Some("localhost:80")));

        assert!(!ok("https://evil.example", lan));
        assert!(!ok("null", lan));
        assert!(!ok("http://10.0.0.10:3000", lan), "wrong port");
        assert!(!ok("http://10.0.0.10", lan), "default port is not 8080");
        assert!(!ok("http://10.0.0.11:8080", lan), "another LAN host");
        assert!(!ok("file:///tmp/x.html", lan));
        assert!(!ok("chrome-extension://abcdef", lan));
        assert!(
            !ok("http://sparks.example.org", None),
            "scheme must match too"
        );
        assert!(!ok("not a url", lan));
        assert!(!ok("http://10.0.0.10:8080", None));
        let non_utf8 = HeaderValue::from_bytes(b"http://\xff.example").unwrap();
        assert!(!ws_origin_allowed(&non_utf8, lan, public));
    }

    #[tokio::test]
    async fn live_audio_refuses_cross_origin_websockets_before_anything_else() {
        use crate::live_audio::tests::fake_node;
        let state = test_state(None);
        let (_conn, mut node) = fake_node(&state.fleet, "node-a", "rx1");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(axum::serve(listener, router(state.clone())).into_future());
        let path = "/api/v1/live-audio?receiver_id=rx1&freq_hz=162550000";

        let lan = "10.0.0.10:8080";
        let tailnet = "node.example-tailnet.ts.net:8443";
        for (host, origin) in [
            (lan, "https://evil.example"),
            (lan, "null"),
            (lan, "http://10.0.0.10:3000"),
        ] {
            let (head, ws) = ws_client::connect_as(addr, path, host, Some(origin)).await;
            assert!(ws.is_none(), "{origin}");
            assert!(head.starts_with("http/1.1 403"), "{origin}: {head}");
        }
        // A blocked frequency with a hostile Origin is still a 403: Origin is checked first.
        let (head, _) = ws_client::connect_as(
            addr,
            "/api/v1/live-audio?receiver_id=rx1&freq_hz=850000000",
            lan,
            Some("https://evil.example"),
        )
        .await;
        assert!(head.starts_with("http/1.1 403"), "{head}");
        assert!(state.live_audio.is_empty());
        assert!(
            node.try_recv().is_err(),
            "a refused handshake reaches no node"
        );

        for (host, origin) in [
            (lan, Some("http://10.0.0.10:8080")),
            (tailnet, Some("https://node.example-tailnet.ts.net:8443")),
            (lan, None),
        ] {
            let (head, ws) = ws_client::connect_as(addr, path, host, origin).await;
            let mut ws = ws.unwrap_or_else(|| panic!("{origin:?}: {head}"));
            assert_eq!(ws_json(&mut ws).await["type"], "started", "{origin:?}");
            drop(ws);
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                while !state.live_audio.is_empty() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
        }
    }

    #[test]
    fn csp_allows_same_origin_websockets_only() {
        // CSP Level 3 matches ws:/wss: same-origin URLs against 'self'.
        assert!(WEB_CSP.contains("connect-src 'self'"));
        let connect = WEB_CSP
            .split(';')
            .find(|d| d.trim().starts_with("connect-src"))
            .unwrap();
        assert_eq!(connect.trim(), "connect-src 'self'");
    }

    #[tokio::test]
    async fn livez_returns_ok_with_version_even_without_database() {
        let state = test_state(None);
        let resp = livez().await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), 1024).await.unwrap();
        let json: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["status"], "ok");
        assert_eq!(json["version"], env!("CARGO_PKG_VERSION"));
        let _ = state;
    }
}
