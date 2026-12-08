use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use base64::Engine;
use chrono::{DateTime, Duration, Utc};
use serde::Deserialize;
use serde_json::{Value, json};
use sparks_proto::pb;
use uuid::Uuid;

use crate::orbit::{TriggerKind, validate_trigger_filter};
use crate::scheduler::{
    ContentionPolicy, PlanStatus, Priority, TapMode, Target, Watch, WatchKind, WatchSpec,
    WatchStatus, band_for_freq, dispatch, named_band, span_targets,
};
use crate::spectrogram;
use crate::state::{AppState, watch_to_record};
use crate::storage::{
    DirectoryProfileInput, EmitterRef, JudgmentInput, SightingQuery, StorageError, TakeQuery,
    TriggerRecord,
};
use crate::views::{
    UNTRUSTED_NOTICE, dashboard_url, observation_view, rfc3339, sighting_detail_view, sighting_view,
};

pub const PROTOCOL_VERSION: &str = "2026-07-28";
const SUPPORTED_VERSIONS: &[&str] = &["2026-07-28", "2025-11-25", "2025-06-18", "2025-03-26"];
const MAX_TAKE_LIMIT: i64 = 200;
const MAX_CAPTURE_SECS: i64 = 120;

pub const TOOL_NAMES: [&str; 8] = [
    "list_receivers",
    "manage_directory",
    "create_watch",
    "manage_watch",
    "capture",
    "query_take",
    "record_judgment",
    "register_trigger",
];

#[derive(Debug, Clone, Deserialize)]
pub struct RpcRequest {
    #[serde(default)]
    pub jsonrpc: String,
    #[serde(default)]
    pub id: Option<Value>,
    pub method: String,
    #[serde(default)]
    pub params: Value,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RpcError {
    pub code: i64,
    pub message: String,
}

impl RpcError {
    fn new(code: i64, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

#[derive(Debug)]
pub enum ToolError {
    Invalid(String),
    Internal(String),
}

impl From<StorageError> for ToolError {
    fn from(err: StorageError) -> Self {
        match err {
            StorageError::Invalid(m) | StorageError::InvalidKey(m) => Self::Invalid(m),
            StorageError::NotFound(m) => Self::Invalid(format!("not found: {m}")),
            StorageError::Conflict(m) => Self::Invalid(format!("conflict: {m}")),
            other => Self::Internal(other.to_string()),
        }
    }
}

type ToolResult = Result<ToolOutput, ToolError>;

pub struct ToolOutput {
    structured: Value,
    images: Vec<(String, &'static str)>,
}

impl ToolOutput {
    fn json(structured: Value) -> Self {
        Self {
            structured,
            images: Vec::new(),
        }
    }
}

fn invalid(msg: impl Into<String>) -> ToolError {
    ToolError::Invalid(msg.into())
}

pub fn success(id: Option<Value>, result: Value) -> Value {
    json!({ "jsonrpc": "2.0", "id": id.unwrap_or(Value::Null), "result": result })
}

pub fn failure(id: Option<Value>, err: &RpcError) -> Value {
    json!({ "jsonrpc": "2.0", "id": id.unwrap_or(Value::Null), "error": { "code": err.code, "message": err.message } })
}

fn tool(
    name: &str,
    title: &str,
    description: &str,
    read_only: bool,
    destructive: bool,
    schema: Value,
) -> Value {
    json!({
        "name": name,
        "title": title,
        "description": description,
        "inputSchema": schema,
        "annotations": {
            "readOnlyHint": read_only,
            "destructiveHint": destructive,
            "idempotentHint": read_only,
            "openWorldHint": false,
        },
    })
}

pub fn tool_definitions() -> Vec<Value> {
    let time =
        json!({ "type": "string", "description": "RFC 3339 timestamp, e.g. 2026-12-07T18:00:00Z" });
    vec![
        tool(
            "list_receivers",
            "List receivers",
            "Fleet nodes and receivers: location, antenna/band capability matrix, live status (generation, hold, ADC clipping alarm), \
             current allocations and every watch's honest coverage report (continuous_pct, scan_duty_cycle, uncovered targets).",
            true,
            false,
            json!({ "type": "object", "properties": { "include_offline": { "type": "boolean", "default": true } } }),
        ),
        tool(
            "manage_directory",
            "Manage RF directory",
            "Agentic RF directory CRUD over named frequency profiles (e.g. airband:kphx, ham:phx-2m). action=search|get|upsert|delete. \
             upsert replaces the channel list but keeps verified_at stamps for unchanged channels. verified_at is stamped by SPARKS \
             when live RF is heard, never by agents. The edge band denylist is not editable here.",
            false,
            true,
            json!({
                "type": "object",
                "required": ["action"],
                "properties": {
                    "action": { "type": "string", "enum": ["search", "get", "upsert", "delete"] },
                    "name": { "type": "string", "description": "profile name for get/delete" },
                    "query": { "type": "string", "description": "search text over names, descriptions and channel labels" },
                    "site_tag": { "type": "string" },
                    "freq_hz": { "type": "integer", "description": "search: profiles with a channel near this frequency" },
                    "updated_by": { "type": "string", "description": "agent/operator identity for provenance" },
                    "profile": {
                        "type": "object",
                        "required": ["name"],
                        "properties": {
                            "name": { "type": "string", "pattern": "^[a-z0-9:_.-]{1,64}$" },
                            "site_tag": { "type": "string" },
                            "description": { "type": "string" },
                            "channels": {
                                "type": "array",
                                "items": {
                                    "type": "object",
                                    "required": ["freq_hz", "mode"],
                                    "properties": {
                                        "freq_hz": { "type": "integer" },
                                        "bw_hz": { "type": "integer", "default": 25000 },
                                        "mode": { "type": "string", "enum": ["am", "nfm", "wfm", "wfm_mpx", "raw_adsb", "raw_iq"] },
                                        "label": { "type": "string" },
                                        "source_uri": { "type": "string", "description": "where the agent found this frequency" }
                                    }
                                }
                            }
                        }
                    }
                }
            }),
        ),
        tool(
            "create_watch",
            "Create watch",
            "Declare monitoring intent. kind=pinned (explicit targets), profile (directory profile name), band_watch (named band such as \
             ham:2m, airband, ism:433, or start_hz/end_hz) or survey (P1 occupancy sweep). SPARKS solves a capability-aware minimum \
             interval cover over compatible receivers and reports continuous_pct, scan_duty_cycle and uncovered targets honestly. \
             dry_run=true plans without touching hardware. on_contention=fail|hop|preempt_lower decides what happens when receivers are busy.",
            false,
            false,
            json!({
                "type": "object",
                "required": ["name", "kind"],
                "properties": {
                    "name": { "type": "string" },
                    "kind": { "type": "string", "enum": ["pinned", "profile", "band_watch", "survey"] },
                    "priority": { "type": "string", "enum": ["P1", "P2", "P3", "P4"], "description": "P1 survey, P2 standing, P3 active, P4 urgent" },
                    "site_tag": { "type": "string" },
                    "profile": { "type": "string" },
                    "band": { "type": "string" },
                    "start_hz": { "type": "integer" },
                    "end_hz": { "type": "integer" },
                    "targets": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "required": ["freq_hz"],
                            "properties": {
                                "freq_hz": { "type": "integer" },
                                "bw_hz": { "type": "integer" },
                                "mode": { "type": "string", "enum": ["am", "nfm", "wfm_mpx", "raw_adsb", "raw_iq"] },
                                "label": { "type": "string" }
                            }
                        }
                    },
                    "dry_run": { "type": "boolean", "default": false },
                    "on_contention": { "type": "string", "enum": ["fail", "hop", "preempt_lower"], "default": "fail" }
                }
            }),
        ),
        tool(
            "manage_watch",
            "Manage watch",
            "Inspect, pause, resume, stop or update (priority, name, on_contention) a watch by watch_id. Every response includes the current coverage plan.",
            false,
            true,
            json!({
                "type": "object",
                "required": ["action", "watch_id"],
                "properties": {
                    "action": { "type": "string", "enum": ["inspect", "pause", "resume", "stop", "update"] },
                    "watch_id": { "type": "string", "format": "uuid" },
                    "name": { "type": "string" },
                    "priority": { "type": "string", "enum": ["P1", "P2", "P3", "P4"] },
                    "on_contention": { "type": "string", "enum": ["fail", "hop", "preempt_lower"] }
                }
            }),
        ),
        tool(
            "capture",
            "Capture or rewind",
            "Request a bounded capture from the receiver currently tuned over freq_hz (t0 in the past rewinds the edge ring buffer, clamped \
             to valid tune epochs). Artifacts arrive asynchronously as kind=capture observations (poll query_take with the returned \
             capture_id / reflex_bundle_id). triage=true returns an inline spectrogram image built from stored PSD tiles plus RF features.",
            false,
            false,
            json!({
                "type": "object",
                "required": ["freq_hz"],
                "properties": {
                    "freq_hz": { "type": "integer" },
                    "bw_hz": { "type": "integer", "default": 25000 },
                    "receiver_id": { "type": "string" },
                    "t0": time.clone(),
                    "t1": time.clone(),
                    "seconds_ago": { "type": "integer", "description": "alternative to t0: start this many seconds before now" },
                    "duration_secs": { "type": "integer", "default": 30, "maximum": MAX_CAPTURE_SECS },
                    "include_iq": { "type": "boolean", "default": false },
                    "include_spectrogram": { "type": "boolean", "default": true },
                    "triage": { "type": "boolean", "default": false },
                    "reflex_bundle_id": { "type": "string", "format": "uuid" }
                }
            }),
        ),
        tool(
            "query_take",
            "Query full take",
            "Search the full-take archive by band, time window, frequency range, full-text transcript search (q), kind \
             (voice, adsb_anomaly, capture, packet, gap), callsign or reflex_bundle_id. Trusted metadata and evidence URLs are returned \
             separately from untrusted_rf_content envelopes, which hold attacker-controllable over-the-air text. view=sightings returns \
             growing stateful sessions instead (kind: flight, conversation, telemetry, triage, episode; status: active|closed); \
             sighting_id returns one sighting with its member observations, track points and child sightings.",
            true,
            false,
            json!({
                "type": "object",
                "properties": {
                    "band": { "type": "string" },
                    "from": time.clone(),
                    "to": time,
                    "since_minutes": { "type": "integer", "default": 1440 },
                    "q": { "type": "string" },
                    "kind": { "type": "string" },
                    "callsign": { "type": "string" },
                    "receiver_id": { "type": "string", "description": "filter to a specific receiver_id (e.g. phx-v4-01)" },
                    "reflex_bundle_id": { "type": "string", "format": "uuid" },
                    "freq_min_hz": { "type": "integer" },
                    "freq_max_hz": { "type": "integer" },
                    "limit": { "type": "integer", "default": 50, "maximum": MAX_TAKE_LIMIT },
                    "view": {
                        "type": "string",
                        "enum": ["raw", "sightings", "baseline_diff"],
                        "default": "raw",
                        "description": "raw returns atomic observations; sightings returns growing stateful sessions; baseline_diff compares recent occupancy against historical baseline to surface new or elevated emitters"
                    },
                    "recent_minutes": { "type": "integer", "default": 15, "description": "view=baseline_diff only: recent window minutes" },
                    "baseline_hours": { "type": "integer", "default": 24, "description": "view=baseline_diff only: historical baseline lookback hours" },
                    "status": { "type": "string", "enum": ["active", "closed"], "description": "view=sightings only: effective status filter" },
                    "sighting_id": {
                        "type": "string",
                        "format": "uuid",
                        "description": "fetch full polymorphic detail for one sighting (track points, conversation turns, child sightings, captures)"
                    }
                }
            }),
        ),
        tool(
            "record_judgment",
            "Record identity judgment",
            "Record an auditable identity judgment linking observations to an emitter (existing emitter_id or new_emitter). \
             Observations are never modified; judgments are separate, attributed claims with origin, confidence and rationale.",
            false,
            false,
            json!({
                "type": "object",
                "required": ["observation_ids", "confidence", "rationale"],
                "properties": {
                    "observation_ids": { "type": "array", "items": { "type": "string", "format": "uuid" }, "minItems": 1, "maxItems": 100 },
                    "emitter_id": { "type": "string", "format": "uuid" },
                    "new_emitter": {
                        "type": "object",
                        "required": ["name", "kind"],
                        "properties": {
                            "name": { "type": "string" },
                            "kind": { "type": "string" },
                            "site_tag": { "type": "string" },
                            "notes": { "type": "string" }
                        }
                    },
                    "origin": { "type": "string", "enum": ["human", "rule", "model"], "default": "model" },
                    "confidence": { "type": "number", "minimum": 0, "maximum": 1 },
                    "rationale": { "type": "string" }
                }
            }),
        ),
        tool(
            "register_trigger",
            "Register trigger",
            "Bind a deterministic trigger (adsb_orbit, emergency_squawk, callsign_match, keyword) to a server-allowlisted webhook_target ID. \
             Raw URLs and unknown target IDs are rejected: SPARKS only delivers HMAC-signed webhooks to targets configured by the operator.",
            false,
            false,
            json!({
                "type": "object",
                "required": ["name", "kind", "webhook_target"],
                "properties": {
                    "name": { "type": "string" },
                    "kind": { "type": "string", "enum": ["adsb_orbit", "emergency_squawk", "callsign_match", "keyword"] },
                    "filter": {
                        "type": "object",
                        "description": "adsb_orbit: {icao_hex?, min_turns?, max_alt_ft?}; emergency_squawk: {squawks?}; callsign_match: {callsigns}; keyword: {keywords, band?}"
                    },
                    "webhook_target": { "type": "string", "description": "allowlisted target ID, e.g. grok-bot; never a URL" },
                    "reflex_capture": { "type": "boolean", "default": false },
                    "enabled": { "type": "boolean", "default": true }
                }
            }),
        ),
    ]
}

fn args_str<'a>(args: &'a Value, key: &str) -> Option<&'a str> {
    args.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn args_bool(args: &Value, key: &str, default: bool) -> bool {
    args.get(key).and_then(Value::as_bool).unwrap_or(default)
}

fn args_i64(args: &Value, key: &str) -> Option<i64> {
    args.get(key)
        .and_then(|v| v.as_i64().or_else(|| v.as_f64().map(|f| f as i64)))
}

fn args_uuid(args: &Value, key: &str) -> Result<Option<Uuid>, ToolError> {
    args_str(args, key)
        .map(|s| Uuid::parse_str(s).map_err(|_| invalid(format!("{key} must be a UUID"))))
        .transpose()
}

fn args_time(args: &Value, key: &str) -> Result<Option<DateTime<Utc>>, ToolError> {
    args_str(args, key)
        .map(|s| {
            if s.eq_ignore_ascii_case("now") {
                return Ok(Utc::now());
            }
            DateTime::parse_from_rfc3339(s)
                .map(|d| d.with_timezone(&Utc))
                .map_err(|_| invalid(format!("{key} must be an RFC 3339 timestamp")))
        })
        .transpose()
}

fn parse_priority(args: &Value) -> Result<Option<Priority>, ToolError> {
    args.get("priority")
        .filter(|v| !v.is_null())
        .map(|v| {
            serde_json::from_value::<Priority>(v.clone())
                .map_err(|_| invalid("priority must be one of P1|P2|P3|P4"))
        })
        .transpose()
}

fn parse_policy(args: &Value) -> Result<Option<ContentionPolicy>, ToolError> {
    args.get("on_contention")
        .filter(|v| !v.is_null())
        .map(|v| {
            serde_json::from_value::<ContentionPolicy>(v.clone())
                .map_err(|_| invalid("on_contention must be one of fail|hop|preempt_lower"))
        })
        .transpose()
}

fn check_freq(freq: i64) -> Result<u64, ToolError> {
    if (100_000..=6_000_000_000).contains(&freq) {
        Ok(freq as u64)
    } else {
        Err(invalid(format!("freq_hz {freq} outside 100 kHz..6 GHz")))
    }
}

const MAX_UNCOVERED_UNCOALESCED: usize = 20;
const MAX_MCP_TRACK_POINTS: usize = 60;

fn coalesce_uncovered_targets(
    targets: &[crate::scheduler::UncoveredTarget],
) -> Vec<crate::scheduler::UncoveredTarget> {
    if targets.len() <= MAX_UNCOVERED_UNCOALESCED {
        return targets.to_vec();
    }
    let mut out: Vec<crate::scheduler::UncoveredTarget> = Vec::new();
    let mut i = 0;
    while i < targets.len() {
        let start = &targets[i];
        let mut lo = start.freq_hz.saturating_sub(u64::from(start.bw_hz) / 2);
        let mut hi = start.freq_hz.saturating_add(u64::from(start.bw_hz) / 2);
        let mut count = 1usize;
        let mut j = i + 1;
        while j < targets.len() && targets[j].reason == start.reason {
            let next_lo = targets[j]
                .freq_hz
                .saturating_sub(u64::from(targets[j].bw_hz) / 2);
            let next_hi = targets[j]
                .freq_hz
                .saturating_add(u64::from(targets[j].bw_hz) / 2);
            // Merge strictly contiguous or overlapping targets with no uncovered gaps.
            if next_lo <= hi {
                lo = lo.min(next_lo);
                hi = hi.max(next_hi);
                count += 1;
                j += 1;
            } else {
                break;
            }
        }
        if count == 1 {
            out.push(start.clone());
        } else {
            let span = hi.saturating_sub(lo);
            let center = lo + span / 2;
            out.push(crate::scheduler::UncoveredTarget {
                label: format!(
                    "{:.3}-{:.3} MHz ({count} targets)",
                    lo as f64 / 1e6,
                    hi as f64 / 1e6
                ),
                freq_hz: center,
                bw_hz: span.min(u64::from(u32::MAX)) as u32,
                reason: start.reason.clone(),
            });
        }
        i = j;
    }
    out
}

fn compact_report(report: &crate::scheduler::CoverageReport) -> crate::scheduler::CoverageReport {
    let mut r = report.clone();
    r.uncovered_targets = coalesce_uncovered_targets(&report.uncovered_targets);
    r
}

fn plan_json(plan: &crate::scheduler::CoveragePlan) -> Value {
    let mut compact = plan.clone();
    compact.report = compact_report(&plan.report);
    serde_json::to_value(compact).unwrap_or(Value::Null)
}

fn downsample_track_points<T>(points: Vec<T>, max_points: usize) -> (Vec<T>, usize) {
    let total = points.len();
    if max_points < 2 || total <= max_points {
        return (points, total);
    }
    let mut keep = vec![false; total];
    for k in 0..max_points {
        let idx = (k * (total - 1)) / (max_points - 1);
        keep[idx] = true;
    }
    let sampled = points
        .into_iter()
        .enumerate()
        .filter_map(|(i, p)| keep[i].then_some(p))
        .collect();
    (sampled, total)
}

pub async fn handle_rpc(state: &AppState, req: RpcRequest) -> Option<Value> {
    let is_notification = req.id.is_none();
    if req.jsonrpc != "2.0" {
        return (!is_notification)
            .then(|| failure(req.id, &RpcError::new(-32600, "jsonrpc must be \"2.0\"")));
    }
    let result = match req.method.as_str() {
        "initialize" => Ok(initialize(&req.params)),
        "notifications/initialized" | "notifications/cancelled" => return None,
        m if m.starts_with("notifications/") => return None,
        "ping" => Ok(json!({})),
        "tools/list" => Ok(json!({ "tools": tool_definitions() })),
        "tools/call" => call_tool(state, &req.params).await,
        "resources/list" => Ok(resources_list()),
        "resources/templates/list" => Ok(json!({ "resourceTemplates": [] })),
        "resources/read" => resources_read(state, &req.params).await,
        other => Err(RpcError::new(-32601, format!("method not found: {other}"))),
    };
    if is_notification {
        return None;
    }
    Some(match result {
        Ok(v) => success(req.id, v),
        Err(e) => failure(req.id, &e),
    })
}

fn initialize(params: &Value) -> Value {
    let requested = params
        .get("protocolVersion")
        .and_then(Value::as_str)
        .unwrap_or(PROTOCOL_VERSION);
    let version = SUPPORTED_VERSIONS
        .iter()
        .find(|v| **v == requested)
        .copied()
        .unwrap_or(PROTOCOL_VERSION);
    json!({
        "protocolVersion": version,
        "capabilities": {
            "tools": { "listChanged": false },
            "resources": { "listChanged": false, "subscribe": false }
        },
        "serverInfo": { "name": "sparks-core", "title": "SPARKS", "version": env!("CARGO_PKG_VERSION") },
        "instructions": format!(
            "SPARKS is a passive RX-only SDR fleet. Declare intent with create_watch (use dry_run first), query evidence with \
             query_take, and register_trigger only with allowlisted webhook_target IDs. {UNTRUSTED_NOTICE}"
        ),
    })
}

fn resources_list() -> Value {
    let r = |uri: &str, name: &str, desc: &str| json!({ "uri": uri, "name": name, "description": desc, "mimeType": "application/json" });
    json!({ "resources": [
        r("sparks://fleet", "fleet", "Receivers, nodes and live allocation state"),
        r("sparks://watches", "watches", "Watches with coverage plans"),
        r("sparks://directory", "directory", "RF directory profiles and channels"),
        r("sparks://triggers", "triggers", "Registered triggers and allowlisted webhook target IDs"),
    ] })
}

async fn resources_read(state: &AppState, params: &Value) -> Result<Value, RpcError> {
    let uri = params
        .get("uri")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let internal = |e: StorageError| RpcError::new(-32603, e.to_string());
    let body = match uri {
        "sparks://fleet" => {
            let (nodes, receivers) = state.fleet.snapshot();
            json!({ "nodes": nodes, "receivers": receivers })
        }
        "sparks://watches" => json!({ "watches": state.fleet.watches() }),
        "sparks://directory" => {
            json!({ "profiles": state.storage.directory_list().await.map_err(internal)? })
        }
        "sparks://triggers" => json!({
            "triggers": state.storage.list_triggers(false).await.map_err(internal)?,
            "webhook_targets": state.webhooks.target_ids(),
        }),
        _ => return Err(RpcError::new(-32002, format!("resource not found: {uri}"))),
    };
    Ok(
        json!({ "contents": [{ "uri": uri, "mimeType": "application/json", "text": body.to_string() }] }),
    )
}

async fn call_tool(state: &AppState, params: &Value) -> Result<Value, RpcError> {
    let name = params
        .get("name")
        .and_then(Value::as_str)
        .ok_or_else(|| RpcError::new(-32602, "tools/call requires params.name"))?;
    let empty = json!({});
    let args = params
        .get("arguments")
        .filter(|a| a.is_object())
        .unwrap_or(&empty);
    let summary = summarize_tool_args(args);
    let result = match name {
        "list_receivers" => list_receivers(state, args).await,
        "manage_directory" => manage_directory(state, args).await,
        "create_watch" => create_watch(state, args).await,
        "manage_watch" => manage_watch(state, args).await,
        "capture" => capture(state, args).await,
        "query_take" => query_take(state, args).await,
        "record_judgment" => record_judgment(state, args).await,
        "register_trigger" => register_trigger(state, args).await,
        other => {
            state
                .record_mcp_audit(other, &summary, false, "unknown_tool")
                .await;
            return Err(RpcError::new(-32602, format!("unknown tool: {other}")));
        }
    };
    Ok(match result {
        Ok(out) => {
            state.record_mcp_audit(name, &summary, true, "ok").await;
            let mut content = vec![
                json!({ "type": "text", "text": serde_json::to_string_pretty(&out.structured).unwrap_or_default() }),
            ];
            for (data, mime) in out.images {
                content.push(json!({ "type": "image", "data": data, "mimeType": mime }));
            }
            json!({ "content": content, "structuredContent": out.structured, "isError": false })
        }
        Err(ToolError::Invalid(msg)) => {
            state
                .record_mcp_audit(name, &summary, false, "invalid_argument")
                .await;
            json!({ "content": [{ "type": "text", "text": msg }], "isError": true })
        }
        Err(ToolError::Internal(msg)) => {
            state
                .record_mcp_audit(name, &summary, false, "internal_error")
                .await;
            json!({ "content": [{ "type": "text", "text": msg }], "isError": true })
        }
    })
}

fn summarize_tool_args(args: &Value) -> String {
    const PRIORITY_KEYS: &[&str] = &[
        "action",
        "name",
        "view",
        "band",
        "receiver_id",
        "freq_hz",
        "webhook_target",
        "watch_id",
        "sighting_id",
        "dry_run",
        "kind",
    ];
    let Some(obj) = args.as_object() else {
        return String::new();
    };
    let render = |v: &Value| match v {
        Value::String(s) => s.chars().take(40).collect(),
        Value::Number(n) => n.to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Array(a) => format!("[{}]", a.len()),
        Value::Object(_) => "{...}".into(),
        Value::Null => "null".into(),
    };
    let mut parts = Vec::new();
    for &k in PRIORITY_KEYS {
        if let Some(v) = obj.get(k) {
            parts.push(format!("{k}={}", render(v)));
            if parts.len() >= 4 {
                return parts.join(" · ");
            }
        }
    }
    for (k, v) in obj {
        if !PRIORITY_KEYS.contains(&k.as_str()) {
            parts.push(format!("{k}={}", render(v)));
            if parts.len() >= 4 {
                break;
            }
        }
    }
    parts.join(" · ")
}

async fn list_receivers(state: &AppState, args: &Value) -> ToolResult {
    let include_offline = args_bool(args, "include_offline", true);
    let (nodes, mut receivers) = state.fleet.snapshot();
    if !include_offline {
        receivers.retain(|r| r.connected);
    }
    let watches: Vec<Value> = state
        .fleet
        .watches()
        .into_iter()
        .map(|w| {
            json!({
                "watch_id": w.watch.id,
                "name": w.watch.name,
                "kind": w.watch.spec.kind,
                "priority": w.watch.priority,
                "status": w.watch.status,
                "plan_status": w.plan.status,
                "coverage": w.plan.report,
            })
        })
        .collect();
    let alarms: Vec<&str> = receivers
        .iter()
        .filter(|r| r.clip_alarm)
        .map(|r| r.receiver_id.as_str())
        .collect();
    Ok(ToolOutput::json(json!({
        "nodes": nodes,
        "receivers": receivers,
        "watches": watches,
        "adc_clip_alarms": alarms,
        "blocked_bands": state.fleet.band_policy().blocked_bands,
    })))
}

async fn manage_directory(state: &AppState, args: &Value) -> ToolResult {
    let action = args_str(args, "action").ok_or_else(|| invalid("action is required"))?;
    match action {
        "search" => {
            let profiles = state
                .storage
                .directory_search(
                    args_str(args, "query"),
                    args_str(args, "site_tag"),
                    args_i64(args, "freq_hz"),
                    100,
                )
                .await?;
            Ok(ToolOutput::json(
                json!({ "count": profiles.len(), "profiles": profiles }),
            ))
        }
        "get" => {
            let name = args_str(args, "name").ok_or_else(|| invalid("name is required"))?;
            let profile = state
                .storage
                .directory_get(name)
                .await?
                .ok_or_else(|| invalid(format!("profile '{name}' not found")))?;
            Ok(ToolOutput::json(json!({ "profile": profile })))
        }
        "upsert" => {
            let input: DirectoryProfileInput =
                serde_json::from_value(args.get("profile").cloned().unwrap_or(Value::Null))
                    .map_err(|e| invalid(format!("profile: {e}")))?;
            let by = args_str(args, "updated_by").unwrap_or("mcp-agent");
            if by.len() > 64 {
                return Err(invalid("updated_by must be <= 64 bytes"));
            }
            let profile = state.storage.directory_upsert(&input, by).await?;
            Ok(ToolOutput::json(json!({ "profile": profile })))
        }
        "delete" => {
            let name = args_str(args, "name").ok_or_else(|| invalid("name is required"))?;
            let deleted = state.storage.directory_delete(name).await?;
            Ok(ToolOutput::json(
                json!({ "name": name, "deleted": deleted }),
            ))
        }
        other => Err(invalid(format!(
            "unknown action '{other}' (search|get|upsert|delete)"
        ))),
    }
}

async fn resolve_targets(
    state: &AppState,
    kind: WatchKind,
    args: &Value,
) -> Result<(Vec<Target>, Option<String>, Option<String>, Option<String>), ToolError> {
    match kind {
        WatchKind::Pinned => {
            let raw = args
                .get("targets")
                .and_then(Value::as_array)
                .ok_or_else(|| invalid("pinned watches need targets[]"))?;
            if raw.is_empty() || raw.len() > 128 {
                return Err(invalid("targets must hold 1..128 entries"));
            }
            let mut targets = Vec::with_capacity(raw.len());
            for t in raw {
                let freq = check_freq(
                    args_i64(t, "freq_hz").ok_or_else(|| invalid("target.freq_hz is required"))?,
                )?;
                let band = band_for_freq(freq);
                let mode = match args_str(t, "mode") {
                    Some(m) => {
                        TapMode::parse(m).ok_or_else(|| invalid(format!("unknown mode '{m}'")))?
                    }
                    None => band.map_or(TapMode::Nfm, |b| b.mode),
                };
                let bw = args_i64(t, "bw_hz").unwrap_or_else(|| {
                    i64::from(band.map_or(25_000, |b| b.channel_bw_hz.min(250_000)))
                });
                if !(1..=10_000_000).contains(&bw) {
                    return Err(invalid("target.bw_hz must be within 1 Hz..10 MHz"));
                }
                targets.push(Target {
                    label: args_str(t, "label")
                        .map(str::to_string)
                        .unwrap_or_else(|| format!("{:.4} MHz", freq as f64 / 1e6)),
                    freq_hz: freq,
                    bw_hz: bw as u32,
                    mode,
                    dynamic_energy: false,
                });
            }
            let band = args_str(args, "band")
                .map(|b| named_band(b).map_or(b.to_string(), |nb| nb.tag.to_string()))
                .or_else(|| band_for_freq(targets[0].freq_hz).map(|b| b.tag.to_string()));
            Ok((
                targets,
                band,
                None,
                args_str(args, "site_tag").map(String::from),
            ))
        }
        WatchKind::Profile => {
            let name =
                args_str(args, "profile").ok_or_else(|| invalid("profile watches need profile"))?;
            let profile = state
                .storage
                .directory_get(name)
                .await?
                .ok_or_else(|| invalid(format!("profile '{name}' not found")))?;
            if profile.channels.is_empty() {
                return Err(invalid(format!("profile '{name}' has no channels")));
            }
            let targets: Vec<Target> = profile
                .channels
                .iter()
                .map(|c| Target {
                    label: if c.label.is_empty() {
                        format!("{:.4} MHz", c.freq_hz as f64 / 1e6)
                    } else {
                        c.label.clone()
                    },
                    freq_hz: c.freq_hz as u64,
                    bw_hz: c.bw_hz as u32,
                    mode: TapMode::parse(&c.mode).unwrap_or(TapMode::Nfm),
                    dynamic_energy: false,
                })
                .collect();
            let band = named_band(name)
                .map(|b| b.tag.to_string())
                .or_else(|| band_for_freq(targets[0].freq_hz).map(|b| b.tag.to_string()));
            let site = args_str(args, "site_tag")
                .map(String::from)
                .or(profile.site_tag.clone());
            Ok((targets, band, Some(name.to_string()), site))
        }
        WatchKind::BandWatch | WatchKind::Survey => {
            let site = args_str(args, "site_tag").map(String::from);
            if let (Some(start), Some(end)) = (args_i64(args, "start_hz"), args_i64(args, "end_hz"))
            {
                let (start, end) = (check_freq(start)?, check_freq(end)?);
                if end <= start || end - start > 100_000_000 {
                    return Err(invalid(
                        "custom span needs start_hz < end_hz and at most 100 MHz",
                    ));
                }
                let nb = band_for_freq((start + end) / 2);
                let mode = nb.map_or(TapMode::Nfm, |b| b.mode);
                let tag = args_str(args, "band")
                    .map(|b| named_band(b).map_or(b.to_string(), |nb| nb.tag.to_string()))
                    .or_else(|| nb.map(|b| b.tag.to_string()));
                return Ok((span_targets("span", start, end, mode), tag, None, site));
            }
            let name = args_str(args, "band").ok_or_else(|| {
                invalid("band_watch/survey need band (e.g. ham:2m) or start_hz+end_hz")
            })?;
            let nb = named_band(name).ok_or_else(|| {
                invalid(format!(
                    "unknown band '{name}'; known: {}",
                    crate::scheduler::NAMED_BANDS
                        .iter()
                        .map(|b| b.name)
                        .collect::<Vec<_>>()
                        .join(", ")
                ))
            })?;
            Ok((
                span_targets(nb.name, nb.start_hz, nb.end_hz, nb.mode),
                Some(nb.tag.to_string()),
                None,
                site,
            ))
        }
    }
}

async fn create_watch(state: &AppState, args: &Value) -> ToolResult {
    let name = args_str(args, "name").ok_or_else(|| invalid("name is required"))?;
    if name.len() > 128 {
        return Err(invalid("name must be <= 128 bytes"));
    }
    let kind: WatchKind = serde_json::from_value(args.get("kind").cloned().unwrap_or(Value::Null))
        .map_err(|_| invalid("kind must be one of pinned|profile|band_watch|survey"))?;
    let priority = parse_priority(args)?.unwrap_or(if kind == WatchKind::Survey {
        Priority::P1
    } else {
        Priority::P2
    });
    let on_contention = parse_policy(args)?.unwrap_or_default();
    let dry_run = args_bool(args, "dry_run", false);
    let _watch_guard = if dry_run {
        None
    } else {
        Some(state.watch_lock.lock().await)
    };
    let (targets, band, profile, site_tag) = resolve_targets(state, kind, args).await?;
    let watch = Watch {
        id: sparks_proto::new_uuid_v7(),
        name: name.to_string(),
        priority,
        status: WatchStatus::Active,
        spec: WatchSpec {
            kind,
            band,
            profile,
            site_tag,
            targets,
            on_contention,
        },
        created_at: Utc::now(),
    };
    let plan = state.fleet.plan_watch(&watch);
    if dry_run {
        return Ok(ToolOutput::json(json!({
            "dry_run": true,
            "status": plan.status,
            "targets": watch.spec.targets.len(),
            "band": watch.spec.band,
            "plan": plan_json(&plan),
        })));
    }
    match plan.status {
        PlanStatus::Contention => {
            return Ok(ToolOutput::json(json!({
                "status": "contention",
                "created": false,
                "contention": plan.contention,
                "coverage": compact_report(&plan.report),
                "hint": "retry with on_contention=hop or preempt_lower, a higher priority, or fewer targets",
            })));
        }
        PlanStatus::Unsatisfiable => {
            return Ok(ToolOutput::json(json!({
                "status": "unsatisfiable",
                "created": false,
                "coverage": compact_report(&plan.report),
            })));
        }
        PlanStatus::Ok | PlanStatus::Degraded => {}
    }
    state
        .storage
        .insert_watch(&watch_to_record(&watch, &plan))
        .await?;
    let victims: Vec<Uuid> = plan
        .windows
        .iter()
        .filter_map(|w| w.preempts_watch_id)
        .collect();
    let outbound = state.fleet.activate_watch(watch.clone(), plan);
    dispatch(outbound).await;
    state.persist_watch_plan(watch.id).await;
    for v in victims {
        state.persist_watch_plan(v).await;
    }
    state.notify_fleet_changed("watch_created");
    let current = state
        .fleet
        .watch(watch.id)
        .map(|w| w.plan)
        .unwrap_or_else(|| crate::scheduler::CoveragePlan::empty(PlanStatus::Degraded));
    Ok(ToolOutput::json(json!({
        "created": true,
        "watch_id": watch.id,
        "status": current.status,
        "coverage": compact_report(&current.report),
        "windows": current.windows,
        "contention": current.contention,
        "dashboard_url": dashboard_url(&state.config.public_url, "take", &TakeQuery { band: watch.spec.band.clone(), ..Default::default() }),
    })))
}

async fn load_watch(
    state: &AppState,
    id: Uuid,
) -> Result<(Watch, Option<crate::scheduler::CoveragePlan>), ToolError> {
    if let Some(ws) = state.fleet.watch(id) {
        return Ok((ws.watch, Some(ws.plan)));
    }
    let rec = state
        .storage
        .get_watch(id)
        .await?
        .ok_or_else(|| invalid(format!("watch {id} not found")))?;
    let watch = crate::state::record_to_watch(&rec)
        .ok_or_else(|| ToolError::Internal("stored watch spec is unreadable".into()))?;
    Ok((watch, None))
}

async fn manage_watch(state: &AppState, args: &Value) -> ToolResult {
    let action = args_str(args, "action").ok_or_else(|| invalid("action is required"))?;
    let id = args_uuid(args, "watch_id")?.ok_or_else(|| invalid("watch_id is required"))?;
    let _watch_guard = if action == "inspect" {
        None
    } else {
        Some(state.watch_lock.lock().await)
    };
    let (mut watch, plan) = load_watch(state, id).await?;
    let receivers = |state: &AppState| {
        let (_, receivers) = state.fleet.snapshot();
        receivers
            .into_iter()
            .filter(|r| {
                r.assignment.as_ref().is_some_and(|a| a.watch_id == id)
                    || r.cover.as_ref().is_some_and(|c| c.watch_id == id)
            })
            .collect::<Vec<_>>()
    };
    match action {
        "inspect" => {
            return Ok(ToolOutput::json(json!({
                "watch": watch,
                "plan": plan.map(|p| plan_json(&p)),
                "receivers": receivers(state),
            })));
        }
        "pause" | "stop" => {
            if watch.status == WatchStatus::Stopped {
                return Err(invalid("watch is already stopped"));
            }
            let status = if action == "pause" {
                WatchStatus::Paused
            } else {
                WatchStatus::Stopped
            };
            watch.status = status;
            state
                .storage
                .update_watch(&watch_to_record(
                    &watch,
                    &crate::scheduler::CoveragePlan::empty(PlanStatus::Degraded),
                ))
                .await?;
            dispatch(state.fleet.deactivate_watch(id, status)).await;
        }
        "resume" => {
            if watch.status != WatchStatus::Paused {
                return Err(invalid("only paused watches can be resumed"));
            }
            watch.status = WatchStatus::Active;
            let plan = state.fleet.plan_watch(&watch);
            state
                .storage
                .update_watch(&watch_to_record(&watch, &plan))
                .await?;
            dispatch(state.fleet.activate_watch(watch.clone(), plan)).await;
            state.persist_watch_plan(id).await;
        }
        "update" => {
            if watch.status == WatchStatus::Stopped {
                return Err(invalid("stopped watches cannot be updated"));
            }
            if let Some(name) = args_str(args, "name") {
                watch.name = name.to_string();
            }
            if let Some(p) = parse_priority(args)? {
                watch.priority = p;
            }
            if let Some(p) = parse_policy(args)? {
                watch.spec.on_contention = p;
            }
            if watch.status == WatchStatus::Active {
                let (plan, outbound) = state.fleet.update_watch(watch.clone());
                state
                    .storage
                    .update_watch(&watch_to_record(&watch, &plan))
                    .await?;
                dispatch(outbound).await;
            } else {
                state
                    .storage
                    .update_watch(&watch_to_record(
                        &watch,
                        &plan.unwrap_or_else(|| {
                            crate::scheduler::CoveragePlan::empty(PlanStatus::Degraded)
                        }),
                    ))
                    .await?;
                state.fleet.restore_watch(watch.clone());
            }
        }
        other => {
            return Err(invalid(format!(
                "unknown action '{other}' (inspect|pause|resume|stop|update)"
            )));
        }
    }
    let current = state.fleet.watch(id);
    if action != "inspect" {
        state.notify_fleet_changed(format!("watch_{action}"));
    }
    Ok(ToolOutput::json(json!({
        "watch_id": id,
        "action": action,
        "status": current.as_ref().map(|w| w.watch.status).unwrap_or(watch.status),
        "plan": current.map(|w| plan_json(&w.plan)),
        "receivers": receivers(state),
    })))
}

async fn capture(state: &AppState, args: &Value) -> ToolResult {
    let freq =
        check_freq(args_i64(args, "freq_hz").ok_or_else(|| invalid("freq_hz is required"))?)?;
    let bw = args_i64(args, "bw_hz")
        .unwrap_or(25_000)
        .clamp(1_000, 3_200_000) as u32;
    let now = Utc::now();
    let duration = args_i64(args, "duration_secs")
        .unwrap_or(30)
        .clamp(1, MAX_CAPTURE_SECS);
    let t0 = match (args_time(args, "t0")?, args_i64(args, "seconds_ago")) {
        (Some(t), _) => t,
        (None, Some(s)) => now - Duration::seconds(s.clamp(0, 3_600)),
        (None, None) => now - Duration::seconds(duration),
    };
    let t1 = args_time(args, "t1")?
        .unwrap_or(t0 + Duration::seconds(duration))
        .min(t0 + Duration::seconds(MAX_CAPTURE_SECS));
    if t1 <= t0 {
        return Err(invalid("t1 must be after t0"));
    }
    let bundle = args_uuid(args, "reflex_bundle_id")?;
    let band = band_for_freq(freq)
        .map(|b| b.tag.to_string())
        .unwrap_or_default();
    let capture_id = sparks_proto::new_uuid_v7();
    let req = pb::CaptureRequest {
        capture_id: capture_id.to_string(),
        receiver_id: args_str(args, "receiver_id")
            .unwrap_or_default()
            .to_string(),
        freq_hz: freq,
        bw_hz: bw,
        t0_unix_ms: t0.timestamp_millis(),
        t1_unix_ms: t1.timestamp_millis(),
        include_iq: args_bool(args, "include_iq", false),
        include_spectrogram: args_bool(args, "include_spectrogram", true),
        reflex_bundle_id: bundle.map(|b| b.to_string()).unwrap_or_default(),
    };
    let (status, receiver_id) = match state.fleet.request_capture(req, &band) {
        Some((record, outbound)) => {
            dispatch(vec![outbound]).await;
            ("requested", Some(record.receiver_id))
        }
        None => ("no_live_receiver", None),
    };
    let mut out = json!({
        "capture_id": capture_id,
        "status": status,
        "receiver_id": receiver_id,
        "freq_hz": freq,
        "bw_hz": bw,
        "t0": rfc3339(t0),
        "t1": rfc3339(t1),
        "rewind": t0 < now,
        "poll": { "tool": "query_take", "arguments": { "kind": "capture", "since_minutes": 30 } },
    });
    if status == "no_live_receiver" {
        out["note"] = json!(
            "no connected receiver is tuned over freq_hz; create a watch covering it first, or rely on stored spectrum below"
        );
    }
    let mut images = Vec::new();
    if args_bool(args, "triage", false) {
        let half = i64::from(bw).max(25_000) * 4;
        let (lo, hi) = (freq as i64 - half, freq as i64 + half);
        let from = t1 - Duration::minutes(30);
        let tiles = state
            .storage
            .heatmap(None, from, t1 + Duration::seconds(1), Some((lo, hi)), 2_000)
            .await?;
        let all_tiles: Vec<_> = tiles
            .into_iter()
            .filter(|t| {
                let (a, b) = t.span_hz();
                a < hi && b > lo
            })
            .collect();
        let tiles: Vec<_> = match receiver_id.as_deref() {
            Some(rid) if all_tiles.iter().any(|t| t.receiver_id == rid) => all_tiles
                .into_iter()
                .filter(|t| t.receiver_id == rid)
                .collect(),
            _ => all_tiles,
        };
        let features = spectrogram::features(&tiles, freq, bw);
        let png = spectrogram::render_png(&tiles, lo, hi)
            .map_err(|e| ToolError::Internal(e.to_string()))?;
        out["triage"] = json!({
            "features": features,
            "spectrogram": { "span_hz": [lo, hi], "from": rfc3339(from), "to": rfc3339(t1), "rows": tiles.len(), "mime_type": "image/png" },
        });
        images.push((
            base64::engine::general_purpose::STANDARD.encode(png),
            "image/png",
        ));
        let features_val = serde_json::to_value(&features).unwrap_or(Value::Null);
        let sighting_id = state
            .storage
            .record_triage_sighting_coarse(
                capture_id,
                now,
                &band,
                freq as i64,
                receiver_id.as_deref(),
                None,
                bundle,
                &features_val,
            )
            .await?;
        out["triage"]["sighting_id"] = json!(sighting_id);
    }
    Ok(ToolOutput {
        structured: out,
        images,
    })
}

pub fn take_query_from_args(args: &Value) -> Result<TakeQuery, ToolError> {
    let bundle = args_uuid(args, "reflex_bundle_id")?;
    let to = args_time(args, "to")?;
    let from = match args_time(args, "from")? {
        Some(f) => Some(f),
        None if bundle.is_some() => None,
        None => {
            let minutes = args_i64(args, "since_minutes")
                .unwrap_or(1_440)
                .clamp(1, 60 * 24 * 90);
            Some(to.unwrap_or_else(Utc::now) - Duration::minutes(minutes))
        }
    };
    Ok(TakeQuery {
        band: args_str(args, "band").map(String::from),
        from,
        to,
        q: args_str(args, "q").map(String::from),
        kind: args_str(args, "kind").map(String::from),
        callsign: args_str(args, "callsign").map(String::from),
        receiver_id: args_str(args, "receiver_id").map(String::from),
        reflex_bundle_id: bundle,
        watch_id: None,
        freq_min_hz: args_i64(args, "freq_min_hz"),
        freq_max_hz: args_i64(args, "freq_max_hz"),
        limit: Some(
            args_i64(args, "limit")
                .unwrap_or(50)
                .clamp(1, MAX_TAKE_LIMIT),
        ),
    })
}

pub fn sighting_query_from_args(args: &Value) -> Result<SightingQuery, ToolError> {
    let bundle = args_uuid(args, "reflex_bundle_id")?;
    let to = args_time(args, "to")?;
    let from = match args_time(args, "from")? {
        Some(f) => Some(f),
        None if bundle.is_some() => None,
        None => {
            let minutes = args_i64(args, "since_minutes")
                .unwrap_or(1_440)
                .clamp(1, 60 * 24 * 90);
            Some(to.unwrap_or_else(Utc::now) - Duration::minutes(minutes))
        }
    };
    let q = SightingQuery {
        kind: args_str(args, "kind").map(String::from),
        band: args_str(args, "band").map(String::from),
        status: args_str(args, "status").map(String::from),
        receiver_id: args_str(args, "receiver_id").map(String::from),
        q: args_str(args, "q").map(String::from),
        from,
        to,
        reflex_bundle_id: bundle,
        limit: Some(
            args_i64(args, "limit")
                .unwrap_or(50)
                .clamp(1, MAX_TAKE_LIMIT),
        ),
    };
    q.validate()?;
    Ok(q)
}

async fn query_sightings(state: &AppState, args: &Value) -> ToolResult {
    let now = Utc::now();
    if let Some(id) = args_uuid(args, "sighting_id")? {
        let detail = state
            .storage
            .get_sighting_detail(id)
            .await?
            .ok_or_else(|| invalid(format!("not found: sighting {id}")))?;
        let mut view = sighting_detail_view(detail, now, &state.config.public_url);
        let (sampled, total) = downsample_track_points(view.track_points, MAX_MCP_TRACK_POINTS);
        view.track_points = sampled;
        let mut body = json!({
            "untrusted_notice": UNTRUSTED_NOTICE,
            "sighting": view,
        });
        if total > MAX_MCP_TRACK_POINTS {
            body["track_points_total"] = json!(total);
        }
        return Ok(ToolOutput::json(body));
    }
    let q = sighting_query_from_args(args)?;
    let sightings: Vec<_> = state
        .storage
        .query_sightings(&q)
        .await?
        .into_iter()
        .map(|r| sighting_view(r, now))
        .collect();
    Ok(ToolOutput::json(json!({
        "view": "sightings",
        "untrusted_notice": UNTRUSTED_NOTICE,
        "count": sightings.len(),
        "filters": q,
        "sightings": sightings,
    })))
}

async fn query_take(state: &AppState, args: &Value) -> ToolResult {
    match args_str(args, "view") {
        None | Some("raw") if args_str(args, "sighting_id").is_none() => {}
        None | Some("raw") | Some("sightings") => return query_sightings(state, args).await,
        Some("baseline_diff") => return query_baseline_diff(state, args).await,
        Some(other) => {
            return Err(invalid(format!(
                "view '{other}' must be raw | sightings | baseline_diff"
            )));
        }
    }
    let q = take_query_from_args(args)?;
    let rows = state.storage.query_take(&q).await?;
    let ids: Vec<Uuid> = rows.iter().map(|r| r.id).collect();
    let mut judgments = state.storage.judgments_for(&ids).await?;
    let base = state.config.public_url.clone();
    let observations: Vec<_> = rows
        .into_iter()
        .map(|r| observation_view(r, &mut judgments, &base))
        .collect();
    Ok(ToolOutput::json(json!({
        "notice": UNTRUSTED_NOTICE,
        "count": observations.len(),
        "filters": q,
        "dashboard_url": dashboard_url(&state.config.public_url, "take", &q),
        "observations": observations,
    })))
}

async fn query_baseline_diff(state: &AppState, args: &Value) -> ToolResult {
    let now = Utc::now();
    let recent_minutes = args_i64(args, "recent_minutes")
        .unwrap_or(15)
        .clamp(1, 24 * 60);
    let baseline_hours = args_i64(args, "baseline_hours")
        .unwrap_or(24)
        .clamp(1, 24 * 14);
    let limit = args_i64(args, "limit").unwrap_or(25).clamp(1, 200) as usize;
    let band = args_str(args, "band");
    let recent_from = now - Duration::minutes(recent_minutes);
    let baseline_from = recent_from - Duration::hours(baseline_hours);
    let report = state
        .storage
        .baseline_diff(&crate::storage::BaselineDiffQuery {
            band,
            recent_from,
            recent_to: now,
            baseline_from,
            min_delta_occ_pct: 10.0,
            min_delta_db: 6.0,
            min_baseline_tiles: crate::spectrogram::DEFAULT_MIN_BASELINE_BIN_TILES,
            require_mature: true,
            limit,
        })
        .await?;
    let mut body = json!({
        "view": "baseline_diff",
        "band": band,
        "recent_from": recent_from,
        "recent_to": now,
        "baseline_from": baseline_from,
        "recent_tiles": report.recent_tiles,
        "baseline_tiles": report.baseline_tiles,
        "baseline_span_hours": report.baseline_span_hours,
        "baseline_mature": report.baseline_mature,
        "count": report.anomalies.len(),
        "anomalies": report.anomalies,
    });
    if let Some(note) = report.note {
        body["note"] = Value::String(note);
    }
    Ok(ToolOutput::json(body))
}

async fn record_judgment(state: &AppState, args: &Value) -> ToolResult {
    let mut ids: Vec<Uuid> = Vec::new();
    if let Some(arr) = args.get("observation_ids").and_then(Value::as_array) {
        for v in arr {
            let s = v
                .as_str()
                .ok_or_else(|| invalid("observation_ids must be UUID strings"))?;
            ids.push(Uuid::parse_str(s).map_err(|_| invalid(format!("'{s}' is not a UUID")))?);
        }
    }
    if let Some(id) = args_uuid(args, "observation_id")? {
        ids.push(id);
    }
    let emitter = match (args_uuid(args, "emitter_id")?, args.get("new_emitter")) {
        (Some(emitter_id), None) => EmitterRef::Existing { emitter_id },
        (None, Some(v)) => {
            let ne: EmitterRef = serde_json::from_value(v.clone())
                .map_err(|e| invalid(format!("new_emitter: {e}")))?;
            match ne {
                EmitterRef::New { .. } => ne,
                EmitterRef::Existing { .. } => {
                    return Err(invalid("new_emitter needs name and kind"));
                }
            }
        }
        _ => return Err(invalid("provide exactly one of emitter_id or new_emitter")),
    };
    let input = JudgmentInput {
        observation_ids: ids,
        emitter,
        origin: args_str(args, "origin").unwrap_or("model").to_string(),
        confidence: args
            .get("confidence")
            .and_then(Value::as_f64)
            .ok_or_else(|| invalid("confidence is required"))? as f32,
        rationale: args_str(args, "rationale").unwrap_or_default().to_string(),
    };
    input.validate()?;
    let (emitter, judgments) = state.storage.record_judgment(&input).await?;
    Ok(ToolOutput::json(
        json!({ "emitter": emitter, "judgments": judgments }),
    ))
}

async fn register_trigger(state: &AppState, args: &Value) -> ToolResult {
    let target =
        args_str(args, "webhook_target").ok_or_else(|| invalid("webhook_target is required"))?;
    state
        .webhooks
        .validate_target(target)
        .map_err(|e| invalid(e.to_string()))?;
    let name = args_str(args, "name").ok_or_else(|| invalid("name is required"))?;
    if name.len() > 128 {
        return Err(invalid("name must be <= 128 bytes"));
    }
    let kind_raw = args_str(args, "kind").ok_or_else(|| invalid("kind is required"))?;
    let kind = TriggerKind::parse(kind_raw).ok_or_else(|| {
        invalid(format!(
            "kind must be one of {}",
            TriggerKind::ALL
                .iter()
                .map(|k| k.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        ))
    })?;
    let filter = args
        .get("filter")
        .cloned()
        .filter(|f| !f.is_null())
        .unwrap_or_else(|| json!({}));
    validate_trigger_filter(kind, &filter).map_err(invalid)?;
    let trigger = TriggerRecord {
        id: sparks_proto::new_uuid_v7(),
        name: name.to_string(),
        kind: kind.as_str().to_string(),
        filter,
        webhook_target: target.to_string(),
        reflex_capture: args_bool(args, "reflex_capture", false),
        enabled: args_bool(args, "enabled", true),
        created_at: Utc::now(),
    };
    state.storage.insert_trigger(&trigger).await?;
    state.notify_fleet_changed("trigger_registered");
    Ok(ToolOutput::json(json!({
        "trigger": trigger,
        "delivery": "HMAC-SHA256 signed POST (X-Sparks-Signature: sha256=...) to the operator-configured URL for this target ID",
    })))
}

pub fn check_auth(token: Option<&str>, headers: &HeaderMap) -> bool {
    let Some(expected) = token.filter(|t| !t.is_empty()) else {
        return true;
    };
    let Some(given) = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| {
            v.strip_prefix("Bearer ")
                .or_else(|| v.strip_prefix("bearer "))
        })
    else {
        return false;
    };
    let (a, b) = (given.trim().as_bytes(), expected.as_bytes());
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

pub fn check_origin(public_url: &str, headers: &HeaderMap) -> bool {
    let Some(origin) = headers.get(header::ORIGIN).and_then(|v| v.to_str().ok()) else {
        return true;
    };
    let Ok(origin) = reqwest::Url::parse(origin) else {
        return false;
    };
    if !matches!(origin.scheme(), "http" | "https") {
        return false;
    }
    let host = origin.host_str().unwrap_or_default();
    if matches!(host, "localhost" | "127.0.0.1" | "[::1]") {
        return true;
    }
    reqwest::Url::parse(public_url).ok().is_some_and(|u| {
        u.scheme() == origin.scheme()
            && u.host_str() == Some(host)
            && u.port_or_known_default() == origin.port_or_known_default()
    })
}

pub fn routing_name(req: &RpcRequest) -> Option<String> {
    match req.method.as_str() {
        "tools/call" => req
            .params
            .get("name")
            .and_then(Value::as_str)
            .map(String::from),
        "resources/read" => req
            .params
            .get("uri")
            .and_then(Value::as_str)
            .map(String::from),
        _ => None,
    }
}

pub fn check_routing_headers(headers: &HeaderMap, req: &RpcRequest) -> Result<(), RpcError> {
    if let Some(m) = headers.get("mcp-method").and_then(|v| v.to_str().ok())
        && m != req.method
    {
        return Err(RpcError::new(
            -32600,
            format!(
                "Mcp-Method header '{m}' does not match body method '{}'",
                req.method
            ),
        ));
    }
    if let Some(n) = headers.get("mcp-name").and_then(|v| v.to_str().ok())
        && routing_name(req).as_deref() != Some(n)
    {
        return Err(RpcError::new(
            -32600,
            format!("Mcp-Name header '{n}' does not match the request target"),
        ));
    }
    Ok(())
}

fn json_response(
    status: StatusCode,
    body: Value,
    method: Option<&str>,
    name: Option<&str>,
) -> Response {
    let mut resp = (
        status,
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        )],
        body.to_string(),
    )
        .into_response();
    if let Some(m) = method.and_then(|m| HeaderValue::from_str(m).ok()) {
        resp.headers_mut().insert("mcp-method", m);
    }
    if let Some(n) = name.and_then(|n| HeaderValue::from_str(n).ok()) {
        resp.headers_mut().insert("mcp-name", n);
    }
    resp
}

pub async fn mcp_post(State(state): State<AppState>, headers: HeaderMap, body: Bytes) -> Response {
    if !check_origin(&state.config.public_url, &headers) {
        return json_response(
            StatusCode::FORBIDDEN,
            failure(None, &RpcError::new(-32600, "origin not allowed")),
            None,
            None,
        );
    }
    if !check_auth(state.config.mcp_token.as_deref(), &headers) {
        let mut resp = json_response(
            StatusCode::UNAUTHORIZED,
            failure(
                None,
                &RpcError::new(-32001, "missing or invalid bearer token"),
            ),
            None,
            None,
        );
        resp.headers_mut().insert(
            header::WWW_AUTHENTICATE,
            HeaderValue::from_static("Bearer realm=\"sparks\""),
        );
        return resp;
    }
    let value: Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(e) => {
            return json_response(
                StatusCode::BAD_REQUEST,
                failure(None, &RpcError::new(-32700, format!("parse error: {e}"))),
                None,
                None,
            );
        }
    };
    if value.is_array() {
        return json_response(
            StatusCode::BAD_REQUEST,
            failure(
                None,
                &RpcError::new(-32600, "JSON-RPC batching is not supported"),
            ),
            None,
            None,
        );
    }
    let id = value.get("id").cloned();
    let req: RpcRequest = match serde_json::from_value(value) {
        Ok(r) => r,
        Err(e) => {
            return json_response(
                StatusCode::BAD_REQUEST,
                failure(id, &RpcError::new(-32600, format!("invalid request: {e}"))),
                None,
                None,
            );
        }
    };
    if let Err(e) = check_routing_headers(&headers, &req) {
        return json_response(StatusCode::BAD_REQUEST, failure(req.id, &e), None, None);
    }
    let method = req.method.clone();
    let name = routing_name(&req);
    match handle_rpc(&state, req).await {
        Some(body) => json_response(StatusCode::OK, body, Some(&method), name.as_deref()),
        None => {
            let mut resp = StatusCode::ACCEPTED.into_response();
            if let Ok(m) = HeaderValue::from_str(&method) {
                resp.headers_mut().insert("mcp-method", m);
            }
            resp
        }
    }
}

pub async fn mcp_get() -> Response {
    (
        StatusCode::METHOD_NOT_ALLOWED,
        [(header::ALLOW, "POST")],
        "SPARKS MCP is stateless: POST JSON-RPC to /mcp",
    )
        .into_response()
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::asr::AsrClient;
    use crate::orbit::{OrbitConfig, OrbitDetector, WebhookDispatcher};
    use crate::scheduler::FleetState;
    use crate::state::CoreConfig;
    use crate::storage::{BlobStore, Storage};
    use sparks_proto::BandPolicy;
    use std::sync::Arc;

    pub(crate) fn test_state(token: Option<&str>) -> AppState {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .acquire_timeout(std::time::Duration::from_millis(200))
            .connect_lazy("postgres://sparks:sparks@127.0.0.1:1/sparks")
            .unwrap();
        let blobs = BlobStore::new(
            std::env::temp_dir().join(format!("sparks-test-{}", sparks_proto::new_uuid_v7())),
        );
        let webhooks = WebhookDispatcher::from_json(Some(
            r#"{"grok-bot":{"url":"https://hooks.example.invalid/grok","secret":"0123456789abcdef"},"local-sink":{"url":"http://127.0.0.1:9/s","secret":"0123456789abcdef"}}"#,
        ))
        .unwrap();
        AppState::new(
            Storage::new(pool, blobs),
            Arc::new(FleetState::new(BandPolicy::default_rx_only())),
            OrbitDetector::new(OrbitConfig::default()),
            webhooks,
            AsrClient::new(None),
            CoreConfig {
                public_url: "http://sparks.test:8080".into(),
                mcp_token: token.map(String::from),
                node_token: None,
                web_dir: std::env::temp_dir(),
            },
        )
    }

    fn rpc(method: &str, params: Value) -> RpcRequest {
        RpcRequest {
            jsonrpc: "2.0".into(),
            id: Some(json!(1)),
            method: method.into(),
            params,
        }
    }

    #[tokio::test]
    async fn initialize_ping_and_tools_list() {
        let state = test_state(None);
        let init = handle_rpc(
            &state,
            rpc("initialize", json!({"protocolVersion": "2026-07-28"})),
        )
        .await
        .unwrap();
        assert_eq!(init["result"]["protocolVersion"], PROTOCOL_VERSION);
        assert_eq!(init["result"]["serverInfo"]["name"], "sparks-core");
        let old = handle_rpc(
            &state,
            rpc("initialize", json!({"protocolVersion": "2025-06-18"})),
        )
        .await
        .unwrap();
        assert_eq!(old["result"]["protocolVersion"], "2025-06-18");
        let ping = handle_rpc(&state, rpc("ping", json!({}))).await.unwrap();
        assert_eq!(ping["result"], json!({}));
        let list = handle_rpc(&state, rpc("tools/list", json!({})))
            .await
            .unwrap();
        let names: Vec<&str> = list["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["name"].as_str().unwrap())
            .collect();
        assert_eq!(names, TOOL_NAMES);
        for t in list["result"]["tools"].as_array().unwrap() {
            assert_eq!(t["inputSchema"]["type"], "object");
        }
    }

    #[tokio::test]
    async fn notifications_and_unknown_methods() {
        let state = test_state(None);
        let note = RpcRequest {
            jsonrpc: "2.0".into(),
            id: None,
            method: "notifications/initialized".into(),
            params: Value::Null,
        };
        assert!(handle_rpc(&state, note).await.is_none());
        let unknown = handle_rpc(&state, rpc("sampling/createMessage", json!({})))
            .await
            .unwrap();
        assert_eq!(unknown["error"]["code"], -32601);
        let bad_tool = handle_rpc(
            &state,
            rpc("tools/call", json!({"name": "rm_rf", "arguments": {}})),
        )
        .await
        .unwrap();
        assert_eq!(bad_tool["error"]["code"], -32602);
        let bad_version = handle_rpc(
            &state,
            RpcRequest {
                jsonrpc: "1.0".into(),
                ..rpc("ping", json!({}))
            },
        )
        .await
        .unwrap();
        assert_eq!(bad_version["error"]["code"], -32600);
        let missing = handle_rpc(
            &state,
            rpc("resources/read", json!({"uri": "sparks://nope"})),
        )
        .await
        .unwrap();
        assert_eq!(missing["error"]["code"], -32002);
        let resources = handle_rpc(&state, rpc("resources/list", json!({})))
            .await
            .unwrap();
        assert_eq!(
            resources["result"]["resources"].as_array().unwrap().len(),
            4
        );
    }

    #[tokio::test]
    async fn register_trigger_rejects_raw_urls_and_unknown_targets() {
        let state = test_state(None);
        for target in [
            "https://attacker.example/collect",
            "http://10.0.0.5:9000/x",
            "evil.example/hook",
            "not-allowlisted",
        ] {
            let resp = handle_rpc(
                &state,
                rpc(
                    "tools/call",
                    json!({"name": "register_trigger", "arguments": {"name": "orbit", "kind": "adsb_orbit", "webhook_target": target}}),
                ),
            )
            .await
            .unwrap();
            assert_eq!(resp["result"]["isError"], true, "{target}");
            let text = resp["result"]["content"][0]["text"].as_str().unwrap();
            assert!(text.starts_with("security:"), "{text}");
            assert!(text.contains("grok-bot"));
        }
        let resp = handle_rpc(
            &state,
            rpc(
                "tools/call",
                json!({"name": "register_trigger", "arguments": {"name": "x", "kind": "occupancy_spike", "webhook_target": "grok-bot"}}),
            ),
        )
        .await
        .unwrap();
        assert_eq!(resp["result"]["isError"], true);
        assert!(
            resp["result"]["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("kind must be one of")
        );
    }

    #[tokio::test]
    async fn create_watch_dry_run_reports_plan_without_db() {
        let state = test_state(None);
        let args = json!({"name": "PHX tower", "kind": "pinned", "dry_run": true, "targets": [{"freq_hz": 118700000, "label": "PHX TWR"}]});
        let resp = handle_rpc(
            &state,
            rpc(
                "tools/call",
                json!({"name": "create_watch", "arguments": args.clone()}),
            ),
        )
        .await
        .unwrap();
        assert_eq!(resp["result"]["isError"], false);
        assert_eq!(
            resp["result"]["structuredContent"]["status"],
            "unsatisfiable"
        );

        let (tx, _rx) = tokio::sync::mpsc::channel(8);
        state.fleet.connect_node(
            &pb::ReceiverSnapshot {
                node_id: "n1".into(),
                receivers: vec![pb::ReceiverCapabilities {
                    receiver_id: "v4".into(),
                    freq_min_hz: 24_000_000,
                    freq_max_hz: 1_766_000_000,
                    usable_bw_hz: 2_000_000,
                    supported_bands: vec!["airband".into()],
                    ..Default::default()
                }],
                ..Default::default()
            },
            tx,
        );
        let resp = handle_rpc(
            &state,
            rpc(
                "tools/call",
                json!({"name": "create_watch", "arguments": args}),
            ),
        )
        .await
        .unwrap();
        let sc = &resp["result"]["structuredContent"];
        assert_eq!(sc["status"], "ok");
        assert_eq!(sc["band"], "airband");
        assert_eq!(sc["plan"]["report"]["continuous_pct"], 100.0);
        assert_eq!(sc["plan"]["windows"][0]["receiver_id"], "v4");
    }

    #[tokio::test]
    async fn tool_argument_errors_are_tool_results() {
        let state = test_state(None);
        let resp = handle_rpc(
            &state,
            rpc(
                "tools/call",
                json!({"name": "capture", "arguments": {"freq_hz": 5}}),
            ),
        )
        .await
        .unwrap();
        assert_eq!(resp["result"]["isError"], true);
        let resp = handle_rpc(&state, rpc("tools/call", json!({"name": "create_watch", "arguments": {"name": "x", "kind": "band_watch", "band": "nope"}}))).await.unwrap();
        assert_eq!(resp["result"]["isError"], true);
        assert!(
            resp["result"]["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("ham:2m")
        );
    }

    #[test]
    fn bearer_auth_and_origin_checks() {
        let mut h = HeaderMap::new();
        assert!(check_auth(None, &h));
        assert!(!check_auth(Some("s3cret"), &h));
        h.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer wrong!"),
        );
        assert!(!check_auth(Some("s3cret"), &h));
        h.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer s3cret"),
        );
        assert!(check_auth(Some("s3cret"), &h));

        let mut o = HeaderMap::new();
        assert!(check_origin("http://sparks.test:8080", &o));
        o.insert(
            header::ORIGIN,
            HeaderValue::from_static("https://evil.example"),
        );
        assert!(!check_origin("http://sparks.test:8080", &o));
        o.insert(
            header::ORIGIN,
            HeaderValue::from_static("http://sparks.test:8080"),
        );
        assert!(check_origin("http://sparks.test:8080", &o));
    }

    #[test]
    fn routing_headers_must_match_body() {
        let req = rpc("tools/call", json!({"name": "query_take"}));
        let mut h = HeaderMap::new();
        assert!(check_routing_headers(&h, &req).is_ok());
        h.insert("mcp-method", HeaderValue::from_static("tools/call"));
        h.insert("mcp-name", HeaderValue::from_static("query_take"));
        assert!(check_routing_headers(&h, &req).is_ok());
        h.insert("mcp-name", HeaderValue::from_static("register_trigger"));
        assert!(check_routing_headers(&h, &req).is_err());
        h.insert("mcp-method", HeaderValue::from_static("tools/list"));
        assert!(check_routing_headers(&h, &req).is_err());
    }

    #[tokio::test]
    async fn query_take_sightings_view_validates_arguments() {
        let state = test_state(None);
        for args in [
            json!({"view": "bogus"}),
            json!({"view": "sightings", "kind": "voice"}),
            json!({"view": "sightings", "status": "stale"}),
            json!({"sighting_id": "not-a-uuid"}),
        ] {
            let resp = handle_rpc(
                &state,
                rpc(
                    "tools/call",
                    json!({"name": "query_take", "arguments": args}),
                ),
            )
            .await
            .unwrap();
            assert_eq!(resp["result"]["isError"], true, "{args}");
        }
        let q = sighting_query_from_args(
            &json!({"view": "sightings", "kind": "flight", "status": "active", "limit": 9999}),
        )
        .unwrap();
        assert_eq!(q.limit, Some(MAX_TAKE_LIMIT));
        assert!(q.from.is_some());
        let schema = tool_definitions()
            .into_iter()
            .find(|t| t["name"] == "query_take")
            .unwrap();
        assert_eq!(
            schema["inputSchema"]["properties"]["view"]["default"],
            "raw"
        );
        assert_eq!(
            schema["inputSchema"]["properties"]["sighting_id"]["format"],
            "uuid"
        );
    }

    #[test]
    fn take_query_defaults() {
        let q = take_query_from_args(&json!({"band": "airband", "limit": 9999})).unwrap();
        assert_eq!(q.limit, Some(MAX_TAKE_LIMIT));
        assert!(q.from.is_some());
        let b = sparks_proto::new_uuid_v7();
        let q = take_query_from_args(&json!({"reflex_bundle_id": b.to_string()})).unwrap();
        assert!(q.from.is_none());
        assert_eq!(q.reflex_bundle_id, Some(b));
        assert!(take_query_from_args(&json!({"from": "yesterday"})).is_err());
    }

    #[test]
    fn coalesce_uncovered_targets_and_downsample_track_points_work() {
        let targets: Vec<_> = (0..80)
            .map(|i| crate::scheduler::UncoveredTarget {
                label: format!("ch-{i}"),
                freq_hz: 144_025_000 + i * 50_000,
                bw_hz: 50_000,
                reason: "contention: not scheduled".into(),
            })
            .collect();
        let coalesced = coalesce_uncovered_targets(&targets);
        assert_eq!(coalesced.len(), 1);
        assert_eq!(coalesced[0].freq_hz, 146_000_000);
        assert_eq!(coalesced[0].bw_hz, 4_000_000);
        assert!(coalesced[0].label.contains("80 targets"));

        let (sampled, total) = downsample_track_points((0..180).collect(), MAX_MCP_TRACK_POINTS);
        assert_eq!(total, 180);
        assert_eq!(sampled.len(), MAX_MCP_TRACK_POINTS);
        assert_eq!(sampled[0], 0);
        assert_eq!(*sampled.last().unwrap(), 179);
        assert!(sampled.windows(2).all(|w| w[0] < w[1]));
    }
}
