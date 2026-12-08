use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{Receiver, SyncSender, TrySendError, sync_channel};
use std::sync::{Mutex, OnceLock};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use serde_json::{Map, Value};
use sparks_dsp::{
    AdsbDecoder, DecodedAdsbFrame, WFM_MPX_RATE_HZ, WfmMpxDemodulator, mpx_to_s16le,
    pilot_19khz_snr_db,
};
use sparks_proto::pb;
use tracing::{info, warn};

use crate::util::event_id;

pub const RTL433_BIN_ENV: &str = "SPARKS_RTL433_BIN";
pub const REDSEA_BIN_ENV: &str = "SPARKS_REDSEA_BIN";
const INPUT_QUEUE_CHUNKS: usize = 8;
const OUTPUT_QUEUE_LINES: usize = 4_096;
const MAX_LINE_BYTES: usize = 16 * 1024;
const MAX_UNTRUSTED_TEXT: usize = 160;
pub const RDS_MIN_EMIT_MS: i64 = 15_000;
pub const RDS_REPEAT_MS: i64 = 60_000;
const PILOT_MIN_SAMPLES: usize = 4_096;
const ISM_BW_HZ: u32 = 250_000;
const RDS_BW_HZ: u32 = 200_000;

pub fn decoder_program(env_key: &str, default: &str) -> String {
    std::env::var(env_key)
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| default.to_string())
}

/// Who and where a decoded event came from; stamped onto every emitted event.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct DecoderContext {
    pub receiver_id: String,
    pub site_tag: String,
    pub watch_id: String,
    pub band: String,
    pub freq_hz: u64,
    pub gain_db: f32,
}

/// Keeps only frames Core can place on a map: a freshly decoded position (or an emergency squawk
/// on an already-positioned aircraft) and a real ICAO address (`~` is anonymous / TIS-B).
pub fn adsb_event(
    frame: &DecodedAdsbFrame,
    receiver_id: &str,
    site_tag: &str,
) -> Option<pb::AdsbFrameEvent> {
    let positioned = frame.lat.is_some() && frame.lon.is_some();
    let emergency_squawk =
        frame.type_code == 28 && matches!(frame.squawk.as_deref(), Some("7500" | "7600" | "7700"));
    if !positioned
        || (!frame.position_updated && !emergency_squawk)
        || frame.icao_hex.starts_with('~')
        || frame.icao_hex.is_empty()
    {
        return None;
    }
    let mut event = frame.to_event();
    event.event_id = event_id();
    event.receiver_id = receiver_id.to_string();
    event.site_tag = site_tag.to_string();
    Some(event)
}

/// Native Mode-S demodulator fed straight from the receiver's `cu8` stream.
pub struct AdsbPipeline {
    decoder: AdsbDecoder,
    receiver_id: String,
    site_tag: String,
}

impl AdsbPipeline {
    pub fn new(lat: f64, lon: f64, receiver_id: &str, site_tag: &str) -> Self {
        Self {
            decoder: AdsbDecoder::new(lat, lon),
            receiver_id: receiver_id.to_string(),
            site_tag: site_tag.to_string(),
        }
    }

    pub fn feed(
        &mut self,
        cu8: &[u8],
        sample_rate_hz: u32,
        wall_unix_ms: i64,
    ) -> Vec<pb::AdsbFrameEvent> {
        self.decoder
            .process_cu8(cu8, sample_rate_hz, wall_unix_ms)
            .iter()
            .filter_map(|f| adsb_event(f, &self.receiver_id, &self.site_tag))
            .collect()
    }
}

fn warn_missing_once(name: &str, program: &str) {
    static WARNED: OnceLock<Mutex<Vec<String>>> = OnceLock::new();
    let mut warned = crate::util::lock(WARNED.get_or_init(|| Mutex::new(Vec::new())));
    if !warned.iter().any(|w| w == program) {
        warned.push(program.to_string());
        warn!(
            decoder = name,
            program, "decoder binary not found; {name} decoding is disabled on this host"
        );
    }
}

/// A child decoder process fed through a bounded queue so a slow child never blocks the SDR
/// reader: chunks that do not fit are dropped and counted.
struct SupervisedChild {
    name: &'static str,
    child: Child,
    program: String,
    args: Vec<String>,
    next_restart: Instant,
    input: Option<SyncSender<Vec<u8>>>,
    lines: Receiver<String>,
    writer: Option<JoinHandle<()>>,
    reader: Option<JoinHandle<()>>,
    dropped_chunks: u64,
    lossless: bool,
}

impl SupervisedChild {
    fn spawn(name: &'static str, program: &str, args: &[String]) -> Option<Self> {
        let spawned = Command::new(program)
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn();
        let mut child = match spawned {
            Ok(child) => child,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                warn_missing_once(name, program);
                return None;
            }
            Err(error) => {
                warn!(decoder = name, program, "decoder failed to start: {error}");
                return None;
            }
        };
        let mut stdin = child.stdin.take()?;
        let stdout = child.stdout.take()?;
        let (input, input_rx) = sync_channel::<Vec<u8>>(INPUT_QUEUE_CHUNKS);
        let (line_tx, lines) = sync_channel::<String>(OUTPUT_QUEUE_LINES);

        let mut reap_on_error = |error: &std::io::Error| {
            warn!(decoder=name, %error, "decoder thread failed");
            let _ = child.kill();
            let _ = child.wait();
        };
        let writer = std::thread::Builder::new()
            .name(format!("sparks-{name}-in"))
            .spawn(move || {
                for chunk in input_rx {
                    if stdin.write_all(&chunk).is_err() {
                        break;
                    }
                }
            })
            .inspect_err(&mut reap_on_error)
            .ok()?;
        let reader = std::thread::Builder::new()
            .name(format!("sparks-{name}-out"))
            .spawn(move || {
                let mut dropped = 0u64;
                for line in BufReader::new(stdout).lines() {
                    let Ok(line) = line else { break };
                    if line.len() > MAX_LINE_BYTES {
                        continue;
                    }
                    match line_tx.try_send(line) {
                        Ok(()) => {}
                        Err(TrySendError::Full(_)) => {
                            dropped += 1;
                            if dropped.is_power_of_two() {
                                warn!(decoder = name, dropped, "decoder output queue full");
                            }
                        }
                        Err(TrySendError::Disconnected(_)) => break,
                    }
                }
            })
            .inspect_err(reap_on_error)
            .ok()?;
        info!(decoder = name, program, pid = child.id(), "decoder started");
        Some(Self {
            name,
            child,
            program: program.to_owned(),
            args: args.to_vec(),
            next_restart: Instant::now() + Duration::from_secs(5),
            input: Some(input),
            lines,
            writer: Some(writer),
            reader: Some(reader),
            dropped_chunks: 0,
            lossless: false,
        })
    }

    fn feed(&mut self, bytes: Vec<u8>) {
        let Some(input) = &self.input else { return };
        if self.lossless {
            if input.send(bytes).is_err() {
                self.input = None;
            }
            return;
        }
        match input.try_send(bytes) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) => {
                self.dropped_chunks += 1;
                if self.dropped_chunks.is_power_of_two() {
                    warn!(
                        decoder = self.name,
                        dropped = self.dropped_chunks,
                        "decoder queue full; dropping input"
                    );
                }
            }
            Err(TrySendError::Disconnected(_)) => self.input = None,
        }
    }

    fn take_lines(&mut self) -> Vec<String> {
        let mut lines: Vec<_> = self.lines.try_iter().collect();
        if !self.lossless
            && (matches!(self.child.try_wait(), Ok(Some(_))) || self.input.is_none())
            && Instant::now() >= self.next_restart
        {
            self.reap();
            lines.extend(self.lines.try_iter());
            self.next_restart = Instant::now() + Duration::from_secs(5);
            warn!(decoder = self.name, "restarting stopped decoder");
            if let Some(child) = Self::spawn(self.name, &self.program, &self.args) {
                *self = child;
            }
        }
        lines
    }

    /// Closes stdin and collects output until the child exits or `timeout` passes.
    fn finish(mut self, timeout: Duration) -> Vec<String> {
        self.input = None;
        let deadline = Instant::now() + timeout;
        let mut out = Vec::new();
        loop {
            out.extend(self.lines.try_iter());
            let exited = matches!(self.child.try_wait(), Ok(Some(_)));
            let drained = self.reader.as_ref().is_none_or(JoinHandle::is_finished);
            if (exited && drained) || Instant::now() >= deadline {
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        self.reap();
        out.extend(self.lines.try_iter());
        out
    }

    fn reap(&mut self) {
        self.input = None;
        let _ = self.child.kill();
        let _ = self.child.wait();
        for handle in [self.writer.take(), self.reader.take()]
            .into_iter()
            .flatten()
        {
            let _ = handle.join();
        }
    }
}

impl Drop for SupervisedChild {
    fn drop(&mut self) {
        self.reap();
    }
}

fn truncate_chars(s: &str, max: usize) -> String {
    let clean: String = s.chars().filter(|c| !c.is_control()).collect();
    match clean.char_indices().nth(max) {
        Some((i, _)) => clean[..i].to_string(),
        None => clean,
    }
}

fn scalar_text(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => Some(s.trim().to_string()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

fn number(obj: &Map<String, Value>, key: &str) -> Option<f64> {
    obj.get(key)
        .and_then(Value::as_f64)
        .filter(|v| v.is_finite())
}

/// One `rtl_433 -F json` line to a packet event; anything that is not a decoded device object
/// (logs, partial lines, garbage) yields `None`.
pub fn parse_rtl433_line(
    line: &str,
    ctx: &DecoderContext,
    now_ms: i64,
) -> Option<pb::DecodedPacketEvent> {
    let Value::Object(obj) = serde_json::from_str::<Value>(line.trim()).ok()? else {
        return None;
    };
    let model = obj.get("model").and_then(scalar_text)?;
    if model.is_empty() {
        return None;
    }
    let mut summary = vec![model];
    for key in ["id", "channel"] {
        if let Some(v) = obj.get(key).and_then(scalar_text) {
            summary.push(format!("{key} {v}"));
        }
    }
    if let Some(t) = number(&obj, "temperature_C") {
        summary.push(format!("{t:.1} C"));
    }
    if let Some(h) = number(&obj, "humidity") {
        summary.push(format!("{h:.0}%"));
    }
    for key in [
        "pressure_hPa",
        "wind_avg_km_h",
        "rain_mm",
        "state",
        "cmd",
        "code",
    ] {
        if let Some(v) = obj.get(key).and_then(scalar_text) {
            summary.push(format!("{key} {v}"));
        }
    }
    let freq_hz = number(&obj, "freq")
        .or_else(|| number(&obj, "freq1"))
        .filter(|mhz| *mhz > 1.0 && *mhz < 6_000.0)
        .map_or(ctx.freq_hz, |mhz| (mhz * 1e6).round() as u64);
    Some(pb::DecodedPacketEvent {
        event_id: event_id(),
        ts_unix_ms: now_ms,
        receiver_id: ctx.receiver_id.clone(),
        site_tag: ctx.site_tag.clone(),
        watch_id: ctx.watch_id.clone(),
        band: ctx.band.clone(),
        freq_hz,
        bw_hz: ISM_BW_HZ,
        snr_db: number(&obj, "snr").unwrap_or(0.0) as f32,
        gain_db: ctx.gain_db,
        kind: "ism".into(),
        decoder: "rtl_433".into(),
        untrusted_text: truncate_chars(&summary.join(" "), MAX_UNTRUSTED_TEXT),
        payload_json: Value::Object(obj).to_string(),
    })
}

/// `rtl_433` reading raw `cu8` from stdin.
pub struct Rtl433Pipe {
    child: SupervisedChild,
    ctx: DecoderContext,
}

impl Rtl433Pipe {
    pub fn args(sample_rate_hz: u32, center_freq_hz: u64) -> Vec<String> {
        [
            "-r",
            "cu8:-",
            "-s",
            &sample_rate_hz.to_string(),
            "-f",
            &center_freq_hz.to_string(),
            "-F",
            "json",
            "-M",
            "level",
        ]
        .iter()
        .map(|s| (*s).to_string())
        .collect()
    }

    pub fn spawn(
        program: &str,
        sample_rate_hz: u32,
        center_freq_hz: u64,
        ctx: DecoderContext,
    ) -> Option<Self> {
        let child = SupervisedChild::spawn(
            "rtl_433",
            program,
            &Self::args(sample_rate_hz, center_freq_hz),
        )?;
        Some(Self { child, ctx })
    }

    /// Blocks the feeder instead of dropping input; for offline replay.
    pub fn lossless(mut self) -> Self {
        self.child.lossless = true;
        self
    }

    pub fn feed(&mut self, cu8: &[u8]) {
        self.child.feed(cu8[..cu8.len() & !1].to_vec());
    }

    pub fn drain(&mut self, now_ms: i64) -> Vec<pb::DecodedPacketEvent> {
        self.child
            .take_lines()
            .iter()
            .filter_map(|l| parse_rtl433_line(l, &self.ctx, now_ms))
            .collect()
    }

    pub fn finish(self, timeout: Duration, now_ms: i64) -> Vec<pb::DecodedPacketEvent> {
        let ctx = self.ctx.clone();
        self.child
            .finish(timeout)
            .iter()
            .filter_map(|l| parse_rtl433_line(l, &ctx, now_ms))
            .collect()
    }
}

#[derive(Debug, Default, Clone)]
struct RdsStation {
    confirmed: RdsFields,
    pending_ps: Option<String>,
    last_obj: Option<Map<String, Value>>,
    last_fingerprint: Option<RdsFields>,
    last_emit_ms: i64,
    has_emitted: bool,
}

#[derive(Debug, Default, Clone, PartialEq)]
struct RdsFields {
    callsign: String,
    stereo: Option<bool>,
    is_music: Option<bool>,
    ps: String,
    radiotext: String,
    prog_type: String,
}

fn clean_rds_field(obj: &Map<String, Value>, key: &str) -> Option<String> {
    let raw = obj.get(key).and_then(Value::as_str)?;
    if raw
        .chars()
        .any(|c| c == '\u{FFFD}' || (c.is_control() && !matches!(c, '\t' | '\r' | '\n')))
    {
        return None;
    }
    let normalized = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    if normalized.is_empty() {
        return None;
    }
    Some(truncate_chars(&normalized, 64))
}

fn build_rds_event(
    station: &RdsStation,
    mut obj: Map<String, Value>,
    ctx: &DecoderContext,
    now_ms: i64,
    pilot_snr_db: f32,
) -> pb::DecodedPacketEvent {
    for (key, value) in [
        ("callsign", &station.confirmed.callsign),
        ("ps", &station.confirmed.ps),
        ("radiotext", &station.confirmed.radiotext),
        ("prog_type", &station.confirmed.prog_type),
    ] {
        if value.is_empty() {
            obj.remove(key);
        } else {
            obj.insert(key.into(), Value::String(value.clone()));
        }
    }
    if let Some(stereo) = station.confirmed.stereo {
        if let Some(di) = obj
            .entry("di")
            .or_insert_with(|| Value::Object(Map::new()))
            .as_object_mut()
        {
            di.insert("stereo".into(), stereo.into());
        }
        obj.insert("stereo".into(), stereo.into());
    }
    if let Some(music) = station.confirmed.is_music {
        obj.insert("is_music".into(), music.into());
    }
    let text = [
        station.confirmed.callsign.trim(),
        station.confirmed.ps.trim(),
        station.confirmed.radiotext.trim(),
    ]
    .iter()
    .filter(|s| !s.is_empty())
    .copied()
    .collect::<Vec<_>>()
    .join(" ");
    pb::DecodedPacketEvent {
        event_id: event_id(),
        ts_unix_ms: now_ms,
        receiver_id: ctx.receiver_id.clone(),
        site_tag: ctx.site_tag.clone(),
        watch_id: ctx.watch_id.clone(),
        band: ctx.band.clone(),
        freq_hz: ctx.freq_hz,
        bw_hz: RDS_BW_HZ,
        snr_db: if pilot_snr_db.is_finite() {
            pilot_snr_db
        } else {
            0.0
        },
        gain_db: ctx.gain_db,
        kind: "rds".into(),
        decoder: "redsea".into(),
        untrusted_text: truncate_chars(&text, MAX_UNTRUSTED_TEXT),
        payload_json: Value::Object(obj).to_string(),
    }
}

/// Merges redsea's per-group JSON into per-station state (keyed by PI), requires two
/// consecutive matching PS frames before promoting a new PS string (rejecting single-group
/// bit-corrupted fragments), and rate-limits emissions per PI to at most one update per
/// [`RDS_MIN_EMIT_MS`] (or [`RDS_REPEAT_MS`] when unchanged).
#[derive(Debug, Default)]
pub struct RdsAssembler {
    stations: HashMap<String, RdsStation>,
}

impl RdsAssembler {
    pub fn accept(
        &mut self,
        line: &str,
        ctx: &DecoderContext,
        now_ms: i64,
        pilot_snr_db: f32,
    ) -> Option<pb::DecodedPacketEvent> {
        let Value::Object(obj) = serde_json::from_str::<Value>(line.trim()).ok()? else {
            return None;
        };
        let pi = obj.get("pi").and_then(Value::as_str)?.trim().to_string();
        if pi.is_empty() {
            return None;
        }
        let (ps, rt, pty) = (
            clean_rds_field(&obj, "ps"),
            clean_rds_field(&obj, "radiotext"),
            clean_rds_field(&obj, "prog_type"),
        );
        let callsign = clean_rds_field(&obj, "callsign");
        let stereo = obj
            .get("di")
            .and_then(|di| di.get("stereo"))
            .and_then(Value::as_bool);
        let music = obj.get("is_music").and_then(Value::as_bool);
        if ps.is_none()
            && rt.is_none()
            && pty.is_none()
            && callsign.is_none()
            && stereo.is_none()
            && music.is_none()
        {
            return None;
        }
        let station = self.stations.entry(pi.clone()).or_default();
        if let Some(call) = callsign {
            station.confirmed.callsign = call;
        }
        station.confirmed.stereo = stereo.or(station.confirmed.stereo);
        station.confirmed.is_music = music.or(station.confirmed.is_music);
        if let Some(ps) = ps {
            if ps == station.confirmed.ps {
                station.pending_ps = None;
            } else if station.pending_ps.as_deref() == Some(ps.as_str()) {
                station.confirmed.ps = ps;
                station.pending_ps = None;
            } else {
                station.pending_ps = Some(ps);
            }
        }
        if let Some(rt) = rt {
            station.confirmed.radiotext = rt;
        }
        if let Some(pty) = pty {
            station.confirmed.prog_type = pty;
        }
        station.last_obj = Some(obj.clone());
        if station.confirmed.callsign.is_empty()
            && station.confirmed.ps.is_empty()
            && station.confirmed.radiotext.is_empty()
        {
            return None;
        }
        let fingerprint = station.confirmed.clone();
        let elapsed_ms = now_ms.saturating_sub(station.last_emit_ms);
        let repeat = station.last_fingerprint.as_ref() == Some(&fingerprint);
        // Allow an immediate one-time upgrade when radiotext first locks onto a station
        // that previously emitted PS-only state.
        let first_radiotext_upgrade = !station.confirmed.radiotext.is_empty()
            && station
                .last_fingerprint
                .as_ref()
                .is_some_and(|fields| fields.radiotext.is_empty());
        if station.has_emitted && !first_radiotext_upgrade {
            let min_gap = if repeat {
                RDS_REPEAT_MS
            } else {
                RDS_MIN_EMIT_MS
            };
            if elapsed_ms < min_gap {
                return None;
            }
        }
        station.last_fingerprint = Some(fingerprint);
        station.last_emit_ms = now_ms;
        station.has_emitted = true;
        Some(build_rds_event(station, obj, ctx, now_ms, pilot_snr_db))
    }

    /// Emits any stations whose confirmed text changed since their last emitted event
    /// (for example trailing radiotext or PS updates at the end of an offline replay).
    pub fn flush(
        &mut self,
        ctx: &DecoderContext,
        now_ms: i64,
        pilot_snr_db: f32,
    ) -> Vec<pb::DecodedPacketEvent> {
        let mut out = Vec::new();
        for (pi, station) in &mut self.stations {
            if station.confirmed.callsign.is_empty()
                && station.confirmed.ps.is_empty()
                && station.confirmed.radiotext.is_empty()
            {
                continue;
            }
            let fingerprint = station.confirmed.clone();
            if station.last_fingerprint.as_ref() == Some(&fingerprint) {
                continue;
            }
            let obj = station.last_obj.clone().unwrap_or_else(|| {
                let mut m = Map::new();
                m.insert("pi".into(), Value::String(pi.clone()));
                m
            });
            station.last_fingerprint = Some(fingerprint);
            station.last_emit_ms = now_ms;
            station.has_emitted = true;
            out.push(build_rds_event(station, obj, ctx, now_ms, pilot_snr_db));
        }
        out
    }
}

/// WFM discriminator into `redsea`, which decodes RDS from the s16le multiplex.
pub struct RdsPipe {
    demod: WfmMpxDemodulator,
    child: SupervisedChild,
    ctx: DecoderContext,
    assembler: RdsAssembler,
    pilot_snr_db: f32,
}

impl RdsPipe {
    pub fn args() -> Vec<String> {
        vec![
            "-r".into(),
            WFM_MPX_RATE_HZ.to_string(),
            "-u".into(),
            "--no-fec".into(),
        ]
    }

    pub fn spawn(
        program: &str,
        sample_rate_hz: u32,
        offset_hz: f64,
        ctx: DecoderContext,
    ) -> Option<Self> {
        let demod = match WfmMpxDemodulator::new(sample_rate_hz, offset_hz) {
            Ok(d) => d,
            Err(error) => {
                warn!("WFM demodulator not started: {error:#}");
                return None;
            }
        };
        let child = SupervisedChild::spawn("redsea", program, &Self::args())?;
        Some(Self {
            demod,
            child,
            ctx,
            assembler: RdsAssembler::default(),
            pilot_snr_db: f32::NAN,
        })
    }

    /// Blocks the feeder instead of dropping input; for offline replay.
    pub fn lossless(mut self) -> Self {
        self.child.lossless = true;
        self
    }

    pub fn feed(&mut self, cu8: &[u8]) {
        let mpx = self.demod.process_cu8(cu8);
        if mpx.len() >= PILOT_MIN_SAMPLES {
            self.pilot_snr_db = pilot_19khz_snr_db(&mpx);
        }
        if !mpx.is_empty() {
            self.child.feed(mpx_to_s16le(&mpx));
        }
    }

    pub fn drain(&mut self, now_ms: i64) -> Vec<pb::DecodedPacketEvent> {
        let lines = self.child.take_lines();
        self.accept_lines(&lines, now_ms)
    }

    fn accept_lines(&mut self, lines: &[String], now_ms: i64) -> Vec<pb::DecodedPacketEvent> {
        lines
            .iter()
            .filter_map(|l| {
                self.assembler
                    .accept(l, &self.ctx, now_ms, self.pilot_snr_db)
            })
            .collect()
    }

    pub fn restore(&mut self, assembler: RdsAssembler) {
        self.assembler = assembler;
    }

    pub fn finish_live(
        self,
        timeout: Duration,
        now_ms: i64,
    ) -> (u64, RdsAssembler, Vec<pb::DecodedPacketEvent>) {
        let Self {
            child,
            ctx,
            mut assembler,
            pilot_snr_db,
            ..
        } = self;
        let packets = child
            .finish(timeout)
            .iter()
            .filter_map(|l| assembler.accept(l, &ctx, now_ms, pilot_snr_db))
            .collect();
        (ctx.freq_hz, assembler, packets)
    }

    pub fn finish(self, timeout: Duration, now_ms: i64) -> Vec<pb::DecodedPacketEvent> {
        let Self {
            child,
            ctx,
            mut assembler,
            pilot_snr_db,
            ..
        } = self;
        let mut out: Vec<_> = child
            .finish(timeout)
            .iter()
            .filter_map(|l| assembler.accept(l, &ctx, now_ms, pilot_snr_db))
            .collect();
        out.extend(assembler.flush(&ctx, now_ms, pilot_snr_db));
        out
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use sparks_dsp::{encode_modes_cu8, parse_modes_hex};

    use super::*;

    const POS_EVEN: &str = "8D40621D58C382D690C8AC2863A7";
    const POS_ODD: &str = "8D40621D58C386435CC412692AD6";
    const CALLSIGN: &str = "8D4840D6202CC371C32CE0576098";
    const REF: (f64, f64) = (52.258, 3.918);

    fn ctx(band: &str, freq_hz: u64) -> DecoderContext {
        DecoderContext {
            receiver_id: "phx-v4-00000001".into(),
            site_tag: "PHX".into(),
            watch_id: "watch-1".into(),
            band: band.into(),
            freq_hz,
            gain_db: 32.8,
        }
    }

    fn frame(icao: &str, lat: Option<f64>) -> DecodedAdsbFrame {
        DecodedAdsbFrame {
            icao_hex: icao.into(),
            df: 17,
            type_code: 11,
            callsign: Some("SWA1422".into()),
            lat,
            lon: lat.map(|_| -112.0),
            alt_baro_ft: Some(4_500),
            alt_geom_ft: None,
            gs_kt: Some(210.0),
            track_deg: Some(270.0),
            vert_rate_fpm: None,
            on_ground: false,
            squawk: None,
            snr_db: 21.0,
            ts_unix_ms: 1_000,
            raw_hex: String::new(),
            crc_corrected: false,
            position_updated: lat.is_some(),
        }
    }

    #[test]
    fn adsb_filter_drops_positionless_and_non_icao_frames() {
        assert!(adsb_event(&frame("A1B2C3", None), "rx", "PHX").is_none());
        assert!(adsb_event(&frame("~A1B2C3", Some(33.4)), "rx", "PHX").is_none());
        let mut lat_only = frame("A1B2C3", Some(33.4));
        lat_only.lon = None;
        assert!(adsb_event(&lat_only, "rx", "PHX").is_none());
        // Cached position carried onto a non-position frame (e.g. TC 19 velocity) is not re-emitted.
        let mut stale_vel = frame("A1B2C3", Some(33.4));
        stale_vel.type_code = 19;
        stale_vel.position_updated = false;
        assert!(adsb_event(&stale_vel, "rx", "PHX").is_none());
        // Emergency squawk TC 28 with a cached position still emits immediately.
        let mut emerg = frame("A1B2C3", Some(33.4));
        emerg.type_code = 28;
        emerg.squawk = Some("7700".into());
        emerg.position_updated = false;
        assert!(adsb_event(&emerg, "rx", "PHX").is_some());

        let ev = adsb_event(&frame("A1B2C3", Some(33.4)), "rx", "PHX").unwrap();
        assert_eq!(
            (ev.receiver_id.as_str(), ev.site_tag.as_str()),
            ("rx", "PHX")
        );
        assert_eq!(ev.icao_hex, "A1B2C3");
        assert!(uuid::Uuid::parse_str(&ev.event_id).is_ok());
        assert_eq!((ev.lat, ev.lon), (33.4, -112.0));
    }

    #[test]
    fn adsb_pipeline_emits_only_positioned_frames_from_cu8() {
        let frames: Vec<[u8; 14]> = [CALLSIGN, POS_ODD, POS_EVEN]
            .iter()
            .map(|h| parse_modes_hex(h).unwrap())
            .collect();
        let refs: Vec<&[u8; 14]> = frames.iter().collect();
        let rate = 2_400_000;
        let cu8 = encode_modes_cu8(&refs, rate, 22.0);
        let mut pipe = AdsbPipeline::new(REF.0, REF.1, "phx-v4-x", "PHX");
        let (a, b) = cu8.split_at((cu8.len() / 2) & !1);
        let mut events = pipe.feed(a, rate, 10_000);
        events.extend(pipe.feed(b, rate, 10_000 + 1));
        assert!(!events.is_empty(), "positioned frames decode");
        assert!(events.iter().all(|e| e.icao_hex == "40621D"), "{events:?}");
        assert!(events.iter().all(|e| (e.lat - 52.257).abs() < 0.01));
        assert!(events.iter().all(|e| e.receiver_id == "phx-v4-x"));
    }

    #[test]
    fn rtl433_lines_become_ism_packets_and_garbage_is_skipped() {
        let c = ctx("ism433", 433_920_000);
        let line = r#"{"time":"2026-12-07 10:00:00","model":"Acurite-Tower","id":2914,"channel":"B","battery_ok":1,"temperature_C":28.4,"humidity":21,"mic":"CHECKSUM","freq":433.95,"rssi":-3.1,"snr":18.25,"noise":-21.3}"#;
        let ev = parse_rtl433_line(line, &c, 42).unwrap();
        assert_eq!(ev.kind, "ism");
        assert_eq!(ev.decoder, "rtl_433");
        assert_eq!(ev.ts_unix_ms, 42);
        assert_eq!(ev.freq_hz, 433_950_000);
        assert_eq!(ev.snr_db, 18.25);
        assert_eq!(ev.band, "ism433");
        assert_eq!(
            ev.untrusted_text,
            "Acurite-Tower id 2914 channel B 28.4 C 21%"
        );
        let payload: Value = serde_json::from_str(&ev.payload_json).unwrap();
        assert_eq!(payload["model"], "Acurite-Tower");

        let no_snr =
            parse_rtl433_line(r#"{"model":"Generic-Remote","id":7,"cmd":3}"#, &c, 1).unwrap();
        assert_eq!((no_snr.snr_db, no_snr.freq_hz), (0.0, 433_920_000));
        assert!(no_snr.untrusted_text.contains("cmd 3"));

        for bad in [
            "",
            "rtl_433 version 23.11",
            r#"{"model":"Trunc"#,
            r#"["model"]"#,
            r#"{"id":5}"#,
            r#"{"model":""}"#,
        ] {
            assert!(parse_rtl433_line(bad, &c, 1).is_none(), "{bad}");
        }
        let long = format!(r#"{{"model":"{}"}}"#, "X".repeat(400));
        assert_eq!(
            parse_rtl433_line(&long, &c, 1)
                .unwrap()
                .untrusted_text
                .len(),
            MAX_UNTRUSTED_TEXT
        );
    }

    #[test]
    fn redsea_groups_merge_per_station_and_repeats_are_throttled() {
        let c = ctx("fm", 98_700_000);
        let mut asm = RdsAssembler::default();
        let ps = r#"{"pi":"0x54A8","group":"0A","tp":false,"prog_type":"News","ps":"KJZZ    "}"#;
        let rt = r#"{"pi":"0x54A8","group":"2A","radiotext":"Morning Edition on KJZZ"}"#;

        // First PS observation stays pending until a second matching frame confirms it.
        assert!(asm.accept(ps, &c, 0, 21.5).is_none());
        let first = asm.accept(ps, &c, 400, 21.5).unwrap();
        assert_eq!(first.kind, "rds");
        assert_eq!(first.decoder, "redsea");
        assert_eq!(first.freq_hz, 98_700_000);
        assert_eq!(first.snr_db, 21.5);
        assert_eq!(first.untrusted_text, "KJZZ");

        assert!(
            asm.accept(ps, &c, 1_000, 21.5).is_none(),
            "identical repeat"
        );
        // First radiotext acquisition upgrades immediately even within RDS_MIN_EMIT_MS.
        let merged = asm.accept(rt, &c, 1_100, 21.5).unwrap();
        assert_eq!(merged.untrusted_text, "KJZZ Morning Edition on KJZZ");
        let payload: Value = serde_json::from_str(&merged.payload_json).unwrap();
        assert_eq!(payload["pi"], "0x54A8");
        assert_eq!(payload["ps"], "KJZZ");
        assert_eq!(payload["prog_type"], "News");

        // Subsequent RT changes respect RDS_MIN_EMIT_MS.
        let rt2 = r#"{"pi":"0x54A8","group":"2A","radiotext":"All Things\nConsidered"}"#;
        assert!(asm.accept(rt2, &c, 2_000, 21.5).is_none());
        let updated = asm.accept(rt2, &c, 1_100 + RDS_MIN_EMIT_MS, 21.5).unwrap();
        assert_eq!(updated.untrusted_text, "KJZZ All Things Considered");

        assert!(asm.accept(ps, &c, 20_000, 21.5).is_none());
        assert!(
            asm.accept(rt2, &c, 1_100 + RDS_MIN_EMIT_MS + RDS_REPEAT_MS - 1, 21.5)
                .is_none()
        );
        assert!(
            asm.accept(rt2, &c, 1_100 + RDS_MIN_EMIT_MS + RDS_REPEAT_MS, 21.5)
                .is_some(),
            "unchanged heartbeat after RDS_REPEAT_MS"
        );

        let other = r#"{"pi":"0x1234","ps":"KBAQ"}"#;
        assert!(asm.accept(other, &c, 6_200, 21.5).is_none());
        assert!(
            asm.accept(other, &c, 6_500, 21.5).is_some(),
            "per-station state confirms independently"
        );

        for bad in [
            "garbage",
            r#"{"pi":"0x54A8","group":"1A"}"#,
            r#"{"group":"0A","ps":"NOPI"}"#,
            r#"{"pi":"0x54A8","ps":"#,
            r#"{"pi":"0x54A8","ps":"   "}"#,
            r#"{"pi":"0x54A8","ps":"bad\u0007ps"}"#,
            "[]",
        ] {
            assert!(asm.accept(bad, &c, 90_000, 0.0).is_none(), "{bad}");
        }
        assert!(
            asm.accept(r#"{"pi":"0x9999","ps":"X"}"#, &c, 90_000, f32::NAN)
                .is_none()
        );
        let nan = asm
            .accept(r#"{"pi":"0x9999","ps":"X"}"#, &c, 90_300, f32::NAN)
            .unwrap();
        assert_eq!(nan.snr_db, 0.0);
    }

    #[test]
    fn rds_rejects_single_corrupted_ps_and_rate_limits_scrolling_ps() {
        assert!(RdsPipe::args().iter().any(|a| a == "--no-fec"));
        let c = ctx("fm", 97_900_000);
        let mut asm = RdsAssembler::default();

        // Confirm legitimate PS "98KUPD".
        assert!(
            asm.accept(r#"{"pi":"0x2E1A","ps":"98KUPD  "}"#, &c, 0, 18.0)
                .is_none()
        );
        let ev = asm
            .accept(r#"{"pi":"0x2E1A","ps":"98KUPD  "}"#, &c, 500, 18.0)
            .unwrap();
        assert_eq!(ev.untrusted_text, "98KUPD");

        // Single-frame corrupted fragments never overwrite station PS or leak into payload_json.
        assert!(
            asm.accept(
                r#"{"pi":"0x2E1A","ps":"The Goy ","radiotext":"98KUPD Real Rock"}"#,
                &c,
                500 + RDS_MIN_EMIT_MS,
                18.0
            )
            .is_some_and(|e| {
                let p: Value = serde_json::from_str(&e.payload_json).unwrap();
                e.untrusted_text == "98KUPD 98KUPD Real Rock" && p["ps"] == "98KUPD"
            })
        );
        assert!(
            asm.accept(
                r#"{"pi":"0x2E1A","ps":"977-199@"}"#,
                &c,
                500 + RDS_MIN_EMIT_MS * 2,
                18.0
            )
            .is_none()
        );

        // Rapid scrolling PS pages (2-of-2 confirmed) are still capped to RDS_MIN_EMIT_MS.
        let t = 500 + RDS_MIN_EMIT_MS * 2 + 1_000;
        assert!(
            asm.accept(r#"{"pi":"0x2E1A","ps":"ROCK    "}"#, &c, t, 18.0)
                .is_none()
        );
        let page1 = asm
            .accept(r#"{"pi":"0x2E1A","ps":"ROCK    "}"#, &c, t + 400, 18.0)
            .unwrap();
        assert_eq!(page1.untrusted_text, "ROCK 98KUPD Real Rock");

        // Next scrolling page 2 seconds later confirms internally, but does not spam the archive.
        assert!(
            asm.accept(r#"{"pi":"0x2E1A","ps":"PHX     "}"#, &c, t + 2_000, 18.0)
                .is_none()
        );
        assert!(
            asm.accept(r#"{"pi":"0x2E1A","ps":"PHX     "}"#, &c, t + 2_400, 18.0)
                .is_none()
        );
        // flush() emits pending confirmed changes (e.g. at end of short corpus replay).
        let flushed = asm.flush(&c, t + 2_500, 18.0);
        assert_eq!(flushed.len(), 1);
        assert_eq!(flushed[0].untrusted_text, "PHX 98KUPD Real Rock");
        assert!(asm.flush(&c, t + 2_600, 18.0).is_empty());
    }

    fn fake_decoder(name: &str, body: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("sparks-decoders-{}-{name}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join(name);
        std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        path
    }

    #[test]
    fn rtl433_pipe_feeds_stdin_and_parses_stdout() {
        let script = fake_decoder(
            "rtl_433",
            r#"echo "$@" > "$(dirname "$0")/args"
head -c 8 > /dev/null
echo 'not json'
echo '{"model":"Acurite-Tower","id":2914,"temperature_C":28.4,"snr":12.5}'
cat > /dev/null"#,
        );
        let mut pipe = Rtl433Pipe::spawn(
            script.to_str().unwrap(),
            2_400_000,
            433_920_000,
            ctx("ism433", 433_920_000),
        )
        .unwrap();
        pipe.feed(&[127u8; 4096]);
        let events = pipe.finish(Duration::from_secs(5), 7);
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0].snr_db, 12.5);
        let args = std::fs::read_to_string(script.with_file_name("args")).unwrap();
        assert_eq!(
            args.trim(),
            "-r cu8:- -s 2400000 -f 433920000 -F json -M level"
        );
        std::fs::remove_dir_all(script.parent().unwrap()).unwrap();
    }

    #[test]
    fn redsea_pipe_runs_mpx_through_child_and_throttles() {
        let script = fake_decoder(
            "redsea",
            r#"head -c 64 > /dev/null
for i in 1 2 3; do echo '{"pi":"0x54A8","group":"0A","ps":"KJZZ    "}'; done
cat > /dev/null"#,
        );
        let mut pipe = RdsPipe::spawn(
            script.to_str().unwrap(),
            2_400_000,
            0.0,
            ctx("fm", 98_700_000),
        )
        .unwrap();
        pipe.feed(
            &sparks_dsp::VirtualIq::new(2_400_000, 3)
                .noise_floor_dbfs(-40.0)
                .next_cu8(240_000),
        );
        assert!(pipe.pilot_snr_db.is_finite());
        let events = pipe.finish(Duration::from_secs(5), 1);
        assert_eq!(events.len(), 1, "three identical groups throttle to one");
        assert_eq!(events[0].untrusted_text, "KJZZ");
        std::fs::remove_dir_all(script.parent().unwrap()).unwrap();
    }

    #[test]
    fn missing_binaries_degrade_to_none() {
        let missing = "/nonexistent/sparks-test-rtl_433";
        assert!(Rtl433Pipe::spawn(missing, 2_400_000, 433_920_000, ctx("ism433", 0)).is_none());
        assert!(Rtl433Pipe::spawn(missing, 2_400_000, 433_920_000, ctx("ism433", 0)).is_none());
        assert!(
            RdsPipe::spawn(
                "/nonexistent/sparks-test-redsea",
                2_400_000,
                0.0,
                ctx("fm", 0)
            )
            .is_none()
        );
        assert!(
            RdsPipe::spawn("/bin/true", 2_400_000, 5_000_000.0, ctx("fm", 0)).is_none(),
            "offset outside the span"
        );
    }

    #[test]
    fn decoder_line_queue_drops_excess_without_blocking_child_exit() {
        let mut child = SupervisedChild::spawn(
            "test",
            "/usr/bin/seq",
            &[(OUTPUT_QUEUE_LINES + 256).to_string()],
        )
        .unwrap();
        child.child.wait().unwrap();
        child.reader.take().unwrap().join().unwrap();
        assert_eq!(child.take_lines().len(), OUTPUT_QUEUE_LINES);
    }

    #[test]
    fn exited_decoder_restarts_after_backoff_and_retains_final_lines() {
        let mut child = SupervisedChild::spawn("test", "/bin/echo", &["last".into()]).unwrap();
        let pid = child.child.id();
        child.child.wait().unwrap();
        child.next_restart = Instant::now() + Duration::from_secs(5);
        let mut lines = child.take_lines();
        assert_eq!(child.child.id(), pid);
        child.next_restart = Instant::now();
        lines.extend(child.take_lines());
        assert_eq!(lines, ["last"]);
        assert_ne!(child.child.id(), pid);
    }

    #[test]
    fn rbds_fields_and_debounce_survive_reopening_frequency() {
        let c = ctx("fm", 99_900_000);
        let make = || RdsPipe::spawn("/bin/cat", 2_400_000, 0.0, c.clone()).unwrap();
        let mut pipe = make();
        let line = r#"{"pi":"1234","callsign":"KUPD","di":{"stereo":true},"is_music":false,"prog_type":"Rock","radiotext":"Track 1"}"#.to_owned();
        let events = pipe.accept_lines(std::slice::from_ref(&line), 1000);
        assert_eq!(events[0].untrusted_text, "KUPD Track 1");
        let obj: Value = serde_json::from_str(&events[0].payload_json).unwrap();
        assert_eq!(
            (obj["stereo"].as_bool(), obj["is_music"].as_bool()),
            (Some(true), Some(false))
        );
        let (freq, history, _) = pipe.finish_live(Duration::from_secs(1), 1010);
        assert_eq!(freq, c.freq_hz);
        let mut next = make();
        next.restore(history);
        assert!(next.accept_lines(&[line], 59_000).is_empty());
    }

    #[test]
    fn dropping_a_pipe_kills_and_reaps_the_child() {
        let script = fake_decoder("sleeper", "exec sleep 30");
        let mut pipe = Rtl433Pipe::spawn(
            script.to_str().unwrap(),
            2_400_000,
            433_920_000,
            ctx("ism433", 0),
        )
        .unwrap();
        let pid = pipe.child.child.id();
        for _ in 0..(INPUT_QUEUE_CHUNKS * 4) {
            pipe.feed(&[0u8; 1 << 20]);
        }
        assert!(pipe.child.dropped_chunks > 0);
        let started = Instant::now();
        drop(pipe);
        assert!(started.elapsed() < Duration::from_secs(5));
        assert!(
            !PathBuf::from(format!("/proc/{pid}")).exists(),
            "child reaped"
        );
        std::fs::remove_dir_all(script.parent().unwrap()).unwrap();
    }
}
