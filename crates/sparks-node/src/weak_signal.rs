//! FT8 / FT4 / WSPR slot decoders: a linear USB front end accumulates 12 kHz audio per UTC slot
//! and a bounded background worker runs `decode_ft8` or `wsprd` on each completed slot.

use std::collections::{HashSet, VecDeque};
use std::io::{Read, Write};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, SyncSender, TrySendError, sync_channel};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use serde::Serialize;
use sparks_dsp::{
    BASEBAND_RATE_HZ, ChannelizerConfig, NcoFirChannelizer, SsbCwDemodulator, WEAK_SIGNAL_RATE_HZ,
    encode_wav_12k,
};
use sparks_proto::pb;
use tracing::{debug, warn};

use crate::decoders::{
    DecoderContext, DecoderContract, DecoderTarget, FT4_CONTRACT, FT8_CONTRACT, WSPR_CONTRACT,
    decoder_program, read_lossy_lines, truncate_chars, warn_missing_once,
};
use crate::util::event_id;

pub const FT8_BIN_ENV: &str = "SPARKS_FT8_BIN";
pub const WSPRD_BIN_ENV: &str = "SPARKS_WSPRD_BIN";
/// Weak-signal pipes attached to one receiver at most, across all three modes.
pub const MAX_WEAK_SIGNAL_PIPES: usize = 3;
/// A slot is decoded only when at least this fraction of its samples arrived.
const MIN_SLOT_COVERAGE: f64 = 0.7;
/// 32 000 IQ samples: a whole number of 12 kHz audio samples at 240 kS/s, 960 kS/s and 2.4 MS/s.
const FRONT_END_BLOCK_BYTES: usize = 64_000;
/// The 12 kHz grid follows its own sample count and re-anchors to the wall clock only past this
/// slip (75 ms); USB timestamp jitter stays well inside it.
const MAX_GRID_SLIP_SAMPLES: i64 = 900;
/// Channelizer pre-filter around the dial; the USB product detector shapes `200..3100 Hz`.
const CHANNEL_CUTOFF_HZ: f64 = 4_000.0;
const MAX_STDOUT_BYTES: u64 = 256 * 1024;
const MAX_LINES_PER_SLOT: usize = 512;
const EVENT_QUEUE: usize = 1_024;
const DEDUP_KEYS: usize = 4_096;
const POLL: Duration = Duration::from_millis(20);
const MAX_UNTRUSTED_TEXT: usize = 160;
const MAX_MESSAGE_CHARS: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum WeakSignalMode {
    Ft8,
    Ft4,
    Wspr,
}

impl WeakSignalMode {
    /// Attach order when [`MAX_WEAK_SIGNAL_PIPES`] caps a receiver.
    pub const ALL: [Self; 3] = [Self::Ft8, Self::Ft4, Self::Wspr];

    /// UTC slot length: FT8 15 s, FT4 7.5 s, WSPR the even-minute 120 s.
    pub fn slot_ms(self) -> i64 {
        match self {
            Self::Ft8 => 15_000,
            Self::Ft4 => 7_500,
            Self::Wspr => 120_000,
        }
    }

    pub fn kind(self) -> &'static str {
        match self {
            Self::Ft8 => "ft8",
            Self::Ft4 => "ft4",
            Self::Wspr => "wspr",
        }
    }

    pub fn decoder(self) -> &'static str {
        match self {
            Self::Ft8 | Self::Ft4 => "ft8_lib",
            Self::Wspr => "wsprd",
        }
    }

    pub fn contract(self) -> &'static DecoderContract {
        match self {
            Self::Ft8 => &FT8_CONTRACT,
            Self::Ft4 => &FT4_CONTRACT,
            Self::Wspr => &WSPR_CONTRACT,
        }
    }

    /// Decoder wall-clock budget per slot before it is killed.
    pub fn timeout(self) -> Duration {
        match self {
            Self::Ft8 | Self::Ft4 => Duration::from_secs(10),
            Self::Wspr => Duration::from_secs(40),
        }
    }

    /// Occupied bandwidth of one transmission.
    pub fn signal_bw_hz(self) -> u32 {
        match self {
            Self::Ft8 => 50,
            Self::Ft4 => 90,
            Self::Wspr => 6,
        }
    }

    /// The configured decoder binary (`SPARKS_FT8_BIN` / `SPARKS_WSPRD_BIN`).
    pub fn program(self) -> String {
        match self {
            Self::Ft8 | Self::Ft4 => decoder_program(FT8_BIN_ENV, "decode_ft8"),
            Self::Wspr => decoder_program(WSPRD_BIN_ENV, "wsprd"),
        }
    }

    pub fn args(self, wav: &Path, data_dir: &Path, dial_freq_hz: u64) -> Vec<String> {
        let wav = wav.to_string_lossy().into_owned();
        match self {
            Self::Ft8 => vec![wav],
            Self::Ft4 => vec!["-ft4".into(), wav],
            Self::Wspr => vec![
                "-a".into(),
                data_dir.to_string_lossy().into_owned(),
                "-w".into(),
                "-f".into(),
                format!("{:.6}", dial_freq_hz as f64 / 1e6),
                wav,
            ],
        }
    }
}

/// Every weak-signal decoder a receiver at `center_hz` / `sample_rate_hz` with `taps` scheduled
/// should run, capped at [`MAX_WEAK_SIGNAL_PIPES`]: explicit taps of every mode first, then the
/// standard dials in span, each group in [`WeakSignalMode::ALL`] order.
pub fn weak_signal_targets(
    center_hz: u64,
    sample_rate_hz: u32,
    taps: &[pb::TapSpec],
) -> Vec<(WeakSignalMode, DecoderTarget)> {
    let (explicit, auto): (Vec<_>, Vec<_>) = WeakSignalMode::ALL
        .into_iter()
        .flat_map(|mode| {
            mode.contract()
                .targets(center_hz, sample_rate_hz, taps)
                .into_iter()
                .map(move |target| (mode, target))
        })
        .partition(|(_, target)| target.tap.is_some());
    explicit
        .into_iter()
        .chain(auto)
        .take(MAX_WEAK_SIGNAL_PIPES)
        .collect()
}

/// One decoded transmission, as carried in the event's `payload_json`.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct WeakSignalDecode {
    pub mode: WeakSignalMode,
    pub dial_freq_hz: u64,
    /// True RF frequency of the transmission: dial plus audio offset.
    pub rf_freq_hz: u64,
    pub audio_offset_hz: f64,
    pub snr_db: f32,
    pub dt_sec: f32,
    pub drift_hz: Option<i32>,
    pub power_dbm: Option<i32>,
    pub tx_callsign: Option<String>,
    pub tx_grid: Option<String>,
    pub message: String,
}

/// An amateur callsign's base call (portable affixes such as `/P` or `VE3/` stripped), or `None`
/// for anything that is not one: grids, reports, `CQ` modifiers, unresolved `<...>` hashes.
pub fn sanitize_callsign(token: &str) -> Option<String> {
    let token = token
        .strip_prefix('<')
        .and_then(|t| t.strip_suffix('>'))
        .unwrap_or(token)
        .to_ascii_uppercase();
    if !(3..=13).contains(&token.len())
        || !token
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'/')
    {
        return None;
    }
    let parts: Vec<&str> = token.split('/').collect();
    if parts.iter().any(|p| p.is_empty()) {
        return None;
    }
    // Core's `ham::compound_callsign` tie-break: in `A/B` a callsign-shaped `B` is the base
    // (`VP2E/K1A`), otherwise `B` is a portable suffix (`/P`, `/QRP`, `/7`).
    let base = match parts.as_slice() {
        [one] => one,
        [_, b] if is_base_callsign(b) => b,
        [a, _] => a,
        [_, b, _] => b,
        _ => return None,
    };
    is_base_callsign(base).then(|| base.to_string())
}

/// `{1-3 char prefix with a letter}{digit}{1-4 letters}`, e.g. `W7ARA`, `2E0ABC`, `3DA0RS`, but
/// never a 6-character locator such as `FN42AB` that happens to share the shape.
fn is_base_callsign(call: &str) -> bool {
    let b = call.as_bytes();
    if !(3..=7).contains(&b.len())
        || !b.iter().all(u8::is_ascii_alphanumeric)
        || (b.len() == 6 && maidenhead(call).is_some())
    {
        return false;
    }
    let Some(digit) = b.iter().rposition(u8::is_ascii_digit) else {
        return false;
    };
    let (prefix, suffix) = (&b[..digit], &b[digit + 1..]);
    (1..=3).contains(&prefix.len())
        && prefix.iter().any(u8::is_ascii_alphabetic)
        && (1..=4).contains(&suffix.len())
        && suffix.iter().all(u8::is_ascii_alphabetic)
}

/// A 4-character Maidenhead square `[A-R]{2}[0-9]{2}`. `RR73` matches that shape but is the FT8
/// sign-off, never a grid.
pub fn maidenhead4(token: &str) -> Option<String> {
    let b = token.as_bytes();
    let ok = b.len() == 4
        && b[..2].iter().all(|c| (b'A'..=b'R').contains(c))
        && b[2..].iter().all(u8::is_ascii_digit)
        && token != "RR73";
    ok.then(|| token.to_string())
}

/// A 4- or 6-character Maidenhead locator (`DM33`, `FN42AB`).
pub fn maidenhead(token: &str) -> Option<String> {
    if token.len() == 6 {
        let (square, sub) = token.split_at(4);
        let sub = sub.to_ascii_uppercase();
        let sub_ok = sub.bytes().all(|c| (b'A'..=b'X').contains(&c));
        return maidenhead4(square)
            .filter(|_| sub_ok)
            .map(|s| format!("{s}{sub}"));
    }
    maidenhead4(token)
}

fn clean_message(tokens: &[&str]) -> String {
    let joined = tokens.join(" ");
    truncate_chars(
        &joined
            .chars()
            .filter(|c| c.is_ascii_graphic() || *c == ' ')
            .collect::<String>(),
        MAX_MESSAGE_CHARS,
    )
}

/// Sender callsign and grid of a standard FT8/FT4 message: `CQ [DIR] <TX> [GRID]`,
/// `QRZ|DE <TX> [GRID]` or `<RX> <TX> [GRID|REPORT|RRR|RR73|73]`.
fn parse_ftx_message(message: &str) -> (Option<String>, Option<String>) {
    let t: Vec<&str> = message.split_whitespace().collect();
    match t.as_slice() {
        ["QRZ" | "DE", tx, rest @ ..] if rest.len() <= 1 => {
            let tx = sanitize_callsign(tx);
            let grid = tx.as_ref().and(rest.first()).and_then(|g| maidenhead4(g));
            (tx, grid)
        }
        ["CQ", rest @ ..] => {
            let at = usize::from(
                rest.len() >= 2
                    && sanitize_callsign(rest[0]).is_none()
                    && sanitize_callsign(rest[1]).is_some(),
            );
            let tx = rest.get(at).and_then(|c| sanitize_callsign(c));
            let grid = tx
                .as_ref()
                .and(rest.get(at + 1))
                .and_then(|g| maidenhead4(g));
            (tx, grid)
        }
        [rx, tx, rest @ ..]
            if rest.len() <= 1 && (rx.starts_with('<') || sanitize_callsign(rx).is_some()) =>
        {
            let tx = sanitize_callsign(tx);
            let grid = tx.as_ref().and(rest.first()).and_then(|g| maidenhead4(g));
            (tx, grid)
        }
        _ => (None, None),
    }
}

/// Parses one `decode_ft8` line: `HHMMSS +12.5 +0.15 1420 ~  CQ W7ARA DM33`.
pub fn parse_ft8_line(
    line: &str,
    mode: WeakSignalMode,
    dial_freq_hz: u64,
) -> Option<WeakSignalDecode> {
    let t: Vec<&str> = line.split_whitespace().collect();
    if t.len() < 6 || t[4] != "~" || t[0].len() != 6 || !t[0].bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let snr_db: f32 = t[1].parse().ok().filter(|v: &f32| v.is_finite())?;
    let dt_sec: f32 = t[2].parse().ok().filter(|v: &f32| v.is_finite())?;
    let audio_offset_hz: f64 = t[3]
        .parse()
        .ok()
        .filter(|v: &f64| (0.0..=6_000.0).contains(v))?;
    let message = clean_message(&t[5..]);
    if message.is_empty() || message.starts_with("Error [") {
        return None;
    }
    let (tx_callsign, tx_grid) = parse_ftx_message(&message);
    Some(WeakSignalDecode {
        mode,
        dial_freq_hz,
        rf_freq_hz: dial_freq_hz + audio_offset_hz.round() as u64,
        audio_offset_hz,
        snr_db,
        dt_sec,
        drift_hz: None,
        power_dbm: None,
        tx_callsign,
        tx_grid,
        message,
    })
}

/// Parses one `wsprd` stdout line: `HHMM -22  0.3 14.097050  0  W7ARA DM33 23`.
pub fn parse_wsprd_line(line: &str, dial_freq_hz: u64) -> Option<WeakSignalDecode> {
    let t: Vec<&str> = line.split_whitespace().collect();
    if !(7..=8).contains(&t.len()) || t[0].len() != 4 || !t[0].bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let snr_db: f32 = t[1].parse().ok().filter(|v: &f32| v.is_finite())?;
    let dt_sec: f32 = t[2].parse().ok().filter(|v: &f32| v.is_finite())?;
    let freq_mhz: f64 = t[3]
        .parse()
        .ok()
        .filter(|v: &f64| *v > 0.0 && *v < 4_300.0)?;
    let drift_hz: i32 = t[4].parse().ok()?;
    let msg = &t[5..];
    let power_dbm: i32 = msg.last()?.parse().ok().filter(|p| (0..=60).contains(p))?;
    let tx_callsign = sanitize_callsign(msg[0]);
    let tx_grid = match msg.len() {
        3 => Some(maidenhead(msg[1])?),
        _ => None,
    };
    let rf_freq_hz = (freq_mhz * 1e6).round() as u64;
    Some(WeakSignalDecode {
        mode: WeakSignalMode::Wspr,
        dial_freq_hz,
        rf_freq_hz,
        audio_offset_hz: rf_freq_hz as f64 - dial_freq_hz as f64,
        snr_db,
        dt_sec,
        drift_hz: Some(drift_hz),
        power_dbm: Some(power_dbm),
        tx_callsign,
        tx_grid,
        message: clean_message(msg),
    })
}

fn parse_line(mode: WeakSignalMode, line: &str, dial_freq_hz: u64) -> Option<WeakSignalDecode> {
    match mode {
        WeakSignalMode::Ft8 | WeakSignalMode::Ft4 => parse_ft8_line(line, mode, dial_freq_hz),
        WeakSignalMode::Wspr => parse_wsprd_line(line, dial_freq_hz),
    }
}

/// `program` is a path to an existing file or a name found on `PATH`.
fn program_available(program: &str) -> bool {
    if program.contains('/') {
        return Path::new(program).is_file();
    }
    std::env::var_os("PATH")
        .is_some_and(|paths| std::env::split_paths(&paths).any(|d| d.join(program).is_file()))
}

fn private_dir(kind: &str) -> std::io::Result<PathBuf> {
    let dir = std::env::temp_dir().join(format!(
        "sparks-{kind}-{}",
        sparks_proto::new_uuid_v7().simple()
    ));
    std::fs::DirBuilder::new().mode(0o700).create(&dir)?;
    Ok(dir)
}

struct SlotJob {
    slot_id: i64,
    slot_start_ms: i64,
    audio: Vec<f32>,
}

struct SlotBuffer {
    slot_id: i64,
    samples: Vec<f32>,
    cursor: usize,
    filled: usize,
}

/// Everything the background worker needs to turn a slot into events.
struct Worker {
    mode: WeakSignalMode,
    program: String,
    dir: PathBuf,
    dial_freq_hz: u64,
    timeout: Duration,
    ctx: DecoderContext,
    shutdown: Arc<AtomicBool>,
    events: SyncSender<pb::DecodedPacketEvent>,
    seen: HashSet<(i64, Option<String>, String)>,
    seen_order: VecDeque<(i64, Option<String>, String)>,
}

impl Worker {
    fn run(mut self, jobs: Receiver<SlotJob>) {
        for job in jobs {
            if self.shutdown.load(Ordering::Acquire) {
                break;
            }
            match self.decode(&job) {
                Ok(lines) => self.emit(&job, &lines),
                Err(error) => warn!(
                    decoder = self.mode.decoder(),
                    slot = job.slot_id,
                    "weak-signal slot not decoded: {error:#}"
                ),
            }
        }
    }

    fn wav_name(&self, job: &SlotJob) -> String {
        match self.mode {
            // wsprd reads the date and time out of a `YYMMDD_HHMM.wav` name.
            WeakSignalMode::Wspr => chrono::DateTime::from_timestamp_millis(job.slot_start_ms)
                .map_or_else(
                    || format!("000000_{:04}.wav", job.slot_id.rem_euclid(10_000)),
                    |t| format!("{}.wav", t.format("%y%m%d_%H%M")),
                ),
            _ => format!("{}-{}.wav", self.mode.kind(), job.slot_id),
        }
    }

    fn decode(&self, job: &SlotJob) -> anyhow::Result<Vec<String>> {
        let wav = encode_wav_12k(&job.audio)?;
        let path = self.dir.join(self.wav_name(job));
        let written = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&path)
            .and_then(|mut f| f.write_all(&wav));
        let result = written
            .map_err(anyhow::Error::from)
            .and_then(|()| self.run_decoder(&path));
        let _ = std::fs::remove_file(&path);
        if self.mode == WeakSignalMode::Wspr {
            for log in ["ALL_WSPR.TXT", "wspr_spots.txt"] {
                let _ = std::fs::remove_file(self.dir.join(log));
            }
        }
        result
    }

    fn run_decoder(&self, wav: &Path) -> anyhow::Result<Vec<String>> {
        let args = self.mode.args(wav, &self.dir, self.dial_freq_hz);
        let start = || {
            Command::new(&self.program)
                .args(&args)
                .current_dir(&self.dir)
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .spawn()
        };
        let mut spawned = start();
        for _ in 0..5 {
            match &spawned {
                Err(e) if e.kind() == std::io::ErrorKind::ExecutableFileBusy => {
                    std::thread::sleep(POLL);
                    spawned = start();
                }
                _ => break,
            }
        }
        let mut child = spawned?;
        let mut stdout = child
            .stdout
            .take()
            .ok_or_else(|| anyhow::anyhow!("decoder stdout missing"))?;
        let reader = std::thread::Builder::new()
            .name(format!("sparks-{}-out", self.mode.kind()))
            .spawn(move || {
                let mut lines = Vec::new();
                read_lossy_lines((&mut stdout).take(MAX_STDOUT_BYTES), |line| {
                    if lines.len() < MAX_LINES_PER_SLOT {
                        lines.push(line);
                    }
                    true
                });
                let _ = std::io::copy(&mut stdout, &mut std::io::sink());
                lines
            });
        let reader = match reader {
            Ok(reader) => reader,
            Err(error) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(error.into());
            }
        };
        let deadline = Instant::now() + self.timeout;
        let mut killed = None;
        let mut exit = None;
        loop {
            match child.try_wait() {
                Ok(Some(status)) => {
                    exit = Some(status);
                    break;
                }
                Ok(None) if self.shutdown.load(Ordering::Acquire) => killed = Some("shutdown"),
                Ok(None) if Instant::now() >= deadline => killed = Some("timeout"),
                Ok(None) => {
                    std::thread::sleep(POLL);
                    continue;
                }
                Err(_) => killed = Some("wait error"),
            }
            if killed.is_some() {
                let _ = child.kill();
                let _ = child.wait();
                break;
            }
        }
        let lines = reader.join().unwrap_or_default();
        if let Some(why) = killed {
            warn!(
                decoder = self.mode.decoder(),
                slot = wav.display().to_string(),
                "decoder killed ({why}) after {:?}",
                self.timeout
            );
        } else if let Some(status) = exit.filter(|s| !s.success()) {
            warn!(
                mode = self.mode.kind(),
                code = ?status.code(),
                lines = lines.len(),
                "weak-signal decoder exited with non-zero status"
            );
            if lines.is_empty() {
                anyhow::bail!("{} exited with {status}", self.program);
            }
        }
        Ok(lines)
    }

    fn fresh(&mut self, key: (i64, Option<String>, String)) -> bool {
        if !self.seen.insert(key.clone()) {
            return false;
        }
        self.seen_order.push_back(key);
        if self.seen_order.len() > DEDUP_KEYS
            && let Some(old) = self.seen_order.pop_front()
        {
            self.seen.remove(&old);
        }
        true
    }

    fn emit(&mut self, job: &SlotJob, lines: &[String]) {
        for line in lines {
            let Some(decode) = parse_line(self.mode, line, self.dial_freq_hz) else {
                continue;
            };
            let key = (
                job.slot_id,
                decode.tx_callsign.clone(),
                decode.message.clone(),
            );
            if !self.fresh(key) {
                continue;
            }
            let event = weak_signal_event(&decode, job.slot_id, job.slot_start_ms, &self.ctx);
            if let Err(TrySendError::Full(_)) = self.events.try_send(event) {
                warn!(
                    decoder = self.mode.decoder(),
                    "weak-signal event queue full"
                );
            }
        }
        debug!(
            decoder = self.mode.decoder(),
            slot = job.slot_id,
            lines = lines.len(),
            "weak-signal slot decoded"
        );
    }
}

/// The telemetry event for one decode; `freq_hz` is always true RF, while the tuner LO and HF
/// front-end path ride along as provenance.
pub fn weak_signal_event(
    decode: &WeakSignalDecode,
    slot_id: i64,
    slot_start_ms: i64,
    ctx: &DecoderContext,
) -> pb::DecodedPacketEvent {
    let mode = decode.mode;
    let payload = serde_json::json!({
        "mode": mode.kind(),
        "decoder": mode.decoder(),
        "slot_id": slot_id,
        "slot_start_unix_ms": slot_start_ms,
        "dial_freq_hz": decode.dial_freq_hz,
        "rf_freq_hz": decode.rf_freq_hz,
        "audio_offset_hz": decode.audio_offset_hz,
        "tuner_freq_hz": ctx.tuner_freq_hz,
        "hf_frontend_mode": ctx.hf_frontend_mode,
        "tx_callsign": decode.tx_callsign,
        "tx_grid": decode.tx_grid,
        "snr_db": decode.snr_db,
        "dt_sec": decode.dt_sec,
        "drift_hz": decode.drift_hz,
        "power_dbm": decode.power_dbm,
        "message": decode.message,
    });
    pb::DecodedPacketEvent {
        event_id: event_id(),
        ts_unix_ms: slot_start_ms,
        receiver_id: ctx.receiver_id.clone(),
        site_tag: ctx.site_tag.clone(),
        watch_id: ctx.watch_id.clone(),
        band: sparks_proto::canonical_band_for_freq(decode.rf_freq_hz)
            .map_or_else(|| ctx.band.clone(), str::to_string),
        freq_hz: decode.rf_freq_hz,
        bw_hz: mode.signal_bw_hz(),
        snr_db: decode.snr_db,
        gain_db: ctx.gain_db,
        kind: mode.kind().into(),
        decoder: mode.decoder().into(),
        untrusted_text: truncate_chars(&decode.message, MAX_UNTRUSTED_TEXT),
        payload_json: payload.to_string(),
        replay: false,
    }
}

/// One FT8/FT4/WSPR decoder on one dial frequency of a receiver's span.
pub struct WeakSignalPipe {
    mode: WeakSignalMode,
    slot_ms: i64,
    channelizer: NcoFirChannelizer,
    demod: SsbCwDemodulator,
    slot: Option<SlotBuffer>,
    /// Absolute 12 kHz sample index (since the Unix epoch) of the next demodulated sample.
    next_grid_sample: Option<i64>,
    /// Zero samples left inside a slot by forward grid jumps, and samples discarded by backward
    /// ones; both stay 0 while the stream is continuous.
    grid_gap_samples: u64,
    grid_dropped_samples: u64,
    jobs: Option<SyncSender<SlotJob>>,
    events: Receiver<pb::DecodedPacketEvent>,
    shutdown: Arc<AtomicBool>,
    worker: Option<JoinHandle<()>>,
    dir: PathBuf,
    dropped_slots: u64,
}

impl WeakSignalPipe {
    /// `None` when the decoder binary is missing, the dial is outside the capture, or the worker
    /// cannot start.
    pub fn spawn(
        mode: WeakSignalMode,
        program: &str,
        sample_rate_hz: u32,
        center_freq_hz: u64,
        dial_freq_hz: u64,
        ctx: DecoderContext,
    ) -> Option<Self> {
        Self::start(
            mode,
            program,
            (sample_rate_hz, center_freq_hz, dial_freq_hz),
            ctx,
            (mode.slot_ms(), mode.timeout()),
        )
    }

    fn start(
        mode: WeakSignalMode,
        program: &str,
        (sample_rate_hz, center_freq_hz, dial_freq_hz): (u32, u64, u64),
        ctx: DecoderContext,
        (slot_ms, timeout): (i64, Duration),
    ) -> Option<Self> {
        if !program_available(program) {
            warn_missing_once(mode.decoder(), program);
            return None;
        }
        let channelizer = NcoFirChannelizer::new(ChannelizerConfig {
            input_rate_hz: sample_rate_hz,
            offset_hz: dial_freq_hz as f64 - center_freq_hz as f64,
            output_rate_hz: BASEBAND_RATE_HZ,
            cutoff_hz: CHANNEL_CUTOFF_HZ,
        })
        .inspect_err(|error| warn!(decoder = mode.decoder(), "front end not built: {error:#}"))
        .ok()?;
        let dir = private_dir(mode.kind())
            .inspect_err(|error| warn!(decoder = mode.decoder(), "temp dir not created: {error}"))
            .ok()?;
        let (jobs, job_rx) = sync_channel::<SlotJob>(1);
        let (event_tx, events) = sync_channel(EVENT_QUEUE);
        let shutdown = Arc::new(AtomicBool::new(false));
        let worker = Worker {
            mode,
            program: program.to_string(),
            dir: dir.clone(),
            dial_freq_hz,
            timeout,
            ctx,
            shutdown: shutdown.clone(),
            events: event_tx,
            seen: HashSet::new(),
            seen_order: VecDeque::new(),
        };
        let handle = std::thread::Builder::new()
            .name(format!("sparks-{}", mode.kind()))
            .spawn(move || worker.run(job_rx));
        let handle = match handle {
            Ok(handle) => handle,
            Err(error) => {
                warn!(decoder = mode.decoder(), "worker not started: {error}");
                let _ = std::fs::remove_dir_all(&dir);
                return None;
            }
        };
        debug!(
            decoder = mode.decoder(),
            mode = mode.kind(),
            dial_freq_hz,
            "weak-signal pipe attached"
        );
        Some(Self {
            mode,
            slot_ms,
            channelizer,
            demod: SsbCwDemodulator::new_usb_weak_signal(),
            slot: None,
            next_grid_sample: None,
            grid_gap_samples: 0,
            grid_dropped_samples: 0,
            jobs: Some(jobs),
            events,
            shutdown,
            worker: Some(handle),
            dir,
            dropped_slots: 0,
        })
    }

    /// Channelizes and demodulates `cu8` whose first sample was taken at `wall_start_ms`;
    /// `discontinuous` marks IQ missing before it. Never blocks: a completed slot that finds the
    /// worker busy is dropped.
    pub fn feed(&mut self, cu8: &[u8], wall_start_ms: i64, discontinuous: bool) {
        self.anchor(wall_start_ms, discontinuous);
        for block in cu8[..cu8.len() & !1].chunks(FRONT_END_BLOCK_BYTES) {
            let baseband = self.channelizer.process_cu8(block);
            let audio = self.demod.process(&baseband);
            self.accept(&audio);
        }
    }

    fn slot_len(&self) -> i64 {
        self.slot_ms * i64::from(WEAK_SIGNAL_RATE_HZ) / 1_000
    }

    /// Keeps the grid counting samples across chunks; only a gap in the IQ or a wall-clock slip
    /// past [`MAX_GRID_SLIP_SAMPLES`] moves it back onto `wall_start_ms`.
    fn anchor(&mut self, wall_start_ms: i64, discontinuous: bool) {
        let wall = wall_start_ms * i64::from(WEAK_SIGNAL_RATE_HZ) / 1_000;
        match self.next_grid_sample {
            Some(next) if !discontinuous && (next - wall).abs() <= MAX_GRID_SLIP_SAMPLES => {}
            next => {
                if let Some(next) = next {
                    debug!(
                        decoder = self.mode.decoder(),
                        slip_samples = wall - next,
                        discontinuous,
                        "weak-signal grid re-anchored to the wall clock"
                    );
                }
                self.next_grid_sample = Some(wall);
            }
        }
    }

    /// Places audio on the absolute 12 kHz sample grid since the Unix epoch, so slot edges are
    /// exact integers rather than float comparisons. A grid that stepped back into an earlier
    /// slot starts that slot afresh.
    fn accept(&mut self, audio: &[f32]) {
        let Some(mut n) = self.next_grid_sample else {
            return;
        };
        let slot_len = self.slot_len();
        for &x in audio {
            let slot_id = n.div_euclid(slot_len);
            if self.slot.as_ref().is_none_or(|s| s.slot_id != slot_id) {
                self.rotate(slot_id);
            }
            let slot = self.slot.as_mut().expect("rotate installs a slot");
            let idx = n.rem_euclid(slot_len) as usize;
            if idx >= slot.cursor {
                if slot.filled > 0 {
                    self.grid_gap_samples += (idx - slot.cursor) as u64;
                }
                slot.samples[idx] = x;
                slot.cursor = idx + 1;
                slot.filled += 1;
            } else {
                self.grid_dropped_samples += 1;
            }
            n += 1;
        }
        self.next_grid_sample = Some(n);
    }

    fn rotate(&mut self, slot_id: i64) {
        let len = self.slot_len() as usize;
        let done = self.slot.replace(SlotBuffer {
            slot_id,
            samples: vec![0.0; len],
            cursor: 0,
            filled: 0,
        });
        let Some(done) = done else { return };
        if (done.filled as f64) < MIN_SLOT_COVERAGE * done.samples.len() as f64 {
            debug!(
                decoder = self.mode.decoder(),
                slot = done.slot_id,
                coverage = done.filled as f64 / done.samples.len() as f64,
                gap_samples = self.grid_gap_samples,
                dropped_samples = self.grid_dropped_samples,
                "skipping partial weak-signal slot"
            );
            return;
        }
        let job = SlotJob {
            slot_id: done.slot_id,
            slot_start_ms: done.slot_id * self.slot_ms,
            audio: done.samples,
        };
        match self.jobs.as_ref().map(|jobs| jobs.try_send(job)) {
            Some(Err(TrySendError::Full(_))) => {
                self.dropped_slots += 1;
                warn!(
                    decoder = self.mode.decoder(),
                    dropped = self.dropped_slots,
                    "weak-signal decoder busy; dropping slot"
                );
            }
            Some(Err(TrySendError::Disconnected(_))) => self.jobs = None,
            Some(Ok(())) | None => {}
        }
    }

    pub fn drain(&mut self) -> Vec<pb::DecodedPacketEvent> {
        self.events.try_iter().collect()
    }

    /// Events already decoded; the slot in progress and any decode in flight are abandoned.
    pub fn finish(mut self) -> Vec<pb::DecodedPacketEvent> {
        self.drain()
    }
}

impl Drop for WeakSignalPipe {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        self.jobs = None;
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use sparks_dsp::VirtualIq;

    use super::*;

    const DIAL: u64 = 14_074_000;
    const RATE: u32 = 48_000;
    /// 2023-11-14T22:14:00Z: a multiple of 120 s, so a slot of every mode starts here.
    const T0: i64 = 1_700_000_040_000;

    fn ctx() -> DecoderContext {
        DecoderContext {
            receiver_id: "phx-v4-00000001".into(),
            site_tag: "PHX".into(),
            watch_id: "watch-hf".into(),
            band: "hf".into(),
            freq_hz: DIAL,
            gain_db: 29.7,
            tuner_freq_hz: DIAL + 28_800_000,
            hf_frontend_mode: "v4_upconverter".into(),
        }
    }

    #[test]
    fn ft8_lines_parse_cq_directed_and_reports() {
        let d = parse_ft8_line(
            "221330 +12.5 +0.15 1420 ~  CQ W7ARA DM33",
            WeakSignalMode::Ft8,
            DIAL,
        )
        .unwrap();
        assert_eq!(d.snr_db, 12.5);
        assert_eq!(d.dt_sec, 0.15);
        assert_eq!(d.audio_offset_hz, 1_420.0);
        assert_eq!(d.rf_freq_hz, DIAL + 1_420);
        assert_eq!(d.tx_callsign.as_deref(), Some("W7ARA"));
        assert_eq!(d.tx_grid.as_deref(), Some("DM33"));
        assert_eq!(d.message, "CQ W7ARA DM33");

        let dx = parse_ft8_line(
            "000000 -03.0 -0.40 2010 ~  CQ DX K1ABC FN42",
            WeakSignalMode::Ft4,
            DIAL,
        )
        .unwrap();
        assert_eq!(
            (dx.tx_callsign.as_deref(), dx.tx_grid.as_deref()),
            (Some("K1ABC"), Some("FN42"))
        );
        assert_eq!(dx.snr_db, -3.0);
        assert_eq!(dx.mode, WeakSignalMode::Ft4);

        for (msg, call, grid) in [
            ("CQ POTA W7ARA DM33", Some("W7ARA"), Some("DM33")),
            ("CQ W7ARA", Some("W7ARA"), None),
            ("W1AW W7ARA DM33", Some("W7ARA"), Some("DM33")),
            ("W1AW W7ARA -12", Some("W7ARA"), None),
            ("W1AW W7ARA R-12", Some("W7ARA"), None),
            ("W1AW W7ARA RRR", Some("W7ARA"), None),
            ("W1AW W7ARA 73", Some("W7ARA"), None),
            ("<...> 2E0ABC IO91", Some("2E0ABC"), Some("IO91")),
            ("W1AW <K1ABC/P> RR73", Some("K1ABC"), None),
            ("VE3/K1ABC W1AW FN31", Some("W1AW"), Some("FN31")),
            ("QRZ W7ARA DM33", Some("W7ARA"), Some("DM33")),
            ("DE W7ARA DM33", Some("W7ARA"), Some("DM33")),
            ("DE W7ARA", Some("W7ARA"), None),
            ("W1AW FN42AB", None, None),
            ("TNX BOB 73 GL", None, None),
            ("W1AW <...> RR73", None, None),
        ] {
            let line = format!("120015 +01.0 +0.10  900 ~  {msg}");
            let d = parse_ft8_line(&line, WeakSignalMode::Ft8, DIAL).unwrap();
            assert_eq!(d.tx_callsign.as_deref(), call, "{msg}");
            assert_eq!(d.tx_grid.as_deref(), grid, "{msg}");
        }
        for junk in [
            "",
            "<DecodeFinished>",
            "221330 +12.5 +0.15 1420 ~  Error [3] while unpacking!",
            "221330 +12.5 +0.15 1420 x  CQ W7ARA DM33",
            "22133 +12.5 +0.15 1420 ~  CQ W7ARA DM33",
            "221330 +12.5 +0.15 99999 ~  CQ W7ARA DM33",
            "221330 nan +0.15 1420 ~  CQ W7ARA DM33",
        ] {
            assert!(
                parse_ft8_line(junk, WeakSignalMode::Ft8, DIAL).is_none(),
                "{junk}"
            );
        }
    }

    #[test]
    fn rr73_is_never_a_grid() {
        assert_eq!(maidenhead4("RR73"), None);
        assert_eq!(maidenhead("RR73"), None);
        assert_eq!(maidenhead4("RR72").as_deref(), Some("RR72"));
        assert_eq!(maidenhead4("DM33").as_deref(), Some("DM33"));
        assert_eq!(maidenhead4("SM33"), None, "S is past R");
        assert_eq!(maidenhead4("dm33"), None);
        assert_eq!(maidenhead("FN42ab").as_deref(), Some("FN42AB"));
        assert_eq!(maidenhead("FN42AZ"), None);
        let d = parse_ft8_line(
            "221345 -08.0 +0.20 1100 ~  K1ABC W7ARA RR73",
            WeakSignalMode::Ft8,
            DIAL,
        )
        .unwrap();
        assert_eq!(d.tx_callsign.as_deref(), Some("W7ARA"));
        assert_eq!(d.tx_grid, None, "RR73 is a sign-off");
        let d = parse_ft8_line(
            "221345 -08.0 +0.20 1100 ~  CQ W7ARA RR73",
            WeakSignalMode::Ft8,
            DIAL,
        )
        .unwrap();
        assert_eq!(d.tx_grid, None);
        assert_eq!(sanitize_callsign("RR73"), None);
        assert_eq!(sanitize_callsign("DM33"), None);
    }

    #[test]
    fn callsigns_validate_and_strip_portable_affixes() {
        for (raw, base) in [
            ("W7ARA", Some("W7ARA")),
            ("w7ara", Some("W7ARA")),
            ("2E0ABC", Some("2E0ABC")),
            ("3DA0RS", Some("3DA0RS")),
            ("K1ABC/P", Some("K1ABC")),
            ("VE3/K1ABC", Some("K1ABC")),
            ("<K1ABC>", Some("K1ABC")),
            ("<...>", None),
            ("CQ", None),
            ("DX", None),
            ("POTA", None),
            ("73", None),
            ("R-12", None),
            ("K1ABC;rm", None),
            ("W1AW/P/QRP/X", None),
            ("FN42AB", None),
            ("DM33WX", None),
            ("dm33wx", None),
            ("VP2E/K1A", Some("K1A")),
            ("VP2MD/K1AB", Some("K1AB")),
            ("VP2E/W1AW", Some("W1AW")),
            ("W1AW/7", Some("W1AW")),
            ("W7ARA/QRP", Some("W7ARA")),
            ("VE3/W7ARA/P", Some("W7ARA")),
            ("W1AW/FN42AB", Some("W1AW")),
        ] {
            assert_eq!(sanitize_callsign(raw).as_deref(), base, "{raw}");
        }
    }

    #[test]
    fn wsprd_lines_parse_types_1_2_and_3() {
        let d =
            parse_wsprd_line("2214 -22  0.3  14.097050  0  W7ARA DM33 23 ", 14_095_600).unwrap();
        assert_eq!(d.mode, WeakSignalMode::Wspr);
        assert_eq!(d.rf_freq_hz, 14_097_050);
        assert_eq!(d.audio_offset_hz, 1_450.0);
        assert_eq!(d.snr_db, -22.0);
        assert_eq!(d.dt_sec, 0.3);
        assert_eq!(d.drift_hz, Some(0));
        assert_eq!(d.power_dbm, Some(23));
        assert_eq!(d.tx_callsign.as_deref(), Some("W7ARA"));
        assert_eq!(d.tx_grid.as_deref(), Some("DM33"));
        assert_eq!(d.message, "W7ARA DM33 23");

        let t2 = parse_wsprd_line("2214 -15 -0.9  14.097120 -1  PJ4/K1ABC 37", 14_095_600).unwrap();
        assert_eq!(
            (t2.tx_callsign.as_deref(), t2.tx_grid.as_deref()),
            (Some("K1ABC"), None)
        );
        assert_eq!((t2.drift_hz, t2.power_dbm), (Some(-1), Some(37)));

        let t3 =
            parse_wsprd_line("2214 -27  1.1  14.097001  1  <K1ABC> FN42ab 37", 14_095_600).unwrap();
        assert_eq!(
            (t3.tx_callsign.as_deref(), t3.tx_grid.as_deref()),
            (Some("K1ABC"), Some("FN42AB"))
        );

        for junk in [
            "<DecodeFinished>",
            "2214 -22  0.3  14.097050  0  W7ARA RR73 23",
            "2214 -22  0.3  14.097050  0  W7ARA DM33 99",
            "2214 -22  0.3  nope  0  W7ARA DM33 23",
            "22140 -22  0.3  14.097050  0  W7ARA DM33 23",
            "2214 -22  0.3  14.097050  0  23",
        ] {
            assert!(parse_wsprd_line(junk, 14_095_600).is_none(), "{junk}");
        }
    }

    #[test]
    fn event_keeps_rf_and_stamps_tuner_provenance() {
        let d = parse_ft8_line(
            "221330 +12.5 +0.15 1420 ~  CQ W7ARA DM33",
            WeakSignalMode::Ft8,
            DIAL,
        )
        .unwrap();
        let e = weak_signal_event(&d, 7, T0 + 7 * 15_000, &ctx());
        assert_eq!(
            e.freq_hz,
            DIAL + 1_420,
            "event freq is true RF, never the tuner LO"
        );
        assert_eq!((e.kind.as_str(), e.decoder.as_str()), ("ft8", "ft8_lib"));
        assert_eq!(e.band, "20m");
        assert_eq!(e.untrusted_text, "CQ W7ARA DM33");
        assert_eq!(e.ts_unix_ms, T0 + 105_000);
        let p: serde_json::Value = serde_json::from_str(&e.payload_json).unwrap();
        assert_eq!(p["rf_freq_hz"], DIAL + 1_420);
        assert_eq!(p["dial_freq_hz"], DIAL);
        assert_eq!(p["tuner_freq_hz"], DIAL + 28_800_000);
        assert_eq!(p["hf_frontend_mode"], "v4_upconverter");
        assert_eq!(p["tx_callsign"], "W7ARA");
        assert_eq!(p["tx_grid"], "DM33");
        assert_eq!(p["snr_db"], 12.5);
        assert_eq!(p["slot_id"], 7);
        assert_eq!(p["power_dbm"], serde_json::Value::Null);
    }

    #[test]
    fn modes_declare_slots_args_and_contracts() {
        let wav = Path::new("/d/x.wav");
        let dir = Path::new("/d");
        assert_eq!(WeakSignalMode::Ft8.args(wav, dir, DIAL), ["/d/x.wav"]);
        assert_eq!(
            WeakSignalMode::Ft4.args(wav, dir, DIAL),
            ["-ft4", "/d/x.wav"]
        );
        assert_eq!(
            WeakSignalMode::Wspr.args(wav, dir, 14_095_600),
            ["-a", "/d", "-w", "-f", "14.095600", "/d/x.wav"]
        );
        assert_eq!(
            WeakSignalMode::ALL.map(WeakSignalMode::slot_ms),
            [15_000, 7_500, 120_000]
        );
        for (mode, demod) in [
            (WeakSignalMode::Ft8, pb::DemodMode::Ft8),
            (WeakSignalMode::Ft4, pb::DemodMode::Ft4),
            (WeakSignalMode::Wspr, pb::DemodMode::Wspr),
        ] {
            let contract = mode.contract();
            let taps = [pb::TapSpec {
                freq_hz: 146_000_000,
                mode: demod as i32,
                ..Default::default()
            }];
            assert_eq!(contract.targets(146_000_000, 240_000, &taps).len(), 1);
        }
    }

    #[test]
    fn receivers_attach_at_most_three_weak_signal_pipes() {
        let dials = |center: u64, rate: u32, taps: &[pb::TapSpec]| -> Vec<(WeakSignalMode, u64)> {
            weak_signal_targets(center, rate, taps)
                .into_iter()
                .map(|(m, t)| (m, t.freq_hz))
                .collect()
        };
        assert_eq!(
            dials(14_080_000, 2_400_000, &[]),
            [
                (WeakSignalMode::Ft8, 14_074_000),
                (WeakSignalMode::Ft4, 14_080_000),
                (WeakSignalMode::Wspr, 14_095_600),
            ]
        );
        let explicit = pb::TapSpec {
            tap_id: "ft8-split".into(),
            freq_hz: 14_090_000,
            mode: pb::DemodMode::Ft8 as i32,
            ..Default::default()
        };
        assert_eq!(
            dials(14_080_000, 2_400_000, &[explicit]),
            [
                (WeakSignalMode::Ft8, 14_090_000),
                (WeakSignalMode::Ft8, 14_074_000),
                (WeakSignalMode::Ft4, 14_080_000),
            ]
        );
        let explicit_wspr = pb::TapSpec {
            tap_id: "wspr-20m".into(),
            freq_hz: 14_095_600,
            mode: pb::DemodMode::Wspr as i32,
            ..Default::default()
        };
        assert_eq!(
            dials(
                14_080_000,
                2_400_000,
                &[
                    pb::TapSpec {
                        tap_id: "ft8-split".into(),
                        freq_hz: 14_090_000,
                        mode: pb::DemodMode::Ft8 as i32,
                        ..Default::default()
                    },
                    explicit_wspr
                ]
            ),
            [
                (WeakSignalMode::Ft8, 14_090_000),
                (WeakSignalMode::Wspr, 14_095_600),
                (WeakSignalMode::Ft8, 14_074_000),
            ],
            "explicit taps outrank opportunistic dials"
        );
        assert!(dials(146_520_000, 2_400_000, &[]).is_empty());
        assert!(
            dials(14_080_000, 999_999, &[]).is_empty(),
            "unsupported non-rational rate"
        );
        assert!(
            !dials(14_080_000, 2_048_000, &[]).is_empty(),
            "2.048 MS/s supported via rational resampler"
        );
        assert_eq!(
            dials(7_050_000, 240_000, &[]),
            [
                (WeakSignalMode::Ft8, 7_074_000),
                (WeakSignalMode::Ft4, 7_047_500),
                (WeakSignalMode::Wspr, 7_038_600),
            ]
        );
    }

    struct Scratch(PathBuf);

    impl Scratch {
        fn new(tag: &str) -> Self {
            let dir = std::env::temp_dir().join(format!(
                "sparks-ws-test-{tag}-{}",
                sparks_proto::new_uuid_v7().simple()
            ));
            std::fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }

        /// An executable shell script that logs its argv and the WAV size, then prints `stdout`.
        fn script(&self, name: &str, body: &str) -> String {
            let path = self.0.join(name);
            let log = self.0.join(format!("{name}.log"));
            let text = format!(
                "#!/bin/sh\nfor a; do last=\"$a\"; done\nprintf '%s|%s\\n' \"$*\" \"$(wc -c < \"$last\")\" >> '{}'\n{body}\n",
                log.display()
            );
            std::fs::write(&path, text).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
            path.to_string_lossy().into_owned()
        }

        fn log(&self, name: &str) -> Vec<String> {
            std::fs::read_to_string(self.0.join(format!("{name}.log")))
                .unwrap_or_default()
                .lines()
                .map(str::to_string)
                .collect()
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// `secs` of 48 kS/s IQ with a USB tone `audio_hz` above `DIAL`, centered 10 kHz below it.
    fn iq(secs: f64, audio_hz: f64) -> Vec<u8> {
        VirtualIq::new(RATE, 5)
            .noise_floor_dbfs(-60.0)
            .tone(10_000.0 + audio_hz, -20.0)
            .next_cu8((f64::from(RATE) * secs) as usize)
    }

    fn feed_ms(pipe: &mut WeakSignalPipe, cu8: &[u8], start_ms: i64, chunk_ms: i64) {
        let bytes = (i64::from(RATE) * chunk_ms / 1_000 * 2) as usize;
        for (k, chunk) in cu8.chunks(bytes).enumerate() {
            pipe.feed(chunk, start_ms + k as i64 * chunk_ms, false);
        }
    }

    fn wait_events(pipe: &mut WeakSignalPipe, want: usize) -> Vec<pb::DecodedPacketEvent> {
        let deadline = Instant::now() + Duration::from_secs(20);
        let mut out = Vec::new();
        while out.len() < want && Instant::now() < deadline {
            out.extend(pipe.drain());
            std::thread::sleep(Duration::from_millis(20));
        }
        std::thread::sleep(Duration::from_millis(100));
        out.extend(pipe.drain());
        out
    }

    fn start(mode: WeakSignalMode, program: &str, slot_ms: i64) -> WeakSignalPipe {
        WeakSignalPipe::start(
            mode,
            program,
            (RATE, DIAL - 10_000, DIAL),
            ctx(),
            (slot_ms, Duration::from_secs(5)),
        )
        .unwrap()
    }

    #[test]
    fn ft8_pipe_decodes_whole_utc_slots_and_dedups() {
        let s = Scratch::new("ft8");
        let program = s.script(
            "decode_ft8",
            "echo '221330 +12.5 +0.15 1420 ~  CQ W7ARA DM33'\n\
             echo '221330 +12.5 +0.15 1420 ~  CQ W7ARA DM33'\n\
             echo '221330 -07.0 +0.40  810 ~  K1ABC W7ARA RR73'\n\
             echo 'garbage line'",
        );
        let mut pipe = start(WeakSignalMode::Ft8, &program, 1_000);
        let dir = pipe.dir.clone();
        assert_eq!(
            std::fs::metadata(&dir).unwrap().permissions().mode() & 0o777,
            0o700
        );
        // Starts mid-slot: slot 0 is half covered and skipped; slots 1 and 2 are whole.
        feed_ms(&mut pipe, &iq(2.8, 1_500.0), T0 + 500, 100);
        let events = wait_events(&mut pipe, 4);
        assert_eq!(events.len(), 4, "{events:#?}");
        let slots: Vec<i64> = events
            .iter()
            .map(|e| {
                serde_json::from_str::<serde_json::Value>(&e.payload_json).unwrap()["slot_id"]
                    .as_i64()
                    .unwrap()
            })
            .collect();
        let first = T0 / 1_000;
        assert_eq!(slots, [first + 1, first + 1, first + 2, first + 2]);
        let rr73 = &events[1];
        let p: serde_json::Value = serde_json::from_str(&rr73.payload_json).unwrap();
        assert_eq!(p["tx_callsign"], "W7ARA");
        assert_eq!(p["tx_grid"], serde_json::Value::Null);
        assert_eq!(rr73.freq_hz, DIAL + 810);
        assert!(
            events
                .iter()
                .all(|e| e.kind == "ft8" && e.decoder == "ft8_lib")
        );
        assert_eq!(events[0].ts_unix_ms, T0 + 1_000);

        let log = s.log("decode_ft8");
        assert_eq!(log.len(), 2, "{log:?}");
        for line in &log {
            let (args, size) = line.split_once('|').unwrap();
            assert!(!args.contains("-ft4"));
            assert!(args.ends_with(".wav"), "{args}");
            assert_eq!(size.trim(), "24044", "1 s of 12 kHz PCM16 + 44 byte header");
        }
        assert_eq!(
            std::fs::read_dir(&dir).unwrap().count(),
            0,
            "temp WAVs are deleted after each decode"
        );
        drop(pipe);
        assert!(!dir.exists(), "private dir removed on drop");
    }

    #[test]
    fn ft4_pipe_passes_the_ft4_flag() {
        let s = Scratch::new("ft4");
        let program = s.script(
            "decode_ft8",
            "echo '000007 -10.0 +0.05 1000 ~  CQ K1ABC FN42'",
        );
        let mut pipe = start(WeakSignalMode::Ft4, &program, 750);
        feed_ms(&mut pipe, &iq(1.6, 1_000.0), T0, 50);
        let events = wait_events(&mut pipe, 2);
        assert_eq!(events.len(), 2, "{events:#?}");
        assert!(
            events
                .iter()
                .all(|e| e.kind == "ft4" && e.freq_hz == DIAL + 1_000)
        );
        let log = s.log("decode_ft8");
        assert!(log.iter().all(|l| l.starts_with("-ft4 ")), "{log:?}");
    }

    #[test]
    fn wspr_pipe_names_wavs_by_utc_and_passes_the_dial() {
        let s = Scratch::new("wspr");
        let program = s.script(
            "wsprd",
            "echo '2214 -22  0.3  14.097050  0  W7ARA DM33 23 '\n\
             echo '<DecodeFinished>'\n\
             touch ALL_WSPR.TXT wspr_spots.txt hashtable.txt",
        );
        let mut pipe = WeakSignalPipe::start(
            WeakSignalMode::Wspr,
            &program,
            (RATE, 14_095_600 - 10_000, 14_095_600),
            ctx(),
            (1_000, Duration::from_secs(5)),
        )
        .unwrap();
        let dir = pipe.dir.clone();
        feed_ms(&mut pipe, &iq(1.5, 1_450.0), T0, 100);
        let events = wait_events(&mut pipe, 1);
        assert_eq!(events.len(), 1, "{events:#?}");
        let e = &events[0];
        assert_eq!((e.kind.as_str(), e.decoder.as_str()), ("wspr", "wsprd"));
        assert_eq!(e.freq_hz, 14_097_050);
        let p: serde_json::Value = serde_json::from_str(&e.payload_json).unwrap();
        assert_eq!(p["power_dbm"], 23);
        assert_eq!(p["tx_grid"], "DM33");
        assert_eq!(p["audio_offset_hz"], 1_450.0);
        let log = s.log("wsprd");
        assert_eq!(log.len(), 1);
        let args = log[0].split_once('|').unwrap().0;
        assert!(
            args.starts_with(&format!("-a {} -w -f 14.095600 ", dir.display())),
            "{args}"
        );
        assert!(args.ends_with("/231114_2214.wav"), "{args}");
        let left: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        assert_eq!(
            left,
            ["hashtable.txt"],
            "WAV and growing logs removed, hash table kept"
        );
    }

    #[test]
    #[ignore = "needs ft8_lib: SPARKS_TEST_FT8_LIB_DIR=<dir holding gen_ft8 and decode_ft8>"]
    fn real_ft8_lib_decodes_through_the_usb_front_end() {
        let lib = PathBuf::from(std::env::var("SPARKS_TEST_FT8_LIB_DIR").unwrap());
        let s = Scratch::new("real");
        let wav = s.0.join("cq.wav");
        let status = Command::new(lib.join("gen_ft8"))
            .args(["CQ W7ARA DM33", &wav.to_string_lossy(), "1500"])
            .stdout(Stdio::null())
            .status()
            .unwrap();
        assert!(status.success());
        let (rate, audio) = sparks_dsp::decode_wav_pcm_mono(&std::fs::read(&wav).unwrap()).unwrap();
        assert_eq!(rate, 12_000);
        // Real audio has both sidebands; mixing it to +10 kHz puts the dial there and the USB
        // front end keeps only the upper one.
        let iq: Vec<sparks_dsp::Complex32> = audio
            .iter()
            .flat_map(|&x| [x; 4])
            .enumerate()
            .map(|(n, x)| {
                let ph = std::f64::consts::TAU * 10_000.0 * n as f64 / f64::from(RATE);
                sparks_dsp::Complex32::new(0.3 * x * ph.cos() as f32, 0.3 * x * ph.sin() as f32)
            })
            .collect();
        let mut cu8 = sparks_dsp::complex_to_cu8(&iq);
        cu8.extend(vec![128u8; RATE as usize / 2]);
        let mut pipe = WeakSignalPipe::start(
            WeakSignalMode::Ft8,
            &lib.join("decode_ft8").to_string_lossy(),
            (RATE, DIAL - 10_000, DIAL),
            ctx(),
            (15_000, Duration::from_secs(10)),
        )
        .unwrap();
        feed_ms(&mut pipe, &cu8, T0, 250);
        let events = wait_events(&mut pipe, 1);
        assert_eq!(events.len(), 1, "{events:#?}");
        let p: serde_json::Value = serde_json::from_str(&events[0].payload_json).unwrap();
        assert_eq!(p["message"], "CQ W7ARA DM33");
        assert_eq!(p["tx_callsign"], "W7ARA");
        assert_eq!(p["tx_grid"], "DM33");
        assert!(
            events[0].freq_hz.abs_diff(DIAL + 1_500) <= 3,
            "{}",
            events[0].freq_hz
        );
        assert!(p["snr_db"].as_f64().unwrap() > 0.0);
    }

    #[test]
    fn busy_worker_drops_slots_and_drop_kills_a_hung_decoder() {
        let s = Scratch::new("hung");
        let program = s.script("decode_ft8", "exec sleep 30");
        let mut pipe = start(WeakSignalMode::Ft8, &program, 200);
        let dir = pipe.dir.clone();
        feed_ms(&mut pipe, &iq(1.5, 1_500.0), T0, 50);
        assert!(pipe.dropped_slots >= 3, "{}", pipe.dropped_slots);
        assert!(pipe.drain().is_empty());
        let started = Instant::now();
        drop(pipe);
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "{:?}",
            started.elapsed()
        );
        assert!(!dir.exists());
    }

    #[test]
    fn decoder_timeout_kills_the_child() {
        let s = Scratch::new("timeout");
        let program = s.script(
            "decode_ft8",
            "echo '221330 +02.0 +0.10 1500 ~  CQ W7ARA DM33'\nexec sleep 30",
        );
        let mut pipe = WeakSignalPipe::start(
            WeakSignalMode::Ft8,
            &program,
            (RATE, DIAL - 10_000, DIAL),
            ctx(),
            (1_000, Duration::from_millis(300)),
        )
        .unwrap();
        feed_ms(&mut pipe, &iq(2.2, 1_500.0), T0, 100);
        let started = Instant::now();
        let events = wait_events(&mut pipe, 1);
        assert_eq!(
            events.len(),
            1,
            "partial output before the kill still counts"
        );
        assert!(started.elapsed() < Duration::from_secs(3));
    }

    #[test]
    fn jittered_2m4_ticks_fill_a_15_s_slot_without_gaps_or_drops() {
        const FAST: u32 = 2_400_000;
        let s = Scratch::new("jitter");
        let program = s.script("decode_ft8", "true");
        let mut pipe = WeakSignalPipe::start(
            WeakSignalMode::Ft8,
            &program,
            (FAST, DIAL - 10_000, DIAL),
            ctx(),
            (15_000, Duration::from_secs(5)),
        )
        .unwrap();
        let tick = vec![128u8; FAST as usize * 2];
        let jitter_ms = [0, 3, -3, 1, -2, 2, -1, 3, -3, 0, 2, -2, 1, -1, 3];
        for (k, j) in jitter_ms.iter().enumerate() {
            pipe.feed(&tick, T0 + k as i64 * 1_000 + j, false);
        }
        let slot = pipe.slot.as_ref().unwrap();
        assert_eq!(slot.slot_id, T0 / 15_000);
        assert_eq!((slot.filled, slot.cursor), (180_000, 180_000));
        assert_eq!(pipe.grid_gap_samples, 0, "zero insertions");
        assert_eq!(pipe.grid_dropped_samples, 0, "sample drops");
        assert_eq!(pipe.next_grid_sample, Some((T0 + 15_000) * 12));
    }

    #[test]
    fn backward_clock_step_restarts_the_slot_and_keeps_decoding() {
        let s = Scratch::new("step");
        let program = s.script(
            "decode_ft8",
            "echo '221330 +12.5 +0.15 1420 ~  CQ W7ARA DM33'",
        );
        let mut pipe = start(WeakSignalMode::Ft8, &program, 1_000);
        feed_ms(&mut pipe, &iq(2.5, 1_500.0), T0, 100);
        let stepped = T0 + 2_500 - 60_000;
        feed_ms(&mut pipe, &iq(2.5, 1_500.0), stepped, 100);
        assert_eq!(
            pipe.grid_dropped_samples, 0,
            "no audio discarded waiting for the clock"
        );
        let slots: Vec<i64> = wait_events(&mut pipe, 3)
            .iter()
            .map(|e| {
                serde_json::from_str::<serde_json::Value>(&e.payload_json).unwrap()["slot_id"]
                    .as_i64()
                    .unwrap()
            })
            .collect();
        // Half-covered slots on either side of the step are skipped; whole ones decode.
        let (before, after) = (T0 / 1_000, stepped.div_euclid(1_000));
        assert_eq!(slots, [before, before + 1, after + 1]);
        assert_eq!(
            pipe.slot.as_ref().unwrap().slot_id,
            after + 2,
            "the grid kept counting after the step"
        );
    }

    #[test]
    fn grid_reanchors_only_on_gaps_and_large_slips() {
        let s = Scratch::new("anchor");
        let program = s.script("decode_ft8", "true");
        let mut pipe = start(WeakSignalMode::Ft8, &program, 15_000);
        let chunk = iq(0.1, 1_500.0);
        let grid = |ms: i64| ms * 12;
        pipe.feed(&chunk, T0, false);
        assert_eq!(pipe.next_grid_sample, Some(grid(T0 + 100)));
        pipe.feed(&chunk, T0 + 100 + 70, false);
        assert_eq!(
            pipe.next_grid_sample,
            Some(grid(T0 + 200)),
            "70 ms slip is jitter"
        );
        pipe.feed(&chunk, T0 + 200 + 5, true);
        assert_eq!(
            pipe.next_grid_sample,
            Some(grid(T0 + 305)),
            "IQ gap re-anchors"
        );
        pipe.feed(&chunk, T0 + 305 + 80, false);
        assert_eq!(
            pipe.next_grid_sample,
            Some(grid(T0 + 485)),
            "80 ms slip re-anchors"
        );
        assert_eq!(pipe.grid_dropped_samples, 0);
    }

    #[test]
    fn failing_decoder_exit_is_an_error_unless_it_printed_lines() {
        let s = Scratch::new("exit");
        let (events, _rx) = sync_channel(1);
        let worker = |program: String| Worker {
            mode: WeakSignalMode::Ft8,
            program,
            dir: s.0.clone(),
            dial_freq_hz: DIAL,
            timeout: Duration::from_secs(5),
            ctx: ctx(),
            shutdown: Arc::new(AtomicBool::new(false)),
            events: events.clone(),
            seen: HashSet::new(),
            seen_order: VecDeque::new(),
        };
        let wav = s.0.join("slot.wav");
        std::fs::write(&wav, encode_wav_12k(&[0.0; 120]).unwrap()).unwrap();
        let missing_lib = worker(s.script("decode_ft8", "exit 127"));
        let error = missing_lib.run_decoder(&wav).unwrap_err();
        assert!(error.to_string().contains("127"), "{error:#}");
        let partial = worker(s.script(
            "decode_ft8_partial",
            "echo '221330 +12.5 +0.15 1420 ~  CQ W7ARA DM33'\nexit 1",
        ));
        assert_eq!(partial.run_decoder(&wav).unwrap().len(), 1);
        let clean = worker(s.script("decode_ft8_clean", "true"));
        assert!(clean.run_decoder(&wav).unwrap().is_empty());
    }

    #[test]
    fn missing_binary_or_out_of_span_dial_attaches_nothing() {
        assert!(
            WeakSignalPipe::spawn(
                WeakSignalMode::Ft8,
                "/nonexistent/decode_ft8",
                RATE,
                DIAL,
                DIAL,
                ctx()
            )
            .is_none()
        );
        let s = Scratch::new("span");
        let program = s.script("decode_ft8", "true");
        assert!(
            WeakSignalPipe::spawn(
                WeakSignalMode::Ft8,
                &program,
                RATE,
                DIAL - 30_000,
                DIAL,
                ctx()
            )
            .is_none()
        );
        assert!(
            WeakSignalPipe::spawn(WeakSignalMode::Ft8, &program, RATE, DIAL, DIAL, ctx()).is_some()
        );
    }

    #[test]
    fn front_end_delivers_the_audio_tone_into_the_slot() {
        let s = Scratch::new("tone");
        let program = s.script("decode_ft8", "true");
        let mut pipe = start(WeakSignalMode::Ft8, &program, 15_000);
        let cu8 = iq(1.0, 1_500.0);
        pipe.feed(&cu8, T0, false);
        let slot = pipe.slot.as_ref().unwrap();
        assert_eq!(slot.slot_id, T0 / 15_000);
        assert!((11_900..=12_000).contains(&slot.filled), "{}", slot.filled);
        let audio = &slot.samples[6_000..12_000];
        let w = std::f64::consts::TAU * 1_500.0 / 12_000.0;
        let amp = |f: f64| {
            let w = w * f / 1_500.0;
            let (re, im) = audio
                .iter()
                .enumerate()
                .fold((0.0, 0.0), |(re, im), (i, &x)| {
                    let x = f64::from(x);
                    (re + x * (w * i as f64).cos(), im + x * (w * i as f64).sin())
                });
            2.0 * (re * re + im * im).sqrt() / audio.len() as f64
        };
        let tone = amp(1_500.0);
        assert!(
            (tone - 0.1).abs() < 0.01,
            "-20 dBFS tone stays linear: {tone}"
        );
        assert!(amp(1_300.0) < tone / 100.0);
    }
}
