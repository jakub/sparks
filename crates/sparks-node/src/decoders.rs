use std::collections::{HashMap, VecDeque};
use std::io::{Read, Seek, SeekFrom, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender, TrySendError, sync_channel};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use serde::Serialize;
use serde_json::{Map, Value};
use sparks_dsp::{
    AUDIO_RATE_HZ, AdsbDecoder, BASEBAND_RATE_HZ, ChannelizerConfig, DecodedAdsbFrame,
    FM_DISCRIMINATOR_FULL_SCALE_HZ, FmDiscriminator, NcoFirChannelizer, WFM_MPX_RATE_HZ,
    WfmMpxDemodulator, decode_wav_pcm_mono, encode_wav_16k, mpx_to_s16le, pilot_19khz_snr_db,
    upsample_8k_to_16k,
};
use sparks_proto::{APRS_NA_FREQ_HZ, FT4_DIAL_FREQS_HZ, FT8_DIAL_FREQS_HZ, WSPR_DIAL_FREQS_HZ, pb};
use tracing::{info, warn};

use crate::aprs::{AprsDedup, AprsPacket, parse_aprs_tnc2_line};
use crate::control::usable_half_span_hz;
use crate::util::{event_id, now_unix_ms};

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
    /// Hardware tuner LO behind the receiver's RF center (differs from RF behind an upconverter).
    pub tuner_freq_hz: u64,
    pub hf_frontend_mode: String,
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
        let decoder = if lat == 0.0 && lon == 0.0 {
            AdsbDecoder::unlocated()
        } else {
            AdsbDecoder::new(lat, lon)
        };
        Self {
            decoder,
            receiver_id: receiver_id.to_string(),
            site_tag: site_tag.to_string(),
        }
    }

    #[allow(dead_code)]
    pub fn inferred_position(&self) -> Option<(f64, f64)> {
        self.decoder.inferred_receiver_position()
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

/// Splits `stdout` into lines of raw bytes, never trusting the child to emit UTF-8 (direwolf
/// passes Latin-1 comment bytes straight through). A line longer than [`MAX_LINE_BYTES`] is
/// discarded up to its newline without being buffered. Stops when `emit` returns `false`.
pub(crate) fn read_lossy_lines(mut stdout: impl Read, mut emit: impl FnMut(String) -> bool) {
    let mut buf = [0u8; 8 * 1024];
    let mut line = Vec::new();
    let mut oversized = false;
    let mut finish = |line: &mut Vec<u8>, oversized: bool| {
        while matches!(line.last(), Some(b'\r')) {
            line.pop();
        }
        let keep = oversized || emit(String::from_utf8_lossy(line).into_owned());
        line.clear();
        keep
    };
    loop {
        let n = match stdout.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => break,
        };
        for piece in buf[..n].split_inclusive(|b| *b == b'\n') {
            let (body, ended) = match piece.split_last() {
                Some((b'\n', body)) => (body, true),
                _ => (piece, false),
            };
            if !oversized {
                if line.len() + body.len() > MAX_LINE_BYTES {
                    oversized = true;
                    line.clear();
                } else {
                    line.extend_from_slice(body);
                }
            }
            if ended {
                if !finish(&mut line, oversized) {
                    return;
                }
                oversized = false;
            }
        }
    }
    if !line.is_empty() || oversized {
        finish(&mut line, oversized);
    }
}

pub(crate) fn warn_missing_once(name: &str, program: &str) {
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
        let start = || {
            Command::new(program)
                .args(args)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .spawn()
        };
        let mut spawned = start();
        // A freshly written script can be briefly ETXTBSY while another thread's fork still
        // holds its write fd.
        for _ in 0..5 {
            match &spawned {
                Err(e) if e.kind() == std::io::ErrorKind::ExecutableFileBusy => {
                    std::thread::sleep(Duration::from_millis(20));
                    spawned = start();
                }
                _ => break,
            }
        }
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
                read_lossy_lines(stdout, |line| match line_tx.try_send(line) {
                    Ok(()) => true,
                    Err(TrySendError::Full(_)) => {
                        dropped += 1;
                        if dropped.is_power_of_two() {
                            warn!(decoder = name, dropped, "decoder output queue full");
                        }
                        true
                    }
                    Err(TrySendError::Disconnected(_)) => false,
                });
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
            && (matches!(self.child.try_wait(), Ok(Some(_)))
                || self.input.is_none()
                || self.reader.as_ref().is_some_and(JoinHandle::is_finished))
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
        self.finish_in_place(timeout)
    }

    fn finish_in_place(&mut self, timeout: Duration) -> Vec<String> {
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

pub(crate) fn truncate_chars(s: &str, max: usize) -> String {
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
        replay: false,
    })
}

/// Rates `rtl_433`'s pulse timings suit, best first. A receiver feeds the first one its own rate
/// decimates to cleanly: 250 kS/s from 2.0 and 2.4 MS/s, 256 kS/s from 2.048 MS/s.
const RTL433_RATES_HZ: [u32; 3] = [250_000, 256_000, 240_000];
/// One-sided channel `rtl_433` hears around its target, as a share of its rate: room for the
/// crystal error of a cheap ISM transmitter.
const RTL433_CUTOFF_SHARE: f64 = 0.4;

/// The baseband rate `rtl_433` gets from a receiver sampling at `input_rate_hz`.
pub fn rtl433_rate_hz(input_rate_hz: u32) -> Option<u32> {
    RTL433_RATES_HZ
        .into_iter()
        .find(|&rate| sparks_dsp::supports_decimation_rate(input_rate_hz, rate))
}

/// Half the channel `rtl_433` hears around its target.
pub fn rtl433_half_channel_hz(input_rate_hz: u32) -> u64 {
    rtl433_rate_hz(input_rate_hz).map_or(0, |rate| (f64::from(rate) * RTL433_CUTOFF_SHARE) as u64)
}

/// Raw receiver `cu8` channelized around one frequency down to [`rtl433_rate_hz`], as complex
/// s16le: the input of every `rtl_433` child.
struct Rtl433FrontEnd {
    channelizer: NcoFirChannelizer,
    rate_hz: u32,
}

impl Rtl433FrontEnd {
    fn new(input_rate_hz: u32, offset_hz: f64) -> anyhow::Result<Self> {
        let rate_hz = rtl433_rate_hz(input_rate_hz).ok_or_else(|| {
            anyhow::anyhow!("no rtl_433 rate decimates cleanly from {input_rate_hz} S/s")
        })?;
        let channelizer = NcoFirChannelizer::new(ChannelizerConfig {
            input_rate_hz,
            offset_hz,
            output_rate_hz: rate_hz,
            cutoff_hz: f64::from(rate_hz) * RTL433_CUTOFF_SHARE,
        })?;
        Ok(Self {
            channelizer,
            rate_hz,
        })
    }

    fn cs16(&mut self, cu8: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        for block in cu8[..cu8.len() & !1].chunks(FRONT_END_BLOCK_BYTES) {
            for s in self.channelizer.process_cu8(block) {
                for v in [s.re, s.im] {
                    let q = (v * f32::from(i16::MAX)).round();
                    out.extend(
                        (q.clamp(f32::from(i16::MIN), f32::from(i16::MAX)) as i16).to_le_bytes(),
                    );
                }
            }
        }
        out
    }
}

/// `rtl_433` reading the decimated baseband around `ctx.freq_hz` from stdin.
pub struct Rtl433Pipe {
    front_end: Rtl433FrontEnd,
    child: SupervisedChild,
    ctx: DecoderContext,
}

impl Rtl433Pipe {
    pub fn args(rate_hz: u32, freq_hz: u64) -> Vec<String> {
        [
            "-r",
            "cs16:-",
            "-s",
            &rate_hz.to_string(),
            "-f",
            &freq_hz.to_string(),
            "-F",
            "json",
            "-M",
            "level",
        ]
        .iter()
        .map(|s| (*s).to_string())
        .collect()
    }

    /// `rtl_433` on the channel around `ctx.freq_hz` of a receiver sampling `sample_rate_hz` at
    /// `center_freq_hz`.
    pub fn spawn(
        program: &str,
        sample_rate_hz: u32,
        center_freq_hz: u64,
        ctx: DecoderContext,
    ) -> Option<Self> {
        let offset_hz = ctx.freq_hz as f64 - center_freq_hz as f64;
        let front_end = Rtl433FrontEnd::new(sample_rate_hz, offset_hz)
            .inspect_err(|error| warn!(decoder = "rtl_433", "front end not built: {error:#}"))
            .ok()?;
        let child = SupervisedChild::spawn(
            "rtl_433",
            program,
            &Self::args(front_end.rate_hz, ctx.freq_hz),
        )?;
        Some(Self {
            front_end,
            child,
            ctx,
        })
    }

    /// Blocks the feeder instead of dropping input; for offline replay.
    pub fn lossless(mut self) -> Self {
        self.child.lossless = true;
        self
    }

    /// The frequency this pipe's channel is centred on.
    pub fn freq_hz(&self) -> u64 {
        self.ctx.freq_hz
    }

    pub fn feed(&mut self, cu8: &[u8]) {
        let baseband = self.front_end.cs16(cu8);
        if !baseband.is_empty() {
            self.child.feed(baseband);
        }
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

/// IQ a trial decode reads on either side of its burst.
pub const TRIAL_PAD_MS: i64 = 150;
/// The longest stretch of one burst a trial decode reads.
pub const TRIAL_MAX_MS: i64 = 4_000;
/// The span a trial decode of `hit` reads: its latest [`TRIAL_MAX_MS`], with [`TRIAL_PAD_MS`] on
/// either side. A steady hit can last longer than the ring holds, so its start may be gone while
/// its end is not.
pub fn trial_window(hit: &pb::RfHitEvent) -> (i64, i64) {
    let end = hit.ts_unix_ms + i64::from(hit.duration_ms);
    (
        (end - TRIAL_MAX_MS).max(hit.ts_unix_ms) - TRIAL_PAD_MS,
        end + TRIAL_PAD_MS,
    )
}

/// How far past its burst's edge `rtl_433`'s frequency estimate of the burst may land: it
/// reports frequency to the kHz.
const TRIAL_FREQ_SLACK_HZ: u64 = 2_000;
/// How far outside its burst's span `rtl_433` may place the start of the burst's own packet: one
/// detector slice plus wall-clock jitter.
const TRIAL_TIME_SLACK_MS: i64 = 50;
const TRIAL_QUEUE_JOBS: usize = 8;
const TRIAL_FINISH: Duration = Duration::from_secs(10);

/// One hit and the IQ rewound around it, for a one-shot trial of `decoder`.
pub struct TrialJob {
    pub decoder: &'static DecoderContract,
    pub hit: pb::RfHitEvent,
    pub ctx: DecoderContext,
    pub cu8: Vec<u8>,
    /// Wall time of the first sample in `cu8`.
    pub start_unix_ms: i64,
    pub sample_rate_hz: u32,
    pub center_freq_hz: u64,
}

/// The programs trial decodes run.
#[derive(Debug, Clone)]
pub struct TrialPrograms {
    pub rtl433: String,
    pub dsd_fme: String,
}

impl TrialPrograms {
    /// The programs the environment names, else those on `PATH`.
    pub fn from_env() -> Self {
        Self {
            rtl433: decoder_program(RTL433_BIN_ENV, "rtl_433"),
            dsd_fme: decoder_program(DSDFME_BIN_ENV, "dsd-fme"),
        }
    }
}

impl TrialJob {
    /// Runs the trial to its end on this thread, as an offline replay does.
    pub fn run(self, programs: &TrialPrograms) -> Vec<pb::DecodedPacketEvent> {
        if self.decoder.name == DSD_FME_CONTRACT.name {
            run_dsd_trial(&programs.dsd_fme, self)
        } else {
            run_trial(&programs.rtl433, self)
        }
    }
}

/// How often one channel gets a `dsd-fme` trial: a steady or busy digital-voice channel hits on
/// every PSD window.
const DSD_TRIAL_EVERY_MS: i64 = 30_000;
/// Channels closer than this share a `dsd-fme` trial cooldown.
const DSD_TRIAL_CHANNEL_HZ: u64 = 12_500;

/// The channels that had a `dsd-fme` trial within [`DSD_TRIAL_EVERY_MS`].
#[derive(Debug, Default)]
pub struct DsdTrialCooldown(VecDeque<(u64, i64)>);

impl DsdTrialCooldown {
    /// Whether `freq_hz` may have a trial at `now_ms`; one it may is recorded.
    pub fn admit(&mut self, freq_hz: u64, now_ms: i64) -> bool {
        self.0.retain(|&(_, at)| now_ms - at < DSD_TRIAL_EVERY_MS);
        if self
            .0
            .iter()
            .any(|&(f, _)| f.abs_diff(freq_hz) < DSD_TRIAL_CHANNEL_HZ)
        {
            return false;
        }
        self.0.push_back((freq_hz, now_ms));
        true
    }
}

/// Runs one decoder per submitted hit on a thread per decoder, off the producer's clock: an
/// `rtl_433` per burst, and a `dsd-fme` per digital-voice channel at most every
/// [`DSD_TRIAL_EVERY_MS`]. An `rtl_433` packet that starts inside the hit at the hit's frequency
/// carries the hit's frequency, width and time, so core folds it into the emission the hit belongs
/// to; any other packet the trial decodes keeps its own frequency and start time.
pub struct TrialDecoder {
    rtl433: SyncSender<TrialJob>,
    dsd: SyncSender<TrialJob>,
    dsd_recent: Mutex<DsdTrialCooldown>,
    packets: Mutex<Receiver<pb::DecodedPacketEvent>>,
}

impl TrialDecoder {
    pub fn spawn(programs: TrialPrograms) -> Self {
        let (packet_tx, packets) = sync_channel(OUTPUT_QUEUE_LINES);
        let worker = |name: &'static str, program: String, run: fn(&str, TrialJob) -> Vec<_>| {
            let (jobs, job_rx) = sync_channel::<TrialJob>(TRIAL_QUEUE_JOBS);
            let packet_tx = packet_tx.clone();
            let spawned = std::thread::Builder::new()
                .name(format!("sparks-{name}-trial"))
                .spawn(move || {
                    for job in job_rx {
                        for packet in run(&program, job) {
                            if packet_tx.try_send(packet).is_err() {
                                warn!(decoder = name, "trial decode output dropped");
                            }
                        }
                    }
                });
            if let Err(error) = spawned {
                warn!(decoder = name, "trial decoder not started: {error}");
            }
            jobs
        };
        Self {
            rtl433: worker(RTL433_CONTRACT.name, programs.rtl433, run_trial),
            dsd: worker(DSD_FME_CONTRACT.name, programs.dsd_fme, run_dsd_trial),
            dsd_recent: Mutex::default(),
            packets: Mutex::new(packets),
        }
    }

    /// Queues `job`; a full queue, or a `dsd-fme` channel tried within [`DSD_TRIAL_EVERY_MS`],
    /// drops it.
    pub fn submit(&self, job: TrialJob) -> bool {
        if job.decoder.name != DSD_FME_CONTRACT.name {
            return self.rtl433.try_send(job).is_ok();
        }
        let admitted = self
            .dsd_recent
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .admit(job.hit.freq_hz, now_unix_ms());
        admitted && self.dsd.try_send(job).is_ok()
    }

    pub fn drain(&self) -> Vec<pb::DecodedPacketEvent> {
        self.packets
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .try_iter()
            .collect()
    }
}

fn run_trial(program: &str, job: TrialJob) -> Vec<pb::DecodedPacketEvent> {
    let Some(pipe) = Rtl433Pipe::spawn(program, job.sample_rate_hz, job.center_freq_hz, job.ctx)
    else {
        return Vec::new();
    };
    let mut pipe = pipe.lossless();
    pipe.feed(&job.cu8);
    let hit = job.hit;
    let reach_hz = u64::from(hit.bw_hz / 2) + TRIAL_FREQ_SLACK_HZ;
    let span = hit.ts_unix_ms - TRIAL_TIME_SLACK_MS
        ..=hit.ts_unix_ms + i64::from(hit.duration_ms) + TRIAL_TIME_SLACK_MS;
    pipe.finish(TRIAL_FINISH, hit.ts_unix_ms)
        .into_iter()
        .map(|p| {
            let Some(at) = rtl433_packet_start_ms(&p.payload_json, job.start_unix_ms) else {
                return p;
            };
            if p.freq_hz.abs_diff(hit.freq_hz) > reach_hz || !span.contains(&at) {
                return pb::DecodedPacketEvent {
                    ts_unix_ms: at,
                    ..p
                };
            }
            pb::DecodedPacketEvent {
                freq_hz: hit.freq_hz,
                bw_hz: hit.bw_hz,
                ..p
            }
        })
        .collect()
}

/// Wall time a packet started, from the sample position `rtl_433` reports for input read from
/// stdin (`"time": "@0.164060s"`) and the wall time of the first sample it was fed.
fn rtl433_packet_start_ms(payload_json: &str, iq_start_ms: i64) -> Option<i64> {
    let payload: Value = serde_json::from_str(payload_json).ok()?;
    let secs: f64 = payload
        .get("time")?
        .as_str()?
        .strip_prefix('@')?
        .strip_suffix('s')?
        .parse()
        .ok()?;
    secs.is_finite()
        .then(|| iq_start_ms + (secs * 1_000.0).round() as i64)
}

/// `dsd-fme` in auto-detect mode on the hit's channel; every call event it logs is the hit's.
fn run_dsd_trial(program: &str, job: TrialJob) -> Vec<pb::DecodedPacketEvent> {
    let hit = job.hit;
    let tap = pb::TapSpec {
        watch_id: hit.watch_id.clone(),
        freq_hz: hit.freq_hz,
        bw_hz: hit.bw_hz,
        mode: pb::DemodMode::DigitalVoice as i32,
        ..Default::default()
    };
    let offset_hz = hit.freq_hz as f64 - job.center_freq_hz as f64;
    let Some(pipe) = DsdFmePipe::spawn_trial(program, job.sample_rate_hz, offset_hz, &tap, job.ctx)
    else {
        return Vec::new();
    };
    pipe.decode_all(&job.cu8, TRIAL_FINISH, hit.ts_unix_ms)
        .packets
        .into_iter()
        .map(|p| pb::DecodedPacketEvent {
            freq_hz: hit.freq_hz,
            bw_hz: hit.bw_hz,
            ..p
        })
        .collect()
}

/// The node's modulation hint from its wire name.
pub fn modulation_hint(name: &str) -> sparks_dsp::ModulationHint {
    use sparks_dsp::ModulationHint as H;
    [
        H::CwCarrier,
        H::Am,
        H::OokAsk,
        H::Fm,
        H::Fsk,
        H::WidebandNoise,
    ]
    .into_iter()
    .find(|h| h.as_str() == name)
    .unwrap_or(H::Unknown)
}

/// The decoders the cascade recommends for `hit` that a one-shot trial can run.
pub fn trial_decoders(
    hit: &pb::RfHitEvent,
    region: sparks_proto::ItuRegion,
) -> Vec<&'static DecoderContract> {
    trial_decoders_for_emission(
        hit.freq_hz,
        hit.bw_hz,
        modulation_hint(&hit.modulation_hint),
        hit.is_burst,
        region,
    )
    .into_iter()
    .filter(|c| [RTL433_CONTRACT.name, DSD_FME_CONTRACT.name].contains(&c.name))
    .collect()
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
        replay: false,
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

pub const DIREWOLF_BIN_ENV: &str = "SPARKS_DIREWOLF_BIN";
pub const DIREWOLF_CONF_ENV: &str = "SPARKS_DIREWOLF_CONF";
pub const DIREWOLF_DEFAULT_CONF: &str = "/etc/sparks/direwolf.conf";
pub const DIREWOLF_CONF: &str =
    "AGWPORT 0\nKISSPORT 0\nADEVICE stdin null\nACHANNELS 1\nARATE 48000\nMODEM 1200\n";
pub const DSDFME_BIN_ENV: &str = "SPARKS_DSDFME_BIN";
/// One-sided channel cutoff for the narrow FM decoders (15 kHz two-sided).
const NARROW_FM_CUTOFF_HZ: f64 = 7_500.0;
const NARROW_FM_BW_HZ: u32 = 12_500;
const DSD_FEED_QUEUE_CHUNKS: usize = 32;
const DSD_TRIAL_CHUNK_BYTES: usize = 9_600;
const DSD_RECENT_EVENTS: usize = 256;
const DSD_ENCRYPTED_CALLS: usize = 1_024;
const DSD_ENCRYPTED_RETAIN_MS: i64 = 10 * 60 * 1_000;
/// How far a logged event may sit outside a WAV's estimated call span and still belong to it.
const DSD_CALL_SLACK_MS: i64 = 5_000;
/// How long a WAV waits for its call to show up in the event log before it is dropped.
const DSD_EVENT_GRACE_MS: u128 = 2_000;
const DSD_MAX_WAV_BYTES: u64 = 2 * 1024 * 1024;
const DSD_WAV_SETTLE_MS: u128 = 300;
const DSD_WAVS_PER_POLL: usize = 8;
const DSD_MIN_CLIP_MS: usize = 250;
const DSD_MIN_RMS: f32 = 1e-4;
const DSD_LOG_READ_BYTES: u64 = 64 * 1024;
const DSD_LOG_TICK_BYTES: usize = 1 << 20;
/// Front-end input per channelizer call, so a backlog drain never sizes its scratch buffers to
/// the whole backlog.
const FRONT_END_BLOCK_BYTES: usize = 1 << 20;

/// What a decoder child reads on its input.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecoderInputFormat {
    /// Raw (unfiltered, no de-emphasis) FM discriminator audio, s16le mono.
    FmDiscriminatorS16le,
    /// Linear (no AGC) USB audio `200..3100 Hz` above the dial frequency, s16le mono.
    UsbAudioS16Le,
    /// Raw wideband unsigned-8 IQ (`cu8`) straight from the receiver stream (e.g. `adsb`).
    RawCu8,
    /// Complex s16le baseband channelized around the target at [`rtl433_rate_hz`] (`rtl_433`).
    BasebandCs16,
    /// Wideband FM multiplex (`WFM_MPX_RATE_HZ`, 240 kHz s16le mono) for `redsea` RDS decoding.
    WfmMpx,
    /// Channelized complex baseband IQ (`BASEBAND_RATE_HZ`, 48 kHz complex f32).
    #[allow(dead_code)]
    ChannelIq,
}

impl DecoderInputFormat {
    /// Rate the shared channelizer front end produces (`None` for raw native-rate streams).
    pub fn front_end_rate_hz(self) -> Option<u32> {
        match self {
            Self::FmDiscriminatorS16le | Self::UsbAudioS16Le | Self::ChannelIq => {
                Some(BASEBAND_RATE_HZ)
            }
            Self::WfmMpx => Some(WFM_MPX_RATE_HZ),
            Self::RawCu8 | Self::BasebandCs16 => None,
        }
    }
}

/// When a decoder attaches to a receiver, keyed by frequency or explicit tap mode, never by band.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecoderTrigger {
    /// The window `center_hz ± half_bw_hz` lies inside the receiver's usable span.
    FreqWindowHz { center_hz: u64, half_bw_hz: u64 },
    /// The receiver's usable span overlaps any listed `(start_hz, end_hz)` RF range.
    FreqRangesHz(&'static [(u64, u64)]),
    /// Each USB dial frequency whose audio window `dial + audio_lo_hz ..= dial + audio_hi_hz` lies
    /// inside the receiver's usable span.
    DialFreqsHz {
        dial_freqs_hz: &'static [u64],
        audio_lo_hz: u64,
        audio_hi_hz: u64,
    },
    /// A scheduled tap in span asks for one of these modes.
    ExplicitModes(&'static [pb::DemodMode]),
    /// Any listed trigger matches; earlier entries win when instances are capped.
    AnyOf(&'static [DecoderTrigger]),
}

/// The declarative input contract of one external decoder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DecoderContract {
    pub name: &'static str,
    pub input: DecoderInputFormat,
    pub sample_rate_hz: u32,
    pub trigger: DecoderTrigger,
    pub max_instances: usize,
}

pub const APRS_CONTRACT: DecoderContract = DecoderContract {
    name: "direwolf",
    input: DecoderInputFormat::FmDiscriminatorS16le,
    sample_rate_hz: BASEBAND_RATE_HZ,
    trigger: DecoderTrigger::AnyOf(&[
        DecoderTrigger::ExplicitModes(&[pb::DemodMode::Aprs]),
        DecoderTrigger::FreqWindowHz {
            center_hz: APRS_NA_FREQ_HZ,
            half_bw_hz: NARROW_FM_CUTOFF_HZ as u64,
        },
    ]),
    max_instances: 1,
};

pub const APRS_REGION1_CONTRACT: DecoderContract = DecoderContract {
    name: "direwolf",
    input: DecoderInputFormat::FmDiscriminatorS16le,
    sample_rate_hz: BASEBAND_RATE_HZ,
    trigger: DecoderTrigger::AnyOf(&[
        DecoderTrigger::ExplicitModes(&[pb::DemodMode::Aprs]),
        DecoderTrigger::FreqWindowHz {
            center_hz: sparks_proto::APRS_REGION1_FREQ_HZ,
            half_bw_hz: NARROW_FM_CUTOFF_HZ as u64,
        },
    ]),
    max_instances: 1,
};

pub const APRS_REGION3_CONTRACT: DecoderContract = DecoderContract {
    name: "direwolf",
    input: DecoderInputFormat::FmDiscriminatorS16le,
    sample_rate_hz: BASEBAND_RATE_HZ,
    trigger: DecoderTrigger::AnyOf(&[
        DecoderTrigger::ExplicitModes(&[pb::DemodMode::Aprs]),
        DecoderTrigger::FreqWindowHz {
            center_hz: sparks_proto::APRS_REGION3_FREQ_HZ,
            half_bw_hz: NARROW_FM_CUTOFF_HZ as u64,
        },
    ]),
    max_instances: 1,
};

/// Returns the ITU-region-appropriate APRS decoder contract (144.800 MHz in Region 1,
/// 144.390 MHz in Region 2, 145.175 MHz in Region 3).
pub const fn aprs_contract_for_region(region: sparks_proto::ItuRegion) -> &'static DecoderContract {
    match region {
        sparks_proto::ItuRegion::Region1 => &APRS_REGION1_CONTRACT,
        sparks_proto::ItuRegion::Region2 => &APRS_CONTRACT,
        sparks_proto::ItuRegion::Region3 => &APRS_REGION3_CONTRACT,
    }
}

const WEAK_SIGNAL_AUDIO_LO_HZ: u64 = sparks_dsp::WEAK_SIGNAL_AUDIO_LO_HZ as u64;
const WEAK_SIGNAL_AUDIO_HI_HZ: u64 = sparks_dsp::WEAK_SIGNAL_AUDIO_HI_HZ as u64;

pub const FT8_CONTRACT: DecoderContract = DecoderContract {
    name: "ft8_lib",
    input: DecoderInputFormat::UsbAudioS16Le,
    sample_rate_hz: sparks_dsp::WEAK_SIGNAL_RATE_HZ,
    trigger: DecoderTrigger::AnyOf(&[
        DecoderTrigger::ExplicitModes(&[pb::DemodMode::Ft8]),
        DecoderTrigger::DialFreqsHz {
            dial_freqs_hz: FT8_DIAL_FREQS_HZ,
            audio_lo_hz: WEAK_SIGNAL_AUDIO_LO_HZ,
            audio_hi_hz: WEAK_SIGNAL_AUDIO_HI_HZ,
        },
    ]),
    max_instances: 3,
};

pub const FT4_CONTRACT: DecoderContract = DecoderContract {
    name: "ft8_lib",
    input: DecoderInputFormat::UsbAudioS16Le,
    sample_rate_hz: sparks_dsp::WEAK_SIGNAL_RATE_HZ,
    trigger: DecoderTrigger::AnyOf(&[
        DecoderTrigger::ExplicitModes(&[pb::DemodMode::Ft4]),
        DecoderTrigger::DialFreqsHz {
            dial_freqs_hz: FT4_DIAL_FREQS_HZ,
            audio_lo_hz: WEAK_SIGNAL_AUDIO_LO_HZ,
            audio_hi_hz: WEAK_SIGNAL_AUDIO_HI_HZ,
        },
    ]),
    max_instances: 3,
};

pub const WSPR_CONTRACT: DecoderContract = DecoderContract {
    name: "wsprd",
    input: DecoderInputFormat::UsbAudioS16Le,
    sample_rate_hz: sparks_dsp::WEAK_SIGNAL_RATE_HZ,
    trigger: DecoderTrigger::AnyOf(&[
        DecoderTrigger::ExplicitModes(&[pb::DemodMode::Wspr]),
        DecoderTrigger::DialFreqsHz {
            dial_freqs_hz: WSPR_DIAL_FREQS_HZ,
            audio_lo_hz: WEAK_SIGNAL_AUDIO_LO_HZ,
            audio_hi_hz: WEAK_SIGNAL_AUDIO_HI_HZ,
        },
    ]),
    max_instances: 3,
};

pub const DSD_FME_CONTRACT: DecoderContract = DecoderContract {
    name: "dsd-fme",
    input: DecoderInputFormat::FmDiscriminatorS16le,
    sample_rate_hz: BASEBAND_RATE_HZ,
    trigger: DecoderTrigger::ExplicitModes(&[
        pb::DemodMode::DigitalVoice,
        pb::DemodMode::Dmr,
        pb::DemodMode::P25,
        pb::DemodMode::Ysf,
        pb::DemodMode::Nxdn,
    ]),
    max_instances: 2,
};

/// Native Mode-S / ADS-B 1090 ES decoder contract (wideband `RawCu8`, >= 2.0 MS/s).
pub const ADSB_CONTRACT: DecoderContract = DecoderContract {
    name: "adsb",
    input: DecoderInputFormat::RawCu8,
    sample_rate_hz: 2_000_000,
    trigger: DecoderTrigger::AnyOf(&[
        DecoderTrigger::ExplicitModes(&[pb::DemodMode::RawAdsb]),
        DecoderTrigger::FreqWindowHz {
            center_hz: 1_090_000_000,
            half_bw_hz: 500_000,
        },
    ]),
    max_instances: 1,
};

/// Unlicensed ISM / telemetry ranges monitored automatically by `rtl_433` (including 315 MHz!).
pub const RTL433_ISM_RANGES_HZ: &[(u64, u64)] = &[
    (314_000_000, 316_000_000),
    (433_050_000, 434_790_000),
    (868_000_000, 868_600_000),
    (902_000_000, 928_000_000),
];

/// `rtl_433` ISM / OOK / FSK sensor decoder contract: decimated baseband, streamed on the ISM
/// ranges and on explicit raw-IQ taps, and tried on any OOK or FSK burst by
/// [`trial_decoders_for_emission`].
pub const RTL433_CONTRACT: DecoderContract = DecoderContract {
    name: "rtl_433",
    input: DecoderInputFormat::BasebandCs16,
    sample_rate_hz: RTL433_RATES_HZ[0],
    trigger: DecoderTrigger::AnyOf(&[
        DecoderTrigger::ExplicitModes(&[pb::DemodMode::RawIq]),
        DecoderTrigger::FreqRangesHz(RTL433_ISM_RANGES_HZ),
    ]),
    max_instances: 1,
};

/// `redsea` FM Broadcast RDS decoder contract (`WfmMpx` 240 kHz multiplex).
pub const REDSEA_CONTRACT: DecoderContract = DecoderContract {
    name: "redsea",
    input: DecoderInputFormat::WfmMpx,
    sample_rate_hz: WFM_MPX_RATE_HZ,
    trigger: DecoderTrigger::ExplicitModes(&[pb::DemodMode::WfmMpx]),
    max_instances: 4,
};

/// Returns the complete unified decoder registry for `region`, covering every native and
/// external decoder under one declarative `DecoderContract`.
#[allow(dead_code)]
pub fn unified_decoder_registry(region: sparks_proto::ItuRegion) -> Vec<&'static DecoderContract> {
    vec![
        &ADSB_CONTRACT,
        &RTL433_CONTRACT,
        &REDSEA_CONTRACT,
        aprs_contract_for_region(region),
        &DSD_FME_CONTRACT,
        &FT8_CONTRACT,
        &FT4_CONTRACT,
        &WSPR_CONTRACT,
    ]
}

/// Emission-driven trial-decode cascade: combines band-plan prior and measured RF features
/// (`ModulationHint`, occupied bandwidth, burst flag) to recommend candidate decoders without
/// requiring an explicit operator tap mode (e.g., `rtl_433` on an OOK or FSK burst at any
/// frequency and automatic `dsd-fme` on narrowband digital-voice-like FSK emissions).
pub fn trial_decoders_for_emission(
    freq_hz: u64,
    bw_hz: u32,
    hint: sparks_dsp::ModulationHint,
    is_burst: bool,
    region: sparks_proto::ItuRegion,
) -> Vec<&'static DecoderContract> {
    use sparks_dsp::ModulationHint;
    let mut out: Vec<&'static DecoderContract> = Vec::new();
    let mut push_unique = |c: &'static DecoderContract| {
        if !out.iter().any(|e| e.name == c.name) {
            out.push(c);
        }
    };

    // 1. Exact Hz-keyed protocol anchors (ADS-B, APRS, HF weak-signal dials, FM broadcast).
    if freq_hz.abs_diff(1_090_000_000) <= 500_000 {
        push_unique(&ADSB_CONTRACT);
    }
    let aprs = aprs_contract_for_region(region);
    let aprs_freq = match region {
        sparks_proto::ItuRegion::Region1 => sparks_proto::APRS_REGION1_FREQ_HZ,
        sparks_proto::ItuRegion::Region2 => APRS_NA_FREQ_HZ,
        sparks_proto::ItuRegion::Region3 => sparks_proto::APRS_REGION3_FREQ_HZ,
    };
    if freq_hz.abs_diff(aprs_freq) <= 15_000 {
        push_unique(aprs);
    }
    if (87_500_000..=108_000_000).contains(&freq_hz)
        && (hint == ModulationHint::Fm || bw_hz >= 100_000)
    {
        push_unique(&REDSEA_CONTRACT);
    }
    if FT8_DIAL_FREQS_HZ
        .iter()
        .any(|&d| freq_hz >= d && freq_hz <= d + 4_000)
    {
        push_unique(&FT8_CONTRACT);
    }
    if FT4_DIAL_FREQS_HZ
        .iter()
        .any(|&d| freq_hz >= d && freq_hz <= d + 4_000)
    {
        push_unique(&FT4_CONTRACT);
    }
    if WSPR_DIAL_FREQS_HZ
        .iter()
        .any(|&d| freq_hz >= d && freq_hz <= d + 4_000)
    {
        push_unique(&WSPR_CONTRACT);
    }

    // 2. Bursts on the ISM ranges, and OOK or FSK bursts at any frequency: try rtl_433.
    let in_ism_range = RTL433_ISM_RANGES_HZ
        .iter()
        .any(|&(lo, hi)| (lo..=hi).contains(&freq_hz));
    if is_burst && (in_ism_range || matches!(hint, ModulationHint::OokAsk | ModulationHint::Fsk)) {
        push_unique(&RTL433_CONTRACT);
    }

    // 3. Automatic dsd-fme trial decode on narrowband digital-voice-like FSK emissions
    // (6..16 kHz BW in VHF/UHF LMR/ham/public-safety bands) without an explicit tap mode.
    let plan = sparks_proto::BandPlan::for_region(region);
    let is_voice_band = plan
        .band_for_freq(freq_hz)
        .is_some_and(|b| matches!(b.tag, "2m" | "70cm" | "gmrs" | "frs" | "marine"))
        || (138_000_000..=174_000_000).contains(&freq_hz)
        || (406_000_000..=512_000_000).contains(&freq_hz)
        || (763_000_000..=824_000_000).contains(&freq_hz);
    if is_voice_band && hint == ModulationHint::Fsk && (4_000..=18_000).contains(&bw_hz) {
        push_unique(&DSD_FME_CONTRACT);
    }

    out
}

/// A frequency a contract wants decoded, and the tap that asked for it when there is one.
#[derive(Debug, Clone, PartialEq)]
pub struct DecoderTarget {
    pub freq_hz: u64,
    pub tap: Option<pb::TapSpec>,
}

impl DecoderContract {
    /// Frequencies this contract decodes on a receiver at `center_hz` / `sample_rate_hz` with
    /// `taps` scheduled, deduplicated and capped at `max_instances`.
    pub fn targets(
        &self,
        center_hz: u64,
        sample_rate_hz: u32,
        taps: &[pb::TapSpec],
    ) -> Vec<DecoderTarget> {
        match self.input.front_end_rate_hz() {
            Some(front_end_rate) => {
                if !sparks_dsp::supports_decimation_rate(sample_rate_hz, front_end_rate) {
                    return Vec::new();
                }
            }
            None => {
                let served = match self.input {
                    DecoderInputFormat::BasebandCs16 => rtl433_rate_hz(sample_rate_hz).is_some(),
                    _ => sample_rate_hz >= self.sample_rate_hz,
                };
                if !served {
                    return Vec::new();
                }
            }
        }
        let half_span = usable_half_span_hz(sample_rate_hz);
        let mut out = Vec::new();
        collect_targets(&self.trigger, center_hz, half_span, taps, &mut out);
        let mut seen = Vec::new();
        out.retain(|t: &DecoderTarget| {
            let fresh = !seen.contains(&t.freq_hz);
            seen.push(t.freq_hz);
            fresh
        });
        out.truncate(self.max_instances);
        out
    }
}

fn collect_targets(
    trigger: &DecoderTrigger,
    center_hz: u64,
    half_span: u64,
    taps: &[pb::TapSpec],
    out: &mut Vec<DecoderTarget>,
) {
    match trigger {
        DecoderTrigger::FreqWindowHz {
            center_hz: freq,
            half_bw_hz,
        } => {
            if freq.abs_diff(center_hz) + half_bw_hz <= half_span {
                out.push(DecoderTarget {
                    freq_hz: *freq,
                    tap: None,
                });
            }
        }
        DecoderTrigger::FreqRangesHz(ranges) => {
            let (lo, hi) = (center_hz.saturating_sub(half_span), center_hz + half_span);
            for &(r_lo, r_hi) in *ranges {
                if hi >= r_lo && lo <= r_hi {
                    let target_hz = center_hz.clamp(r_lo, r_hi);
                    out.push(DecoderTarget {
                        freq_hz: target_hz,
                        tap: None,
                    });
                }
            }
        }
        DecoderTrigger::DialFreqsHz {
            dial_freqs_hz,
            audio_lo_hz,
            audio_hi_hz,
        } => {
            let (lo, hi) = (center_hz.saturating_sub(half_span), center_hz + half_span);
            out.extend(
                dial_freqs_hz
                    .iter()
                    .filter(|&&dial| dial + audio_lo_hz >= lo && dial + audio_hi_hz <= hi)
                    .map(|&dial| DecoderTarget {
                        freq_hz: dial,
                        tap: None,
                    }),
            );
        }
        DecoderTrigger::ExplicitModes(modes) => out.extend(
            taps.iter()
                .filter(|t| modes.contains(&t.mode()) && t.freq_hz.abs_diff(center_hz) <= half_span)
                .map(|t| DecoderTarget {
                    freq_hz: t.freq_hz,
                    tap: Some(t.clone()),
                }),
        ),
        DecoderTrigger::AnyOf(triggers) => {
            for t in *triggers {
                collect_targets(t, center_hz, half_span, taps, out);
            }
        }
    }
}

/// NCO + FIR down to 48 kHz with a 15 kHz channel, then the raw discriminator: the shared front
/// end of every [`DecoderInputFormat::FmDiscriminatorS16le`] decoder.
struct NarrowFmFrontEnd {
    channelizer: NcoFirChannelizer,
    discriminator: FmDiscriminator,
}

impl NarrowFmFrontEnd {
    fn new(contract: &DecoderContract, sample_rate_hz: u32, offset_hz: f64) -> Option<Self> {
        let built = NcoFirChannelizer::new(ChannelizerConfig {
            input_rate_hz: sample_rate_hz,
            offset_hz,
            output_rate_hz: contract.sample_rate_hz,
            cutoff_hz: NARROW_FM_CUTOFF_HZ,
        })
        .and_then(|channelizer| {
            Ok(Self {
                channelizer,
                discriminator: FmDiscriminator::new(
                    contract.sample_rate_hz,
                    FM_DISCRIMINATOR_FULL_SCALE_HZ,
                )?,
            })
        });
        built
            .inspect_err(|error| warn!(decoder = contract.name, "front end not built: {error:#}"))
            .ok()
    }

    fn s16le(&mut self, cu8: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        for block in cu8[..cu8.len() & !1].chunks(FRONT_END_BLOCK_BYTES) {
            let baseband = self.channelizer.process_cu8(block);
            out.extend(self.discriminator.process_s16le(&baseband));
        }
        out
    }
}

fn unique_temp_path(prefix: &str) -> PathBuf {
    std::env::temp_dir().join(format!("{prefix}-{}", sparks_proto::new_uuid_v7().simple()))
}

pub fn aprs_event(
    packet: &AprsPacket,
    ctx: &DecoderContext,
    now_ms: i64,
) -> pb::DecodedPacketEvent {
    let summary = format!(
        "{} {} {}",
        packet.source, packet.packet_type, packet.comment
    );
    pb::DecodedPacketEvent {
        event_id: event_id(),
        ts_unix_ms: now_ms,
        receiver_id: ctx.receiver_id.clone(),
        site_tag: ctx.site_tag.clone(),
        watch_id: ctx.watch_id.clone(),
        band: ctx.band.clone(),
        freq_hz: ctx.freq_hz,
        bw_hz: NARROW_FM_BW_HZ,
        snr_db: 0.0,
        gain_db: ctx.gain_db,
        kind: "aprs".into(),
        decoder: "direwolf".into(),
        untrusted_text: truncate_chars(summary.trim(), MAX_UNTRUSTED_TEXT),
        payload_json: serde_json::to_string(packet).unwrap_or_default(),
        replay: false,
    }
}

/// `direwolf` decoding AFSK-1200 APRS from 48 kHz discriminator audio on stdin.
pub struct DirewolfAprsPipe {
    front: NarrowFmFrontEnd,
    child: SupervisedChild,
    ctx: DecoderContext,
    dedup: AprsDedup,
    temp_conf: Option<PathBuf>,
}

impl DirewolfAprsPipe {
    pub fn args(conf: &Path) -> Vec<String> {
        let rate = APRS_CONTRACT.sample_rate_hz.to_string();
        [
            "-c",
            &conf.to_string_lossy(),
            "-r",
            &rate,
            "-n",
            "1",
            "-b",
            "16",
            "-B",
            "1200",
            "-t",
            "0",
            "-a",
            "0",
            "-q",
            "d",
            "-",
        ]
        .iter()
        .map(|s| (*s).to_string())
        .collect()
    }

    /// The configured config file, or a private temp copy of [`DIREWOLF_CONF`] when it is absent.
    fn conf() -> std::io::Result<(PathBuf, Option<PathBuf>)> {
        let configured = PathBuf::from(decoder_program(DIREWOLF_CONF_ENV, DIREWOLF_DEFAULT_CONF));
        if configured.is_file() {
            return Ok((configured, None));
        }
        let temp = unique_temp_path("sparks-direwolf").with_extension("conf");
        std::fs::write(&temp, DIREWOLF_CONF)?;
        Ok((temp.clone(), Some(temp)))
    }

    pub fn spawn(
        program: &str,
        sample_rate_hz: u32,
        offset_hz: f64,
        ctx: DecoderContext,
    ) -> Option<Self> {
        let front = NarrowFmFrontEnd::new(&APRS_CONTRACT, sample_rate_hz, offset_hz)?;
        let (conf, temp_conf) = Self::conf()
            .inspect_err(|error| warn!("direwolf config not written: {error}"))
            .ok()?;
        let Some(child) = SupervisedChild::spawn("direwolf", program, &Self::args(&conf)) else {
            if let Some(temp) = temp_conf {
                let _ = std::fs::remove_file(temp);
            }
            return None;
        };
        Some(Self {
            front,
            child,
            ctx,
            dedup: AprsDedup::default(),
            temp_conf,
        })
    }

    pub fn feed(&mut self, cu8: &[u8]) {
        let audio = self.front.s16le(cu8);
        if !audio.is_empty() {
            self.child.feed(audio);
        }
    }

    fn accept_lines(&mut self, lines: &[String], now_ms: i64) -> Vec<pb::DecodedPacketEvent> {
        lines
            .iter()
            .filter_map(|l| parse_aprs_tnc2_line(l))
            .filter(|p| self.dedup.accept(p, now_ms))
            .map(|p| aprs_event(&p, &self.ctx, now_ms))
            .collect()
    }

    pub fn drain(&mut self, now_ms: i64) -> Vec<pb::DecodedPacketEvent> {
        let lines = self.child.take_lines();
        self.accept_lines(&lines, now_ms)
    }

    pub fn finish(mut self, timeout: Duration, now_ms: i64) -> Vec<pb::DecodedPacketEvent> {
        let lines = self.child.finish_in_place(timeout);
        self.accept_lines(&lines, now_ms)
    }
}

impl Drop for DirewolfAprsPipe {
    fn drop(&mut self) {
        self.child.reap();
        if let Some(temp) = self.temp_conf.take() {
            let _ = std::fs::remove_file(temp);
        }
    }
}

/// Call metadata from one `dsd-fme` event-log line or per-call WAV file name.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct DsdFmeEvent {
    pub protocol: String,
    pub talkgroup: Option<u32>,
    pub source_id: Option<u32>,
    pub color_code: Option<u32>,
    pub slot: Option<u32>,
    pub encrypted: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_text: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_text: Option<String>,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub raw: String,
}

pub fn dsdfme_flag(mode: pb::DemodMode) -> Option<&'static str> {
    match mode {
        pb::DemodMode::DigitalVoice => Some("-ft"),
        pb::DemodMode::Dmr => Some("-fs"),
        pb::DemodMode::P25 => Some("-f1"),
        pb::DemodMode::Ysf => Some("-fy"),
        pb::DemodMode::Nxdn => Some("-fi"),
        _ => None,
    }
}

fn protocol_for_mode(mode: pb::DemodMode) -> &'static str {
    match mode {
        pb::DemodMode::Dmr => "dmr",
        pb::DemodMode::P25 => "p25p1",
        pb::DemodMode::Ysf => "ysf",
        pb::DemodMode::Nxdn => "nxdn48",
        _ => "digital_voice",
    }
}

fn protocol_token(token: &str) -> Option<&'static str> {
    match token.to_ascii_uppercase().as_str() {
        "DMR" => Some("dmr"),
        "P25P1" | "P25" => Some("p25p1"),
        "P25P2" => Some("p25p2"),
        "YSF" => Some("ysf"),
        "NXDN" | "NXDN48" => Some("nxdn48"),
        "NXDN96" => Some("nxdn96"),
        _ => None,
    }
}

/// The text after `key` (which must start a word) up to the next `;` or `KEY:` token.
fn event_field<'a>(line: &'a str, key: &str) -> Option<&'a str> {
    let mut from = 0;
    while let Some(at) = line[from..].find(key).map(|i| i + from) {
        let starts_word = line[..at]
            .chars()
            .next_back()
            .is_none_or(|c| c == ' ' || c == ';');
        if starts_word {
            let value = line[at + key.len()..].split(';').next().unwrap_or("");
            let end = value
                .split_whitespace()
                .find(|t| t.ends_with(':'))
                .and_then(|t| value.find(t))
                .unwrap_or(value.len());
            return Some(value[..end].trim());
        }
        from = at + key.len();
    }
    None
}

fn leading_number(text: &str, radix: u32) -> Option<u32> {
    let digits: String = text.chars().take_while(|c| c.is_digit(radix)).collect();
    u32::from_str_radix(&digits, radix).ok()
}

/// Parses one `dsd-fme` call event (`-J` log or console), e.g.
/// `2026-12-07 10:00:00 DMR TGT: 00000123; SRC: 01234567; CC: 01; ENC; Group;  Slot 1;`.
/// Lines without a known protocol and a TGT or SRC field yield `None`.
pub fn parse_dsdfme_event_line(line: &str) -> Option<DsdFmeEvent> {
    let line = line.trim();
    if line.len() > MAX_LINE_BYTES {
        return None;
    }
    let protocol = line
        .split(|c: char| c.is_whitespace() || c == ';')
        .find_map(protocol_token)?;
    let tgt = event_field(line, "TGT:");
    let src = event_field(line, "SRC:");
    if tgt.is_none() && src.is_none() {
        return None;
    }
    let p25 = protocol.starts_with("p25");
    let alg = event_field(line, "ALG:").and_then(|a| leading_number(a, 16));
    let encrypted = line
        .split(';')
        .any(|piece| piece.split_whitespace().any(|w| w == "ENC"))
        || alg.is_some_and(|a| a != 0 && !(p25 && a == 0x80));
    let color_code = event_field(line, "CC:")
        .and_then(|v| leading_number(v, 10))
        .or_else(|| event_field(line, "RAN:").and_then(|v| leading_number(v, 10)))
        .or_else(|| event_field(line, "NAC:").and_then(|v| leading_number(v, 16)));
    let slot = line
        .split(';')
        .find_map(|piece| piece.trim().strip_prefix("Slot "))
        .and_then(|v| leading_number(v.trim(), 10));
    let text = |v: Option<&str>| {
        v.map(|s| truncate_chars(s, 32))
            .filter(|s| !s.is_empty() && s.parse::<u32>().is_err())
    };
    Some(DsdFmeEvent {
        protocol: protocol.into(),
        talkgroup: tgt.and_then(|v| v.parse().ok()),
        source_id: src.and_then(|v| v.parse().ok()),
        color_code,
        slot,
        encrypted,
        target_text: text(tgt),
        source_text: text(src),
        raw: truncate_chars(line, MAX_UNTRUSTED_TEXT * 2),
    })
}

/// Metadata encoded in a finished per-call WAV name:
/// `{date}_{time}_{rand}_{sysid}_{GROUP|PRIVATE}_TGT_{tg}_SRC_{src}.wav`.
pub fn parse_dsdfme_wav_name(name: &str) -> DsdFmeEvent {
    let stem = name.strip_suffix(".wav").unwrap_or(name);
    let after = |key: &str, radix: u32| {
        stem.find(key)
            .and_then(|i| leading_number(&stem[i + key.len()..], radix))
    };
    let tokens: Vec<&str> = stem.split('_').collect();
    let protocol = tokens
        .iter()
        .find_map(|t| protocol_token(t))
        .unwrap_or_default();
    let nac = tokens
        .iter()
        .position(|t| *t == "P25")
        .and_then(|i| tokens.get(i + 1))
        .filter(|t| t.is_ascii() && (t.len() == 3 || t.len() == 11))
        .and_then(|t| u32::from_str_radix(&t[t.len() - 3..], 16).ok());
    DsdFmeEvent {
        protocol: protocol.into(),
        talkgroup: after("_TGT_", 10),
        source_id: after("_SRC_", 10),
        color_code: after("_CC_", 10).or_else(|| after("_RAN_", 10)).or(nac),
        ..Default::default()
    }
}

/// The `dsd-fme` wall-clock stamp leading an event line (`2026-12-07 10:00:00 ...`), in seconds.
fn dsdfme_event_call_s(line: &str) -> Option<i64> {
    chrono::NaiveDateTime::parse_from_str(line.get(..19)?, "%Y-%m-%d %H:%M:%S")
        .ok()
        .map(|t| t.and_utc().timestamp())
}

/// The call start stamp leading a per-call WAV name (`20261207_100000_...`), in seconds on the
/// same clock as [`dsdfme_event_call_s`].
fn dsdfme_wav_call_s(name: &str) -> Option<i64> {
    chrono::NaiveDateTime::parse_from_str(name.get(..15)?, "%Y%m%d_%H%M%S")
        .ok()
        .map(|t| t.and_utc().timestamp())
}

/// Opens `path` only if it is still the regular file `expected` described, and reads at most
/// [`DSD_MAX_WAV_BYTES`].
fn read_settled_wav(path: &Path, expected: &std::fs::Metadata) -> anyhow::Result<Vec<u8>> {
    use std::os::unix::fs::MetadataExt;
    let file = std::fs::File::open(path)?;
    let meta = file.metadata()?;
    anyhow::ensure!(
        meta.is_file() && meta.dev() == expected.dev() && meta.ino() == expected.ino(),
        "WAV replaced before it was opened"
    );
    let mut bytes = Vec::new();
    file.take(DSD_MAX_WAV_BYTES + 1).read_to_end(&mut bytes)?;
    anyhow::ensure!(
        bytes.len() as u64 <= DSD_MAX_WAV_BYTES,
        "WAV grew past {DSD_MAX_WAV_BYTES} bytes"
    );
    Ok(bytes)
}

fn same_call_key(named: &DsdFmeEvent, logged: &DsdFmeEvent) -> bool {
    (named.talkgroup.is_some() || named.source_id.is_some())
        && named
            .talkgroup
            .is_none_or(|tg| logged.talkgroup == Some(tg))
        && named
            .source_id
            .is_none_or(|src| logged.source_id == Some(src))
}

fn dsd_event_summary(event: &DsdFmeEvent) -> String {
    let mut parts = vec![event.protocol.to_uppercase()];
    if let Some(tg) = event.talkgroup {
        parts.push(format!("TG {tg}"));
    } else if let Some(t) = &event.target_text {
        parts.push(format!("TGT {t}"));
    }
    if let Some(src) = event.source_id {
        parts.push(format!("SRC {src}"));
    } else if let Some(s) = &event.source_text {
        parts.push(format!("SRC {s}"));
    }
    if let Some(cc) = event.color_code {
        parts.push(format!("CC {cc}"));
    }
    if let Some(slot) = event.slot {
        parts.push(format!("slot {slot}"));
    }
    if event.encrypted {
        parts.push("encrypted".into());
    }
    truncate_chars(&parts.join(" "), MAX_UNTRUSTED_TEXT)
}

/// A call event with when it was read (wall clock) and the call stamp `dsd-fme` logged.
#[derive(Debug, Clone)]
struct LoggedEvent {
    event: DsdFmeEvent,
    seen_ms: i64,
    call_s: Option<i64>,
}

/// The span of one finished per-call WAV, on both clocks it can be matched against.
#[derive(Debug, Clone, Copy)]
struct CallSpan {
    start_ms: i64,
    duration_ms: i64,
    call_s: Option<i64>,
}

impl CallSpan {
    fn contains(&self, logged: &LoggedEvent) -> bool {
        let by_stamp = self.call_s.zip(logged.call_s).is_some_and(|(wav, ev)| {
            let slack = DSD_CALL_SLACK_MS / 1_000;
            (wav - slack..=wav + self.duration_ms / 1_000 + slack).contains(&ev)
        });
        by_stamp || logged.seen_ms >= self.start_ms - DSD_CALL_SLACK_MS
    }
}

/// Packets and finished call clips drained from one [`DsdFmePipe`].
#[derive(Debug, Default)]
pub struct DsdFmeOutput {
    pub packets: Vec<pb::DecodedPacketEvent>,
    pub clips: Vec<pb::VoiceClipEvent>,
}

/// Serves bounded discriminator chunks to the `dsd-fme` TCP client. Never blocks the caller:
/// [`DsdFmePipe::feed`] drops chunks when the queue is full. A live feeder discards input while no
/// client is connected; a `hold` feeder keeps it queued until the client arrives.
fn spawn_tcp_feeder(
    listener: TcpListener,
    chunks: Receiver<Vec<u8>>,
    stop: Arc<AtomicBool>,
    hold: bool,
) -> std::io::Result<JoinHandle<()>> {
    listener.set_nonblocking(true)?;
    std::thread::Builder::new()
        .name("sparks-dsd-fme-tcp".into())
        .spawn(move || {
            let mut client: Option<TcpStream> = None;
            while !stop.load(Ordering::Acquire) {
                if client.is_none()
                    && let Ok((stream, _)) = listener.accept()
                {
                    let ready = stream.set_nonblocking(false).is_ok()
                        && stream
                            .set_write_timeout(Some(Duration::from_millis(500)))
                            .is_ok();
                    let _ = stream.set_nodelay(true);
                    client = ready.then_some(stream);
                }
                if hold && client.is_none() {
                    std::thread::sleep(Duration::from_millis(20));
                    continue;
                }
                match chunks.recv_timeout(Duration::from_millis(50)) {
                    Ok(chunk) => {
                        if let Some(stream) = client.as_mut()
                            && stream.write_all(&chunk).is_err()
                        {
                            client = None;
                        }
                    }
                    Err(RecvTimeoutError::Timeout) => {}
                    Err(RecvTimeoutError::Disconnected) => break,
                }
            }
        })
}

/// `dsd-fme` decoding DMR / P25 / YSF / NXDN from 48 kHz discriminator audio served over a
/// loopback TCP socket, cutting per-call 8 kHz WAVs into a private temp dir.
pub struct DsdFmePipe {
    front: NarrowFmFrontEnd,
    child: SupervisedChild,
    chunks: Option<SyncSender<Vec<u8>>>,
    feeder: Option<JoinHandle<()>>,
    stop: Arc<AtomicBool>,
    dir: PathBuf,
    event_log: PathBuf,
    log_offset: u64,
    log_partial: Vec<u8>,
    recent: VecDeque<LoggedEvent>,
    encrypted: VecDeque<LoggedEvent>,
    tap: pb::TapSpec,
    ctx: DecoderContext,
    dropped_chunks: u64,
}

impl DsdFmePipe {
    pub fn args(flag: &str, port: u16, dir: &Path, event_log: &Path) -> Vec<String> {
        vec![
            flag.into(),
            "-i".into(),
            format!("tcp:127.0.0.1:{port}"),
            "-o".into(),
            "null".into(),
            "-7".into(),
            dir.to_string_lossy().into_owned(),
            "-P".into(),
            "-J".into(),
            event_log.to_string_lossy().into_owned(),
        ]
    }

    pub fn spawn(
        program: &str,
        sample_rate_hz: u32,
        offset_hz: f64,
        tap: &pb::TapSpec,
        ctx: DecoderContext,
    ) -> Option<Self> {
        Self::spawn_feeding(program, (sample_rate_hz, offset_hz), tap, ctx, false)
    }

    /// A one-shot pipe for [`Self::decode_all`]: its feeder holds input until `dsd-fme` connects.
    pub fn spawn_trial(
        program: &str,
        sample_rate_hz: u32,
        offset_hz: f64,
        tap: &pb::TapSpec,
        ctx: DecoderContext,
    ) -> Option<Self> {
        Self::spawn_feeding(program, (sample_rate_hz, offset_hz), tap, ctx, true)
    }

    fn spawn_feeding(
        program: &str,
        (sample_rate_hz, offset_hz): (u32, f64),
        tap: &pb::TapSpec,
        ctx: DecoderContext,
        hold: bool,
    ) -> Option<Self> {
        let flag = dsdfme_flag(tap.mode())?;
        let front = NarrowFmFrontEnd::new(&DSD_FME_CONTRACT, sample_rate_hz, offset_hz)?;
        let dir = unique_temp_path("sparks-dsdfme");
        {
            use std::os::unix::fs::DirBuilderExt;
            std::fs::DirBuilder::new()
                .mode(0o700)
                .create(&dir)
                .inspect_err(|error| warn!("dsd-fme temp dir not created: {error}"))
                .ok()?;
        }
        let cleanup = |dir: &Path| {
            let _ = std::fs::remove_dir_all(dir);
        };
        let listener = match TcpListener::bind("127.0.0.1:0") {
            Ok(l) => l,
            Err(error) => {
                warn!("dsd-fme loopback listener failed: {error}");
                cleanup(&dir);
                return None;
            }
        };
        let port = listener.local_addr().map(|a| a.port()).unwrap_or(0);
        let stop = Arc::new(AtomicBool::new(false));
        let (chunks, chunk_rx) = sync_channel(DSD_FEED_QUEUE_CHUNKS);
        let feeder = match spawn_tcp_feeder(listener, chunk_rx, stop.clone(), hold) {
            Ok(handle) => handle,
            Err(error) => {
                warn!("dsd-fme feeder failed: {error}");
                cleanup(&dir);
                return None;
            }
        };
        let event_log = dir.join("events.log");
        let Some(child) = SupervisedChild::spawn(
            "dsd-fme",
            program,
            &Self::args(flag, port, &dir, &event_log),
        ) else {
            stop.store(true, Ordering::Release);
            drop(chunks);
            let _ = feeder.join();
            cleanup(&dir);
            return None;
        };
        Some(Self {
            front,
            child,
            chunks: Some(chunks),
            feeder: Some(feeder),
            stop,
            dir,
            event_log,
            log_offset: 0,
            log_partial: Vec::new(),
            recent: VecDeque::new(),
            encrypted: VecDeque::new(),
            tap: tap.clone(),
            ctx,
            dropped_chunks: 0,
        })
    }

    pub fn feed(&mut self, cu8: &[u8]) {
        let audio = self.front.s16le(cu8);
        let Some(chunks) = &self.chunks else { return };
        if audio.is_empty() {
            return;
        }
        match chunks.try_send(audio) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) => {
                self.dropped_chunks += 1;
                if self.dropped_chunks.is_power_of_two() {
                    warn!(
                        decoder = "dsd-fme",
                        dropped = self.dropped_chunks,
                        "dsd-fme feed queue full; dropping input"
                    );
                }
            }
            Err(TrySendError::Disconnected(_)) => self.chunks = None,
        }
    }

    /// New event-log lines, and whether the log was read to its end. A burst past
    /// [`DSD_LOG_TICK_BYTES`] finishes on a later tick.
    fn read_event_log(&mut self) -> (Vec<String>, bool) {
        let Ok(mut file) = std::fs::File::open(&self.event_log) else {
            return (Vec::new(), true);
        };
        let len = file.metadata().map_or(0, |m| m.len());
        if len < self.log_offset {
            self.log_offset = 0;
            self.log_partial.clear();
        }
        if file.seek(SeekFrom::Start(self.log_offset)).is_err() {
            return (Vec::new(), false);
        }
        let mut lines = Vec::new();
        let mut taken = 0;
        let mut buf = Vec::new();
        let at_eof = loop {
            if taken >= DSD_LOG_TICK_BYTES {
                break false;
            }
            buf.clear();
            let Ok(read) = (&mut file).take(DSD_LOG_READ_BYTES).read_to_end(&mut buf) else {
                break false;
            };
            if read == 0 {
                break true;
            }
            taken += read;
            self.log_offset += read as u64;
            self.log_partial.extend_from_slice(&buf);
            while let Some(end) = self.log_partial.iter().position(|b| *b == b'\n') {
                let line: Vec<u8> = self.log_partial.drain(..=end).collect();
                lines.push(String::from_utf8_lossy(&line).into_owned());
            }
            if self.log_partial.len() > MAX_LINE_BYTES {
                self.log_partial.clear();
            }
        };
        (lines, at_eof)
    }

    fn accept_events(&mut self, lines: &[String], now_ms: i64, out: &mut DsdFmeOutput) {
        let seen_ms = now_unix_ms();
        self.encrypted
            .retain(|e| seen_ms.saturating_sub(e.seen_ms) < DSD_ENCRYPTED_RETAIN_MS);
        for event in lines.iter().filter_map(|l| parse_dsdfme_event_line(l)) {
            if self.recent.iter().any(|e| e.event.raw == event.raw) {
                continue;
            }
            out.packets.push(pb::DecodedPacketEvent {
                event_id: event_id(),
                ts_unix_ms: now_ms,
                receiver_id: self.ctx.receiver_id.clone(),
                site_tag: self.ctx.site_tag.clone(),
                watch_id: self.ctx.watch_id.clone(),
                band: self.ctx.band.clone(),
                freq_hz: self.ctx.freq_hz,
                bw_hz: self.bw_hz(),
                snr_db: 0.0,
                gain_db: self.ctx.gain_db,
                kind: "digital_voice".into(),
                decoder: "dsd-fme".into(),
                untrusted_text: dsd_event_summary(&event),
                payload_json: serde_json::to_string(&event).unwrap_or_default(),
                replay: false,
            });
            let logged = LoggedEvent {
                call_s: dsdfme_event_call_s(&event.raw),
                event,
                seen_ms,
            };
            if logged.event.encrypted {
                if self.encrypted.len() >= DSD_ENCRYPTED_CALLS {
                    self.encrypted.pop_front();
                }
                self.encrypted.push_back(logged.clone());
            }
            if self.recent.len() >= DSD_RECENT_EVENTS {
                self.recent.pop_front();
            }
            self.recent.push_back(logged);
        }
    }

    /// Whether any logged event, inside a call span or not, carries this WAV's numeric keys.
    fn has_logged_key(&self, named: &DsdFmeEvent) -> bool {
        self.recent
            .iter()
            .chain(&self.encrypted)
            .any(|e| same_call_key(named, &e.event))
    }

    fn bw_hz(&self) -> u32 {
        if self.tap.bw_hz > 0 {
            self.tap.bw_hz
        } else {
            NARROW_FM_BW_HZ
        }
    }

    /// Merges a WAV name's metadata with the newest logged event for the same call. `None` when
    /// the call may be encrypted: an encrypted event for its talkgroup / source lies inside its
    /// span, or the WAV names a numeric call the log never mentioned inside that span.
    fn call_meta(&self, name: &str, span: CallSpan) -> Option<DsdFmeEvent> {
        let named = parse_dsdfme_wav_name(name);
        let keyed = named.talkgroup.is_some() || named.source_id.is_some();
        let in_call = |e: &&LoggedEvent| same_call_key(&named, &e.event) && span.contains(e);
        if self.encrypted.iter().any(|e| in_call(&e)) {
            return None;
        }
        let logged = self.recent.iter().rev().find(in_call).map(|e| &e.event);
        if keyed && logged.is_none() {
            return None;
        }
        let protocol = [named.protocol.as_str(), logged.map_or("", |e| &e.protocol)]
            .into_iter()
            .rev()
            .find(|p| !p.is_empty())
            .unwrap_or_else(|| protocol_for_mode(self.tap.mode()))
            .to_string();
        let encrypted = logged.is_some_and(|e| e.encrypted);
        (!encrypted).then(|| DsdFmeEvent {
            protocol,
            talkgroup: named.talkgroup.or(logged.and_then(|e| e.talkgroup)),
            source_id: named.source_id.or(logged.and_then(|e| e.source_id)),
            color_code: logged.and_then(|e| e.color_code).or(named.color_code),
            slot: logged.and_then(|e| e.slot),
            ..Default::default()
        })
    }

    fn finished_wavs(&self) -> Vec<(PathBuf, String, std::fs::Metadata)> {
        let Ok(entries) = std::fs::read_dir(&self.dir) else {
            return Vec::new();
        };
        let mut wavs: Vec<_> = entries
            .flatten()
            .filter_map(|entry| {
                let name = entry.file_name().to_str()?.to_string();
                if !name.ends_with(".wav") || name.starts_with("TEMP_") {
                    return None;
                }
                let meta = entry.path().symlink_metadata().ok()?;
                meta.is_file().then(|| (entry.path(), name, meta))
            })
            .collect();
        wavs.sort_by(|a, b| a.1.cmp(&b.1));
        wavs
    }

    fn poll_wavs(&mut self, out: &mut DsdFmeOutput) {
        let mut taken = 0;
        for (path, name, meta) in self.finished_wavs() {
            if taken >= DSD_WAVS_PER_POLL {
                break;
            }
            if meta.len() > DSD_MAX_WAV_BYTES {
                warn!(
                    file = name,
                    bytes = meta.len(),
                    "dsd-fme call WAV too large; dropped"
                );
                let _ = std::fs::remove_file(&path);
                continue;
            }
            let modified = meta.modified().ok();
            let age_ms = modified
                .and_then(|m| m.elapsed().ok())
                .map_or(u128::MAX, |d| d.as_millis());
            if age_ms < DSD_WAV_SETTLE_MS {
                continue;
            }
            let named = parse_dsdfme_wav_name(&name);
            let keyed = named.talkgroup.is_some() || named.source_id.is_some();
            if keyed && age_ms < DSD_EVENT_GRACE_MS && !self.has_logged_key(&named) {
                continue;
            }
            taken += 1;
            let bytes = read_settled_wav(&path, &meta);
            let _ = std::fs::remove_file(&path);
            let end_ms = modified
                .and_then(|m| m.duration_since(std::time::UNIX_EPOCH).ok())
                .map_or_else(now_unix_ms, |d| d.as_millis() as i64);
            match bytes.and_then(|b| decode_wav_pcm_mono(&b)) {
                Ok((rate, samples)) => {
                    if let Some(clip) = self.clip_event(&name, rate, &samples, end_ms) {
                        out.clips.push(clip);
                    }
                }
                Err(error) => warn!(file = name, "dsd-fme call WAV unreadable: {error:#}"),
            }
        }
    }

    fn clip_event(
        &self,
        name: &str,
        rate: u32,
        samples: &[f32],
        end_ms: i64,
    ) -> Option<pb::VoiceClipEvent> {
        if rate == 0 || samples.len() * 1000 / (rate as usize) < DSD_MIN_CLIP_MS {
            return None;
        }
        let duration_ms = (samples.len() as u64 * 1000 / u64::from(rate)) as i64;
        let span = CallSpan {
            start_ms: end_ms - duration_ms,
            duration_ms,
            call_s: dsdfme_wav_call_s(name),
        };
        let Some(meta) = self.call_meta(name, span) else {
            info!(
                file = name,
                "dsd-fme call may be encrypted or unlogged; clip suppressed"
            );
            return None;
        };
        let rms = (samples.iter().map(|s| s * s).sum::<f32>() / samples.len() as f32).sqrt();
        if rms.is_nan() || rms < DSD_MIN_RMS {
            return None;
        }
        let audio = match rate {
            8_000 => upsample_8k_to_16k(samples),
            AUDIO_RATE_HZ => samples.to_vec(),
            other => {
                warn!(rate = other, "dsd-fme call WAV at unexpected rate; dropped");
                return None;
            }
        };
        let wav = encode_wav_16k(&audio)
            .inspect_err(|error| warn!("dsd-fme clip encode failed: {error:#}"))
            .ok()?;
        Some(pb::VoiceClipEvent {
            event_id: event_id(),
            start_unix_ms: end_ms - duration_ms,
            end_unix_ms: end_ms,
            receiver_id: self.ctx.receiver_id.clone(),
            site_tag: self.ctx.site_tag.clone(),
            watch_id: self.ctx.watch_id.clone(),
            band: self.ctx.band.clone(),
            freq_hz: self.ctx.freq_hz,
            bw_hz: self.bw_hz(),
            mode: self.tap.mode,
            snr_db: 0.0,
            gain_db: self.ctx.gain_db,
            adc_clip_pct: 0.0,
            audio_format: "wav".into(),
            audio_bytes: wav,
            label: self.tap.label.clone(),
            digital_protocol: Some(meta.protocol),
            digital_talkgroup: meta.talkgroup,
            digital_source_id: meta.source_id,
            digital_color_code: meta.color_code,
            digital_slot: meta.slot,
            ..Default::default()
        })
    }

    /// The frequency this pipe's channel is centred on.
    pub fn freq_hz(&self) -> u64 {
        self.ctx.freq_hz
    }

    /// Feeds all of `cu8`, ends the input and collects what `dsd-fme` logged before it exits or
    /// `timeout` passes.
    pub fn decode_all(mut self, cu8: &[u8], timeout: Duration, now_ms: i64) -> DsdFmeOutput {
        let deadline = Instant::now() + timeout;
        let audio = self.front.s16le(cu8);
        if let Some(chunks) = self.chunks.take() {
            'feed: for piece in audio.chunks(DSD_TRIAL_CHUNK_BYTES) {
                let mut piece = piece.to_vec();
                loop {
                    match chunks.try_send(piece) {
                        Ok(()) => break,
                        Err(TrySendError::Full(back)) if Instant::now() < deadline => {
                            piece = back;
                            std::thread::sleep(Duration::from_millis(5));
                        }
                        Err(_) => break 'feed,
                    }
                }
            }
        }
        let mut lines = self
            .child
            .finish_in_place(deadline.saturating_duration_since(Instant::now()));
        self.stop.store(true, Ordering::Release);
        if let Some(feeder) = self.feeder.take() {
            let _ = feeder.join();
        }
        lines.extend(self.read_event_log().0);
        let mut out = DsdFmeOutput::default();
        self.accept_events(&lines, now_ms, &mut out);
        out
    }

    pub fn drain(&mut self, now_ms: i64) -> DsdFmeOutput {
        let mut out = DsdFmeOutput::default();
        let mut lines = self.child.take_lines();
        let (logged, log_complete) = self.read_event_log();
        lines.extend(logged);
        self.accept_events(&lines, now_ms, &mut out);
        if log_complete {
            self.poll_wavs(&mut out);
        }
        out
    }
}

impl Drop for DsdFmePipe {
    fn drop(&mut self) {
        self.child.reap();
        self.stop.store(true, Ordering::Release);
        self.chunks = None;
        if let Some(feeder) = self.feeder.take() {
            let _ = feeder.join();
        }
        let _ = std::fs::remove_dir_all(&self.dir);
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
            ..Default::default()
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
            "-r cs16:- -s 250000 -f 433920000 -F json -M level"
        );
        std::fs::remove_dir_all(script.parent().unwrap()).unwrap();
    }

    /// rtl_433 hears the whole channel around a burst and the padding either side of it, so a
    /// neighbour can decode beside it. Only a packet that starts inside the burst, at the
    /// burst's own frequency, takes the burst's frequency, width and time; any other keeps its
    /// own frequency and the time it started.
    #[test]
    fn a_trial_labels_only_the_packet_at_its_burst_with_the_burst() {
        let script = fake_decoder(
            "rtl_433-neighbour",
            r#"cat > /dev/null
echo '{"model":"Acurite-Tower","id":2914,"freq":433.962,"time":"@0.170000s"}'
echo '{"model":"Adjacent-Sensor","id":31,"freq":433.928,"time":"@0.170000s"}'
echo '{"model":"Post-Roll-Remote","id":44,"freq":433.920,"time":"@0.290000s"}'
echo '{"model":"Generic-Remote","id":23100,"freq":433.921,"time":"@0.160000s"}'
echo '{"model":"Untimed-Sensor","id":7,"freq":433.920}'"#,
        );
        let hit = pb::RfHitEvent {
            freq_hz: 433_920_000,
            bw_hz: 7_000,
            ts_unix_ms: 1_800_000_000_000,
            duration_ms: 80,
            is_burst: true,
            ..Default::default()
        };
        let iq_start_ms = hit.ts_unix_ms - TRIAL_PAD_MS;
        let packets = run_trial(
            script.to_str().unwrap(),
            TrialJob {
                decoder: &RTL433_CONTRACT,
                ctx: ctx("ism433", hit.freq_hz),
                hit: hit.clone(),
                cu8: vec![127u8; 4_096],
                start_unix_ms: iq_start_ms,
                sample_rate_hz: 2_400_000,
                center_freq_hz: 433_920_000,
            },
        );
        std::fs::remove_dir_all(script.parent().unwrap()).unwrap();
        let by_model = |model: &str| {
            packets
                .iter()
                .find(|p| p.payload_json.contains(model))
                .unwrap_or_else(|| panic!("{model} missing: {packets:?}"))
        };
        for (model, freq_hz, at_ms) in [
            ("Acurite-Tower", 433_962_000, Some(170)),
            ("Adjacent-Sensor", 433_928_000, Some(170)),
            ("Post-Roll-Remote", 433_920_000, Some(290)),
            ("Untimed-Sensor", 433_920_000, None),
        ] {
            let neighbour = by_model(model);
            assert_eq!(neighbour.freq_hz, freq_hz, "{neighbour:?}");
            assert_ne!(neighbour.bw_hz, hit.bw_hz, "{neighbour:?}");
            if let Some(at_ms) = at_ms {
                assert_eq!(neighbour.ts_unix_ms, iq_start_ms + at_ms, "{neighbour:?}");
            }
        }
        let own = by_model("Generic-Remote");
        assert_eq!(
            (own.freq_hz, own.bw_hz, own.ts_unix_ms),
            (hit.freq_hz, hit.bw_hz, hit.ts_unix_ms),
            "{own:?}"
        );
    }

    fn cs16_samples(bytes: &[u8]) -> Vec<(f64, f64)> {
        bytes
            .as_chunks::<4>()
            .0
            .iter()
            .map(|c| {
                (
                    f64::from(i16::from_le_bytes([c[0], c[1]])),
                    f64::from(i16::from_le_bytes([c[2], c[3]])),
                )
            })
            .collect()
    }

    #[test]
    fn rtl433_hears_only_the_decimated_channel_around_its_target() {
        let script = fake_decoder("rtl_433-baseband", r#"cat > "$(dirname "$0")/stdin""#);
        let (rate, center, target) = (2_400_000u32, 433_920_000u64, 434_220_000u64);
        let cu8 = sparks_dsp::VirtualIq::new(rate, 7)
            .noise_floor_dbfs(-50.0)
            .tone((target - center) as f64, -12.0)
            .tone(-500_000.0, -6.0)
            .next_cu8(rate as usize / 2);
        let mut pipe = Rtl433Pipe::spawn(
            script.to_str().unwrap(),
            rate,
            center,
            ctx("ism433", target),
        )
        .unwrap()
        .lossless();
        pipe.feed(&cu8);
        assert!(pipe.finish(Duration::from_secs(5), 0).is_empty());
        let stdin = std::fs::read(script.with_file_name("stdin")).unwrap();
        let samples = cs16_samples(&stdin);
        let expected = (cu8.len() / 2) as f64 * 250_000.0 / f64::from(rate);
        assert!(
            (samples.len() as f64 - expected).abs() < expected * 0.02,
            "{} samples at 250 kS/s from {expected}",
            samples.len()
        );
        let settled = &samples[samples.len() / 4..];
        let n = settled.len() as f64;
        let (mean_i, mean_q) = settled
            .iter()
            .fold((0.0, 0.0), |(i, q), s| (i + s.0 / n, q + s.1 / n));
        let rms = (settled.iter().map(|s| s.0 * s.0 + s.1 * s.1).sum::<f64>() / n).sqrt();
        let dc = mean_i.hypot(mean_q);
        assert!(
            dc / rms > 0.95,
            "the target tone sits at DC and the stronger tone 800 kHz away is filtered out: dc {dc:.0} rms {rms:.0}"
        );
        assert_eq!(rtl433_rate_hz(2_048_000), Some(256_000));
        assert_eq!(rtl433_rate_hz(2_000_000), Some(250_000));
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
        assert!(
            Rtl433Pipe::spawn(missing, 2_400_000, 433_920_000, ctx("ism433", 433_920_000))
                .is_none()
        );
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
            ctx("ism433", 433_920_000),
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

    fn tap(id: &str, freq_hz: u64, mode: pb::DemodMode) -> pb::TapSpec {
        pb::TapSpec {
            tap_id: id.into(),
            watch_id: format!("watch-{id}"),
            freq_hz,
            mode: mode as i32,
            label: id.into(),
            ..Default::default()
        }
    }

    #[test]
    fn aprs_contract_triggers_by_hz_in_span_or_explicit_tap() {
        let at = |center: u64, rate: u32, taps: &[pb::TapSpec]| {
            APRS_CONTRACT
                .targets(center, rate, taps)
                .into_iter()
                .map(|t| (t.freq_hz, t.tap.map(|t| t.tap_id)))
                .collect::<Vec<_>>()
        };
        assert_eq!(at(APRS_NA_FREQ_HZ, 240_000, &[]), [(APRS_NA_FREQ_HZ, None)]);
        assert_eq!(at(145_000_000, 2_400_000, &[]), [(APRS_NA_FREQ_HZ, None)]);
        assert!(at(146_520_000, 240_000, &[]).is_empty(), "out of span");
        assert!(
            at(144_485_000, 240_000, &[]).is_empty(),
            "window crosses the edge margin"
        );
        assert_eq!(at(144_480_000, 240_000, &[]).len(), 1);
        assert!(
            at(APRS_NA_FREQ_HZ, 999_999, &[]).is_empty(),
            "rate without bounded rational resampler"
        );
        assert_eq!(
            at(APRS_NA_FREQ_HZ, 2_000_000, &[]),
            [(APRS_NA_FREQ_HZ, None)],
            "2.0 MS/s supported via rational resampler"
        );
        let iss = tap("iss", 145_825_000, pb::DemodMode::Aprs);
        assert_eq!(
            at(145_800_000, 240_000, std::slice::from_ref(&iss)),
            [(145_825_000, Some("iss".to_string()))]
        );
        let local = tap("local", APRS_NA_FREQ_HZ + 20_000, pb::DemodMode::Aprs);
        assert_eq!(
            at(APRS_NA_FREQ_HZ, 240_000, &[local]),
            [(APRS_NA_FREQ_HZ + 20_000, Some("local".to_string()))],
            "explicit tap wins, one instance"
        );
        assert!(
            at(
                145_800_000,
                240_000,
                &[tap("far", 146_000_000, pb::DemodMode::Aprs)]
            )
            .is_empty()
        );
    }

    #[test]
    fn dsd_fme_contract_needs_explicit_digital_taps_and_caps_instances() {
        let center = 446_000_000;
        let taps = [
            tap("voice", center + 10_000, pb::DemodMode::Nfm),
            tap("dmr1", center + 12_500, pb::DemodMode::Dmr),
            tap("p25", center - 25_000, pb::DemodMode::P25),
            tap("ysf", center + 50_000, pb::DemodMode::Ysf),
            tap("far", center + 900_000, pb::DemodMode::Nxdn),
        ];
        let targets = DSD_FME_CONTRACT.targets(center, 240_000, &taps);
        let ids: Vec<_> = targets
            .iter()
            .map(|t| t.tap.as_ref().unwrap().tap_id.as_str())
            .collect();
        assert_eq!(ids, ["dmr1", "p25"]);
        assert!(
            DSD_FME_CONTRACT
                .targets(center, 240_000, &taps[..1])
                .is_empty()
        );
        for (mode, flag) in [
            (pb::DemodMode::DigitalVoice, "-ft"),
            (pb::DemodMode::Dmr, "-fs"),
            (pb::DemodMode::P25, "-f1"),
            (pb::DemodMode::Ysf, "-fy"),
            (pb::DemodMode::Nxdn, "-fi"),
        ] {
            assert_eq!(dsdfme_flag(mode), Some(flag));
            assert!(
                DSD_FME_CONTRACT
                    .targets(center, 240_000, &[tap("x", center, mode)])
                    .len()
                    == 1
            );
        }
        assert_eq!(dsdfme_flag(pb::DemodMode::Aprs), None);
        assert_eq!(dsdfme_flag(pb::DemodMode::Nfm), None);
    }

    #[test]
    fn weak_signal_contracts_trigger_on_dial_hz_or_explicit_taps() {
        for contract in [FT8_CONTRACT, FT4_CONTRACT, WSPR_CONTRACT] {
            assert_eq!(contract.input, DecoderInputFormat::UsbAudioS16Le);
            assert_eq!(contract.sample_rate_hz, 12_000);
        }
        let dials = |contract: &DecoderContract, center: u64, rate: u32| -> Vec<u64> {
            contract
                .targets(center, rate, &[])
                .into_iter()
                .map(|t| t.freq_hz)
                .collect()
        };
        assert_eq!(dials(&FT8_CONTRACT, 14_100_000, 240_000), [14_074_000]);
        assert_eq!(dials(&FT4_CONTRACT, 14_100_000, 240_000), [14_080_000]);
        assert_eq!(dials(&WSPR_CONTRACT, 14_100_000, 240_000), [14_095_600]);
        assert_eq!(
            dials(&FT8_CONTRACT, 3_574_000, 240_000),
            [3_573_000],
            "80m and 160m tables are Hz-keyed, not band-keyed"
        );
        assert!(dials(&FT8_CONTRACT, 14_180_000, 240_000).is_empty());
        assert!(
            dials(&FT8_CONTRACT, 14_074_000 - 98_000, 240_000).is_empty(),
            "audio window must sit fully inside the usable span"
        );
        assert_eq!(
            dials(&FT8_CONTRACT, 14_074_000 - 96_000, 240_000),
            [14_074_000]
        );
        assert!(
            dials(&FT8_CONTRACT, 14_074_000, 999_999).is_empty(),
            "rate without bounded rational resampler"
        );
        assert_eq!(
            dials(&FT8_CONTRACT, 14_074_000, 2_048_000),
            [14_074_000],
            "2.048 MS/s supported via rational resampler"
        );
        assert_eq!(
            dials(&WSPR_CONTRACT, 7_000_000, 2_400_000),
            [7_038_600],
            "40m WSPR in a 2.4 MS/s span"
        );

        let explicit = tap("ft8-tap", 14_090_000, pb::DemodMode::Ft8);
        let targets = FT8_CONTRACT.targets(14_100_000, 240_000, std::slice::from_ref(&explicit));
        assert_eq!(
            targets
                .iter()
                .map(|t| (t.freq_hz, t.tap.as_ref().map(|t| t.tap_id.clone())))
                .collect::<Vec<_>>(),
            [
                (14_090_000, Some("ft8-tap".to_string())),
                (14_074_000, None)
            ]
        );
        assert!(
            WSPR_CONTRACT
                .targets(146_000_000, 240_000, std::slice::from_ref(&explicit))
                .is_empty()
        );
        let wspr = tap("wspr", 146_000_000, pb::DemodMode::Wspr);
        assert_eq!(
            WSPR_CONTRACT.targets(146_000_000, 240_000, &[wspr]).len(),
            1
        );
    }

    #[test]
    fn dsdfme_event_lines_parse_per_protocol() {
        let dmr = parse_dsdfme_event_line(
            "2026-12-07 10:00:00 DMR TGT: 00000123; SRC: 01234567; CC: 01; ENC; ALG: 21; KID: 01; Group;  Slot 2; ",
        )
        .unwrap();
        assert_eq!(dmr.protocol, "dmr");
        assert_eq!(
            (
                dmr.talkgroup,
                dmr.source_id,
                dmr.color_code,
                dmr.slot,
                dmr.encrypted
            ),
            (Some(123), Some(1_234_567), Some(1), Some(2), true)
        );
        let clear = parse_dsdfme_event_line(
            "2026-12-07 10:00:00 DMR TGT: 00003100; SRC: 00000042; CC: 07; SYS: 1A; Group;  Slot 1;",
        )
        .unwrap();
        assert_eq!((clear.color_code, clear.encrypted), (Some(7), false));

        let p25 = parse_dsdfme_event_line(
            "2026-12-07 10:00:00 P25p1 TGT: 00010101; SRC: 01000001; NAC: 293; Group; ",
        )
        .unwrap();
        assert_eq!(p25.protocol, "p25p1");
        assert_eq!(
            (p25.talkgroup, p25.source_id, p25.color_code, p25.encrypted),
            (Some(10_101), Some(1_000_001), Some(0x293), false)
        );
        let p25_enc = parse_dsdfme_event_line(
            "2026-12-07 10:00:00 P25p2 TGT: 00000001; SRC: 00000002; NAC: 1F2; ENC; ALG: 84; KID: 0001; ",
        )
        .unwrap();
        assert_eq!(
            (p25_enc.protocol.as_str(), p25_enc.encrypted),
            ("p25p2", true)
        );
        let p25_clear_alg =
            parse_dsdfme_event_line("P25p1 TGT: 00000001; SRC: 00000002; NAC: 1F2; ALG: 80;")
                .unwrap();
        assert!(!p25_clear_alg.encrypted, "ALG 0x80 is clear on P25");

        let ysf =
            parse_dsdfme_event_line("2026-12-07 10:00:00 YSF TGT: ALL        SRC: N0CALL     ")
                .unwrap();
        assert_eq!(ysf.protocol, "ysf");
        assert_eq!((ysf.talkgroup, ysf.source_id), (None, None));
        assert_eq!(ysf.source_text.as_deref(), Some("N0CALL"));
        assert_eq!(ysf.target_text.as_deref(), Some("ALL"));

        let nxdn = parse_dsdfme_event_line(
            "2026-12-07 10:00:00 NXDN TGT: 00000101; SRC: 00000202; RAN: 05; Group; ",
        )
        .unwrap();
        assert_eq!(nxdn.protocol, "nxdn48");
        assert_eq!(
            (nxdn.talkgroup, nxdn.source_id, nxdn.color_code),
            (Some(101), Some(202), Some(5))
        );

        for bad in [
            "",
            "Per Call Wav File Enabled.",
            " Sync: +DMR   [slot1]  slot2  | Color Code=01 | CSBK",
            "2026-12-07 10:00:00 FOO TGT: 1; SRC: 2;",
            "TCP Connection Success!",
            "2026-12-09 19:50:58 DSD-FME Started and Event History Initialized; ",
            "2026-12-09 19:50:58 Any decoded voice calls or data calls display here; ",
        ] {
            assert!(parse_dsdfme_event_line(bad).is_none(), "{bad}");
        }
    }

    #[test]
    fn dsdfme_wav_names_carry_call_metadata() {
        let dmr =
            parse_dsdfme_wav_name("20261207_100000_00042_DMR_CC_1_GROUP_TGT_123_SRC_4567.wav");
        assert_eq!(
            (
                dmr.protocol.as_str(),
                dmr.talkgroup,
                dmr.source_id,
                dmr.color_code
            ),
            ("dmr", Some(123), Some(4567), Some(1))
        );
        let p25 = parse_dsdfme_wav_name("20261207_100000_00042_P25_293_GROUP_TGT_10101_SRC_1.wav");
        assert_eq!(
            (p25.protocol.as_str(), p25.color_code),
            ("p25p1", Some(0x293))
        );
        let nxdn = parse_dsdfme_wav_name("20261207_100000_00042_NXDN_RAN_5_GROUP_TGT_1_SRC_2.wav");
        assert_eq!(
            (nxdn.protocol.as_str(), nxdn.color_code),
            ("nxdn48", Some(5))
        );
        let ysf = parse_dsdfme_wav_name("20261207_100000_00042_YSF__TGT_ALL_SRC_N0CALL.wav");
        assert_eq!(
            (ysf.protocol.as_str(), ysf.talkgroup, ysf.source_id),
            ("ysf", None, None)
        );
    }

    fn fake_script(name: &str, shebang: &str, body: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "sparks-decoders-{}-{name}-{}",
            std::process::id(),
            sparks_proto::new_uuid_v7().simple()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join(name);
        std::fs::write(&path, format!("#!{shebang}\n{body}\n")).unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        path
    }

    #[test]
    fn direwolf_pipe_feeds_discriminator_audio_and_dedups_packets() {
        let script = fake_script(
            "direwolf",
            "/bin/sh",
            r#"here="$(dirname "$0")"
echo "$@" > "$here/args"
cp "$2" "$here/conf"
head -c 9600 > /dev/null
echo 'Dire Wolf version 1.7'
echo '[0.4] K7ABC-9>APDR16,WIDE1-1:=3327.00N/11204.20W>090/045/A=001500 Driving'
echo '[0.4] K7ABC-9>APDR16,W7DIG*,WIDE1:=3327.00N/11204.20W>090/045/A=001500 Driving'
echo '[0.4] N0BAD>APRS:!0000.00N/00000.00E-null'
cat > /dev/null"#,
        );
        let mut c = ctx("2m", APRS_NA_FREQ_HZ);
        c.watch_id = String::new();
        let rate = 960_000;
        let mut pipe =
            DirewolfAprsPipe::spawn(script.to_str().unwrap(), rate, 20_000.0, c).unwrap();
        let temp_conf = pipe.temp_conf.clone();
        pipe.feed(
            &sparks_dsp::VirtualIq::new(rate, 5)
                .noise_floor_dbfs(-50.0)
                .nfm(
                    20_000.0,
                    -20.0,
                    3_000.0,
                    sparks_dsp::AudioSource::Tone { freq_hz: 1_200.0 },
                )
                .next_cu8(rate as usize / 4),
        );
        let events = pipe.finish(Duration::from_secs(5), 99);
        assert_eq!(events.len(), 1, "{events:?}");
        let ev = &events[0];
        assert_eq!(
            (
                ev.kind.as_str(),
                ev.decoder.as_str(),
                ev.freq_hz,
                ev.ts_unix_ms
            ),
            ("aprs", "direwolf", APRS_NA_FREQ_HZ, 99)
        );
        assert_eq!(ev.untrusted_text, "K7ABC-9 position /A=001500 Driving");
        let payload: Value = serde_json::from_str(&ev.payload_json).unwrap();
        assert_eq!(payload["source"], "K7ABC-9");
        assert_eq!(payload["station_kind"], "mobile");
        assert_eq!(payload["alt_ft"], 1_500.0);
        assert_eq!(payload["path"], serde_json::json!(["WIDE1-1"]));

        let here = script.parent().unwrap();
        let args = std::fs::read_to_string(here.join("args")).unwrap();
        let (conf, rest) = args
            .trim()
            .strip_prefix("-c ")
            .unwrap()
            .split_once(' ')
            .unwrap();
        assert_eq!(rest, "-r 48000 -n 1 -b 16 -B 1200 -t 0 -a 0 -q d -");
        if let Some(temp) = &temp_conf {
            assert_eq!(conf, temp.to_str().unwrap());
            assert_eq!(
                std::fs::read_to_string(here.join("conf")).unwrap(),
                DIREWOLF_CONF
            );
            assert!(!temp.exists(), "temp config removed on drop");
        }
        std::fs::remove_dir_all(here).unwrap();
    }

    fn pcm16_wav(rate: u32, seconds: f32, amplitude: f32) -> Vec<u8> {
        let spec = hound::WavSpec {
            channels: 1,
            sample_rate: rate,
            bits_per_sample: 16,
            sample_format: hound::SampleFormat::Int,
        };
        let mut cursor = std::io::Cursor::new(Vec::new());
        let mut w = hound::WavWriter::new(&mut cursor, spec).unwrap();
        for i in 0..(rate as f32 * seconds) as usize {
            let x = (std::f32::consts::TAU * 440.0 * i as f32 / rate as f32).sin() * amplitude;
            w.write_sample((x * 32_767.0) as i16).unwrap();
        }
        w.finalize().unwrap();
        cursor.into_inner()
    }

    #[test]
    fn dsdfme_pipe_serves_tcp_audio_and_emits_clips_and_events() {
        let script = fake_script(
            "dsd-fme",
            "/bin/bash",
            r#"here="$(dirname "$0")"
echo "$@" > "$here/args"
while [ $# -gt 0 ]; do
  case "$1" in
    -i) port="${2##*:}"; shift ;;
    -7) dir="$2"; shift ;;
    -J) log="$2"; shift ;;
  esac
  shift
done
exec 3<>"/dev/tcp/127.0.0.1/$port" || exit 1
head -c 4800 <&3 | wc -c > "$here/received"
echo "2026-12-07 10:00:00 DMR TGT: 00000123; SRC: 00004567; CC: 01; Group;  Slot 1; " >> "$log"
echo "2026-12-07 10:00:05 DMR TGT: 00000999; SRC: 00000042; CC: 01; ENC; ALG: 21; KID: 01; Group;  Slot 2; " >> "$log"
echo "2026-12-07 10:00:06 DMR TGT: 00000007; SRC: 00000008; CC: 01; Group;  Slot 1; " >> "$log"
echo "2026-12-07 10:00:07 DMR TGT: 00000008; SRC: 00000009; CC: 01; Group;  Slot 1; " >> "$log"
cp "$here/clear.wav" "$dir/TEMP_20261207_100000_1A2B"
mv "$dir/TEMP_20261207_100000_1A2B" "$dir/20261207_100000_00042_DMR_CC_1_GROUP_TGT_123_SRC_4567.wav"
cp "$here/clear.wav" "$dir/20261207_100005_00043_DMR_CC_1_GROUP_TGT_999_SRC_42.wav"
cp "$here/short.wav" "$dir/20261207_100006_00044_DMR_CC_1_GROUP_TGT_7_SRC_8.wav"
cp "$here/silent.wav" "$dir/20261207_100007_00045_DMR_CC_1_GROUP_TGT_8_SRC_9.wav"
exec cat <&3 > /dev/null"#,
        );
        let here = script.parent().unwrap().to_path_buf();
        std::fs::write(here.join("clear.wav"), pcm16_wav(8_000, 1.0, 0.3)).unwrap();
        std::fs::write(here.join("short.wav"), pcm16_wav(8_000, 0.1, 0.3)).unwrap();
        std::fs::write(here.join("silent.wav"), pcm16_wav(8_000, 1.0, 0.0)).unwrap();

        let rate = 240_000;
        let center = 446_000_000;
        let spec = tap("dmr", center + 25_000, pb::DemodMode::Dmr);
        let mut pipe = DsdFmePipe::spawn(
            script.to_str().unwrap(),
            rate,
            25_000.0,
            &spec,
            ctx("70cm", spec.freq_hz),
        )
        .unwrap();
        let dir = pipe.dir.clone();
        assert!(dir.is_dir());
        let pid = pipe.child.child.id();
        let mut iq = sparks_dsp::VirtualIq::new(rate, 9).noise_floor_dbfs(-40.0);
        let mut out = DsdFmeOutput::default();
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline && (out.clips.is_empty() || out.packets.len() < 4) {
            pipe.feed(&iq.next_cu8(rate as usize / 10));
            std::thread::sleep(Duration::from_millis(50));
            let next = pipe.drain(1_234);
            out.packets.extend(next.packets);
            out.clips.extend(next.clips);
        }
        std::thread::sleep(Duration::from_millis(400));
        let tail = pipe.drain(1_235);
        out.packets.extend(tail.packets);
        out.clips.extend(tail.clips);

        assert_eq!(
            std::fs::read_to_string(here.join("received"))
                .unwrap()
                .trim(),
            "4800"
        );
        let args = std::fs::read_to_string(here.join("args")).unwrap();
        let port = args.split_whitespace().nth(2).unwrap();
        assert!(port.starts_with("tcp:127.0.0.1:"));
        assert_eq!(
            args.trim(),
            format!(
                "-fs -i {port} -o null -7 {d} -P -J {d}/events.log",
                d = dir.display()
            )
        );

        assert_eq!(out.packets.len(), 4, "{:?}", out.packets);
        assert!(
            out.packets
                .iter()
                .all(|p| p.kind == "digital_voice" && p.decoder == "dsd-fme")
        );
        assert_eq!(
            out.packets[0].untrusted_text,
            "DMR TG 123 SRC 4567 CC 1 slot 1"
        );
        assert!(out.packets[1].untrusted_text.ends_with("encrypted"));
        let payload: Value = serde_json::from_str(&out.packets[1].payload_json).unwrap();
        assert_eq!(
            (
                payload["talkgroup"].as_u64(),
                payload["encrypted"].as_bool()
            ),
            (Some(999), Some(true))
        );

        assert_eq!(
            out.clips.len(),
            1,
            "encrypted, short and silent calls are skipped"
        );
        let clip = &out.clips[0];
        assert_eq!(clip.digital_protocol.as_deref(), Some("dmr"));
        assert_eq!(
            (
                clip.digital_talkgroup,
                clip.digital_source_id,
                clip.digital_color_code,
                clip.digital_slot
            ),
            (Some(123), Some(4567), Some(1), Some(1))
        );
        assert_eq!(
            (clip.mode, clip.freq_hz, clip.watch_id.as_str()),
            (pb::DemodMode::Dmr as i32, spec.freq_hz, "watch-1")
        );
        assert_eq!(clip.end_unix_ms - clip.start_unix_ms, 1_000);
        let (wav_rate, samples) = sparks_dsp::decode_wav_pcm_mono(&clip.audio_bytes).unwrap();
        assert_eq!((wav_rate, samples.len()), (16_000, 16_000));
        let leftovers: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .flatten()
            .filter(|e| e.file_name().to_string_lossy().ends_with(".wav"))
            .collect();
        assert!(
            leftovers.is_empty(),
            "consumed WAVs are deleted: {leftovers:?}"
        );

        drop(pipe);
        assert!(!dir.exists(), "temp dir removed on drop");
        assert!(
            !PathBuf::from(format!("/proc/{pid}")).exists(),
            "child reaped"
        );
        std::fs::remove_dir_all(here).unwrap();
    }

    fn idle_dsd_pipe() -> (DsdFmePipe, PathBuf) {
        let script = fake_script("dsd-fme", "/bin/sh", "exec sleep 30");
        let spec = tap("dmr", 446_025_000, pb::DemodMode::Dmr);
        let pipe = DsdFmePipe::spawn(
            script.to_str().unwrap(),
            240_000,
            25_000.0,
            &spec,
            ctx("70cm", spec.freq_hz),
        )
        .unwrap();
        (pipe, script.parent().unwrap().to_path_buf())
    }

    fn settled_wav(dir: &Path, name: &str, age: Duration) -> PathBuf {
        let path = dir.join(name);
        std::fs::write(&path, pcm16_wav(8_000, 1.0, 0.3)).unwrap();
        std::fs::File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_modified(std::time::SystemTime::now() - age)
            .unwrap();
        path
    }

    const ENC_999: &str = "2026-12-07 10:00:05 DMR TGT: 00000999; SRC: 00000042; CC: 01; ENC; ALG: 21; KID: 01; Group;  Slot 2; ";
    const CLEAR_999: &str =
        "2026-12-07 10:00:05 DMR TGT: 00000999; SRC: 00000042; CC: 01; Group;  Slot 2; ";
    const WAV_999: &str = "20261207_100005_00043_DMR_CC_1_GROUP_TGT_999_SRC_42.wav";

    #[test]
    fn dsdfme_clear_event_after_encrypted_one_does_not_unlock_the_wav() {
        let (mut pipe, here) = idle_dsd_pipe();
        let mut out = DsdFmeOutput::default();
        pipe.accept_events(&[ENC_999.into()], 1, &mut out);
        std::thread::sleep(Duration::from_millis(100));
        pipe.accept_events(
            &[
                CLEAR_999.into(),
                "2026-12-07 10:00:05 DMR TGT: 00000123; SRC: 00004567; CC: 01; Group;  Slot 1; "
                    .into(),
            ],
            2,
            &mut out,
        );
        assert_eq!(out.packets.len(), 3);
        let second = Duration::from_secs(1);
        let enc = settled_wav(&pipe.dir, WAV_999, second);
        settled_wav(
            &pipe.dir,
            "20261207_100005_00044_DMR_CC_1_GROUP_TGT_123_SRC_4567.wav",
            second,
        );
        let unlogged = settled_wav(
            &pipe.dir,
            "20261207_100005_00045_DMR_CC_1_GROUP_TGT_555_SRC_1.wav",
            second,
        );
        pipe.poll_wavs(&mut out);
        assert_eq!(out.clips.len(), 1, "only the clear call is transcribed");
        assert_eq!(out.clips[0].digital_talkgroup, Some(123));
        assert!(!enc.exists(), "encrypted WAV is dropped");
        assert!(unlogged.exists(), "an unlogged call waits for its event");

        std::fs::File::options()
            .write(true)
            .open(&unlogged)
            .unwrap()
            .set_modified(std::time::SystemTime::now() - Duration::from_secs(3))
            .unwrap();
        pipe.poll_wavs(&mut out);
        assert_eq!(out.clips.len(), 1, "a call never logged fails closed");
        assert!(!unlogged.exists());
        drop(pipe);
        std::fs::remove_dir_all(here).unwrap();
    }

    fn filler(bytes: usize) -> String {
        let line = "Sync: +DMR   [slot1]  slot2  | Color Code=01 | CSBK\n";
        line.repeat(bytes / line.len() + 1)
    }

    #[test]
    fn dsdfme_log_burst_is_drained_before_wavs_are_judged() {
        let (mut pipe, here) = idle_dsd_pipe();
        std::fs::write(
            &pipe.event_log,
            format!("{CLEAR_999}\n{}{ENC_999}\n", filler(70 * 1024)),
        )
        .unwrap();
        let wav = settled_wav(&pipe.dir, WAV_999, Duration::from_secs(1));
        let out = pipe.drain(1);
        assert_eq!(out.packets.len(), 2);
        assert!(
            out.clips.is_empty(),
            "ENC past the first 64 KiB still counts"
        );
        assert!(!wav.exists());
        drop(pipe);
        std::fs::remove_dir_all(here).unwrap();
    }

    #[test]
    fn dsdfme_log_burst_past_the_tick_cap_defers_wavs() {
        let (mut pipe, here) = idle_dsd_pipe();
        std::fs::write(
            &pipe.event_log,
            format!(
                "{CLEAR_999}\n{}{ENC_999}\n",
                filler(DSD_LOG_TICK_BYTES + 1024)
            ),
        )
        .unwrap();
        let wav = settled_wav(&pipe.dir, WAV_999, Duration::from_secs(1));
        let first = pipe.drain(1);
        assert!(first.clips.is_empty());
        assert!(wav.exists(), "WAVs wait until the log is read to its end");
        let second = pipe.drain(2);
        assert_eq!(first.packets.len() + second.packets.len(), 2);
        assert!(second.clips.is_empty());
        assert!(!wav.exists());
        drop(pipe);
        std::fs::remove_dir_all(here).unwrap();
    }

    #[test]
    fn dsdfme_wav_names_with_multibyte_tokens_do_not_panic() {
        for name in [
            "20261207_100000_00042_P25_\u{e9}1_GROUP_TGT_1_SRC_2.wav",
            "20261207_100000_00042_P25_\u{e9}\u{e9}\u{e9}\u{e9}\u{e9}1_GROUP_TGT_1_SRC_2.wav",
        ] {
            let meta = parse_dsdfme_wav_name(name);
            assert_eq!((meta.protocol.as_str(), meta.color_code), ("p25p1", None));
        }
        assert_eq!(
            protocol_for_mode(pb::DemodMode::DigitalVoice),
            "digital_voice"
        );
    }

    #[test]
    fn child_output_survives_latin1_and_oversized_lines() {
        let script = fake_script(
            "noisy",
            "/bin/sh",
            r#"head -c 40000 /dev/zero | tr '\0' x
printf '\nok\r\n\260tail'"#,
        );
        let child = SupervisedChild::spawn("test", script.to_str().unwrap(), &[]).unwrap();
        let lines = child.finish(Duration::from_secs(5));
        assert_eq!(lines, ["ok", "\u{FFFD}tail"]);
        std::fs::remove_dir_all(script.parent().unwrap()).unwrap();
    }

    #[test]
    fn direwolf_latin1_comment_does_not_kill_the_reader() {
        let script = fake_script(
            "direwolf",
            "/bin/sh",
            r#"printf '[0.4] K7WX>APRS:!3327.00N/11204.20W-Temp 72\260F\n'
printf '[0.4] K7ABC>APRS:>after the degree sign\n'
cat > /dev/null"#,
        );
        let pipe =
            DirewolfAprsPipe::spawn(script.to_str().unwrap(), 240_000, 0.0, ctx("2m", 0)).unwrap();
        let events = pipe.finish(Duration::from_secs(5), 1);
        let texts: Vec<_> = events.iter().map(|e| e.untrusted_text.as_str()).collect();
        assert_eq!(
            texts,
            [
                "K7WX position Temp 72\u{FFFD}F",
                "K7ABC status after the degree sign"
            ]
        );
        std::fs::remove_dir_all(script.parent().unwrap()).unwrap();
    }

    #[test]
    fn decoder_restarts_when_its_stdout_closes() {
        let script = fake_script("mute", "/bin/sh", "exec >&-\nexec sleep 30");
        let mut child = SupervisedChild::spawn("test", script.to_str().unwrap(), &[]).unwrap();
        let pid = child.child.id();
        let deadline = Instant::now() + Duration::from_secs(5);
        while !child.reader.as_ref().unwrap().is_finished() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(
            matches!(child.child.try_wait(), Ok(None)),
            "child still alive"
        );
        child.next_restart = Instant::now();
        child.take_lines();
        assert_ne!(child.child.id(), pid, "dead reader restarts the decoder");
        drop(child);
        std::fs::remove_dir_all(script.parent().unwrap()).unwrap();
    }

    #[test]
    fn front_end_chunks_a_large_backlog() {
        let mut front = NarrowFmFrontEnd::new(&APRS_CONTRACT, 2_400_000, 0.0).unwrap();
        let backlog = vec![127u8; (5 << 19) + 1];
        let audio = front.s16le(&backlog);
        let want = (5 << 18) / 50 * 2;
        assert!(audio.len().abs_diff(want) <= 4, "{} vs {want}", audio.len());
    }

    #[test]
    fn missing_digital_decoders_degrade_to_none() {
        let spec = tap("dmr", 446_025_000, pb::DemodMode::Dmr);
        assert!(
            DsdFmePipe::spawn(
                "/nonexistent/sparks-test-dsd-fme",
                240_000,
                25_000.0,
                &spec,
                ctx("70cm", 0)
            )
            .is_none()
        );
        let nfm = tap("nfm", 446_025_000, pb::DemodMode::Nfm);
        assert!(DsdFmePipe::spawn("/bin/cat", 240_000, 25_000.0, &nfm, ctx("70cm", 0)).is_none());
        assert!(
            DirewolfAprsPipe::spawn(
                "/nonexistent/sparks-test-direwolf",
                240_000,
                0.0,
                ctx("2m", 0)
            )
            .is_none()
        );
        assert!(DirewolfAprsPipe::spawn("/bin/cat", 999_999, 0.0, ctx("2m", 0)).is_none());
    }

    /// `rtl_433` streams from any rate its front end serves, including a 240 kS/s receiver below
    /// the contract's preferred 250 kS/s, whether the ISM range or a raw-IQ tap asks for it.
    #[test]
    fn rtl433_streams_on_a_240_ks_receiver() {
        assert_eq!(rtl433_rate_hz(240_000), Some(240_000));
        let ism = RTL433_CONTRACT.targets(433_920_000, 240_000, &[]);
        assert_eq!(ism.len(), 1, "{ism:?}");
        let raw = tap("raw", 433_950_000, pb::DemodMode::RawIq);
        let tapped = RTL433_CONTRACT.targets(433_920_000, 240_000, std::slice::from_ref(&raw));
        assert!(
            tapped.iter().any(|t| t.freq_hz == raw.freq_hz),
            "{tapped:?}"
        );
        assert!(
            RTL433_CONTRACT
                .targets(433_920_000, 230_000, &[])
                .is_empty()
        );
    }

    #[test]
    fn unified_registry_triggers_rtl433_on_315_mhz_and_trial_decodes_dsd_fme() {
        let reg = unified_decoder_registry(sparks_proto::ItuRegion::Region2);
        let names: Vec<_> = reg.iter().map(|c| c.name).collect();
        assert!(names.contains(&"adsb"));
        assert!(names.contains(&"rtl_433"));
        assert!(names.contains(&"redsea"));
        assert!(names.contains(&"direwolf"));
        assert!(names.contains(&"dsd-fme"));
        assert!(names.contains(&"ft8_lib"));
        assert!(names.contains(&"wsprd"));

        // 315 MHz ISM burst triggers RTL433_CONTRACT automatically without an ism433/ism915 tag!
        let targets_315 = RTL433_CONTRACT.targets(315_000_000, 2_400_000, &[]);
        assert_eq!(targets_315.len(), 1);
        assert_eq!(targets_315[0].freq_hz, 315_000_000);

        // ADSB_CONTRACT triggers at 1090 MHz for >= 2.0 MS/s and rejects 960 kS/s.
        assert_eq!(
            ADSB_CONTRACT.targets(1_090_000_000, 2_000_000, &[]).len(),
            1
        );
        assert!(
            ADSB_CONTRACT
                .targets(1_090_000_000, 960_000, &[])
                .is_empty()
        );

        // Emission-driven cascade selects rtl_433 on 315 MHz OOK burst.
        let c315 = trial_decoders_for_emission(
            315_000_000,
            25_000,
            sparks_dsp::ModulationHint::OokAsk,
            true,
            sparks_proto::ItuRegion::Region2,
        );
        assert!(c315.iter().any(|c| c.name == "rtl_433"));

        // Automatic dsd-fme trial decode on narrowband FSK in 70cm/LMR without an explicit tap.
        let cdmr = trial_decoders_for_emission(
            446_025_000,
            12_500,
            sparks_dsp::ModulationHint::Fsk,
            false,
            sparks_proto::ItuRegion::Region2,
        );
        assert!(cdmr.iter().any(|c| c.name == "dsd-fme"));
    }
}
