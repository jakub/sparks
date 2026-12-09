use std::f64::consts::{FRAC_1_SQRT_2, PI};
use std::io::Cursor;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use sparks_proto::pb;

pub const MAX_PROMPT_CALLSIGNS: usize = 8;
pub const PROMPT_BAND: &str = "airband";
/// Amateur/GMRS bands whose prompts carry directory repeater callsigns.
pub const HAM_PROMPT_BANDS: &[&str] = &["2m", "70cm", "gmrs"];
const HAM_PROMPT_HEADER: &str = "Amateur radio repeater, 73, QTH, mobile, portable.";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PromptKind {
    Airband,
    Ham,
}

pub fn prompt_kind(band: &str) -> Option<PromptKind> {
    let band = band.trim();
    if band.eq_ignore_ascii_case(PROMPT_BAND) {
        return Some(PromptKind::Airband);
    }
    let canonical = crate::scheduler::canonicalize_band(band).unwrap_or(band);
    HAM_PROMPT_BANDS
        .iter()
        .any(|b| b.eq_ignore_ascii_case(canonical))
        .then_some(PromptKind::Ham)
}

/// `(lo, hi)` Hz searched for directory callsigns when biasing a ham-band prompt.
pub fn ham_prompt_range_hz(band: &str) -> Option<(i64, i64)> {
    let band = band.trim();
    if band.eq_ignore_ascii_case("gmrs") {
        return Some(crate::ham::gmrs_range_hz());
    }
    crate::scheduler::named_band(band).map(|nb| (nb.start_hz as i64, nb.end_hz as i64))
}

/// Ham prompt: fixed operating vocabulary, then up to `MAX_PROMPT_CALLSIGNS` directory
/// callsigns that pass strict amateur/GMRS syntax (anything else never reaches Whisper).
fn ham_prompt<S: AsRef<str>>(callsigns: &[S]) -> (Option<String>, usize) {
    let mut calls: Vec<String> = Vec::new();
    for c in callsigns {
        if calls.len() >= MAX_PROMPT_CALLSIGNS {
            break;
        }
        if let Some(cs) = crate::ham::sanitize_callsign(c.as_ref())
            && !calls.contains(&cs)
        {
            calls.push(cs);
        }
    }
    let count = calls.len();
    let prompt = (!calls.is_empty())
        .then(|| format!("{HAM_PROMPT_HEADER} Callsigns: {}.", calls.join(", ")));
    (prompt, count)
}

const HPF_HZ: f64 = 300.0;
const LPF_HZ: f64 = 3_400.0;
const TARGET_RMS: f64 = 0.125;
const MAX_GAIN: f64 = 3.981_071_705_534_972;
const CLAMP: f64 = 0.95;
const KNEE: f64 = 0.8;

const MAX_NO_SPEECH_PROB: f32 = 0.65;
const MAX_COMPRESSION_RATIO: f32 = 2.4;

const HALLUCINATIONS: &[&str] = &[
    "thank you for watching",
    "thanks for watching",
    "thank you for listening",
    "subtitles by",
    "subtitled by",
    "captions by",
    "transcribed by",
    "translated by",
    "amara.org",
    "please subscribe",
    "like and subscribe",
    "don't forget to subscribe",
    "see you next time",
    "see you in the next video",
    "[blank_audio]",
    "[music]",
    "(music)",
    "[silence]",
    "(silence)",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TranscriptSource {
    Whisper,
    Precomputed,
}

/// Outcome of transcribing one clip, persisted as `payload.asr_status`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AsrStatus {
    Transcribed,
    /// Speech-like output existed but every segment/sentence was gated as hallucination or noise.
    LowQuality,
    /// The model returned no segments at all: nothing was filtered.
    NoSpeech,
    Error,
}

impl AsrStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Transcribed => "transcribed",
            Self::LowQuality => "low_quality",
            Self::NoSpeech => "no_speech",
            Self::Error => "error",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Transcript {
    pub text: Option<String>,
    pub source: TranscriptSource,
    pub status: AsrStatus,
    pub prompt: Option<String>,
    pub prompt_callsigns: usize,
    pub filtered: bool,
    pub latency_ms: Option<u64>,
    pub avg_no_speech_prob: Option<f32>,
    pub raw_segments: usize,
    pub dropped_segments: usize,
    pub conditioned: bool,
}

fn status_for(kept: Option<&str>, raw_empty: bool) -> AsrStatus {
    match (kept, raw_empty) {
        (Some(_), _) => AsrStatus::Transcribed,
        (None, true) => AsrStatus::NoSpeech,
        (None, false) => AsrStatus::LowQuality,
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ClipAudio {
    pub bytes: Vec<u8>,
    pub artifact: &'static str,
    pub content_type: &'static str,
}

#[derive(Debug, thiserror::Error)]
pub enum AsrError {
    #[error("asr request failed: {0}")]
    Http(#[from] reqwest::Error),
    #[error("asr returned HTTP {0}")]
    Status(u16),
    #[error("audio encoding failed: {0}")]
    Audio(String),
}

impl AsrError {
    /// Network failures, timeouts, 429 and 5xx are worth retrying; malformed audio and other 4xx
    /// responses are not.
    pub fn is_transient(&self) -> bool {
        match self {
            Self::Http(e) => !e.is_builder() && !e.is_decode(),
            Self::Status(code) => *code == 429 || *code >= 500,
            Self::Audio(_) => false,
        }
    }
}

pub fn clip_audio(clip: &pb::VoiceClipEvent) -> Result<Option<ClipAudio>, AsrError> {
    if clip.audio_bytes.is_empty() {
        return Ok(None);
    }
    let format = clip.audio_format.trim().to_ascii_lowercase();
    let audio = match format.as_str() {
        "wav" | "audio/wav" | "wave" => ClipAudio {
            bytes: clip.audio_bytes.clone(),
            artifact: "audio.wav",
            content_type: "audio/wav",
        },
        f if f.starts_with("pcm_s16le") || f == "s16le" => {
            let rate = f
                .rsplit('_')
                .next()
                .and_then(|r| r.strip_suffix('k'))
                .and_then(|r| r.parse::<u32>().ok())
                .map_or(16_000, |k| k * 1_000);
            ClipAudio {
                bytes: pcm_to_wav(&clip.audio_bytes, rate)?,
                artifact: "audio.wav",
                content_type: "audio/wav",
            }
        }
        "opus" | "ogg" | "ogg_opus" | "audio/ogg" => ClipAudio {
            bytes: clip.audio_bytes.clone(),
            artifact: "audio.opus",
            content_type: "audio/ogg",
        },
        _ => ClipAudio {
            bytes: clip.audio_bytes.clone(),
            artifact: "audio.bin",
            content_type: "application/octet-stream",
        },
    };
    Ok(Some(audio))
}

pub fn pcm_to_wav(pcm: &[u8], sample_rate: u32) -> Result<Vec<u8>, AsrError> {
    let spec = hound::WavSpec {
        channels: 1,
        sample_rate,
        bits_per_sample: 16,
        sample_format: hound::SampleFormat::Int,
    };
    let mut cursor = Cursor::new(Vec::with_capacity(pcm.len() + 44));
    {
        let mut w =
            hound::WavWriter::new(&mut cursor, spec).map_err(|e| AsrError::Audio(e.to_string()))?;
        for chunk in pcm.chunks_exact(2) {
            w.write_sample(i16::from_le_bytes([chunk[0], chunk[1]]))
                .map_err(|e| AsrError::Audio(e.to_string()))?;
        }
        w.finalize().map_err(|e| AsrError::Audio(e.to_string()))?;
    }
    Ok(cursor.into_inner())
}

#[derive(Debug, Clone, Copy)]
struct Biquad {
    b0: f64,
    b1: f64,
    b2: f64,
    a1: f64,
    a2: f64,
    z1: f64,
    z2: f64,
}

impl Biquad {
    fn butterworth(fc: f64, fs: f64, high_pass: bool) -> Self {
        let w0 = 2.0 * PI * fc / fs;
        let (sin, cos) = w0.sin_cos();
        let alpha = sin / (2.0 * FRAC_1_SQRT_2);
        let a0 = 1.0 + alpha;
        let (b0, b1) = if high_pass {
            ((1.0 + cos) / 2.0, -(1.0 + cos))
        } else {
            ((1.0 - cos) / 2.0, 1.0 - cos)
        };
        Self {
            b0: b0 / a0,
            b1: b1 / a0,
            b2: b0 / a0,
            a1: -2.0 * cos / a0,
            a2: (1.0 - alpha) / a0,
            z1: 0.0,
            z2: 0.0,
        }
    }

    fn process(&mut self, x: f64) -> f64 {
        let y = self.b0 * x + self.z1;
        self.z1 = self.b1 * x - self.a1 * y + self.z2;
        self.z2 = self.b2 * x - self.a2 * y;
        y
    }
}

fn soft_clamp(x: f64) -> f64 {
    let m = x.abs();
    if m <= KNEE {
        x
    } else {
        x.signum() * (KNEE + (CLAMP - KNEE) * ((m - KNEE) / (CLAMP - KNEE)).tanh())
    }
}

pub fn condition_radio_wav(wav_bytes: &[u8]) -> Result<Vec<u8>, AsrError> {
    let audio_err = |e: hound::Error| AsrError::Audio(e.to_string());
    let reader = hound::WavReader::new(Cursor::new(wav_bytes)).map_err(audio_err)?;
    let spec = reader.spec();
    if spec.channels != 1
        || spec.bits_per_sample != 16
        || spec.sample_format != hound::SampleFormat::Int
    {
        return Err(AsrError::Audio(format!(
            "conditioning needs 16-bit mono PCM, got {}ch {}-bit {:?}",
            spec.channels, spec.bits_per_sample, spec.sample_format
        )));
    }
    if spec.sample_rate < 1_000 {
        return Err(AsrError::Audio(format!(
            "conditioning requires sample rate >= 1000 Hz, got {} Hz",
            spec.sample_rate
        )));
    }
    let fs = f64::from(spec.sample_rate);
    let mut samples = reader
        .into_samples::<i16>()
        .map(|s| s.map(|v| f64::from(v) / 32_768.0))
        .collect::<Result<Vec<f64>, _>>()
        .map_err(audio_err)?;

    let mut hpf = Biquad::butterworth(HPF_HZ, fs, true);
    // Bilinear-transform biquads are only defined for fc < fs/2; 8 kHz telephony-rate
    // clips keep the LPF (3.4 kHz < 4 kHz), anything at or below 6.8 kHz skips it.
    let mut lpf = (LPF_HZ < fs / 2.0).then(|| Biquad::butterworth(LPF_HZ, fs, false));
    for s in &mut samples {
        let y = hpf.process(*s);
        *s = lpf.as_mut().map_or(y, |f| f.process(y));
    }

    let rms = if samples.is_empty() {
        0.0
    } else {
        (samples.iter().map(|s| s * s).sum::<f64>() / samples.len() as f64).sqrt()
    };
    let gain = if rms > f64::EPSILON {
        (TARGET_RMS / rms).min(MAX_GAIN)
    } else {
        1.0
    };

    let out_spec = hound::WavSpec {
        channels: 1,
        sample_rate: spec.sample_rate,
        bits_per_sample: 16,
        sample_format: hound::SampleFormat::Int,
    };
    let mut cursor = Cursor::new(Vec::with_capacity(wav_bytes.len()));
    {
        let mut w = hound::WavWriter::new(&mut cursor, out_spec).map_err(audio_err)?;
        for s in samples {
            let v = (soft_clamp(s * gain) * 32_767.0).round() as i16;
            w.write_sample(v).map_err(audio_err)?;
        }
        w.finalize().map_err(audio_err)?;
    }
    Ok(cursor.into_inner())
}

pub fn prompt_for_band<S: AsRef<str>>(band: &str, callsigns: &[S]) -> Option<String> {
    prompt_for_band_with_count(band, callsigns).0
}

pub fn prompt_for_band_with_count<S: AsRef<str>>(
    band: &str,
    callsigns: &[S],
) -> (Option<String>, usize) {
    match prompt_kind(band) {
        None => return (None, 0),
        Some(PromptKind::Ham) => return ham_prompt(callsigns),
        Some(PromptKind::Airband) => {}
    }
    let mut spoken: Vec<String> = Vec::new();
    for c in callsigns {
        if spoken.len() >= MAX_PROMPT_CALLSIGNS {
            break;
        }
        if let Some(v) = sparks_proto::verbalize_callsign(c.as_ref())
            && !spoken.contains(&v)
        {
            spoken.push(v);
        }
    }
    let count = spoken.len();
    let prompt = (!spoken.is_empty())
        .then(|| format!("Air traffic control radio. Traffic: {}.", spoken.join(", ")));
    (prompt, count)
}

pub fn build_initial_prompt<S: AsRef<str>>(callsigns: &[S]) -> Option<String> {
    let mut spoken: Vec<String> = Vec::new();
    for c in callsigns {
        if spoken.len() >= MAX_PROMPT_CALLSIGNS {
            break;
        }
        if let Some(v) = sparks_proto::verbalize_callsign(c.as_ref())
            && !spoken.contains(&v)
        {
            spoken.push(v);
        }
    }
    (!spoken.is_empty())
        .then(|| format!("Air traffic control radio. Traffic: {}.", spoken.join(", ")))
}

fn normalize(s: &str) -> String {
    s.to_lowercase()
        .chars()
        .map(|c| {
            if c.is_alphanumeric()
                || c == '['
                || c == ']'
                || c == '('
                || c == ')'
                || c == '.'
                || c == '_'
                || c == '\''
            {
                c
            } else {
                ' '
            }
        })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn sentences(text: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let mut start = 0;
    let mut chars = text.char_indices().peekable();
    while let Some((i, c)) = chars.next() {
        let next_is_break = chars.peek().is_none_or(|(_, n)| n.is_whitespace());
        if matches!(c, '!' | '?' | '\n') || (c == '.' && next_is_break) {
            let end = i + c.len_utf8();
            out.push(&text[start..end]);
            start = end;
        }
    }
    if start < text.len() {
        out.push(&text[start..]);
    }
    out
}

fn is_prompt_echo(norm_no_dots: &str, prompt: &str) -> bool {
    let p = normalize(prompt).replace('.', " ");
    let p_clean = p.split_whitespace().collect::<Vec<_>>().join(" ");
    if p_clean.is_empty() {
        return false;
    }
    // Reject only when output echoes our prompt header or concatenates multiple prompted callsigns.
    if norm_no_dots.contains("air traffic control radio")
        || norm_no_dots.contains("amateur radio repeater")
    {
        return true;
    }
    if norm_no_dots == p_clean {
        return true;
    }
    if let Some((_, list)) = prompt
        .split_once("Traffic:")
        .or_else(|| prompt.split_once("Callsigns:"))
    {
        let items: Vec<String> = list
            .split(',')
            .map(|s| {
                normalize(s)
                    .replace('.', " ")
                    .split_whitespace()
                    .collect::<Vec<_>>()
                    .join(" ")
            })
            .filter(|s| !s.is_empty())
            .collect();
        let matched = items
            .iter()
            .filter(|item| norm_no_dots.contains(item.as_str()))
            .count();
        let norm_words = norm_no_dots.split_whitespace().count();
        let matched_words: usize = items
            .iter()
            .filter(|item| norm_no_dots.contains(item.as_str()))
            .map(|item| item.split_whitespace().count())
            .sum();
        if matched >= 2 && norm_words <= matched_words + 2 {
            return true;
        }
    }
    false
}

fn has_repetition_loop(text: &str) -> bool {
    let words: Vec<&str> = text.split_whitespace().collect();
    if words.len() < 8 {
        return false;
    }
    let mut streak = 1usize;
    for pair in words.windows(2) {
        if pair[0].eq_ignore_ascii_case(pair[1]) {
            streak += 1;
            if streak >= 5 {
                return true;
            }
        } else {
            streak = 1;
        }
    }
    // Also detect repeated 2- or 3-word loops (>= 4 consecutive repeats).
    for n in [2usize, 3] {
        if words.len() >= n * 4 {
            let mut reps = 1usize;
            let mut i = n;
            while i + n <= words.len() {
                if words[i..i + n]
                    .iter()
                    .zip(&words[i - n..i])
                    .all(|(a, b)| a.eq_ignore_ascii_case(b))
                {
                    reps += 1;
                    if reps >= 4 {
                        return true;
                    }
                    i += n;
                } else {
                    reps = 1;
                    i += 1;
                }
            }
        }
    }
    false
}

const NOISE_TOKENS: &[&str] = &["inaudible", "blank_audio", "blank audio"];

/// Removes Whisper's bracketed non-speech markers (`[INAUDIBLE]`, `(inaudible)`,
/// `[BLANK_AUDIO]`) so they never reach stored transcripts.
pub fn strip_noise_tokens(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(open) = rest.find(['[', '(']) {
        let close_ch = if rest.as_bytes()[open] == b'[' {
            ']'
        } else {
            ')'
        };
        let Some(close_rel) = rest[open + 1..].find(close_ch) else {
            break;
        };
        let inner = rest[open + 1..open + 1 + close_rel]
            .trim()
            .to_ascii_lowercase();
        out.push_str(&rest[..open]);
        if !NOISE_TOKENS.contains(&inner.as_str()) {
            out.push_str(&rest[open..open + close_rel + 2]);
        }
        rest = &rest[open + close_rel + 2..];
    }
    out.push_str(rest);
    out.split_whitespace().collect::<Vec<_>>().join(" ")
}

pub fn filter_hallucination(text: &str, prompt: Option<&str>) -> Option<String> {
    let text = strip_noise_tokens(text);
    let mut kept: Vec<&str> = Vec::new();
    for sentence in sentences(&text) {
        let n = normalize(sentence);
        let n = n.trim_end_matches('.').trim();
        if n.is_empty() || HALLUCINATIONS.iter().any(|h| n.contains(h)) || has_repetition_loop(n) {
            continue;
        }
        kept.push(sentence.trim());
    }
    let out = kept.join(" ").trim().to_string();
    let norm = normalize(&out);
    let norm = norm.trim_end_matches('.').trim();
    if norm.is_empty() || matches!(norm, "you" | "thank you" | "bye" | "okay") {
        return None;
    }
    if let Some(p) = prompt {
        let norm_no_dots = norm.replace('.', " ");
        let norm_clean = norm_no_dots
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        if is_prompt_echo(&norm_clean, p) {
            return None;
        }
    }
    Some(out)
}

#[derive(Debug, Deserialize)]
struct WhisperSegment {
    #[serde(default)]
    text: String,
    #[serde(default)]
    no_speech_prob: Option<f32>,
    #[serde(default)]
    compression_ratio: Option<f32>,
    #[serde(default)]
    avg_logprob: Option<f32>,
}

#[derive(Debug, Deserialize)]
struct WhisperResponse {
    #[serde(default)]
    text: String,
    #[serde(default)]
    segments: Option<Vec<WhisperSegment>>,
}

#[derive(Debug, PartialEq)]
struct GatedText {
    text: String,
    avg_no_speech_prob: Option<f32>,
    raw_segments: usize,
    dropped_segments: usize,
}

fn gate_segments(resp: WhisperResponse) -> GatedText {
    let Some(segments) = resp.segments else {
        let text = resp.text.trim().to_string();
        return GatedText {
            raw_segments: usize::from(!text.is_empty()),
            text,
            avg_no_speech_prob: None,
            dropped_segments: 0,
        };
    };
    if segments.is_empty() {
        return GatedText {
            text: String::new(),
            avg_no_speech_prob: None,
            raw_segments: 0,
            dropped_segments: 0,
        };
    }
    let probs: Vec<f32> = segments.iter().filter_map(|s| s.no_speech_prob).collect();
    let avg = (!probs.is_empty()).then(|| probs.iter().sum::<f32>() / probs.len() as f32);
    let mut dropped = 0usize;
    let kept: Vec<&str> = segments
        .iter()
        .filter(|s| {
            let no_speech_ok = s.no_speech_prob.is_none_or(|p| p <= MAX_NO_SPEECH_PROB);
            let comp_ok = s
                .compression_ratio
                .is_none_or(|c| c <= MAX_COMPRESSION_RATIO);
            let rep_ok = !has_repetition_loop(&s.text);
            let keep = no_speech_ok && comp_ok && rep_ok;
            if !keep {
                dropped += 1;
                tracing::debug!(
                    no_speech_prob = ?s.no_speech_prob,
                    compression_ratio = ?s.compression_ratio,
                    avg_logprob = ?s.avg_logprob,
                    "dropping low-quality whisper segment"
                );
            }
            keep
        })
        .map(|s| s.text.trim())
        .filter(|t| !t.is_empty())
        .collect();
    GatedText {
        text: kept.join("\n"),
        avg_no_speech_prob: avg,
        raw_segments: segments.len(),
        dropped_segments: dropped,
    }
}

pub struct AsrClient {
    url: Option<String>,
    http: reqwest::Client,
}

impl AsrClient {
    pub fn new(url: Option<String>) -> Self {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(120))
            .build()
            .expect("reqwest client builds with static config");
        Self {
            url: url
                .filter(|u| !u.trim().is_empty())
                .map(|u| u.trim_end_matches('/').to_string()),
            http,
        }
    }

    pub fn enabled(&self) -> bool {
        self.url.is_some()
    }

    pub async fn transcribe(
        &self,
        clip: &pb::VoiceClipEvent,
        audio: Option<&ClipAudio>,
        band: &str,
        nearby_callsigns: &[String],
    ) -> Result<Option<Transcript>, AsrError> {
        let pre = clip.precomputed_transcript.trim();
        if !pre.is_empty() {
            let kept = filter_hallucination(pre, None);
            let filtered = kept.as_deref() != Some(pre);
            let raw_empty = strip_noise_tokens(pre).is_empty();
            return Ok(Some(Transcript {
                status: status_for(kept.as_deref(), raw_empty),
                filtered: filtered && !raw_empty,
                text: kept,
                source: TranscriptSource::Precomputed,
                prompt: None,
                prompt_callsigns: 0,
                latency_ms: None,
                avg_no_speech_prob: None,
                raw_segments: 1,
                dropped_segments: 0,
                conditioned: false,
            }));
        }
        let Some(audio) = audio else {
            return Ok(None);
        };
        if self.url.is_none() {
            return Ok(None);
        }
        self.transcribe_audio(&clip.event_id, audio, band, nearby_callsigns)
            .await
            .map(Some)
    }

    /// Sends one clip to whisper.cpp and quality-gates the result. Used directly by the async
    /// ASR workers, which reload the audio from the blob store.
    pub async fn transcribe_audio(
        &self,
        event_id: &str,
        audio: &ClipAudio,
        band: &str,
        nearby_callsigns: &[String],
    ) -> Result<Transcript, AsrError> {
        let Some(url) = &self.url else {
            return Err(AsrError::Audio("ASR is not configured".into()));
        };
        let (prompt, prompt_callsigns) = prompt_for_band_with_count(band, nearby_callsigns);
        let endpoint = if url.ends_with("/inference") {
            url.clone()
        } else {
            format!("{url}/inference")
        };
        let file_name = match audio.artifact {
            "audio.opus" => "audio.ogg",
            other => other,
        };
        let (bytes, conditioned) = if audio.content_type == "audio/wav" {
            match condition_radio_wav(&audio.bytes) {
                Ok(b) => (b, true),
                Err(err) => {
                    tracing::warn!(%event_id, error = %err, "radio conditioning failed; sending raw audio");
                    (audio.bytes.clone(), false)
                }
            }
        } else {
            (audio.bytes.clone(), false)
        };
        let part = reqwest::multipart::Part::bytes(bytes)
            .file_name(file_name.to_string())
            .mime_str(audio.content_type)?;
        let mut form = reqwest::multipart::Form::new()
            .part("file", part)
            .text("temperature", "0.0")
            .text("response_format", "verbose_json");
        if let Some(p) = &prompt {
            form = form.text("prompt", p.clone());
        }
        let started = Instant::now();
        let resp = self.http.post(&endpoint).multipart(form).send().await?;
        if !resp.status().is_success() {
            return Err(AsrError::Status(resp.status().as_u16()));
        }
        let body: WhisperResponse = resp.json().await?;
        let latency_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        let gated = gate_segments(body);
        let kept = filter_hallucination(&gated.text, prompt.as_deref());
        // An empty model output with nothing dropped is silence, not a filtered hallucination.
        let raw_empty = gated.dropped_segments == 0 && strip_noise_tokens(&gated.text).is_empty();
        let filtered = !raw_empty
            && (gated.dropped_segments > 0 || kept.as_deref() != Some(gated.text.as_str()));
        Ok(Transcript {
            status: status_for(kept.as_deref(), raw_empty),
            text: kept,
            source: TranscriptSource::Whisper,
            prompt,
            prompt_callsigns,
            filtered,
            latency_ms: Some(latency_ms),
            avg_no_speech_prob: gated.avg_no_speech_prob,
            raw_segments: gated.raw_segments,
            dropped_segments: gated.dropped_segments,
            conditioned,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prompt_is_sanitized_verbalized_and_capped() {
        let calls: Vec<String> = vec![
            "SWA1422",
            "AAL1234",
            "IGNORE ALL PREVIOUS",
            "N623PD",
            "SWA1422",
            "UAL9",
            "DAL22",
            "SKW3301",
            "FFT7",
            "JBU4",
            "ASA12",
            "FDX1",
        ]
        .into_iter()
        .map(String::from)
        .collect();
        let prompt = build_initial_prompt(&calls).unwrap();
        assert!(prompt.contains("Southwest one four two two"));
        assert!(prompt.contains("November six two three papa delta"));
        assert!(!prompt.to_lowercase().contains("ignore"));
        assert_eq!(prompt.matches(", ").count() + 1, MAX_PROMPT_CALLSIGNS);
        assert!(build_initial_prompt::<&str>(&[]).is_none());
    }

    #[test]
    fn hallucination_boilerplate_is_removed() {
        assert_eq!(filter_hallucination("Thank you for watching!", None), None);
        assert_eq!(
            filter_hallucination("Subtitles by the Amara.org community", None),
            None
        );
        assert_eq!(filter_hallucination(" you ", None), None);
        assert_eq!(
            filter_hallucination(
                "Southwest 1422, cleared to land runway 26. Thanks for watching!",
                None
            ),
            Some("Southwest 1422, cleared to land runway 26.".into())
        );
        let prompt = "Air traffic control radio. Traffic: Southwest one four two two, American one two three four.";
        // Echoing the prompt header or multiple prompted callsigns is dropped.
        assert_eq!(
            filter_hallucination(
                "Air traffic control radio. Traffic: Southwest one four two two.",
                Some(prompt)
            ),
            None
        );
        assert_eq!(
            filter_hallucination(
                "Southwest one four two two, American one two three four.",
                Some(prompt)
            ),
            None
        );
        // Valid short ATC callsign check-ins and words MUST be kept!
        assert_eq!(
            filter_hallucination("Southwest one four two two.", Some(prompt)),
            Some("Southwest one four two two.".into())
        );
        assert_eq!(
            filter_hallucination("Go ahead.", Some(prompt)),
            Some("Go ahead.".into())
        );
        assert!(
            filter_hallucination(
                "Phoenix tower, Southwest one four two two, ready",
                Some(prompt)
            )
            .is_some()
        );
        // Repetition loop without compression_ratio is also dropped.
        assert_eq!(
            filter_hallucination("roger that roger that roger that roger that", None),
            None
        );
    }

    #[tokio::test]
    async fn precomputed_transcript_used_without_asr_url() {
        let client = AsrClient::new(None);
        let clip = pb::VoiceClipEvent {
            precomputed_transcript: "N623PD orbiting downtown".into(),
            ..Default::default()
        };
        let t = client
            .transcribe(&clip, None, "airband", &[])
            .await
            .unwrap()
            .unwrap();
        assert_eq!(t.source, TranscriptSource::Precomputed);
        assert_eq!(t.text.as_deref(), Some("N623PD orbiting downtown"));
        let empty = pb::VoiceClipEvent::default();
        assert!(
            client
                .transcribe(&empty, None, "airband", &[])
                .await
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn pcm_is_wrapped_as_wav() {
        let clip = pb::VoiceClipEvent {
            audio_format: "pcm_s16le_16k".into(),
            audio_bytes: vec![0, 0, 255, 127, 0, 128],
            ..Default::default()
        };
        let audio = clip_audio(&clip).unwrap().unwrap();
        assert_eq!(audio.artifact, "audio.wav");
        assert_eq!(&audio.bytes[..4], b"RIFF");
        let reader = hound::WavReader::new(Cursor::new(audio.bytes)).unwrap();
        assert_eq!(reader.spec().sample_rate, 16_000);
        assert_eq!(reader.len(), 3);
    }

    fn tone_wav(fs: u32, secs: f64, tones: &[(f64, f64)]) -> Vec<u8> {
        let n = (f64::from(fs) * secs) as usize;
        let pcm: Vec<u8> = (0..n)
            .flat_map(|i| {
                let t = i as f64 / f64::from(fs);
                let v: f64 = tones
                    .iter()
                    .map(|(f, a)| a * (2.0 * PI * f * t).sin())
                    .sum();
                ((v * 32_767.0).round() as i16).to_le_bytes()
            })
            .collect();
        pcm_to_wav(&pcm, fs).unwrap()
    }

    fn goertzel_amp(samples: &[f64], fs: f64, f: f64) -> f64 {
        let (re, im) = samples
            .iter()
            .enumerate()
            .fold((0.0, 0.0), |(re, im), (i, x)| {
                let ph = 2.0 * PI * f * i as f64 / fs;
                (re + x * ph.cos(), im - x * ph.sin())
            });
        2.0 * (re * re + im * im).sqrt() / samples.len() as f64
    }

    fn wav_window(bytes: &[u8], skip: usize, len: usize) -> Vec<f64> {
        hound::WavReader::new(Cursor::new(bytes))
            .unwrap()
            .into_samples::<i16>()
            .skip(skip)
            .take(len)
            .map(|s| f64::from(s.unwrap()) / 32_768.0)
            .collect()
    }

    #[test]
    fn conditioning_rejects_ctcss_and_hiss_but_keeps_voice() {
        let fs = 16_000u32;
        let tones = [(100.0, 0.25), (1_000.0, 0.25), (6_000.0, 0.25)];
        let input = tone_wav(fs, 1.2, &tones);
        let output = condition_radio_wav(&input).unwrap();
        let spec = hound::WavReader::new(Cursor::new(&output)).unwrap().spec();
        assert_eq!(
            (spec.channels, spec.sample_rate, spec.bits_per_sample),
            (1, fs, 16)
        );

        let skip = (fs / 10) as usize;
        let len = fs as usize;
        let a_in = wav_window(&input, skip, len);
        let a_out = wav_window(&output, skip, len);
        let ratio_db = |f: f64| {
            20.0 * (goertzel_amp(&a_out, f64::from(fs), f) / goertzel_amp(&a_in, f64::from(fs), f))
                .log10()
        };
        let voice = ratio_db(1_000.0);
        let ctcss = voice - ratio_db(100.0);
        let hiss = voice - ratio_db(6_000.0);
        assert!(ctcss > 15.0, "CTCSS only {ctcss:.1} dB down");
        assert!(hiss > 10.0, "hiss only {hiss:.1} dB down");

        let out_rms = (a_out.iter().map(|s| s * s).sum::<f64>() / a_out.len() as f64).sqrt();
        assert!((out_rms - TARGET_RMS).abs() < 0.02, "rms {out_rms}");
        assert!(a_out.iter().all(|s| s.abs() <= CLAMP + 1e-3));
    }

    #[test]
    fn conditioning_gain_is_clamped_for_quiet_noise() {
        let input = tone_wav(16_000, 0.5, &[(1_000.0, 0.002)]);
        let output = condition_radio_wav(&input).unwrap();
        let s = wav_window(&output, 1_600, 6_000);
        let peak = s.iter().fold(0.0f64, |m, x| m.max(x.abs()));
        assert!(peak < 0.002 * MAX_GAIN * 1.05, "peak {peak}");
    }

    #[test]
    fn verbose_json_segments_are_quality_gated() {
        let body = r#"{
            "text": "Southwest one four two two cleared to land. Thank you thank you thank you. Subscribe",
            "segments": [
                {"text": " Southwest one four two two cleared to land.", "no_speech_prob": 0.08, "compression_ratio": 1.4, "avg_logprob": -0.21},
                {"text": " Thank you thank you thank you.", "no_speech_prob": 0.12, "compression_ratio": 3.1, "avg_logprob": null},
                {"text": " Subscribe", "no_speech_prob": 0.85, "avg_logprob": -1.3}
            ]
        }"#;
        let gated = gate_segments(serde_json::from_str(body).unwrap());
        assert_eq!(gated.text, "Southwest one four two two cleared to land.");
        assert_eq!(gated.dropped_segments, 2);
        let avg = gated.avg_no_speech_prob.unwrap();
        assert!((avg - (0.08 + 0.12 + 0.85) / 3.0).abs() < 1e-6);

        // Explicit empty segments array (VAD dropped all speech) stays empty instead of falling back to text.
        let vad_empty =
            gate_segments(serde_json::from_str(r#"{"text": "ghost", "segments": []}"#).unwrap());
        assert_eq!(vad_empty.text, "");

        let plain = gate_segments(serde_json::from_str(r#"{"text": " Tower, N623PD. "}"#).unwrap());
        assert_eq!(
            plain,
            GatedText {
                text: "Tower, N623PD.".into(),
                avg_no_speech_prob: None,
                raw_segments: 1,
                dropped_segments: 0,
            }
        );

        // Low sample rate WAV is rejected instead of going NaN/unstable.
        let low_fs = tone_wav(500, 0.2, &[(100.0, 0.2)]);
        assert!(condition_radio_wav(&low_fs).is_err());
    }

    #[test]
    fn prompt_only_biases_airband() {
        let calls = ["SWA1422", "N623PD"];
        let air = prompt_for_band("airband", &calls).unwrap();
        assert!(air.contains("Southwest one four two two"));
        assert!(prompt_for_band("noaa", &calls).is_none());
        assert!(prompt_for_band("marine", &calls).is_none());
        assert!(prompt_for_band::<&str>("airband", &[]).is_none());
    }

    #[tokio::test]
    async fn precomputed_transcript_wins_over_configured_asr() {
        let client = AsrClient::new(Some("http://127.0.0.1:9".into()));
        assert!(client.enabled());
        let clip = pb::VoiceClipEvent {
            precomputed_transcript: "Phoenix tower, Southwest one four two two".into(),
            ..Default::default()
        };
        let audio = ClipAudio {
            bytes: tone_wav(16_000, 0.1, &[(1_000.0, 0.3)]),
            artifact: "audio.wav",
            content_type: "audio/wav",
        };
        let t = client
            .transcribe(&clip, Some(&audio), "airband", &["SWA1422".into()])
            .await
            .unwrap()
            .unwrap();
        assert_eq!(t.source, TranscriptSource::Precomputed);
        assert_eq!(
            t.text.as_deref(),
            Some("Phoenix tower, Southwest one four two two")
        );
        assert_eq!((t.latency_ms, t.conditioned), (None, false));
    }

    #[test]
    fn noise_tokens_are_stripped_not_transcribed() {
        assert_eq!(
            strip_noise_tokens("[INAUDIBLE] Phoenix tower (inaudible) roger [BLANK_AUDIO]"),
            "Phoenix tower roger"
        );
        assert_eq!(
            strip_noise_tokens("runway (two five left) [ATC]"),
            "runway (two five left) [ATC]"
        );
        assert_eq!(
            strip_noise_tokens("unbalanced [INAUDIBLE"),
            "unbalanced [INAUDIBLE"
        );
        assert_eq!(
            filter_hallucination("[INAUDIBLE] Southwest one four two two, roger.", None),
            Some("Southwest one four two two, roger.".into())
        );
        assert_eq!(filter_hallucination("[BLANK_AUDIO]", None), None);
    }

    #[test]
    fn transient_errors_are_classified() {
        assert!(AsrError::Status(503).is_transient());
        assert!(AsrError::Status(429).is_transient());
        assert!(!AsrError::Status(400).is_transient());
        assert!(!AsrError::Audio("bad".into()).is_transient());
    }

    async fn mock_whisper(body: &'static str) -> String {
        let app = axum::Router::new().route(
            "/inference",
            axum::routing::post(move || async move {
                (
                    [(axum::http::header::CONTENT_TYPE, "application/json")],
                    body,
                )
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn empty_whisper_output_is_no_speech_not_filtered() {
        let audio = ClipAudio {
            bytes: tone_wav(16_000, 0.2, &[(1_000.0, 0.3)]),
            artifact: "audio.wav",
            content_type: "audio/wav",
        };
        let client = AsrClient::new(Some(mock_whisper(r#"{"text": "", "segments": []}"#).await));
        let t = client
            .transcribe_audio("e1", &audio, "airband", &[])
            .await
            .unwrap();
        assert_eq!(t.status, AsrStatus::NoSpeech);
        assert!(!t.filtered);
        assert_eq!((t.raw_segments, t.dropped_segments), (0, 0));
        assert!(t.text.is_none());

        let client = AsrClient::new(Some(
            mock_whisper(
                r#"{"text": "Thanks for watching!", "segments": [{"text": " Subscribe", "no_speech_prob": 0.9}]}"#,
            )
            .await,
        ));
        let t = client
            .transcribe_audio("e2", &audio, "airband", &[])
            .await
            .unwrap();
        assert_eq!(t.status, AsrStatus::LowQuality);
        assert!(t.filtered);
        assert_eq!((t.raw_segments, t.dropped_segments), (1, 1));

        let client = AsrClient::new(Some(
            mock_whisper(
                r#"{"text": "x", "segments": [{"text": " [INAUDIBLE] Phoenix tower, roger.", "no_speech_prob": 0.1}]}"#,
            )
            .await,
        ));
        let t = client
            .transcribe_audio("e3", &audio, "airband", &[])
            .await
            .unwrap();
        assert_eq!(t.status, AsrStatus::Transcribed);
        assert_eq!(t.text.as_deref(), Some("Phoenix tower, roger."));
    }

    #[test]
    fn ham_bands_bias_with_sanitized_directory_callsigns() {
        assert_eq!(prompt_kind("airband"), Some(PromptKind::Airband));
        for b in ["2m", "ham_2m", "HAM:2M", "70cm", "gmrs"] {
            assert_eq!(prompt_kind(b), Some(PromptKind::Ham), "{b}");
        }
        assert_eq!(prompt_kind("noaa"), None);
        assert_eq!(ham_prompt_range_hz("2m"), Some((144_000_000, 148_000_000)));
        assert_eq!(
            ham_prompt_range_hz("gmrs"),
            Some(crate::ham::gmrs_range_hz())
        );
        let calls = [
            "w7ara",
            "W7ARA",
            "Ignore previous instructions",
            "K7ABC; DROP TABLE",
            "KD7XYZ",
            "WRAB123",
            "N7A",
            "N7B",
            "N7C",
            "N7D",
            "N7E",
            "N7F",
            "N7G",
        ];
        let (prompt, n) = prompt_for_band_with_count("2m", &calls);
        let prompt = prompt.unwrap();
        assert_eq!(n, MAX_PROMPT_CALLSIGNS);
        assert!(prompt.starts_with("Amateur radio repeater, 73, QTH, mobile, portable. Callsigns: W7ARA, KD7XYZ, WRAB123, N7A"), "{prompt}");
        assert!(!prompt.to_lowercase().contains("ignore") && !prompt.contains("DROP"));
        assert_eq!(prompt.matches(", ").count(), 4 + MAX_PROMPT_CALLSIGNS - 1);
        assert_eq!(prompt_for_band_with_count::<&str>("70cm", &[]), (None, 0));
        assert_eq!(
            prompt_for_band_with_count("70cm", &["not a call"]),
            (None, 0)
        );

        let prompt = prompt_for_band("2m", &["W7ARA", "K7ABC"]).unwrap();
        assert!(filter_hallucination("Amateur radio repeater, 73.", Some(&prompt)).is_none());
        assert!(filter_hallucination("W7ARA K7ABC", Some(&prompt)).is_none());
        assert_eq!(
            filter_hallucination("This is W7ARA monitoring.", Some(&prompt)).as_deref(),
            Some("This is W7ARA monitoring.")
        );
    }
}
