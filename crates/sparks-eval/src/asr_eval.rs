use std::f64::consts::{PI, SQRT_2};
use std::io::Cursor;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use sparks_proto::{sanitize_adsb_callsign, verbalize_callsign};

const BANDPASS_LOW_HZ: f64 = 300.0;
const BANDPASS_HIGH_HZ: f64 = 3400.0;
const LEVEL_TARGET_RMS: f64 = 0.125;
const LEVEL_MAX_GAIN: f64 = 3.981_071_705_534_972_2;
const SOFT_KNEE: f64 = 0.8;
const SOFT_CLAMP: f64 = 0.95;
const NO_SPEECH_MAX: f64 = 0.65;
const COMPRESSION_MAX: f64 = 2.4;
const MAX_PROMPT_CALLSIGNS: usize = 8;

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

#[derive(Debug, Clone, Deserialize)]
pub struct ManifestEntry {
    pub id: String,
    pub wav: String,
    #[serde(default)]
    pub reference: String,
    #[serde(default)]
    pub callsigns: Vec<String>,
    #[serde(default)]
    pub spoken_callsigns: Vec<String>,
    #[serde(default)]
    pub band: String,
    #[serde(default)]
    pub is_noise: bool,
}

#[derive(Debug, Clone)]
pub struct Clip {
    pub entry: ManifestEntry,
    pub wav_path: PathBuf,
}

pub fn parse_manifest(text: &str, base: &Path) -> Result<Vec<Clip>> {
    let mut clips = Vec::new();
    for (i, line) in text.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let entry: ManifestEntry =
            serde_json::from_str(line).with_context(|| format!("manifest line {}", i + 1))?;
        let wav_path = base.join(&entry.wav);
        clips.push(Clip { entry, wav_path });
    }
    if clips.is_empty() {
        bail!("manifest has no entries");
    }
    Ok(clips)
}

pub fn load_manifest(path: &Path) -> Result<Vec<Clip>> {
    let text =
        std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    let base = path.parent().unwrap_or_else(|| Path::new("."));
    parse_manifest(&text, base)
}

fn nato(letter: char) -> Option<&'static str> {
    Some(match letter {
        'a' => "alpha",
        'b' => "bravo",
        'c' => "charlie",
        'd' => "delta",
        'e' => "echo",
        'f' => "foxtrot",
        'g' => "golf",
        'h' => "hotel",
        'i' => "india",
        'j' => "juliet",
        'k' => "kilo",
        'l' => "lima",
        'm' => "mike",
        'n' => "november",
        'o' => "oscar",
        'p' => "papa",
        'q' => "quebec",
        'r' => "romeo",
        's' => "sierra",
        't' => "tango",
        'u' => "uniform",
        'v' => "victor",
        'w' => "whiskey",
        'x' => "xray",
        'y' => "yankee",
        'z' => "zulu",
        _ => return None,
    })
}

fn digit_word(d: char) -> &'static str {
    match d {
        '0' => "zero",
        '1' => "one",
        '2' => "two",
        '3' => "three",
        '4' => "four",
        '5' => "five",
        '6' => "six",
        '7' => "seven",
        '8' => "eight",
        _ => "nine",
    }
}

fn canonical_word(w: &str) -> &str {
    match w {
        "niner" => "nine",
        "alfa" => "alpha",
        "juliett" => "juliet",
        "tree" => "three",
        "fife" => "five",
        "fower" => "four",
        "centre" => "center",
        other => other,
    }
}

pub fn normalize_tokens(text: &str) -> Vec<String> {
    let lowered = text
        .to_lowercase()
        .replace("x-ray", "xray")
        .replace("x ray", "xray");
    let mut runs: Vec<(bool, bool, String)> = Vec::new();
    let mut cur = String::new();
    let mut cur_digit = false;
    let mut attached_to_prev = false;
    for c in lowered.chars() {
        if c.is_alphanumeric() {
            let is_digit = c.is_ascii_digit();
            if !cur.is_empty() && is_digit != cur_digit {
                runs.push((cur_digit, attached_to_prev, std::mem::take(&mut cur)));
                attached_to_prev = true;
            }
            cur_digit = is_digit;
            cur.push(c);
        } else if c == '\'' {
            continue;
        } else {
            if !cur.is_empty() {
                runs.push((cur_digit, attached_to_prev, std::mem::take(&mut cur)));
            }
            attached_to_prev = false;
        }
    }
    if !cur.is_empty() {
        runs.push((cur_digit, attached_to_prev, cur));
    }

    let mut out: Vec<String> = Vec::new();
    let mut after_digits = false;
    let mut runway_ctx = false;
    for (is_digit, attached, run) in runs {
        if is_digit {
            if !after_digits {
                runway_ctx = out.last().is_some_and(|w| w == "runway");
            }
            out.extend(run.chars().map(|d| digit_word(d).to_string()));
            after_digits = true;
            continue;
        }
        let mut chars = run.chars();
        let single = match (chars.next(), chars.next()) {
            (Some(c), None) if c.is_ascii_alphabetic() => Some(c),
            _ => None,
        };
        match single {
            // Only expand single ASCII letters attached to digits (e.g. 25L, 52A) or non-article single letters after runway digits.
            Some(c)
                if after_digits && (attached || (runway_ctx && matches!(c, 'l' | 'r' | 'c'))) =>
            {
                let word = match (runway_ctx, c) {
                    (true, 'l') => "left",
                    (true, 'r') => "right",
                    (true, 'c') => "center",
                    _ => nato(c).unwrap_or("xray"),
                };
                out.push(word.to_string());
            }
            _ => out.push(canonical_word(&run).to_string()),
        }
        after_digits = false;
        runway_ctx = false;
    }
    out
}

pub fn word_edit_distance(reference: &[String], hypothesis: &[String]) -> usize {
    let mut prev: Vec<usize> = (0..=hypothesis.len()).collect();
    for (i, r) in reference.iter().enumerate() {
        let mut cur = vec![i + 1];
        for (j, h) in hypothesis.iter().enumerate() {
            let sub = prev[j] + usize::from(r != h);
            cur.push(sub.min(prev[j + 1] + 1).min(cur[j] + 1));
        }
        prev = cur;
    }
    prev[hypothesis.len()]
}

fn contains_subsequence(hay: &[String], needle: &[String]) -> bool {
    !needle.is_empty() && hay.windows(needle.len()).any(|w| w == needle)
}

pub fn callsign_hits(spoken: &[String], hypothesis: &str) -> (usize, usize) {
    let hyp = normalize_tokens(hypothesis);
    let mut wanted: Vec<Vec<String>> = Vec::new();
    for s in spoken {
        let t = normalize_tokens(s);
        if !t.is_empty() && !wanted.contains(&t) {
            wanted.push(t);
        }
    }
    let found = wanted
        .iter()
        .filter(|w| contains_subsequence(&hyp, w))
        .count();
    (found, wanted.len())
}

struct Biquad {
    b0: f64,
    b1: f64,
    b2: f64,
    a1: f64,
    a2: f64,
}

impl Biquad {
    fn highpass(fc: f64, fs: f64) -> Self {
        let w0 = 2.0 * PI * fc / fs;
        let (sin, cos) = w0.sin_cos();
        let alpha = sin / (2.0 * (1.0 / SQRT_2));
        let a0 = 1.0 + alpha;
        Self {
            b0: (1.0 + cos) / 2.0 / a0,
            b1: -(1.0 + cos) / a0,
            b2: (1.0 + cos) / 2.0 / a0,
            a1: -2.0 * cos / a0,
            a2: (1.0 - alpha) / a0,
        }
    }

    fn lowpass(fc: f64, fs: f64) -> Self {
        let w0 = 2.0 * PI * fc / fs;
        let (sin, cos) = w0.sin_cos();
        let alpha = sin / (2.0 * (1.0 / SQRT_2));
        let a0 = 1.0 + alpha;
        Self {
            b0: (1.0 - cos) / 2.0 / a0,
            b1: (1.0 - cos) / a0,
            b2: (1.0 - cos) / 2.0 / a0,
            a1: -2.0 * cos / a0,
            a2: (1.0 - alpha) / a0,
        }
    }

    fn apply(&self, x: &[f64]) -> Vec<f64> {
        let (mut x1, mut x2, mut y1, mut y2) = (0.0, 0.0, 0.0, 0.0);
        x.iter()
            .map(|&x0| {
                let y0 = self.b0 * x0 + self.b1 * x1 + self.b2 * x2 - self.a1 * y1 - self.a2 * y2;
                x2 = x1;
                x1 = x0;
                y2 = y1;
                y1 = y0;
                y0
            })
            .collect()
    }
}

pub struct DecodedWav {
    pub samples: Vec<f64>,
    pub sample_rate: u32,
}

impl DecodedWav {
    pub fn duration_secs(&self) -> f64 {
        self.samples.len() as f64 / f64::from(self.sample_rate.max(1))
    }
}

pub fn decode_wav(bytes: &[u8]) -> Result<DecodedWav> {
    let mut reader = hound::WavReader::new(Cursor::new(bytes)).context("parsing WAV")?;
    let spec = reader.spec();
    let channels = usize::from(spec.channels.max(1));
    let interleaved: Vec<f64> = match spec.sample_format {
        hound::SampleFormat::Float => reader
            .samples::<f32>()
            .map(|s| s.map(f64::from))
            .collect::<Result<_, _>>()?,
        hound::SampleFormat::Int => {
            ensure!(
                matches!(spec.bits_per_sample, 8 | 16 | 24 | 32),
                "unsupported PCM bit depth {}",
                spec.bits_per_sample
            );
            let scale = (1u64 << (spec.bits_per_sample - 1)) as f64;
            reader
                .samples::<i32>()
                .map(|s| s.map(|v| f64::from(v) / scale))
                .collect::<Result<_, _>>()?
        }
    };
    let samples = interleaved
        .chunks(channels)
        .map(|c| c.iter().sum::<f64>() / c.len() as f64)
        .collect();
    Ok(DecodedWav {
        samples,
        sample_rate: spec.sample_rate,
    })
}

fn soft_clamp(x: f64) -> f64 {
    let a = x.abs();
    if a <= SOFT_KNEE {
        return x;
    }
    let span = SOFT_CLAMP - SOFT_KNEE;
    x.signum() * (SOFT_KNEE + span * ((a - SOFT_KNEE) / span).tanh())
}

pub fn condition_samples(samples: &[f64], sample_rate: u32) -> Vec<f64> {
    if sample_rate < 1_000 {
        return samples.to_vec();
    }
    let fs = f64::from(sample_rate);
    let mut y = Biquad::highpass(BANDPASS_LOW_HZ, fs).apply(samples);
    if BANDPASS_HIGH_HZ < fs / 2.0 {
        y = Biquad::lowpass(BANDPASS_HIGH_HZ, fs).apply(&y);
    }
    let rms = (y.iter().map(|v| v * v).sum::<f64>() / y.len().max(1) as f64).sqrt();
    let gain = if rms > f64::EPSILON {
        (LEVEL_TARGET_RMS / rms).min(LEVEL_MAX_GAIN)
    } else {
        1.0
    };
    y.iter_mut().for_each(|v| *v = soft_clamp(*v * gain));
    y
}

pub fn condition_wav(bytes: &[u8]) -> Result<Vec<u8>> {
    let wav = decode_wav(bytes)?;
    let y = condition_samples(&wav.samples, wav.sample_rate);
    let mut cursor = Cursor::new(Vec::new());
    {
        let spec = hound::WavSpec {
            channels: 1,
            sample_rate: wav.sample_rate,
            bits_per_sample: 16,
            sample_format: hound::SampleFormat::Int,
        };
        let mut w = hound::WavWriter::new(&mut cursor, spec)?;
        for v in y {
            w.write_sample((v.clamp(-1.0, 1.0) * f64::from(i16::MAX)).round() as i16)?;
        }
        w.finalize()?;
    }
    Ok(cursor.into_inner())
}

fn normalize_for_match(s: &str) -> String {
    s.to_lowercase()
        .chars()
        .map(|c| {
            if c.is_alphanumeric() || matches!(c, '[' | ']' | '(' | ')' | '.' | '_' | '\'') {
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
    let p_clean = normalize_for_match(prompt)
        .replace('.', " ")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    if p_clean.is_empty() {
        return false;
    }
    if norm_no_dots.contains("air traffic control radio") || norm_no_dots == p_clean {
        return true;
    }
    if let Some((_, list)) = prompt.split_once("Traffic:") {
        let items: Vec<String> = list
            .split(',')
            .map(|s| {
                normalize_for_match(s)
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

pub fn filter_boilerplate(text: &str, prompt: Option<&str>) -> Option<String> {
    let kept: Vec<&str> = sentences(text)
        .into_iter()
        .filter(|s| {
            let n = normalize_for_match(s);
            let n = n.trim_end_matches('.').trim();
            !(n.is_empty()
                || HALLUCINATIONS.iter().any(|h| n.contains(h))
                || has_repetition_loop(n))
        })
        .map(str::trim)
        .collect();
    let out = kept.join(" ").trim().to_string();
    let norm = normalize_for_match(&out);
    let norm = norm.trim_end_matches('.').trim();
    if norm.is_empty() || matches!(norm, "you" | "thank you" | "bye" | "okay") {
        return None;
    }
    if let Some(p) = prompt {
        let norm_clean = norm
            .replace('.', " ")
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        if is_prompt_echo(&norm_clean, p) {
            return None;
        }
    }
    Some(out)
}

pub fn build_prompt(entry: &ManifestEntry) -> Option<String> {
    if !entry.band.trim().eq_ignore_ascii_case("airband") || entry.callsigns.is_empty() {
        return None;
    }
    // Strictly verbalize ambient surveillance callsigns only — never leak ground-truth spoken_callsigns into prompts.
    let mut spoken: Vec<String> = Vec::new();
    for cs in &entry.callsigns {
        if spoken.len() >= MAX_PROMPT_CALLSIGNS {
            break;
        }
        let Some(clean) = sanitize_adsb_callsign(cs) else {
            continue;
        };
        let Some(v) = verbalize_callsign(&clean) else {
            continue;
        };
        if !spoken.contains(&v) {
            spoken.push(v);
        }
    }
    (!spoken.is_empty())
        .then(|| format!("Air traffic control radio. Traffic: {}.", spoken.join(", ")))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum Variant {
    #[serde(rename = "raw")]
    Raw,
    #[serde(rename = "conditioned")]
    Conditioned,
    #[serde(rename = "conditioned+adsb_prompt")]
    ConditionedAdsbPrompt,
}

impl Variant {
    pub fn name(self) -> &'static str {
        match self {
            Variant::Raw => "raw",
            Variant::Conditioned => "conditioned",
            Variant::ConditionedAdsbPrompt => "conditioned+adsb_prompt",
        }
    }
}

#[derive(Debug, Default, Deserialize)]
struct Segment {
    #[serde(default)]
    text: String,
    #[serde(default)]
    no_speech_prob: Option<f64>,
    #[serde(default)]
    compression_ratio: Option<f64>,
}

#[derive(Debug, Default, Deserialize)]
struct WhisperResponse {
    #[serde(default)]
    text: String,
    #[serde(default)]
    segments: Option<Vec<Segment>>,
}

fn hypothesis_from(resp: &WhisperResponse, variant: Variant, prompt: Option<&str>) -> String {
    if variant == Variant::Raw {
        return resp.text.trim().to_string();
    }
    let joined = match &resp.segments {
        None => resp.text.trim().to_string(),
        Some(segs) if segs.is_empty() => String::new(),
        Some(segs) => segs
            .iter()
            .filter(|s| {
                s.no_speech_prob.is_none_or(|p| p <= NO_SPEECH_MAX)
                    && s.compression_ratio.is_none_or(|c| c <= COMPRESSION_MAX)
                    && !has_repetition_loop(&s.text)
            })
            .map(|s| s.text.trim())
            .filter(|t| !t.is_empty())
            .collect::<Vec<_>>()
            .join("\n"),
    };
    filter_boilerplate(&joined, prompt).unwrap_or_default()
}

#[derive(Debug, Clone, Serialize)]
pub struct ClipResult {
    pub id: String,
    pub band: String,
    pub is_noise: bool,
    pub audio_secs: f64,
    pub latency_ms: f64,
    pub reference: String,
    pub hypothesis: String,
    pub prompt: Option<String>,
    pub ref_words: usize,
    pub edits: usize,
    pub wer: Option<f64>,
    pub callsigns_total: usize,
    pub callsigns_found: usize,
    pub emitted_text: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct VariantReport {
    pub variant: Variant,
    pub clips: usize,
    pub wer_pct: Option<f64>,
    pub callsign_recall_pct: Option<f64>,
    pub noise_halluc_pct: Option<f64>,
    pub mean_ms: f64,
    pub total_ms: f64,
    pub rtf: f64,
    pub results: Vec<ClipResult>,
}

impl VariantReport {
    pub fn check_thresholds(&self, max_wer: f64, max_hallucination_rate: f64) -> Result<()> {
        ensure!(
            self.wer_pct.is_some() || self.noise_halluc_pct.is_some(),
            "manifest provides neither reference words nor noise clips to score"
        );
        for (name, measured, limit) in [
            ("WER", self.wer_pct, max_wer),
            (
                "noise hallucination rate",
                self.noise_halluc_pct,
                max_hallucination_rate,
            ),
        ] {
            if let Some(pct) = measured {
                ensure!(
                    pct / 100.0 <= limit,
                    "{name} {pct:.2}% exceeds {:.2}%",
                    limit * 100.0
                );
            }
        }
        Ok(())
    }
}

pub fn score_clip(
    entry: &ManifestEntry,
    hypothesis: String,
    prompt: Option<String>,
    audio_secs: f64,
    latency_ms: f64,
) -> ClipResult {
    let ref_tokens = normalize_tokens(&entry.reference);
    let hyp_tokens = normalize_tokens(&hypothesis);
    let edits = word_edit_distance(&ref_tokens, &hyp_tokens);
    let (found, total) = callsign_hits(&entry.spoken_callsigns, &hypothesis);
    ClipResult {
        id: entry.id.clone(),
        band: entry.band.clone(),
        is_noise: entry.is_noise,
        audio_secs,
        latency_ms,
        reference: entry.reference.clone(),
        emitted_text: !hypothesis.trim().is_empty(),
        hypothesis,
        prompt,
        ref_words: ref_tokens.len(),
        edits,
        wer: (!entry.is_noise && !ref_tokens.is_empty())
            .then(|| edits as f64 / ref_tokens.len() as f64),
        callsigns_total: total,
        callsigns_found: found,
    }
}

fn pct(num: usize, den: usize) -> Option<f64> {
    (den > 0).then(|| 100.0 * num as f64 / den as f64)
}

pub fn aggregate(variant: Variant, results: Vec<ClipResult>) -> VariantReport {
    let speech = results.iter().filter(|r| !r.is_noise && r.ref_words > 0);
    let (edits, words) = speech.fold((0, 0), |(e, w), r| (e + r.edits, w + r.ref_words));
    let (found, total) = results.iter().fold((0, 0), |(f, t), r| {
        (f + r.callsigns_found, t + r.callsigns_total)
    });
    let noise = results.iter().filter(|r| r.is_noise).count();
    let emitted = results
        .iter()
        .filter(|r| r.is_noise && r.emitted_text)
        .count();
    let total_ms: f64 = results.iter().map(|r| r.latency_ms).sum();
    let total_audio: f64 = results.iter().map(|r| r.audio_secs).sum();
    VariantReport {
        variant,
        clips: results.len(),
        wer_pct: pct(edits, words),
        callsign_recall_pct: pct(found, total),
        noise_halluc_pct: pct(emitted, noise),
        mean_ms: total_ms / results.len().max(1) as f64,
        total_ms,
        rtf: if total_audio > 0.0 {
            total_ms / 1000.0 / total_audio
        } else {
            0.0
        },
        results,
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct AsrReport {
    pub asr_url: String,
    pub manifest: String,
    pub variants: Vec<VariantReport>,
}

pub struct AsrConfig<'a> {
    pub asr_url: &'a str,
    pub manifest: &'a Path,
    pub ablation: bool,
}

async fn infer(
    http: &reqwest::Client,
    endpoint: &str,
    wav: Vec<u8>,
    prompt: Option<&str>,
) -> Result<(WhisperResponse, f64)> {
    let part = reqwest::multipart::Part::bytes(wav)
        .file_name("clip.wav")
        .mime_str("audio/wav")?;
    let mut form = reqwest::multipart::Form::new()
        .part("file", part)
        .text("temperature", "0.0")
        .text("response_format", "verbose_json");
    if let Some(p) = prompt {
        form = form.text("prompt", p.to_string());
    }
    let started = Instant::now();
    let resp = http.post(endpoint).multipart(form).send().await?;
    let status = resp.status();
    if !status.is_success() {
        bail!("whisper-server returned HTTP {}", status.as_u16());
    }
    let body: WhisperResponse = resp.json().await?;
    Ok((body, started.elapsed().as_secs_f64() * 1000.0))
}

pub async fn run_variant(
    http: &reqwest::Client,
    endpoint: &str,
    clips: &[Clip],
    variant: Variant,
) -> Result<VariantReport> {
    let mut results = Vec::with_capacity(clips.len());
    for clip in clips {
        let bytes = std::fs::read(&clip.wav_path)
            .with_context(|| format!("reading {}", clip.wav_path.display()))?;
        let audio_secs = decode_wav(&bytes)
            .with_context(|| format!("clip {}", clip.entry.id))?
            .duration_secs();
        let (payload, prompt) = match variant {
            Variant::Raw => (bytes, None),
            Variant::Conditioned => (condition_wav(&bytes)?, None),
            Variant::ConditionedAdsbPrompt => (condition_wav(&bytes)?, build_prompt(&clip.entry)),
        };
        let (resp, ms) = infer(http, endpoint, payload, prompt.as_deref())
            .await
            .with_context(|| format!("clip {} ({})", clip.entry.id, variant.name()))?;
        let hypothesis = hypothesis_from(&resp, variant, prompt.as_deref());
        results.push(score_clip(&clip.entry, hypothesis, prompt, audio_secs, ms));
    }
    Ok(aggregate(variant, results))
}

pub async fn run(cfg: &AsrConfig<'_>) -> Result<AsrReport> {
    let clips = load_manifest(cfg.manifest)?;
    let base = cfg.asr_url.trim().trim_end_matches('/');
    let endpoint = if base.ends_with("/inference") {
        base.to_string()
    } else {
        format!("{base}/inference")
    };
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(120))
        .build()?;
    let variants: &[Variant] = if cfg.ablation {
        &[
            Variant::Raw,
            Variant::Conditioned,
            Variant::ConditionedAdsbPrompt,
        ]
    } else {
        &[Variant::ConditionedAdsbPrompt]
    };
    let mut reports = Vec::new();
    for v in variants {
        reports.push(run_variant(&http, &endpoint, &clips, *v).await?);
    }
    Ok(AsrReport {
        asr_url: cfg.asr_url.to_string(),
        manifest: cfg.manifest.display().to_string(),
        variants: reports,
    })
}

pub fn fmt_pct(v: Option<f64>) -> String {
    v.map_or_else(|| "n/a".to_string(), |p| format!("{p:.1}"))
}

impl AsrReport {
    pub fn print_table(&self) {
        println!("ASR Ablation Comparison Table");
        println!(
            "{:<24} {:>5} {:>8} {:>10} {:>11} {:>9} {:>6}",
            "Variant", "Clips", "WER %", "Callsign %", "Noise Hal %", "Mean ms", "RTF"
        );
        println!("{}", "-".repeat(79));
        for v in &self.variants {
            println!(
                "{:<24} {:>5} {:>8} {:>10} {:>11} {:>9.0} {:>6.3}",
                v.variant.name(),
                v.clips,
                fmt_pct(v.wer_pct),
                fmt_pct(v.callsign_recall_pct),
                fmt_pct(v.noise_halluc_pct),
                v.mean_ms,
                v.rtf
            );
        }
        println!("{}", "-".repeat(79));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    pub fn wer(reference: &str, hypothesis: &str) -> f64 {
        let r = normalize_tokens(reference);
        let h = normalize_tokens(hypothesis);
        let edits = word_edit_distance(&r, &h);
        edits as f64 / r.len().max(1) as f64
    }

    fn toks(s: &str) -> Vec<String> {
        normalize_tokens(s)
    }

    fn goertzel(x: &[f64], fs: f64, f: f64) -> f64 {
        let w = 2.0 * PI * f / fs;
        let (mut re, mut im) = (0.0, 0.0);
        for (n, v) in x.iter().enumerate() {
            let ph = w * n as f64;
            re += v * ph.cos();
            im += v * ph.sin();
        }
        (re * re + im * im).sqrt() / x.len() as f64 * 2.0
    }

    #[test]
    fn aviation_normalization_matches_spoken_and_written_forms() {
        assert_eq!(toks("Runway 25L, niner"), toks("runway two five left nine"));
        assert_eq!(
            toks("Runway 25L, niner").join(" "),
            "runway two five left nine"
        );
        assert_eq!(toks("runway 25 left"), toks("runway two five left"));
        assert_eq!(toks("Runway 25L"), toks("runway two five left"));
        assert_ne!(toks("Runway 25L"), toks("runway two five lima"));
        assert_eq!(toks("flight 52L"), toks("flight five two lima"));
        assert_eq!(toks("Alfa Niner 100").join(" "), "alpha nine one zero zero");
        assert_eq!(toks("DLH52A").join(" "), "dlh five two alpha");
        assert_eq!(
            toks("FL 100, tree fife").join(" "),
            "fl one zero zero three five"
        );
        assert_eq!(toks("X-ray 7"), toks("xray seven"));
        assert!(toks("  ...  ").is_empty());
    }

    #[test]
    fn wer_math_is_exact_levenshtein() {
        assert_eq!(wer("a b c d", "a b c d"), 0.0);
        assert_eq!(wer("runway 25 left", "runway two five left"), 0.0);
        assert!((wer("a b c d", "a x c d") - 0.25).abs() < 1e-12);
        assert!((wer("a b c d", "a b c d e f") - 0.5).abs() < 1e-12);
        assert!((wer("a b c d", "a d") - 0.5).abs() < 1e-12);
        assert!((wer("a b", "x y z") - 1.5).abs() < 1e-12);
        assert_eq!(
            word_edit_distance(&toks("one two three"), &toks("three two one")),
            2
        );
    }

    #[test]
    fn callsign_recall_requires_contiguous_match() {
        let spoken = vec![
            "lufthansa five two alpha".to_string(),
            "Southwest 1422".to_string(),
        ];
        assert_eq!(
            callsign_hits(&spoken, "Lufthansa 52 Alfa climb flight level 100"),
            (1, 2)
        );
        assert_eq!(
            callsign_hits(
                &spoken,
                "lufthansa five alpha two, southwest one four two two"
            ),
            (1, 2)
        );
        assert_eq!(callsign_hits(&spoken, "static"), (0, 2));
        assert_eq!(callsign_hits(&[], "anything"), (0, 0));
    }

    #[test]
    fn conditioning_passes_voice_band_and_levels_rms() {
        let fs = 16_000u32;
        let n = fs as usize;
        let tone = |f: f64, a: f64, i: usize| a * (2.0 * PI * f * i as f64 / f64::from(fs)).sin();
        let x: Vec<f64> = (0..n)
            .map(|i| tone(100.0, 0.1, i) + tone(1000.0, 0.1, i) + tone(6000.0, 0.1, i))
            .collect();
        let y = condition_samples(&x, fs);
        let f = f64::from(fs);
        let (lo_in, mid_in, hi_in) = (
            goertzel(&x, f, 100.0),
            goertzel(&x, f, 1000.0),
            goertzel(&x, f, 6000.0),
        );
        let (lo, mid, hi) = (
            goertzel(&y, f, 100.0),
            goertzel(&y, f, 1000.0),
            goertzel(&y, f, 6000.0),
        );
        assert!((lo_in / mid_in - 1.0).abs() < 0.05 && (hi_in / mid_in - 1.0).abs() < 0.05);
        assert!(lo / mid < 0.15, "100 Hz not attenuated: {}", lo / mid);
        assert!(hi / mid < 0.45, "6 kHz not attenuated: {}", hi / mid);
        let rms = (y.iter().map(|v| v * v).sum::<f64>() / y.len() as f64).sqrt();
        assert!((rms - LEVEL_TARGET_RMS).abs() < 0.02, "rms {rms}");
        assert!(y.iter().all(|v| v.abs() <= SOFT_CLAMP + 1e-9));
    }

    #[test]
    fn conditioned_wav_roundtrips_as_mono_16bit() {
        let mut cursor = Cursor::new(Vec::new());
        {
            let spec = hound::WavSpec {
                channels: 2,
                sample_rate: 8000,
                bits_per_sample: 16,
                sample_format: hound::SampleFormat::Int,
            };
            let mut w = hound::WavWriter::new(&mut cursor, spec).unwrap();
            for i in 0..8000 {
                let v = (2000.0 * (2.0 * PI * 1000.0 * f64::from(i) / 8000.0).sin()) as i16;
                w.write_sample(v).unwrap();
                w.write_sample(v).unwrap();
            }
            w.finalize().unwrap();
        }
        let out = condition_wav(&cursor.into_inner()).unwrap();
        let dec = decode_wav(&out).unwrap();
        assert_eq!(dec.sample_rate, 8000);
        assert_eq!(dec.samples.len(), 8000);
        assert!((dec.duration_secs() - 1.0).abs() < 1e-9);
    }

    #[test]
    fn unsupported_pcm_depth_is_an_error() {
        let mut wav = Vec::from(*b"RIFF\x26\0\0\0WAVEfmt \x10\0\0\0\x01\0\x01\0\x40\x1f\0\0\x80\x3e\0\0\x02\0\x10\0data\x02\0\0\0\0\0");
        for depth in [0u16, 12, 65] {
            wav[34..36].copy_from_slice(&depth.to_le_bytes());
            assert!(decode_wav(&wav).is_err());
        }
    }

    #[test]
    fn manifest_parses_with_defaults_and_relative_paths() {
        let text = concat!(
            r#"{"id":"atco2_001","wav":"clips/atco2_001.wav","reference":"lufthansa five two alpha climb","callsigns":["DLH52A"],"spoken_callsigns":["lufthansa five two alpha"],"band":"airband","is_noise":false}"#,
            "\n\n",
            r#"{"id":"static_01","wav":"noise/s.wav","is_noise":true}"#,
            "\n"
        );
        let clips = parse_manifest(text, Path::new("/data/set")).unwrap();
        assert_eq!(clips.len(), 2);
        assert_eq!(
            clips[0].wav_path,
            Path::new("/data/set/clips/atco2_001.wav")
        );
        assert_eq!(clips[0].entry.callsigns, vec!["DLH52A"]);
        assert_eq!(clips[0].entry.band, "airband");
        let n = &clips[1].entry;
        assert!(n.is_noise && n.reference.is_empty() && n.callsigns.is_empty());
        assert!(n.spoken_callsigns.is_empty() && n.band.is_empty());
        assert!(parse_manifest("\n\n", Path::new(".")).is_err());
        assert!(parse_manifest("{not json}", Path::new(".")).is_err());
    }

    #[test]
    fn prompt_uses_verbalizer_without_leaking_spoken_ground_truth() {
        let mut e = ManifestEntry {
            id: "x".into(),
            wav: "x.wav".into(),
            reference: String::new(),
            callsigns: vec!["SWA1422".into(), "DLH52A".into(), "ZZZ99".into()],
            spoken_callsigns: vec!["LEAKED GROUND TRUTH".into()],
            band: "airband".into(),
            is_noise: false,
        };
        let p = build_prompt(&e).unwrap();
        assert_eq!(
            p,
            "Air traffic control radio. Traffic: Southwest one four two two, Lufthansa five two alpha, ZZZ niner niner."
        );
        assert!(!p.contains("LEAKED"));
        e.band = "vhf".into();
        assert!(build_prompt(&e).is_none());
        e.band = "airband".into();
        e.callsigns.clear();
        assert!(build_prompt(&e).is_none());
    }

    #[test]
    fn conditioned_filtering_drops_noisy_segments_and_boilerplate() {
        let resp: WhisperResponse = serde_json::from_str(
            r#"{"text":"hello Thank you for watching","segments":[
                {"text":" delta one two three","no_speech_prob":0.1,"compression_ratio":1.2},
                {"text":" static static static","no_speech_prob":0.9},
                {"text":" la la la la","no_speech_prob":0.1,"compression_ratio":3.0},
                {"text":" Thank you for watching.","no_speech_prob":0.2}]}"#,
        )
        .unwrap();
        assert_eq!(
            hypothesis_from(&resp, Variant::Conditioned, None),
            "delta one two three"
        );
        assert_eq!(
            hypothesis_from(&resp, Variant::Raw, None),
            "hello Thank you for watching"
        );
        let echo: WhisperResponse = serde_json::from_str(
            r#"{"text":"Air traffic control radio. Traffic: Southwest one four two two."}"#,
        )
        .unwrap();
        let prompt = "Air traffic control radio. Traffic: Southwest one four two two.";
        assert_eq!(
            hypothesis_from(&echo, Variant::ConditionedAdsbPrompt, Some(prompt)),
            ""
        );
        // Valid short callsign-only readback is preserved!
        let short_ack: WhisperResponse =
            serde_json::from_str(r#"{"text":"Southwest one four two two."}"#).unwrap();
        assert_eq!(
            hypothesis_from(&short_ack, Variant::ConditionedAdsbPrompt, Some(prompt)),
            "Southwest one four two two."
        );
    }

    #[test]
    fn aggregate_scores_micro_averages_and_noise() {
        let speech = ManifestEntry {
            id: "a".into(),
            wav: "a.wav".into(),
            reference: "runway 25 left".into(),
            callsigns: vec![],
            spoken_callsigns: vec!["runway two five".into()],
            band: "airband".into(),
            is_noise: false,
        };
        let noise = ManifestEntry {
            id: "n".into(),
            wav: "n.wav".into(),
            reference: String::new(),
            callsigns: vec![],
            spoken_callsigns: vec![],
            band: String::new(),
            is_noise: true,
        };
        let results = vec![
            score_clip(&speech, "runway two five right".into(), None, 2.0, 400.0),
            score_clip(&noise, "thanks".into(), None, 2.0, 200.0),
            score_clip(&noise, String::new(), None, 2.0, 200.0),
        ];
        let r = aggregate(Variant::Raw, results);
        assert_eq!(r.clips, 3);
        assert!(r.check_thresholds(0.25, 0.5).is_ok());
        assert!(r.check_thresholds(0.24, 0.5).is_err());
        assert!(r.check_thresholds(0.25, 0.49).is_err());
        assert!(
            aggregate(Variant::Raw, vec![])
                .check_thresholds(0.75, 0.25)
                .is_err()
        );
        assert!((r.wer_pct.unwrap() - 100.0 / 4.0).abs() < 1e-9);
        assert_eq!(r.callsign_recall_pct, Some(100.0));
        assert_eq!(r.noise_halluc_pct, Some(50.0));
        assert!((r.mean_ms - 800.0 / 3.0).abs() < 1e-9);
        assert!((r.rtf - 0.8 / 6.0).abs() < 1e-9);
    }
}
