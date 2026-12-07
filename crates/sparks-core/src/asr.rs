use std::io::Cursor;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use sparks_proto::pb;

pub const MAX_PROMPT_CALLSIGNS: usize = 8;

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

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Transcript {
    pub text: String,
    pub source: TranscriptSource,
    pub prompt: Option<String>,
    pub filtered: bool,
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

pub fn filter_hallucination(text: &str, prompt: Option<&str>) -> Option<String> {
    let mut kept: Vec<&str> = Vec::new();
    for sentence in sentences(text) {
        let n = normalize(sentence);
        let n = n.trim_end_matches('.').trim();
        if n.is_empty() || HALLUCINATIONS.iter().any(|h| n.contains(h)) {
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
        let p = normalize(p);
        if !p.is_empty() && (p.contains(norm) || norm.contains(p.trim_end_matches('.'))) {
            return None;
        }
    }
    Some(out)
}

#[derive(Debug, Deserialize)]
struct WhisperResponse {
    text: String,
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
        nearby_callsigns: &[String],
    ) -> Result<Option<Transcript>, AsrError> {
        let prompt = build_initial_prompt(nearby_callsigns);
        if let (Some(url), Some(audio)) = (&self.url, audio) {
            let endpoint = if url.ends_with("/inference") {
                url.clone()
            } else {
                format!("{url}/inference")
            };
            let file_name = match audio.artifact {
                "audio.opus" => "audio.ogg",
                other => other,
            };
            let part = reqwest::multipart::Part::bytes(audio.bytes.clone())
                .file_name(file_name.to_string())
                .mime_str(audio.content_type)?;
            let mut form = reqwest::multipart::Form::new()
                .part("file", part)
                .text("temperature", "0.0")
                .text("response_format", "json");
            if let Some(p) = &prompt {
                form = form.text("prompt", p.clone());
            }
            let resp = self.http.post(&endpoint).multipart(form).send().await?;
            if !resp.status().is_success() {
                return Err(AsrError::Status(resp.status().as_u16()));
            }
            let body: WhisperResponse = resp.json().await?;
            let raw = body.text.trim().to_string();
            return Ok(
                filter_hallucination(&raw, prompt.as_deref()).map(|text| Transcript {
                    filtered: text != raw,
                    text,
                    source: TranscriptSource::Whisper,
                    prompt,
                }),
            );
        }
        let pre = clip.precomputed_transcript.trim();
        if pre.is_empty() {
            return Ok(None);
        }
        Ok(filter_hallucination(pre, None).map(|text| Transcript {
            filtered: text != pre,
            text,
            source: TranscriptSource::Precomputed,
            prompt: None,
        }))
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
        let prompt = "Air traffic control radio. Traffic: Southwest one four two two.";
        assert_eq!(
            filter_hallucination("Traffic: Southwest one four two two.", Some(prompt)),
            None
        );
        assert!(
            filter_hallucination(
                "Phoenix tower, Southwest one four two two, ready",
                Some(prompt)
            )
            .is_some()
        );
    }

    #[tokio::test]
    async fn precomputed_transcript_used_without_asr_url() {
        let client = AsrClient::new(None);
        let clip = pb::VoiceClipEvent {
            precomputed_transcript: "N623PD orbiting downtown".into(),
            ..Default::default()
        };
        let t = client.transcribe(&clip, None, &[]).await.unwrap().unwrap();
        assert_eq!(t.source, TranscriptSource::Precomputed);
        assert_eq!(t.text, "N623PD orbiting downtown");
        let empty = pb::VoiceClipEvent::default();
        assert!(
            client
                .transcribe(&empty, None, &[])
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
}
