use anyhow::{Context, ensure};
use serde_json::{Value, json};
use sparks_dsp::{
    ChannelizerConfig, NcoFirChannelizer, RfFeatures, extract_channel_rf_features,
    render_spectrogram_png, supports_decimation_rate,
};
use sparks_proto::pb;

pub const SPECTROGRAM_WIDTH: u32 = 1024;
pub const SPECTROGRAM_HEIGHT: u32 = 512;
pub const ARTIFACT_CHUNK_BYTES: usize = 256 * 1024;

/// Rates a snippet is channelized to, narrowest first.
const SNIPPET_RATES_HZ: [u32; 6] = [48_000, 96_000, 250_000, 256_000, 480_000, 960_000];
/// The narrowest band a snippet holds: room for a narrowband transmitter's drift.
const SNIPPET_MIN_BW_HZ: u32 = 25_000;
/// A snippet's one-sided passband as a share of its rate.
const SNIPPET_CUTOFF_SHARE: f64 = 0.4;
/// Peak magnitude a channelized snippet is scaled to, as a share of 8-bit full scale.
const SNIPPET_PEAK: f32 = 0.9;
const SIGMF_VERSION: &str = "1.2.0";

#[derive(Debug, Clone)]
pub struct CapturedIq {
    pub samples_cu8: Vec<u8>,
    pub sample_rate_hz: u32,
    pub center_freq_hz: u64,
    pub gain_db: f32,
    pub start_unix_ms: i64,
    pub partial_coverage: bool,
}

#[derive(Debug, Clone)]
pub struct Artifact {
    pub name: String,
    pub content_type: &'static str,
    pub data: Vec<u8>,
}

/// IQ around one emission, narrowed from the receiver's span.
#[derive(Debug, Clone, PartialEq)]
pub struct Snippet {
    pub samples_cu8: Vec<u8>,
    pub sample_rate_hz: u32,
    pub center_freq_hz: u64,
    /// Gain applied after channelizing so the peak sample sits near 8-bit full scale.
    pub scale: f32,
}

/// The narrowest snippet rate below `input_rate_hz` that holds `bw_hz`; `None` keeps the span.
pub fn snippet_rate_hz(input_rate_hz: u32, bw_hz: u32) -> Option<u32> {
    let needed = f64::from(bw_hz.max(SNIPPET_MIN_BW_HZ)) / (2.0 * SNIPPET_CUTOFF_SHARE);
    SNIPPET_RATES_HZ.into_iter().find(|&rate| {
        f64::from(rate) >= needed
            && rate < input_rate_hz
            && supports_decimation_rate(input_rate_hz, rate)
    })
}

/// `iq` channelized around `freq_hz` to [`snippet_rate_hz`], or all of it when no narrower rate
/// holds `bw_hz`.
pub fn channelize_snippet(iq: &CapturedIq, freq_hz: u64, bw_hz: u32) -> anyhow::Result<Snippet> {
    let Some(rate) = snippet_rate_hz(iq.sample_rate_hz, bw_hz) else {
        return Ok(Snippet {
            samples_cu8: iq.samples_cu8.clone(),
            sample_rate_hz: iq.sample_rate_hz,
            center_freq_hz: iq.center_freq_hz,
            scale: 1.0,
        });
    };
    let mut channelizer = NcoFirChannelizer::new(ChannelizerConfig {
        input_rate_hz: iq.sample_rate_hz,
        offset_hz: freq_hz as f64 - iq.center_freq_hz as f64,
        output_rate_hz: rate,
        cutoff_hz: f64::from(rate) * SNIPPET_CUTOFF_SHARE,
    })?;
    let baseband = channelizer.process_cu8(&iq.samples_cu8);
    let peak = baseband
        .iter()
        .map(|s| s.re.abs().max(s.im.abs()))
        .fold(0.0f32, f32::max);
    let scale = if peak > 0.0 { SNIPPET_PEAK / peak } else { 1.0 };
    let samples_cu8 = baseband
        .iter()
        .flat_map(|s| [s.re, s.im])
        .map(|v| (v * scale * 127.5 + 127.5).round().clamp(0.0, 255.0) as u8)
        .collect();
    Ok(Snippet {
        samples_cu8,
        sample_rate_hz: rate,
        center_freq_hz: freq_hz,
        scale,
    })
}

/// The `.sigmf-meta` of a snippet that starts at `start_unix_ms`, with the emission's band
/// `freq_hz ± bw_hz / 2` annotated.
pub fn sigmf_meta(
    receiver_id: &str,
    snippet: &Snippet,
    start_unix_ms: i64,
    freq_hz: u64,
    bw_hz: u32,
) -> Value {
    let datetime = chrono::DateTime::from_timestamp_millis(start_unix_ms)
        .map(|t| t.to_rfc3339_opts(chrono::SecondsFormat::Millis, true));
    let half = u64::from(bw_hz.max(1) / 2);
    json!({
        "global": {
            "core:datatype": "cu8",
            "core:sample_rate": snippet.sample_rate_hz,
            "core:version": SIGMF_VERSION,
            "core:recorder": "sparks-node",
            "core:hw": receiver_id,
            "sparks:scale": snippet.scale,
        },
        "captures": [{
            "core:sample_start": 0,
            "core:frequency": snippet.center_freq_hz,
            "core:datetime": datetime,
        }],
        "annotations": [{
            "core:sample_start": 0,
            "core:sample_count": snippet.samples_cu8.len() / 2,
            "core:freq_lower_edge": freq_hz.saturating_sub(half),
            "core:freq_upper_edge": freq_hz.saturating_add(half),
        }],
    })
}

#[derive(Debug, Clone)]
pub struct CaptureBundle {
    pub features: RfFeatures,
    pub metadata_json: String,
    pub artifacts: Vec<Artifact>,
}

pub fn build_bundle(req: &pb::CaptureRequest, iq: CapturedIq) -> anyhow::Result<CaptureBundle> {
    ensure!(
        !iq.samples_cu8.is_empty(),
        "capture window holds no IQ samples"
    );
    let span_lo = iq
        .center_freq_hz
        .saturating_sub(u64::from(iq.sample_rate_hz) / 2);
    let span_hi = iq
        .center_freq_hz
        .saturating_add(u64::from(iq.sample_rate_hz) / 2);
    let mut bw_clipped_to_span = false;
    let mut effective_bw_hz = req.bw_hz;
    if req.bw_hz > 0 {
        ensure!(
            req.bw_hz <= iq.sample_rate_hz,
            "requested capture bandwidth {} Hz exceeds sampled span {} Hz",
            req.bw_hz,
            iq.sample_rate_hz
        );
        if req.freq_hz > 0 {
            let half = u64::from(req.bw_hz) / 2;
            let req_lo = req.freq_hz.saturating_sub(half);
            let req_hi = req.freq_hz.saturating_add(half);
            ensure!(
                req_hi > span_lo && req_lo < span_hi,
                "requested capture {} Hz (±{} Hz) lies outside sampled span {}..{} Hz",
                req.freq_hz,
                half,
                span_lo,
                span_hi
            );
            let clipped_lo = req_lo.max(span_lo);
            let clipped_hi = req_hi.min(span_hi);
            let avail = clipped_hi.saturating_sub(clipped_lo) as u32;
            if avail < req.bw_hz {
                bw_clipped_to_span = true;
                effective_bw_hz = avail;
            }
        }
    }
    ensure!(
        !req.snippet || req.freq_hz > 0,
        "a snippet capture needs the emission's frequency"
    );
    let features = extract_channel_rf_features(
        &iq.samples_cu8,
        iq.sample_rate_hz,
        iq.center_freq_hz,
        (req.freq_hz > 0).then_some(req.freq_hz),
        (effective_bw_hz > 0).then_some(effective_bw_hz),
    );
    let snippet = if req.snippet {
        Some(channelize_snippet(&iq, req.freq_hz, effective_bw_hz).context("channelize snippet")?)
    } else {
        None
    };
    let mut metadata = json!({
        "capture_id": req.capture_id,
        "receiver_id": req.receiver_id,
        "reflex_bundle_id": req.reflex_bundle_id,
        "requested_freq_hz": req.freq_hz,
        "requested_bw_hz": req.bw_hz,
        "effective_bw_hz": effective_bw_hz,
        "bw_clipped_to_span": bw_clipped_to_span,
        "center_freq_hz": iq.center_freq_hz,
        "sample_rate_hz": iq.sample_rate_hz,
        "gain_db": iq.gain_db,
        "start_unix_ms": iq.start_unix_ms,
        "duration_ms": iq.samples_cu8.len() as u64 / 2 * 1000 / u64::from(iq.sample_rate_hz.max(1)),
        "partial_coverage": iq.partial_coverage || bw_clipped_to_span,
        "features": features,
    });
    if let Some(snippet) = &snippet {
        metadata["snippet"] = json!({
            "sample_rate_hz": snippet.sample_rate_hz,
            "center_freq_hz": snippet.center_freq_hz,
            "scale": snippet.scale,
        });
        metadata["sigmf_meta"] = sigmf_meta(
            &req.receiver_id,
            snippet,
            iq.start_unix_ms,
            req.freq_hz,
            effective_bw_hz,
        );
    }

    let mut artifacts = Vec::new();
    if req.include_spectrogram || !req.include_iq {
        let png = render_spectrogram_png(
            &iq.samples_cu8,
            iq.sample_rate_hz,
            iq.center_freq_hz,
            SPECTROGRAM_WIDTH,
            SPECTROGRAM_HEIGHT,
        )
        .context("render spectrogram")?;
        artifacts.push(Artifact {
            name: "spectrogram.png".into(),
            content_type: "image/png",
            data: png,
        });
    }
    if req.include_iq {
        artifacts.push(Artifact {
            name: "iq.cu8".into(),
            content_type: "application/octet-stream",
            data: snippet.map_or(iq.samples_cu8, |s| s.samples_cu8),
        });
    }
    Ok(CaptureBundle {
        features,
        metadata_json: metadata.to_string(),
        artifacts,
    })
}

pub fn chunk_artifact(
    req: &pb::CaptureRequest,
    site_tag: &str,
    artifact: std::sync::Arc<Artifact>,
    metadata_json: &str,
) -> impl ExactSizeIterator<Item = pb::ArtifactChunk> + use<> {
    let capture_id = req.capture_id.clone();
    let receiver_id = req.receiver_id.clone();
    let site_tag = site_tag.to_string();
    let metadata_json = metadata_json.to_string();
    let count = artifact.data.len().div_ceil(ARTIFACT_CHUNK_BYTES).max(1);
    (0..count).map(move |index| {
        let start = index * ARTIFACT_CHUNK_BYTES;
        let end = (start + ARTIFACT_CHUNK_BYTES).min(artifact.data.len());
        pb::ArtifactChunk {
            capture_id: capture_id.clone(),
            receiver_id: receiver_id.clone(),
            site_tag: site_tag.clone(),
            artifact_name: artifact.name.clone(),
            content_type: artifact.content_type.to_string(),
            chunk_index: index as u32,
            is_last: index + 1 == count,
            data: artifact.data[start..end].to_vec(),
            metadata_json: metadata_json.clone(),
        }
    })
}

#[cfg(test)]
mod tests {
    use sparks_dsp::{AudioSource, ModulationHint, VirtualIq};

    use super::*;

    fn request(include_iq: bool, include_spectrogram: bool) -> pb::CaptureRequest {
        pb::CaptureRequest {
            capture_id: "cap-1".into(),
            receiver_id: "phx-v4-01".into(),
            freq_hz: 146_950_000,
            bw_hz: 15_000,
            include_iq,
            include_spectrogram,
            ..Default::default()
        }
    }

    fn iq() -> CapturedIq {
        let rate = 240_000;
        CapturedIq {
            samples_cu8: VirtualIq::new(rate, 3)
                .noise_floor_dbfs(-45.0)
                .nfm(
                    10_000.0,
                    -25.0,
                    3_000.0,
                    AudioSource::Tone { freq_hz: 1_000.0 },
                )
                .next_cu8(rate as usize / 2),
            sample_rate_hz: rate,
            center_freq_hz: 146_940_000,
            gain_db: 32.8,
            start_unix_ms: 1_000,
            partial_coverage: false,
        }
    }

    #[test]
    fn default_capture_is_a_png_with_feature_metadata() {
        let bundle = build_bundle(&request(false, false), iq()).unwrap();
        assert_eq!(bundle.artifacts.len(), 1);
        assert_eq!(&bundle.artifacts[0].data[..8], b"\x89PNG\r\n\x1a\n");
        assert_eq!(bundle.features.modulation_hint, ModulationHint::Fm);

        let meta: serde_json::Value = serde_json::from_str(&bundle.metadata_json).unwrap();
        assert_eq!(meta["capture_id"], "cap-1");
        assert_eq!(meta["features"]["modulation_hint"], "FM");
        assert_eq!(meta["sample_rate_hz"], 240_000);
    }

    #[test]
    fn features_describe_requested_channel_not_strongest_carrier() {
        let rate = 2_400_000;
        let center = 119_000_000;
        let wideband = CapturedIq {
            samples_cu8: VirtualIq::new(rate, 21)
                .noise_floor_dbfs(-45.0)
                .am(200_000.0, -25.0, 0.8, AudioSource::VoiceLike)
                .tone(400_000.0, -10.0)
                .next_cu8(rate as usize / 4),
            sample_rate_hz: rate,
            center_freq_hz: center,
            ..iq()
        };
        let req = pb::CaptureRequest {
            freq_hz: 119_200_000,
            bw_hz: 25_000,
            ..request(false, false)
        };
        let features = build_bundle(&req, wideband.clone()).unwrap().features;
        assert_eq!(features.modulation_hint, ModulationHint::Am, "{features:?}");
        assert!(features.center_freq_hz.abs_diff(119_200_000) < 200);
        assert!(features.occupied_bw_99_hz >= 2_500.0, "{features:?}");

        let untargeted = pb::CaptureRequest {
            freq_hz: 0,
            bw_hz: 0,
            ..req
        };
        let strongest = build_bundle(&untargeted, wideband).unwrap().features;
        assert_eq!(strongest.modulation_hint, ModulationHint::CwCarrier);
        assert!(strongest.center_freq_hz.abs_diff(119_400_000) < 100);
    }

    #[test]
    fn iq_flag_adds_raw_artifact_and_spectrogram_flag_keeps_png() {
        let only_iq = build_bundle(&request(true, false), iq()).unwrap();
        let names: Vec<_> = only_iq.artifacts.iter().map(|a| a.name.as_str()).collect();
        assert_eq!(names, ["iq.cu8"]);

        let both = build_bundle(&request(true, true), iq()).unwrap();
        let names: Vec<_> = both.artifacts.iter().map(|a| a.name.as_str()).collect();
        assert_eq!(names, ["spectrogram.png", "iq.cu8"]);
    }

    #[test]
    fn a_snippet_is_the_emission_channel_with_sigmf_metadata_that_matches_its_bytes() {
        let rate = 2_400_000;
        let center = 433_920_000;
        let wideband = CapturedIq {
            samples_cu8: VirtualIq::new(rate, 5)
                .noise_floor_dbfs(-45.0)
                .tone(300_000.0, -20.0)
                .tone(-600_000.0, -6.0)
                .next_cu8(rate as usize / 2),
            sample_rate_hz: rate,
            center_freq_hz: center,
            start_unix_ms: 1_796_706_263_111,
            ..iq()
        };
        let req = pb::CaptureRequest {
            freq_hz: center + 300_000,
            bw_hz: 12_500,
            include_iq: true,
            include_spectrogram: false,
            snippet: true,
            ..request(true, false)
        };
        let bundle = build_bundle(&req, wideband.clone()).unwrap();
        let names: Vec<_> = bundle.artifacts.iter().map(|a| a.name.as_str()).collect();
        assert_eq!(names, ["iq.cu8"]);
        let data = &bundle.artifacts[0].data;
        let meta: serde_json::Value = serde_json::from_str(&bundle.metadata_json).unwrap();
        let sigmf = &meta["sigmf_meta"];
        let snippet_rate = sigmf["global"]["core:sample_rate"].as_u64().unwrap();
        assert!(snippet_rate < u64::from(rate) / 10, "{sigmf}");
        assert_eq!(
            sigmf["annotations"][0]["core:sample_count"]
                .as_u64()
                .unwrap()
                * 2,
            data.len() as u64
        );
        let expected = (wideband.samples_cu8.len() / 2) as u64 * snippet_rate / u64::from(rate);
        assert!(((data.len() / 2) as u64).abs_diff(expected) <= expected / 50);
        assert_eq!(sigmf["global"]["core:datatype"], "cu8");
        assert_eq!(
            sigmf["captures"][0]["core:datetime"],
            "2026-12-08T05:04:23.111Z"
        );

        let settled = &data[data.len() / 2..];
        let n = (settled.len() / 2) as f64;
        let iq_at = |k: usize| {
            (
                f64::from(settled[2 * k]) - 127.5,
                f64::from(settled[2 * k + 1]) - 127.5,
            )
        };
        let (mut mi, mut mq, mut power) = (0.0, 0.0, 0.0);
        for k in 0..settled.len() / 2 {
            let (i, q) = iq_at(k);
            mi += i / n;
            mq += q / n;
            power += (i * i + q * q) / n;
        }
        assert!(
            mi.hypot(mq) / power.sqrt() > 0.9,
            "the emission's tone sits at DC of the snippet; the stronger tone 900 kHz away is gone"
        );
        assert!(
            mi.hypot(mq) > 80.0,
            "the snippet is scaled to use the 8-bit range"
        );
    }

    #[test]
    fn empty_window_is_an_error() {
        let mut empty = iq();
        empty.samples_cu8.clear();
        assert!(build_bundle(&request(false, false), empty).is_err());
    }

    #[test]
    fn chunking_flags_last_and_preserves_bytes() {
        let artifact = Artifact {
            name: "iq.cu8".into(),
            content_type: "application/octet-stream",
            data: (0..ARTIFACT_CHUNK_BYTES * 2 + 17)
                .map(|i| i as u8)
                .collect(),
        };
        let chunks: Vec<_> = chunk_artifact(
            &request(true, false),
            "PHX",
            std::sync::Arc::new(artifact.clone()),
            "{}",
        )
        .collect();
        assert_eq!(chunks.len(), 3);
        assert_eq!(
            chunks.iter().map(|c| c.chunk_index).collect::<Vec<_>>(),
            [0, 1, 2]
        );
        assert_eq!(
            chunks.iter().map(|c| c.is_last).collect::<Vec<_>>(),
            [false, false, true]
        );
        let joined: Vec<u8> = chunks.iter().flat_map(|c| c.data.clone()).collect();
        assert_eq!(joined, artifact.data);
        assert!(
            chunks
                .iter()
                .all(|c| c.site_tag == "PHX" && c.capture_id == "cap-1")
        );
    }

    #[test]
    fn rejects_capture_bw_wider_than_sampled_span_or_out_of_span() {
        let mut too_wide = request(false, false);
        too_wide.bw_hz = 500_000; // iq() is 240 kHz
        let err = build_bundle(&too_wide, iq()).unwrap_err().to_string();
        assert!(err.contains("exceeds sampled span"), "{err}");

        let mut out_of_span = request(false, false);
        out_of_span.freq_hz = 148_000_000;
        out_of_span.bw_hz = 15_000;
        let err = build_bundle(&out_of_span, iq()).unwrap_err().to_string();
        assert!(err.contains("outside sampled span"), "{err}");

        // Partially overhanging the upper band edge is accepted and flagged.
        let mut edge = request(false, false);
        edge.freq_hz = 147_050_000; // center 146.94 MHz + 110 kHz, span hi = 147.06 MHz
        edge.bw_hz = 40_000; // requests 147.03..147.07 MHz -> clipped by 10 kHz
        let bundle = build_bundle(&edge, iq()).unwrap();
        let meta: serde_json::Value = serde_json::from_str(&bundle.metadata_json).unwrap();
        assert_eq!(meta["bw_clipped_to_span"], true);
        assert_eq!(meta["partial_coverage"], true);
        assert_eq!(meta["effective_bw_hz"], 30_000);
    }
}
