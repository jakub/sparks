use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, bail};
use serde::Deserialize;
use sparks_dsp::{CtcssDetection, PsdSummary, PsdTileBuilder, detect_energy_peaks};
use sparks_proto::pb::{self, node_control_client::NodeControlClient};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tracing::{info, warn};

use crate::control::{band_for_freq, normalize_band};
use crate::decoders::{
    ADSB_CONTRACT, AdsbPipeline, DecoderContext, DsdTrialCooldown, REDSEA_BIN_ENV, REDSEA_CONTRACT,
    RTL433_BIN_ENV, RTL433_CONTRACT, RdsPipe, Rtl433Pipe, TrialJob, TrialPrograms, decoder_program,
    rtl433_half_channel_hz, trial_decoders, trial_window,
};
use crate::hardware::{RfHitSource, rf_hit_events};
use crate::tap::{VoiceTaps, channel_wav};
use crate::util::event_id;

const PSD_TILE_SECS: usize = 5;
const MAX_REPLAY_CHANNELS: usize = 8;
const PEAK_THRESHOLD_DB: f32 = 10.0;
const EDGE_MARGIN_HZ: f64 = 150_000.0;
const PERIODIC_CLIP_SECS: usize = 8;
const CHILD_FINISH: Duration = Duration::from_secs(20);
const BATCH_ITEMS: usize = 32;

#[derive(Debug, Clone)]
pub struct ReplayOptions {
    pub manifest: PathBuf,
    pub core_url: String,
    pub node_token: Option<String>,
    pub ca_cert: Option<PathBuf>,
    pub node_id: String,
    pub site_tag: String,
    pub receiver_id: Option<String>,
    pub lat: f64,
    pub lon: f64,
}

#[derive(Debug, Clone, Deserialize)]
struct Manifest {
    captures: Vec<CaptureEntry>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CaptureEntry {
    pub file: String,
    pub center_freq_hz: u64,
    pub sample_rate_hz: u32,
    #[serde(default)]
    pub gain_db: f32,
    #[serde(default)]
    pub captured_unix_ms: i64,
    #[serde(default)]
    pub band: Option<String>,
    #[serde(default)]
    pub approx_lat: Option<f64>,
    #[serde(default)]
    pub approx_lon: Option<f64>,
    #[serde(default)]
    pub target_freq_hz: Option<u64>,
    #[serde(default)]
    pub description: String,
}

impl CaptureEntry {
    pub fn band(&self) -> String {
        self.band.as_deref().map_or_else(
            || {
                band_for_freq(self.center_freq_hz)
                    .unwrap_or_default()
                    .to_string()
            },
            normalize_band,
        )
    }
}

#[derive(Debug, Clone)]
pub struct ReplayContext {
    pub receiver_id: String,
    pub site_tag: String,
    pub lat: f64,
    pub lon: f64,
    pub trial_programs: TrialPrograms,
}

fn voice_mode(band: &str) -> Option<pb::DemodMode> {
    match band {
        "airband" => Some(pb::DemodMode::Am),
        "2m" | "70cm" | "marine" | "noaa" => Some(pb::DemodMode::Nfm),
        _ => None,
    }
}

/// Channels worth listening to in a recording: the strongest energy peaks clear of the edges.
fn voice_channels(
    summaries: &[PsdSummary],
    band: &str,
    mode: pb::DemodMode,
    center_freq_hz: u64,
) -> Vec<pb::TapSpec> {
    let bw = if mode == pb::DemodMode::Am {
        25_000
    } else {
        12_500
    };
    let mut peaks = Vec::new();
    for summary in summaries {
        let half = f64::from(summary.sample_rate_hz) / 2.0 - EDGE_MARGIN_HZ;
        let found = detect_energy_peaks(
            &summary.spectrum_dbfs,
            summary.sample_rate_hz,
            center_freq_hz,
            summary.noise_floor_dbfs,
            PEAK_THRESHOLD_DB,
            f64::from(bw),
        );
        peaks.extend(found.into_iter().filter(|p| {
            let offset = (p.freq_hz as f64 - center_freq_hz as f64).abs();
            offset <= half
        }));
    }
    peaks.sort_by(|a, b| b.snr_db.total_cmp(&a.snr_db));
    let mut frequencies = std::collections::HashSet::new();
    peaks.retain(|p| frequencies.insert((p.freq_hz + 1250) / 2500));
    peaks.truncate(MAX_REPLAY_CHANNELS);
    peaks
        .iter()
        .map(|p| {
            let freq = (p.freq_hz + 1_250) / 2_500 * 2_500;
            pb::TapSpec {
                tap_id: format!("replay:{band}:{freq}"),
                freq_hz: freq,
                bw_hz: bw,
                mode: mode as i32,
                label: format!("{band} {:.4} MHz (corpus)", freq as f64 / 1e6),
                squelch_snr_db: 7.0,
                pre_roll_ms: 500,
                hang_time_ms: 1_200,
                ..Default::default()
            }
        })
        .collect()
}

fn voice_event(
    entry: &CaptureEntry,
    ctx: &ReplayContext,
    band: &str,
    tap: &pb::TapSpec,
    (start, end): (i64, i64),
    snr_db: f32,
    (wav, ctcss): (Vec<u8>, Option<CtcssDetection>),
) -> pb::telemetry_item::Item {
    pb::telemetry_item::Item::VoiceClip(pb::VoiceClipEvent {
        event_id: event_id(),
        start_unix_ms: start,
        end_unix_ms: end,
        receiver_id: ctx.receiver_id.clone(),
        site_tag: ctx.site_tag.clone(),
        watch_id: String::new(),
        band: band.to_string(),
        freq_hz: tap.freq_hz,
        bw_hz: tap.bw_hz,
        mode: tap.mode,
        snr_db,
        gain_db: entry.gain_db,
        adc_clip_pct: 0.0,
        audio_format: "wav".into(),
        audio_bytes: wav,
        label: tap.label.clone(),
        precomputed_transcript: String::new(),
        reflex_bundle_id: String::new(),
        ctcss_hz: ctcss.map(|c| c.hz),
        ctcss_confidence: ctcss.map(|c| c.confidence),
        ..Default::default()
    })
}

/// Marks an item as replayed evidence, whatever receiver id the replay was given.
fn mark_replay(mut item: pb::telemetry_item::Item) -> pb::telemetry_item::Item {
    use pb::telemetry_item::Item;
    match &mut item {
        Item::PsdTile(t) => t.replay = true,
        Item::VoiceClip(v) => v.replay = true,
        Item::AdsbFrame(a) => a.replay = true,
        Item::DecodedPacket(p) => {
            *p = tag_replay_packet(std::mem::take(p));
            p.replay = true;
        }
        Item::Gap(g) => g.replay = true,
        Item::RfHit(h) => h.replay = true,
    }
    item
}

fn tag_replay_packet(mut p: pb::DecodedPacketEvent) -> pb::DecodedPacketEvent {
    if let Ok(serde_json::Value::Object(mut obj)) = serde_json::from_str(&p.payload_json) {
        obj.insert(
            "source".into(),
            serde_json::Value::String("corpus_replay".into()),
        );
        p.payload_json = serde_json::Value::Object(obj).to_string();
    }
    p
}

fn psd_item(
    summary: PsdSummary,
    entry: &CaptureEntry,
    ctx: &ReplayContext,
    band: &str,
    ts_unix_ms: i64,
) -> pb::telemetry_item::Item {
    let mut tile = summary.tile;
    tile.event_id = event_id();
    tile.ts_unix_ms = ts_unix_ms;
    tile.receiver_id = ctx.receiver_id.clone();
    tile.site_tag = ctx.site_tag.clone();
    tile.band = band.to_string();
    tile.gain_db = entry.gain_db;
    pb::telemetry_item::Item::PsdTile(tile)
}

/// The detector's own rule: bursts separated by less than this much silence are one event.
const BURST_JOIN_GAP_MS: i64 = sparks_dsp::psd::EVENT_MIN_OFF_MS as i64;

fn burst_end_ms(hit: &pb::RfHitEvent) -> i64 {
    hit.ts_unix_ms + i64::from(hit.duration_ms)
}

/// Whether `next`, from the following tile, carries on the transmission `prev` cut off at its
/// tile's end.
fn continues_burst(prev: &pb::RfHitEvent, next: &pb::RfHitEvent) -> bool {
    let reach = u64::from(prev.bw_hz.max(next.bw_hz) / 2).max(2_500);
    next.ts_unix_ms - burst_end_ms(prev) < BURST_JOIN_GAP_MS
        && prev.freq_hz.abs_diff(next.freq_hz) <= reach
}

/// One transmission from its parts on either side of a tile boundary. It stays a burst only if
/// every part was one.
fn join_bursts(prev: pb::RfHitEvent, next: pb::RfHitEvent) -> pb::RfHitEvent {
    let end = burst_end_ms(&prev).max(burst_end_ms(&next));
    let (modulation_hint, confidence) = if next.confidence > prev.confidence {
        (next.modulation_hint, next.confidence)
    } else {
        (prev.modulation_hint.clone(), prev.confidence)
    };
    pb::RfHitEvent {
        duration_ms: u32::try_from(end - prev.ts_unix_ms).unwrap_or(u32::MAX),
        bw_hz: prev.bw_hz.max(next.bw_hz),
        peak_power_dbfs: prev.peak_power_dbfs.max(next.peak_power_dbfs),
        snr_db: prev.snr_db.max(next.snr_db),
        modulation_hint,
        confidence,
        is_burst: prev.is_burst && next.is_burst,
        ..prev
    }
}

/// Runs one recording through the same DSP and decoder pipeline a live receiver uses. A
/// transmission the 5 s tiling cuts into parts is reported once.
pub fn replay_capture(
    entry: &CaptureEntry,
    cu8: &[u8],
    ctx: &ReplayContext,
) -> Vec<pb::telemetry_item::Item> {
    let rate = entry.sample_rate_hz;
    let center = entry.center_freq_hz;
    let band = entry.band();
    let t0 = if entry.captured_unix_ms > 0 {
        entry.captured_unix_ms
    } else {
        crate::util::now_unix_ms()
    };
    let lat = entry.approx_lat.unwrap_or(ctx.lat);
    let lon = entry.approx_lon.unwrap_or(ctx.lon);
    let second = rate as usize * 2;
    let iq = &cu8[..cu8.len() & !1];
    let chunks: Vec<&[u8]> = iq.chunks(second).collect();
    let wall = |k: usize| t0 + (k as i64) * 1_000;
    let mut out = Vec::new();

    let mut summaries = Vec::new();
    let mut open: Vec<pb::RfHitEvent> = Vec::new();
    for (tile_idx, tile_iq) in iq.chunks(second * PSD_TILE_SECS).enumerate() {
        let mut builder = PsdTileBuilder::new(rate, center, entry.gain_db);
        builder.push_cu8(tile_iq);
        let summary = builder.finish();
        let start_k = tile_idx * PSD_TILE_SECS;
        let end_k = start_k + tile_iq.len().div_ceil(second);
        let source = RfHitSource {
            receiver_id: &ctx.receiver_id,
            site_tag: &ctx.site_tag,
            watch_id: "",
            epoch_id: 0,
            start_unix_ms: wall(start_k),
            birdies: &[],
        };
        let tile_end_ms = wall(start_k) + (tile_iq.len() / 2) as i64 * 1_000 / i64::from(rate);
        let mut hits = rf_hit_events(&summary, tile_iq, &source);
        for prev in open.drain(..) {
            match hits.iter().position(|h| continues_burst(&prev, h)) {
                Some(pos) => {
                    let next = hits.remove(pos);
                    hits.push(join_bursts(prev, next));
                }
                None => out.push(pb::telemetry_item::Item::RfHit(prev)),
            }
        }
        for hit in hits {
            if burst_end_ms(&hit) + BURST_JOIN_GAP_MS >= tile_end_ms {
                open.push(hit);
            } else {
                out.push(pb::telemetry_item::Item::RfHit(hit));
            }
        }
        summaries.push(summary.clone());
        out.push(psd_item(summary, entry, ctx, &band, wall(end_k)));
    }
    out.extend(open.into_iter().map(pb::telemetry_item::Item::RfHit));

    let decoder_ctx = DecoderContext {
        receiver_id: ctx.receiver_id.clone(),
        site_tag: ctx.site_tag.clone(),
        watch_id: String::new(),
        band: band.clone(),
        freq_hz: center,
        gain_db: entry.gain_db,
        tuner_freq_hz: center,
        hf_frontend_mode: crate::control::HF_FRONTEND_DIRECT.into(),
    };

    let fm_taps: Vec<pb::TapSpec> = if band == "fm" {
        let target_freq = entry.target_freq_hz.unwrap_or(center);
        vec![pb::TapSpec {
            tap_id: "replay:fm".into(),
            freq_hz: target_freq,
            mode: pb::DemodMode::WfmMpx as i32,
            ..Default::default()
        }]
    } else {
        Vec::new()
    };

    let streams_ism = ADSB_CONTRACT.targets(center, rate, &[]).is_empty()
        && REDSEA_CONTRACT.targets(center, rate, &fm_taps).is_empty()
        && !RTL433_CONTRACT.targets(center, rate, &[]).is_empty();
    let trials = trial_packets(
        &out,
        (iq, rate, center, t0),
        streams_ism.then_some(center),
        &decoder_ctx,
        &ctx.trial_programs,
    );
    out.extend(trials);

    if !ADSB_CONTRACT.targets(center, rate, &[]).is_empty() {
        let mut adsb = AdsbPipeline::new(lat, lon, &ctx.receiver_id, &ctx.site_tag);
        for (k, chunk) in chunks.iter().enumerate() {
            out.extend(
                adsb.feed(chunk, rate, wall(k))
                    .into_iter()
                    .map(pb::telemetry_item::Item::AdsbFrame),
            );
        }
    } else if let Some(target) = REDSEA_CONTRACT
        .targets(center, rate, &fm_taps)
        .into_iter()
        .next()
    {
        let offset_hz = target.freq_hz as f64 - center as f64;
        let mut fm_ctx = decoder_ctx;
        fm_ctx.freq_hz = target.freq_hz;
        if let Some(mut rds) = RdsPipe::spawn(
            &decoder_program(REDSEA_BIN_ENV, "redsea"),
            rate,
            offset_hz,
            fm_ctx,
        )
        .map(RdsPipe::lossless)
        {
            for (k, chunk) in chunks.iter().enumerate() {
                rds.feed(chunk);
                out.extend(
                    rds.drain(wall(k))
                        .into_iter()
                        .map(pb::telemetry_item::Item::DecodedPacket),
                );
            }
            out.extend(
                rds.finish(CHILD_FINISH, wall(chunks.len()))
                    .into_iter()
                    .map(pb::telemetry_item::Item::DecodedPacket),
            );
        }
    } else if !RTL433_CONTRACT.targets(center, rate, &[]).is_empty() {
        if let Some(mut ism) = Rtl433Pipe::spawn(
            &decoder_program(RTL433_BIN_ENV, "rtl_433"),
            rate,
            center,
            decoder_ctx,
        )
        .map(Rtl433Pipe::lossless)
        {
            for (k, chunk) in chunks.iter().enumerate() {
                ism.feed(chunk);
                out.extend(
                    ism.drain(wall(k))
                        .into_iter()
                        .map(pb::telemetry_item::Item::DecodedPacket),
                );
            }
            out.extend(
                ism.finish(CHILD_FINISH, wall(chunks.len()))
                    .into_iter()
                    .map(pb::telemetry_item::Item::DecodedPacket),
            );
        }
    } else if let (Some(mode), Some(first)) = (voice_mode(&band), summaries.first()) {
        let taps = voice_channels(&summaries, &band, mode, center);
        if band == "noaa" {
            if let Some(tap) = taps.first() {
                let n = chunks.len().min(PERIODIC_CLIP_SECS);
                let window: Vec<u8> = chunks[..n].concat();
                let offset = tap.freq_hz as f64 - center as f64;
                let snr = first
                    .spectrum_dbfs
                    .iter()
                    .copied()
                    .fold(f32::NEG_INFINITY, f32::max)
                    - first.noise_floor_dbfs;
                match channel_wav(&window, rate, offset, mode) {
                    Ok(audio) => out.push(voice_event(
                        entry,
                        ctx,
                        &band,
                        tap,
                        (wall(0), wall(n)),
                        snr.max(0.0),
                        audio,
                    )),
                    Err(error) => warn!("noaa clip failed: {error:#}"),
                }
            }
        } else {
            let mut voice = VoiceTaps::new(&taps, center, rate);
            let mut finished = Vec::new();
            for (k, chunk) in chunks.iter().enumerate() {
                let newest = wall(k + 1);
                finished.extend(voice.feed(chunk, newest).into_iter().map(|c| (newest, c)));
            }
            let end = wall(chunks.len());
            finished.extend(voice.flush().into_iter().map(|c| (end, c)));
            for (newest, clip) in finished {
                match sparks_dsp::encode_wav_16k(&clip.clip.audio) {
                    Ok(wav) => out.push(voice_event(
                        entry,
                        ctx,
                        &band,
                        &clip.spec,
                        clip.wall_span_ms(newest),
                        clip.clip.peak_snr_db,
                        (wav, clip.clip.ctcss),
                    )),
                    Err(error) => warn!("clip encode failed: {error:#}"),
                }
            }
        }
    }
    out.into_iter().map(mark_replay).collect()
}

/// The trial decodes a live receiver runs on each hit, run here to completion on the IQ around
/// it: `rtl_433` on a burst whose channel the streaming `rtl_433` at `streamed_ism` does not hear,
/// and `dsd-fme` on a digital-voice channel once per [`DsdTrialCooldown`] period.
fn trial_packets(
    items: &[pb::telemetry_item::Item],
    (iq, rate, center, t0): (&[u8], u32, u64, i64),
    streamed_ism: Option<u64>,
    ctx: &DecoderContext,
    programs: &TrialPrograms,
) -> Vec<pb::telemetry_item::Item> {
    let region = sparks_proto::ItuRegion::from_env();
    let half_channel = rtl433_half_channel_hz(rate);
    let byte_at = |ms: i64| {
        let samples = (ms - t0).max(0) as u64 * u64::from(rate) / 1_000;
        usize::try_from(samples * 2).map_or(iq.len(), |b| b.min(iq.len()))
    };
    let mut cooldown = DsdTrialCooldown::default();
    let mut out = Vec::new();
    for item in items {
        let pb::telemetry_item::Item::RfHit(hit) = item else {
            continue;
        };
        let (from_ms, to_ms) = trial_window(hit);
        let (from, to) = (byte_at(from_ms), byte_at(to_ms));
        if from >= to {
            continue;
        }
        for decoder in trial_decoders(hit, region) {
            let wanted = if decoder.name == RTL433_CONTRACT.name {
                !streamed_ism.is_some_and(|f| f.abs_diff(hit.freq_hz) <= half_channel)
            } else {
                cooldown.admit(hit.freq_hz, hit.ts_unix_ms)
            };
            if !wanted {
                continue;
            }
            let job = TrialJob {
                decoder,
                hit: hit.clone(),
                ctx: DecoderContext {
                    freq_hz: hit.freq_hz,
                    watch_id: hit.watch_id.clone(),
                    ..ctx.clone()
                },
                cu8: iq[from..to].to_vec(),
                start_unix_ms: t0 + (from / 2) as i64 * 1_000 / i64::from(rate),
                sample_rate_hz: rate,
                center_freq_hz: center,
            };
            out.extend(
                job.run(programs)
                    .into_iter()
                    .map(pb::telemetry_item::Item::DecodedPacket),
            );
        }
    }
    out
}

fn load_manifest(path: &Path) -> anyhow::Result<Manifest> {
    let text = std::fs::read_to_string(path)
        .with_context(|| format!("read manifest {}", path.display()))?;
    serde_json::from_str(&text).with_context(|| format!("parse manifest {}", path.display()))
}

fn kind(item: &pb::telemetry_item::Item) -> &'static str {
    use pb::telemetry_item::Item;
    match item {
        Item::PsdTile(_) => "psd",
        Item::VoiceClip(_) => "voice",
        Item::AdsbFrame(_) => "adsb",
        Item::DecodedPacket(_) => "packet",
        Item::Gap(_) => "gap",
        Item::RfHit(_) => "rf_hit",
    }
}

fn settle_replay(pending: &mut Vec<pb::TelemetryItem>, ack: &pb::TelemetryAck) -> (usize, usize) {
    let mut result = (0, 0);
    pending.retain(|item| {
        let id = crate::spool::item_event_id(item);
        if ack.committed_event_ids.iter().any(|s| s == id) {
            result.0 += 1;
            false
        } else if ack.rejected_event_ids.iter().any(|s| s == id) {
            result.1 += 1;
            false
        } else {
            true
        }
    });
    result
}

async fn stream_items(
    client: &mut NodeControlClient<tonic::transport::Channel>,
    node_token: Option<&str>,
    node_id: &str,
    items: Vec<pb::telemetry_item::Item>,
    next_seq: &mut u64,
) -> anyhow::Result<(usize, usize)> {
    let (tx, rx) = mpsc::channel(8);
    let mut acks = client
        .telemetry_stream(crate::link::attach_auth(
            ReceiverStream::new(rx),
            node_token,
        )?)
        .await
        .context("open telemetry stream")?
        .into_inner();
    let mut committed = 0;
    let mut rejected = 0;
    let mut items = items
        .into_iter()
        .map(|item| pb::TelemetryItem { item: Some(item) })
        .peekable();
    while items.peek().is_some() {
        let mut pending: Vec<_> = items.by_ref().take(BATCH_ITEMS).collect();
        for attempt in 0..3 {
            let seq = *next_seq;
            *next_seq += 1;
            tx.send(pb::TelemetryBatch {
                node_id: node_id.to_owned(),
                batch_seq: seq,
                items: pending.clone(),
            })
            .await
            .context("send replay batch")?;
            let ack = tokio::time::timeout(std::time::Duration::from_secs(30), acks.message())
                .await
                .context("replay acknowledgement timed out")??
                .context("replay stream closed")?;
            anyhow::ensure!(
                ack.batch_seq == seq,
                "unexpected replay ack {} for {seq}",
                ack.batch_seq
            );
            let settled = settle_replay(&mut pending, &ack);
            committed += settled.0;
            rejected += settled.1;
            if pending.is_empty() {
                break;
            }
            if attempt < 2 {
                tokio::time::sleep(std::time::Duration::from_millis(250 << attempt)).await;
            }
        }
        anyhow::ensure!(
            pending.is_empty(),
            "{} replay events remain unsettled",
            pending.len()
        );
    }
    Ok((committed, rejected))
}

pub async fn run(options: ReplayOptions) -> anyhow::Result<()> {
    let manifest = load_manifest(&options.manifest)?;
    let base = options
        .manifest
        .parent()
        .map_or_else(|| PathBuf::from("."), Path::to_path_buf);
    let ctx = ReplayContext {
        receiver_id: options
            .receiver_id
            .clone()
            .unwrap_or_else(|| format!("{}-corpus-01", options.site_tag.to_lowercase())),
        site_tag: options.site_tag.clone(),
        lat: options.lat,
        lon: options.lon,
        trial_programs: TrialPrograms::from_env(),
    };
    let channel = crate::link::build_endpoint(&options.core_url, options.ca_cert.as_deref())?
        .connect()
        .await
        .with_context(|| format!("connect {}", options.core_url))?;
    let mut client = NodeControlClient::new(channel);
    let mut next_seq = 1u64;
    let (mut total_committed, mut total_rejected, mut skipped_files) = (0, 0, 0usize);
    for entry in manifest.captures {
        let path = base.join(&entry.file);
        let cu8 = match std::fs::read(&path) {
            Ok(bytes) => bytes,
            Err(error) => {
                warn!(file = %path.display(), "skipping capture: {error}");
                skipped_files += 1;
                continue;
            }
        };
        let (job_entry, job_ctx) = (entry.clone(), ctx.clone());
        let items = tokio::task::spawn_blocking(move || replay_capture(&job_entry, &cu8, &job_ctx))
            .await
            .context("replay worker panicked")?;
        let mut counts = std::collections::BTreeMap::new();
        for item in &items {
            *counts.entry(kind(item)).or_insert(0usize) += 1;
        }
        let (committed, rejected) = stream_items(
            &mut client,
            options.node_token.as_deref(),
            &options.node_id,
            items,
            &mut next_seq,
        )
        .await?;
        total_committed += committed;
        total_rejected += rejected;
        info!(
            file = entry.file,
            band = entry.band(),
            description = entry.description,
            ?counts,
            committed,
            rejected,
            "replayed capture"
        );
    }
    info!(
        committed = total_committed,
        rejected = total_rejected,
        skipped_files,
        "corpus replay complete"
    );
    if skipped_files > 0 || total_rejected > 0 || total_committed == 0 {
        bail!(
            "corpus replay failed (committed={total_committed}, rejected={total_rejected}, skipped_files={skipped_files})"
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use sparks_dsp::{AudioSource, VirtualIq, encode_modes_cu8, parse_modes_hex};

    use super::*;

    #[test]
    fn omitted_ack_ids_remain_pending() {
        let mut items: Vec<_> = ["one", "two", "three"]
            .into_iter()
            .map(|id| pb::TelemetryItem {
                item: Some(pb::telemetry_item::Item::Gap(pb::GapEvent {
                    event_id: id.to_owned(),
                    ..Default::default()
                })),
            })
            .collect();
        let ack = pb::TelemetryAck {
            committed_event_ids: vec!["one".into()],
            rejected_event_ids: vec!["two".into()],
            ..Default::default()
        };
        assert_eq!(settle_replay(&mut items, &ack), (1, 1));
        assert_eq!(items.len(), 1);
        assert_eq!(crate::spool::item_event_id(&items[0]), "three");
    }

    #[test]
    fn later_off_center_peaks_are_candidates_and_dc_is_masked() {
        let mut first = sparks_dsp::compute_psd_tile(&[128; 8192], 960_000, 146_000_000, 0.0);
        first.spectrum_dbfs.fill(-80.0);
        first.noise_floor_dbfs = -80.0;
        let mut later = first.clone();
        let center = later.spectrum_dbfs.len() / 2;
        later.spectrum_dbfs[center] = -20.0; // DC spike must be masked
        let off_bin = center + (later.spectrum_dbfs.len() / 16); // +60 kHz
        later.spectrum_dbfs[off_bin] = -30.0;
        let taps = voice_channels(&[first, later], "2m", pb::DemodMode::Nfm, 146_000_000);
        assert_eq!(taps.len(), 1);
        assert_eq!(taps[0].freq_hz, 146_060_000);
    }

    fn ctx() -> ReplayContext {
        ReplayContext {
            receiver_id: "phx-corpus-01".into(),
            site_tag: "PHX".into(),
            lat: 52.258,
            lon: 3.918,
            trial_programs: TrialPrograms {
                rtl433: "/nonexistent/sparks-test-rtl_433".into(),
                dsd_fme: "/nonexistent/sparks-test-dsd-fme".into(),
            },
        }
    }

    fn entry(center: u64, file: &str) -> CaptureEntry {
        CaptureEntry {
            file: file.into(),
            center_freq_hz: center,
            sample_rate_hz: 2_400_000,
            gain_db: 29.7,
            captured_unix_ms: 1_796_706_230_345,
            band: None,
            approx_lat: None,
            approx_lon: None,
            target_freq_hz: None,
            description: String::new(),
        }
    }

    #[test]
    fn manifest_entries_parse_and_infer_bands() {
        let m: Manifest = serde_json::from_str(
            r#"{"captures":[
                {"file":"a.cu8","center_freq_hz":162475000,"sample_rate_hz":2400000,"gain_db":32.8,
                 "duration_secs":6,"captured_unix_ms":1,"approx_lat":33.4,"approx_lon":-112.0,
                 "antenna":"x","description":"NOAA"},
                {"file":"b.cu8","center_freq_hz":433920000,"sample_rate_hz":2400000},
                {"file":"c.cu8","center_freq_hz":146520000,"sample_rate_hz":2400000,"band":"ham_2m"},
                {"file":"d.cu8","center_freq_hz":98700000,"target_freq_hz":97900000,"sample_rate_hz":2400000}
            ]}"#,
        )
        .unwrap();
        let bands: Vec<_> = m.captures.iter().map(CaptureEntry::band).collect();
        assert_eq!(bands, ["noaa", "ism433", "2m", "fm"]);
        assert_eq!(m.captures[3].target_freq_hz, Some(97_900_000));
    }

    #[test]
    fn airband_recording_yields_psd_and_channelized_voice() {
        let rate = 2_400_000u32;
        let center = 119_800_000u64;
        let quiet = |seed| {
            VirtualIq::new(rate, seed)
                .noise_floor_dbfs(-55.0)
                .next_cu8(rate as usize)
        };
        let talk = |seed| {
            VirtualIq::new(rate, seed)
                .noise_floor_dbfs(-55.0)
                .am(-600_000.0, -25.0, 0.8, AudioSource::VoiceLike)
                .am(400_000.0, -28.0, 0.8, AudioSource::VoiceLike)
                .next_cu8(rate as usize)
        };
        let mut cu8 = quiet(1);
        cu8.extend(talk(2));
        cu8.extend(talk(3));
        cu8.extend(quiet(4));
        cu8.extend(quiet(5));
        let items = replay_capture(&entry(center, "air.cu8"), &cu8, &ctx());
        let psd = items
            .iter()
            .filter(|i| matches!(i, pb::telemetry_item::Item::PsdTile(_)))
            .count();
        assert_eq!(psd, 1);
        let clips: Vec<_> = items
            .iter()
            .filter_map(|i| match i {
                pb::telemetry_item::Item::VoiceClip(v) => Some(v),
                _ => None,
            })
            .collect();
        let mut freqs: Vec<u64> = clips.iter().map(|c| c.freq_hz).collect();
        freqs.sort_unstable();
        freqs.dedup();
        assert_eq!(freqs, [119_200_000, 120_200_000], "{clips:?}");
        assert!(clips.iter().all(|c| c.receiver_id == "phx-corpus-01"
            && c.band == "airband"
            && c.mode == pb::DemodMode::Am as i32
            && c.start_unix_ms >= 1_796_706_230_345 - 1_000
            && c.end_unix_ms > c.start_unix_ms));
    }

    #[test]
    fn adsb_recording_yields_positioned_frames() {
        let frames: Vec<[u8; 14]> = [
            "8D40621D58C386435CC412692AD6",
            "8D40621D58C382D690C8AC2863A7",
        ]
        .iter()
        .map(|h| parse_modes_hex(h).unwrap())
        .collect();
        let refs: Vec<&[u8; 14]> = frames.iter().collect();
        let cu8 = encode_modes_cu8(&refs, 2_400_000, 22.0);
        let items = replay_capture(&entry(1_090_000_000, "adsb.cu8"), &cu8, &ctx());
        let adsb: Vec<_> = items
            .iter()
            .filter_map(|i| match i {
                pb::telemetry_item::Item::AdsbFrame(a) => Some(a),
                _ => None,
            })
            .collect();
        assert!(!adsb.is_empty());
        assert!(adsb.iter().all(|a| a.icao_hex == "40621D" && a.lat != 0.0));
    }

    fn is_marked_replay(item: &pb::telemetry_item::Item) -> bool {
        use pb::telemetry_item::Item;
        match item {
            Item::PsdTile(t) => t.replay,
            Item::VoiceClip(v) => v.replay,
            Item::AdsbFrame(a) => a.replay,
            Item::DecodedPacket(p) => p.replay,
            Item::Gap(g) => g.replay,
            Item::RfHit(h) => h.replay,
        }
    }

    /// Replay may be given a live receiver's id, so every item it sends says it is replayed:
    /// spectrum tiles, voice clips and aircraft frames as much as hits and packets.
    #[test]
    fn every_replayed_item_is_marked_replay_under_a_live_receiver_id() {
        let live = ReplayContext {
            receiver_id: "phx-v4-01".into(),
            ..ctx()
        };
        let rate = 2_400_000u32;
        let mut air = VirtualIq::new(rate, 1)
            .noise_floor_dbfs(-55.0)
            .next_cu8(rate as usize);
        for seed in 2..4 {
            air.extend(
                VirtualIq::new(rate, seed)
                    .noise_floor_dbfs(-55.0)
                    .am(-600_000.0, -25.0, 0.8, AudioSource::VoiceLike)
                    .next_cu8(rate as usize),
            );
        }
        let frames: Vec<[u8; 14]> = [
            "8D40621D58C386435CC412692AD6",
            "8D40621D58C382D690C8AC2863A7",
        ]
        .iter()
        .map(|h| parse_modes_hex(h).unwrap())
        .collect();
        let refs: Vec<&[u8; 14]> = frames.iter().collect();
        let adsb = encode_modes_cu8(&refs, rate, 22.0);
        let mut items = replay_capture(&entry(119_800_000, "air.cu8"), &air, &live);
        items.extend(replay_capture(
            &entry(1_090_000_000, "adsb.cu8"),
            &adsb,
            &live,
        ));
        for kind in ["psd", "voice", "adsb", "rf_hit"] {
            assert!(
                items.iter().any(|i| super::kind(i) == kind),
                "the recordings yield {kind}"
            );
        }
        let unmarked: Vec<&str> = items
            .iter()
            .filter(|i| !is_marked_replay(i))
            .map(super::kind)
            .collect();
        assert!(unmarked.is_empty(), "unmarked replay items: {unmarked:?}");
    }

    #[test]
    fn tag_replay_packet_marks_json_objects_and_leaves_non_objects_untouched() {
        let tagged = tag_replay_packet(pb::DecodedPacketEvent {
            payload_json: r#"{"pi":"0x54A8","ps":"KJZZ"}"#.into(),
            ..Default::default()
        });
        let val: serde_json::Value = serde_json::from_str(&tagged.payload_json).unwrap();
        assert_eq!(val["source"], "corpus_replay");
        assert_eq!(val["ps"], "KJZZ");

        let non_obj = tag_replay_packet(pb::DecodedPacketEvent {
            payload_json: "raw".into(),
            ..Default::default()
        });
        assert_eq!(non_obj.payload_json, "raw");
    }

    fn rf_hits(items: &[pb::telemetry_item::Item]) -> Vec<&pb::RfHitEvent> {
        items
            .iter()
            .filter_map(|i| match i {
                pb::telemetry_item::Item::RfHit(h) => Some(h),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn a_burst_across_a_tile_boundary_is_one_hit() {
        let rate = 960_000u32;
        let center = 162_475_000u64;
        let quiet = |seed, secs: f64| {
            VirtualIq::new(rate, seed)
                .noise_floor_dbfs(-50.0)
                .next_cu8((f64::from(rate) * secs) as usize)
        };
        let mut cu8 = quiet(1, 4.9);
        cu8.extend(
            VirtualIq::new(rate, 2)
                .noise_floor_dbfs(-50.0)
                .tone(244_500.0, -28.0)
                .next_cu8((f64::from(rate) * 0.2) as usize),
        );
        cu8.extend(quiet(3, 1.9));
        let mut e = entry(center, "boundary.cu8");
        e.sample_rate_hz = rate;
        let items = replay_capture(&e, &cu8, &ctx());
        let hits: Vec<_> = rf_hits(&items)
            .into_iter()
            .filter(|h| h.freq_hz.abs_diff(center + 244_500) <= 2_000)
            .collect();
        assert_eq!(hits.len(), 1, "{hits:?}");
        let start = hits[0].ts_unix_ms - e.captured_unix_ms;
        assert!((start - 4_900).abs() <= 60, "starts at {start} ms");
        assert!(hits[0].duration_ms.abs_diff(200) <= 60, "{hits:?}");
    }

    #[test]
    fn a_transmission_filling_a_whole_tile_is_one_hit() {
        let rate = 960_000u32;
        let center = 162_475_000u64;
        let quiet = |seed, secs: f64| {
            VirtualIq::new(rate, seed)
                .noise_floor_dbfs(-50.0)
                .next_cu8((f64::from(rate) * secs) as usize)
        };
        let mut cu8 = quiet(1, 4.9);
        cu8.extend(
            VirtualIq::new(rate, 2)
                .noise_floor_dbfs(-50.0)
                .tone(244_500.0, -28.0)
                .next_cu8((f64::from(rate) * 5.2) as usize),
        );
        cu8.extend(quiet(3, 1.9));
        let mut e = entry(center, "keyed.cu8");
        e.sample_rate_hz = rate;
        let items = replay_capture(&e, &cu8, &ctx());
        let hits: Vec<_> = rf_hits(&items)
            .into_iter()
            .filter(|h| h.freq_hz.abs_diff(center + 244_500) <= 2_000)
            .collect();
        assert_eq!(hits.len(), 1, "{hits:?}");
        let start = hits[0].ts_unix_ms - e.captured_unix_ms;
        assert!((start - 4_900).abs() <= 60, "starts at {start} ms");
        assert!(hits[0].duration_ms.abs_diff(5_200) <= 60, "{hits:?}");
        assert!(!hits[0].is_burst, "a 5.2 s transmission is not a burst");
    }

    /// Replay runs the trial a live node runs on each burst: an OOK burst outside the ISM ranges
    /// gets a one-shot rtl_433 on its own channel, and the packet names the burst.
    #[test]
    fn replay_runs_the_live_trial_decode_on_each_burst() {
        let dir = std::env::temp_dir().join(format!(
            "sparks-replay-trial-{}-{}",
            std::process::id(),
            sparks_proto::new_uuid_v7().simple()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let script = dir.join("rtl_433");
        std::fs::write(
            &script,
            "#!/bin/sh\necho \"$@\" > \"$(dirname \"$0\")/args\"\ncat > /dev/null\necho '{\"model\":\"Generic-Remote\",\"id\":23100,\"cmd\":129,\"freq\":345.01,\"time\":\"@0.160000s\"}'\n",
        )
        .unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();

        let (center, burst) = (344_750_000u64, 345_000_000u64);
        let cu8 = crate::hardware::trial_tests::ev1527_cu8(
            (burst - center) as f64,
            0x5A_3C81,
            6,
            1_000.0,
            5_200.0,
        );
        let replay = ReplayContext {
            trial_programs: TrialPrograms {
                rtl433: script.to_str().unwrap().into(),
                dsd_fme: "/nonexistent/sparks-test-dsd-fme".into(),
            },
            ..ctx()
        };
        let items = replay_capture(&entry(center, "remote.cu8"), &cu8, &replay);
        let hit = rf_hits(&items)
            .into_iter()
            .find(|h| h.freq_hz.abs_diff(burst) <= 5_000)
            .cloned()
            .unwrap_or_else(|| panic!("the burst is a hit: {items:?}"));
        let packets: Vec<_> = items
            .iter()
            .filter_map(|i| match i {
                pb::telemetry_item::Item::DecodedPacket(p) => Some(p),
                _ => None,
            })
            .collect();
        assert_eq!(packets.len(), 1, "{packets:?}");
        let packet = packets[0];
        assert_eq!(packet.decoder, "rtl_433");
        assert_eq!(
            (packet.freq_hz, packet.bw_hz, packet.ts_unix_ms),
            (hit.freq_hz, hit.bw_hz, hit.ts_unix_ms)
        );
        assert!(packet.payload_json.contains("corpus_replay"), "{packet:?}");
        assert!(packet.replay, "{packet:?}");
        let args = std::fs::read_to_string(dir.join("args")).unwrap();
        assert_eq!(
            args.trim(),
            format!("-r cs16:- -s 250000 -f {} -F json -M level", hit.freq_hz)
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn replay_emits_rf_hits_with_wall_times_and_modulation_hints() {
        let rate = 2_400_000u32;
        let center = 162_475_000u64;
        let station = || {
            VirtualIq::new(rate, 9).noise_floor_dbfs(-50.0).nfm(
                75_000.0,
                -25.0,
                4_000.0,
                AudioSource::VoiceLike,
            )
        };
        let mut quiet = station();
        let mut loud = station().tone(244_500.0, -28.0);
        let mut cu8 = Vec::new();
        for _ in 0..6 {
            cu8.extend(quiet.next_cu8(rate as usize * 6 / 10));
            cu8.extend(loud.next_cu8(rate as usize / 10));
            cu8.extend(quiet.next_cu8(rate as usize * 3 / 10));
        }
        let e = entry(center, "noaa.cu8");
        let archive = ReplayContext {
            receiver_id: "phx-archive-01".into(),
            ..ctx()
        };
        let items = replay_capture(&e, &cu8, &archive);
        let hits = rf_hits(&items);
        assert!(hits.iter().all(|h| !h.modulation_hint.is_empty()
            && h.receiver_id == "phx-archive-01"
            && h.site_tag == "PHX"
            && h.replay));

        let mut bursts: Vec<i64> = hits
            .iter()
            .filter(|h| h.is_burst && h.freq_hz.abs_diff(center + 244_500) <= 2_000)
            .map(|h| h.ts_unix_ms - e.captured_unix_ms)
            .collect();
        bursts.sort_unstable();
        assert_eq!(bursts.len(), 6, "{hits:?}");
        for (k, offset) in bursts.iter().enumerate() {
            let expected = k as i64 * 1_000 + 600;
            assert!((offset - expected).abs() <= 40, "burst {k} at {offset} ms");
        }

        let station_hits: Vec<_> = hits
            .iter()
            .filter(|h| h.freq_hz.abs_diff(center + 75_000) <= 5_000)
            .collect();
        assert_eq!(
            station_hits.len(),
            1,
            "a station on through both tiles is one steady hit: {station_hits:?}"
        );
        assert!(
            station_hits
                .iter()
                .all(|h| !h.is_burst && h.modulation_hint == "FM" && h.duration_ms >= 5_900)
        );
    }
}
