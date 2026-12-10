use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Context;
use sparks_dsp::{AudioSource, VirtualIq, compute_psd_tile};
use sparks_proto::pb::{self, DemodMode};
use tokio::sync::OnceCell;
use tokio::time::{MissedTickBehavior, interval};
use tracing::{info, warn};

use crate::control::{
    ControlPlane, ReceiverIdentity, ReceiverProfile, ReceiverState, SUPPORTED_SAMPLE_RATE_HZ,
    Tuning, normalize_band,
};
use crate::uplink::Uplink;
use crate::util::{event_id, lock, now_unix_ms};
use crate::virtual_node::{
    AIRBAND, CLIP_SECS, HAM_2M, NOAA, NOISE_FLOOR_DBFS, SCRIPTS, Station, SynthClip, fleet,
    synthesize_clip, unit_hash,
};

pub const STUB_PSD_EVERY: u64 = 5;
pub const STUB_ADSB_EVERY: u64 = 2;
pub const STUB_VOICE_EVERY: u64 = 30;
pub const STUB_HOLD_EVERY: u64 = 20;
pub const STUB_HOLD_TICKS: u64 = 6;
const STUB_PSD_IQ_SAMPLES: usize = 600_000;
const STUB_HALF_SPAN_HZ: u64 = 1_100_000;
const FLOATER_CENTER_HZ: u64 = 119_800_000;
const ADSB_CENTER_HZ: u64 = 1_090_000_000;
const FM_STATIONS: [(u64, f32); 3] = [
    (98_700_000, -30.0),
    (99_900_000, -38.0),
    (97_900_000, -42.0),
];

pub const PROFILE_STUB_FLOATER: ReceiverProfile = ReceiverProfile {
    tuner_model: "virtual",
    freq_range_hz: (24_000_000, 1_766_000_000),
    antenna_desc: "Virtual stub · Wideband Discone",
    bands: &["airband", "2m", "noaa", "fm", "ism433"],
    filters: &[],
    bias_t_allowed: false,
    gains_db: &[
        ("airband", 29.7),
        ("2m", 32.8),
        ("noaa", 29.7),
        ("fm", 19.7),
        ("ism433", 32.8),
    ],
    band_merits: &[("airband", 2.5), ("2m", 1.0), ("noaa", 1.0)],
};

pub const PROFILE_STUB_ADSB: ReceiverProfile = ReceiverProfile {
    tuner_model: "virtual",
    freq_range_hz: (24_000_000, 1_766_000_000),
    antenna_desc: "Virtual stub · 1090 MHz Collinear",
    bands: &["adsb"],
    filters: &[],
    bias_t_allowed: false,
    gains_db: &[("adsb", 42.1)],
    band_merits: &[("adsb", 8.0)],
};

pub fn stub_id(site_tag: &str, n: usize) -> String {
    format!("{}-sim-{n:02}", site_tag.to_lowercase())
}

/// Stub #2 is a dedicated ADS-B receiver; every other stub is a VHF floater.
pub fn stub_receivers(
    count: usize,
    node_id: &str,
    site_tag: &str,
    lat: f64,
    lon: f64,
) -> Vec<ReceiverState> {
    (1..=count)
        .map(|n| {
            let (profile, center, gain, band) = if n == 2 {
                (PROFILE_STUB_ADSB, ADSB_CENTER_HZ, 42.1, "adsb")
            } else {
                (PROFILE_STUB_FLOATER, FLOATER_CENTER_HZ, 29.7, "airband")
            };
            let receiver_id = stub_id(site_tag, n);
            let caps = profile.capabilities(&ReceiverIdentity {
                serial: format!("SIM-{n:02}"),
                receiver_id,
                node_id: node_id.into(),
                site_tag: site_tag.into(),
                lat,
                lon,
                is_virtual: true,
            });
            ReceiverState::new(
                caps,
                Tuning {
                    center_freq_hz: center,
                    sample_rate_hz: SUPPORTED_SAMPLE_RATE_HZ,
                    gain_db: gain,
                },
                band,
            )
        })
        .collect()
}

#[derive(Debug, Clone, PartialEq)]
pub enum StubAction {
    Psd,
    Adsb,
    Voice(usize),
    Hold { hold_id: String, active: bool },
}

pub(crate) fn matching_tap(state: &ReceiverState, station: Station) -> Option<&pb::TapSpec> {
    state
        .allocation
        .as_ref()?
        .taps
        .iter()
        .filter(|tap| tap.mode() == station.mode)
        .filter(|tap| {
            if tap.dynamic_energy {
                (tap.subband_start_hz..=tap.subband_end_hz).contains(&station.freq_hz)
            } else {
                tap.freq_hz == station.freq_hz
            }
        })
        .min_by_key(|tap| (tap.dynamic_energy, tap.freq_hz.abs_diff(station.freq_hz)))
}

fn in_window(state: &ReceiverState, freq_hz: u64) -> bool {
    freq_hz.abs_diff(state.tuning.center_freq_hz) <= STUB_HALF_SPAN_HZ
}

/// Decides what a stub emits on each one-second tick, from the plane's view of the stub.
#[derive(Debug, Default)]
pub struct StubBrain {
    synthetic_hold: Option<(String, u64)>,
    next_voice: usize,
}

impl StubBrain {
    pub fn step(&mut self, tick: u64, state: &ReceiverState) -> Vec<StubAction> {
        let band = normalize_band(&state.band);
        let mut out = Vec::new();
        if tick == 1 || tick.is_multiple_of(STUB_PSD_EVERY) {
            out.push(StubAction::Psd);
        }
        if band == "adsb" && tick.is_multiple_of(STUB_ADSB_EVERY) {
            out.push(StubAction::Adsb);
        }
        if band == "airband" && tick % STUB_VOICE_EVERY == STUB_VOICE_EVERY / 2 {
            let airband: Vec<usize> = SCRIPTS
                .iter()
                .enumerate()
                .filter(|(_, s)| {
                    s.band == "airband"
                        && in_window(state, s.station.freq_hz)
                        && (state.allocation.is_none() || matching_tap(state, s.station).is_some())
                })
                .map(|(i, _)| i)
                .collect();
            if !airband.is_empty() {
                out.push(StubAction::Voice(airband[self.next_voice % airband.len()]));
                self.next_voice += 1;
            }
        }

        let wants_hold = state.allocation.is_some()
            && (state.hold_id.is_empty()
                || self
                    .synthetic_hold
                    .as_ref()
                    .is_some_and(|(id, _)| id == &state.hold_id))
            && matches!(band.as_str(), "airband" | "2m");
        match self.synthetic_hold.take() {
            Some((hold_id, opened)) if !wants_hold || tick - opened >= STUB_HOLD_TICKS => {
                out.push(StubAction::Hold {
                    hold_id,
                    active: false,
                });
            }
            Some(open) => self.synthetic_hold = Some(open),
            None if wants_hold && tick.is_multiple_of(STUB_HOLD_EVERY) => {
                let hold_id = format!("sim-hold-{}-{tick}", state.caps.receiver_id);
                self.synthetic_hold = Some((hold_id.clone(), tick));
                out.push(StubAction::Hold {
                    hold_id,
                    active: true,
                });
            }
            None => {}
        }
        out
    }
}

fn stations_near(state: &ReceiverState) -> Vec<(Station, f64)> {
    let mut out: Vec<(Station, f64)> = AIRBAND
        .iter()
        .chain(HAM_2M.iter())
        .chain(NOAA.iter())
        .filter(|s| in_window(state, s.freq_hz))
        .map(|s| (*s, 3_000.0))
        .collect();
    out.extend(
        FM_STATIONS
            .iter()
            .filter(|(f, _)| in_window(state, *f))
            .map(|&(freq_hz, level_dbfs)| {
                (
                    Station {
                        freq_hz,
                        mode: DemodMode::Nfm,
                        level_dbfs,
                    },
                    60_000.0,
                )
            }),
    );
    out
}

/// A PSD tile of whatever window the stub is tuned to, with the synthetic stations it holds.
pub fn stub_psd_tile(state: &ReceiverState, seed: u64) -> (pb::PsdTile, f32) {
    let center = state.tuning.center_freq_hz;
    let rate = state.tuning.sample_rate_hz.max(SUPPORTED_SAMPLE_RATE_HZ);
    let mut iq = VirtualIq::new(rate, seed).noise_floor_dbfs(NOISE_FLOOR_DBFS);
    for (station, deviation) in stations_near(state) {
        let offset = station.freq_hz as f64 - center as f64;
        let tone = AudioSource::Tone { freq_hz: 1_000.0 };
        iq = match station.mode {
            DemodMode::Am => iq.am(offset, station.level_dbfs, 0.5, tone),
            _ => iq.nfm(offset, station.level_dbfs, deviation, tone),
        };
    }
    let cu8 = iq.next_cu8(STUB_PSD_IQ_SAMPLES);
    let summary = compute_psd_tile(&cu8, rate, center, state.tuning.gain_db);
    let mut tile = summary.tile;
    tile.event_id = event_id();
    tile.ts_unix_ms = now_unix_ms();
    tile.receiver_id = state.caps.receiver_id.clone();
    tile.site_tag = state.caps.site_tag.clone();
    tile.band = normalize_band(&state.band);
    (tile, summary.noise_floor_dbfs)
}

fn hold_change(state: &ReceiverState, hold_id: &str, active: bool) -> pb::HoldStateChange {
    pb::HoldStateChange {
        receiver_id: state.caps.receiver_id.clone(),
        receiver_generation: state.generation,
        hold_id: hold_id.to_string(),
        active,
        center_freq_hz: state.tuning.center_freq_hz,
        watch_id: state
            .allocation
            .as_ref()
            .and_then(|a| a.taps.first())
            .map(|t| t.watch_id.clone())
            .unwrap_or_default(),
        timestamp_unix_ms: now_unix_ms(),
    }
}

/// One virtual receiver living in the hardware node's pool.
pub struct Stub {
    receiver_id: String,
    brain: Mutex<StubBrain>,
    clips: OnceCell<Arc<Vec<SynthClip>>>,
}

impl Stub {
    pub fn new(receiver_id: impl Into<String>) -> Arc<Self> {
        Arc::new(Self {
            receiver_id: receiver_id.into(),
            brain: Mutex::new(StubBrain::default()),
            clips: OnceCell::new(),
        })
    }

    pub fn receiver_id(&self) -> &str {
        &self.receiver_id
    }

    async fn clip(&self, index: usize) -> anyhow::Result<SynthClip> {
        let clips = self
            .clips
            .get_or_try_init(|| async {
                tokio::task::spawn_blocking(|| {
                    SCRIPTS
                        .iter()
                        .enumerate()
                        .map(|(i, s)| synthesize_clip(i, *s))
                        .collect::<anyhow::Result<Vec<_>>>()
                        .map(Arc::new)
                })
                .await
                .context("clip synthesis panicked")?
            })
            .await?;
        clips.get(index).cloned().context("no such clip")
    }

    fn voice_event(&self, state: &ReceiverState, clip: &SynthClip) -> pb::VoiceClipEvent {
        let now = now_unix_ms();
        let script = &clip.script;
        pb::VoiceClipEvent {
            event_id: event_id(),
            start_unix_ms: now - (CLIP_SECS * 1000.0) as i64,
            end_unix_ms: now,
            receiver_id: self.receiver_id.clone(),
            site_tag: state.caps.site_tag.clone(),
            watch_id: matching_tap(state, script.station)
                .map(|tap| tap.watch_id.clone())
                .unwrap_or_default(),
            band: normalize_band(&state.band),
            freq_hz: script.station.freq_hz,
            bw_hz: 25_000,
            mode: script.station.mode as i32,
            snr_db: script.snr_db,
            gain_db: state.tuning.gain_db,
            adc_clip_pct: 0.0,
            audio_format: "wav".into(),
            audio_bytes: clip.wav.clone(),
            label: format!("{} (sim)", script.label),
            precomputed_transcript: script.transcript.into(),
            reflex_bundle_id: String::new(),
            ctcss_hz: clip.ctcss.map(|c| c.hz),
            ctcss_confidence: clip.ctcss.map(|c| c.confidence),
            ..Default::default()
        }
    }

    pub async fn produce(self: Arc<Self>, plane: Arc<Mutex<ControlPlane>>, uplink: Uplink) {
        info!(receiver_id = self.receiver_id, "virtual stub producing");
        let mut ticker = interval(Duration::from_secs(1));
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut tick = 0u64;
        loop {
            ticker.tick().await;
            if !uplink.is_connected() {
                continue;
            }
            tick += 1;
            let state = {
                let mut plane = lock(&plane);
                let Some(rx) = plane.receiver_mut(&self.receiver_id) else {
                    return;
                };
                rx.settled = true;
                rx.tune_epoch_id = rx.generation;
                rx.clone()
            };
            let actions = lock(&self.brain).step(tick, &state);
            for action in actions {
                self.act(action, tick, &state, &plane, &uplink).await;
            }
        }
    }

    async fn act(
        &self,
        action: StubAction,
        tick: u64,
        state: &ReceiverState,
        plane: &Mutex<ControlPlane>,
        uplink: &Uplink,
    ) {
        match action {
            StubAction::Psd => {
                let snapshot = state.clone();
                let seed = tick.wrapping_mul(131) ^ unit_hash(state.generation).to_bits();
                match tokio::task::spawn_blocking(move || stub_psd_tile(&snapshot, seed)).await {
                    Ok((tile, floor)) => {
                        if let Some(rx) = lock(plane).receiver_mut(&self.receiver_id) {
                            rx.noise_floor_dbfs = floor;
                        }
                        uplink.emit(pb::telemetry_item::Item::PsdTile(tile));
                    }
                    Err(error) => warn!("stub psd synthesis failed: {error}"),
                }
            }
            StubAction::Adsb => {
                for aircraft in fleet(tick) {
                    uplink.emit(pb::telemetry_item::Item::AdsbFrame(pb::AdsbFrameEvent {
                        event_id: event_id(),
                        ts_unix_ms: now_unix_ms(),
                        receiver_id: self.receiver_id.clone(),
                        site_tag: state.caps.site_tag.clone(),
                        icao_hex: aircraft.icao_hex.into(),
                        callsign: aircraft.callsign.into(),
                        lat: aircraft.lat,
                        lon: aircraft.lon,
                        alt_baro_ft: Some(aircraft.alt_baro_ft),
                        track_deg: Some(aircraft.track_deg),
                        gs_kt: Some(aircraft.gs_kt),
                        squawk: aircraft.squawk.into(),
                        on_ground: false,
                        snr_db: Some(14.0 + (unit_hash(tick ^ 0x51) * 8.0) as f32),
                        replay: false,
                    }));
                }
            }
            StubAction::Voice(index) => match self.clip(index).await {
                Ok(clip) => uplink.emit(pb::telemetry_item::Item::VoiceClip(
                    self.voice_event(state, &clip),
                )),
                Err(error) => warn!("stub voice clip failed: {error:#}"),
            },
            StubAction::Hold { hold_id, active } => {
                let mut plane = lock(plane);
                if let Some(rx) = plane.receiver_mut(&self.receiver_id)
                    && rx.generation == state.generation
                {
                    if active && rx.hold_id.is_empty() {
                        rx.hold_id.clone_from(&hold_id);
                    } else if !active && rx.hold_id == hold_id {
                        rx.hold_id.clear();
                    } else {
                        return;
                    }
                    uplink.send_event(pb::node_event::Payload::HoldChange(hold_change(
                        rx, &hold_id, active,
                    )));
                    uplink.send_event(pb::node_event::Payload::Status(rx.status()));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn floater() -> ReceiverState {
        stub_receivers(2, "n", "PHX", 33.4484, -112.074).remove(0)
    }

    #[test]
    fn stubs_get_floater_and_adsb_profiles() {
        let rx = stub_receivers(3, "node", "PHX", 33.4484, -112.074);
        let ids: Vec<_> = rx.iter().map(|r| r.caps.receiver_id.as_str()).collect();
        assert_eq!(ids, ["phx-sim-01", "phx-sim-02", "phx-sim-03"]);
        assert!(rx.iter().all(|r| r.caps.is_virtual));
        assert_eq!(
            rx[0].caps.supported_bands,
            ["airband", "2m", "noaa", "fm", "ism433"]
        );
        assert_eq!(rx[0].caps.antenna_desc, "Virtual stub · Wideband Discone");
        assert_eq!(rx[0].caps.antenna_band_gain_db["airband"], 2.5);
        assert_eq!(rx[1].caps.supported_bands, ["adsb"]);
        assert_eq!(rx[1].caps.antenna_desc, "Virtual stub · 1090 MHz Collinear");
        assert_eq!(rx[1].caps.antenna_band_gain_db["adsb"], 8.0);
        assert_eq!(rx[1].tuning.center_freq_hz, 1_090_000_000);
        assert_eq!(rx[2].caps.antenna_desc, rx[0].caps.antenna_desc);
    }

    #[test]
    fn brain_emits_psd_voice_and_adsb_by_band() {
        let mut brain = StubBrain::default();
        let rx = floater();
        let all: Vec<StubAction> = (1..=60).flat_map(|t| brain.step(t, &rx)).collect();
        assert!(all.iter().filter(|a| **a == StubAction::Psd).count() >= 12);
        let voices: Vec<_> = all
            .iter()
            .filter_map(|a| match a {
                StubAction::Voice(i) => Some(*i),
                _ => None,
            })
            .collect();
        assert_eq!(voices.len(), 2);
        assert!(voices.iter().all(|&i| SCRIPTS[i].band == "airband"));
        assert!(
            !all.iter()
                .any(|a| matches!(a, StubAction::Adsb | StubAction::Hold { .. }))
        );

        let adsb = stub_receivers(2, "n", "PHX", 0.0, 0.0).remove(1);
        let mut brain = StubBrain::default();
        let adsb_ticks = (1..=10)
            .filter(|&t| brain.step(t, &adsb).contains(&StubAction::Adsb))
            .count();
        assert_eq!(adsb_ticks, 5);
    }

    #[tokio::test]
    async fn stub_uses_matching_watch_and_publishes_consistent_hold_status() {
        let mut rx = floater();
        let script = SCRIPTS[0];
        rx.allocation = Some(pb::AllocationSpec {
            taps: vec![
                pb::TapSpec {
                    watch_id: "other".into(),
                    freq_hz: script.station.freq_hz + 50_000,
                    mode: script.station.mode as i32,
                    ..Default::default()
                },
                pb::TapSpec {
                    watch_id: "target".into(),
                    freq_hz: script.station.freq_hz,
                    mode: script.station.mode as i32,
                    ..Default::default()
                },
            ],
            ..Default::default()
        });
        let stub = Stub::new(rx.caps.receiver_id.clone());
        let clip = SynthClip {
            script,
            wav: vec![],
            ctcss: Some(sparks_dsp::CtcssDetection {
                hz: 162.2,
                confidence: 0.9,
            }),
        };
        let event = stub.voice_event(&rx, &clip);
        assert_eq!(
            (event.ctcss_hz, event.ctcss_confidence),
            (Some(162.2), Some(0.9))
        );
        assert_eq!(stub.voice_event(&rx, &clip).watch_id, "target");
        let plane = Mutex::new(ControlPlane::new("n", "site", vec![rx.clone()]));
        let up = Uplink::new();
        let (tx, mut events) = tokio::sync::mpsc::channel(8);
        up.attach(tx);
        for active in [true, false] {
            stub.act(
                StubAction::Hold {
                    hold_id: "h".into(),
                    active,
                },
                20,
                &rx,
                &plane,
                &up,
            )
            .await;
            assert!(
                matches!(events.recv().await.unwrap().payload,Some(pb::node_event::Payload::HoldChange(h)) if h.active==active)
            );
            assert!(
                matches!(events.recv().await.unwrap().payload,Some(pb::node_event::Payload::Status(st)) if st.hold_id == if active {"h"} else {""})
            );
        }
    }

    #[test]
    fn assigned_2m_stub_cycles_synthetic_holds_unless_core_holds() {
        let mut rx = floater();
        rx.band = "ham_2m".into();
        rx.allocation = Some(pb::AllocationSpec {
            allocation_id: "a".into(),
            ..Default::default()
        });
        let mut brain = StubBrain::default();
        let holds: Vec<(u64, bool)> = (1..=45)
            .flat_map(|t| {
                brain.step(t, &rx).into_iter().filter_map(move |a| match a {
                    StubAction::Hold { active, .. } => Some((t, active)),
                    _ => None,
                })
            })
            .collect();
        assert_eq!(holds, [(20, true), (26, false), (40, true)]);

        rx.hold_id = "core-hold".into();
        assert_eq!(
            brain.step(46, &rx),
            [StubAction::Hold {
                hold_id: "sim-hold-phx-sim-01-40".into(),
                active: false
            }],
            "a core hold closes the synthetic one"
        );
        assert!(
            (47..=80)
                .flat_map(|t| brain.step(t, &rx))
                .all(|a| !matches!(a, StubAction::Hold { .. }))
        );
    }

    #[test]
    fn psd_tile_follows_the_tuned_window() {
        let mut rx = floater();
        let (tile, floor) = stub_psd_tile(&rx, 1);
        assert_eq!(tile.receiver_id, "phx-sim-01");
        assert_eq!(tile.center_freq_hz, 119_800_000);
        assert_eq!(tile.p50_db_x10.len(), sparks_dsp::PSD_TILE_BINS);
        assert!(floor < -40.0);

        rx.tuning.center_freq_hz = 146_700_000;
        rx.band = "2m".into();
        let (tile, _) = stub_psd_tile(&rx, 2);
        assert_eq!(
            (tile.center_freq_hz, tile.band.as_str()),
            (146_700_000, "2m")
        );
        let peak = *tile.max_db_x10.iter().max().unwrap();
        let mut sorted = tile.p50_db_x10.clone();
        sorted.sort_unstable();
        assert!(peak > sorted[sorted.len() / 4] + 100, "2m carriers visible");
    }
}
