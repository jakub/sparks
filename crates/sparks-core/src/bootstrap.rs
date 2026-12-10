use chrono::Utc;
use serde_json::json;

use crate::scheduler::{
    ContentionPolicy, Priority, TapMode, Target, Watch, WatchKind, WatchSpec, WatchStatus,
};
use crate::state::{AppState, watch_to_record};
use crate::storage::{
    DirectoryChannelInput, DirectoryProfileInput, TriggerRecord, default_trigger_sources,
};

#[derive(Debug, Default, Clone)]
pub struct BootstrapReport {
    pub profiles_seeded: usize,
    pub triggers_seeded: usize,
    pub watches_seeded: usize,
}

/// KPHX Sky Harbor airport reference point.
pub const KPHX_SKY_HARBOR: (f64, f64) = (33.4343, -112.0116);
/// South Mountain communications site (NOAA KEC94, W7ARA, Phoenix FM broadcast towers).
pub const SOUTH_MOUNTAIN: (f64, f64) = (33.3336, -112.0628);

fn phoenix_directory_profiles() -> Vec<DirectoryProfileInput> {
    vec![
        DirectoryProfileInput {
            name: "airband:kphx".into(),
            site_tag: Some("PHX".into()),
            description: "Phoenix Sky Harbor International (KPHX) VHF AM tower & approach".into(),
            channels: vec![
                DirectoryChannelInput {
                    freq_hz: 118_700_000,
                    bw_hz: 25_000,
                    mode: "am".into(),
                    label: "KPHX Tower South".into(),
                    source_uri: Some("faa:kphx".into()),
                    lat: Some(KPHX_SKY_HARBOR.0),
                    lon: Some(KPHX_SKY_HARBOR.1),
                    ..Default::default()
                },
                DirectoryChannelInput {
                    freq_hz: 119_200_000,
                    bw_hz: 25_000,
                    mode: "am".into(),
                    label: "Phoenix Approach".into(),
                    source_uri: Some("faa:kphx".into()),
                    lat: Some(KPHX_SKY_HARBOR.0),
                    lon: Some(KPHX_SKY_HARBOR.1),
                    ..Default::default()
                },
                DirectoryChannelInput {
                    freq_hz: 120_900_000,
                    bw_hz: 25_000,
                    mode: "am".into(),
                    label: "KPHX Tower North".into(),
                    source_uri: Some("faa:kphx".into()),
                    lat: Some(KPHX_SKY_HARBOR.0),
                    lon: Some(KPHX_SKY_HARBOR.1),
                    ..Default::default()
                },
            ],
        },
        DirectoryProfileInput {
            name: "noaa:phx".into(),
            site_tag: Some("PHX".into()),
            description: "NOAA Weather Radio KEC94 Phoenix (South Mountain)".into(),
            channels: vec![DirectoryChannelInput {
                freq_hz: 162_550_000,
                bw_hz: 25_000,
                mode: "nfm".into(),
                label: "NOAA WX KEC94".into(),
                source_uri: Some("noaa:kec94".into()),
                lat: Some(SOUTH_MOUNTAIN.0),
                lon: Some(SOUTH_MOUNTAIN.1),
                ..Default::default()
            }],
        },
        DirectoryProfileInput {
            name: "ham:phx_2m".into(),
            site_tag: Some("PHX".into()),
            description: "Phoenix metro 2-meter FM simplex calling, W7ARA repeater and APRS".into(),
            channels: vec![
                DirectoryChannelInput {
                    freq_hz: sparks_proto::APRS_NA_FREQ_HZ as i64,
                    bw_hz: 25_000,
                    mode: "aprs".into(),
                    label: "APRS 144.390 (North America)".into(),
                    source_uri: Some("aprs:na".into()),
                    lat: None,
                    lon: None,
                    ..Default::default()
                },
                DirectoryChannelInput {
                    freq_hz: 146_520_000,
                    bw_hz: 25_000,
                    mode: "nfm".into(),
                    label: "2m National Calling".into(),
                    source_uri: Some("arrl:2m".into()),
                    lat: None,
                    lon: None,
                    ..Default::default()
                },
                DirectoryChannelInput {
                    freq_hz: 146_940_000,
                    bw_hz: 25_000,
                    mode: "nfm".into(),
                    label: "W7ARA Repeater".into(),
                    source_uri: Some("repeaterbook:phx".into()),
                    lat: Some(SOUTH_MOUNTAIN.0),
                    lon: Some(SOUTH_MOUNTAIN.1),
                    offset_hz: Some(-600_000),
                    tone_mode: Some("tone".into()),
                    tx_ctcss_hz: Some(162.2),
                    callsign: Some("W7ARA".into()),
                    sponsor: Some("Arizona Repeater Association".into()),
                    ..Default::default()
                },
            ],
        },
        DirectoryProfileInput {
            name: "fm:phx".into(),
            site_tag: Some("PHX".into()),
            description: "Phoenix broadcast FM stations monitored for RDS telemetry".into(),
            channels: vec![
                DirectoryChannelInput {
                    freq_hz: 97_900_000,
                    bw_hz: 200_000,
                    mode: "wfm_mpx".into(),
                    label: "KUPD 97.9 FM RDS".into(),
                    source_uri: Some("fcc:phx-fm".into()),
                    lat: Some(SOUTH_MOUNTAIN.0),
                    lon: Some(SOUTH_MOUNTAIN.1),
                    ..Default::default()
                },
                DirectoryChannelInput {
                    freq_hz: 98_700_000,
                    bw_hz: 200_000,
                    mode: "wfm_mpx".into(),
                    label: "KMVP 98.7 FM".into(),
                    source_uri: Some("fcc:phx-fm".into()),
                    lat: Some(SOUTH_MOUNTAIN.0),
                    lon: Some(SOUTH_MOUNTAIN.1),
                    ..Default::default()
                },
            ],
        },
        DirectoryProfileInput {
            name: "ism:433".into(),
            site_tag: Some("PHX".into()),
            description: "433.92 MHz ISM telemetry band (weather stations, TPMS, sensors)".into(),
            channels: vec![DirectoryChannelInput {
                freq_hz: 433_920_000,
                bw_hz: 250_000,
                mode: "raw_iq".into(),
                label: "ISM 433.92 MHz".into(),
                source_uri: Some("ism:433".into()),
                lat: None,
                lon: None,
                ..Default::default()
            }],
        },
        DirectoryProfileInput {
            name: "adsb:phx".into(),
            site_tag: Some("PHX".into()),
            description: "1090 MHz Mode-S Extended Squitter ADS-B aviation tracks".into(),
            channels: vec![DirectoryChannelInput {
                freq_hz: 1_090_000_000,
                bw_hz: 2_000_000,
                mode: "raw_adsb".into(),
                label: "1090 MHz ADS-B".into(),
                source_uri: Some("icao:adsb".into()),
                lat: None,
                lon: None,
                ..Default::default()
            }],
        },
    ]
}

fn phoenix_default_watches() -> Vec<Watch> {
    let now = Utc::now();
    vec![
        Watch {
            id: sparks_proto::new_uuid_v7(),
            name: "adsb:phx".into(),
            priority: Priority::P3,
            status: WatchStatus::Active,
            spec: WatchSpec {
                kind: WatchKind::Pinned,
                band: Some("adsb".into()),
                profile: Some("adsb:phx".into()),
                site_tag: Some("PHX".into()),
                targets: vec![Target {
                    label: "1090 MHz ADS-B".into(),
                    freq_hz: 1_090_000_000,
                    bw_hz: 2_000_000,
                    mode: TapMode::RawAdsb,
                    dynamic_energy: false,
                }],
                on_contention: ContentionPolicy::Hop,
            },
            created_at: now,
        },
        Watch {
            id: sparks_proto::new_uuid_v7(),
            name: "airband:kphx".into(),
            priority: Priority::P3,
            status: WatchStatus::Active,
            spec: WatchSpec {
                kind: WatchKind::Profile,
                band: Some("airband".into()),
                profile: Some("airband:kphx".into()),
                site_tag: Some("PHX".into()),
                targets: vec![
                    Target {
                        label: "KPHX Tower South".into(),
                        freq_hz: 118_700_000,
                        bw_hz: 25_000,
                        mode: TapMode::Am,
                        dynamic_energy: false,
                    },
                    Target {
                        label: "Phoenix Approach".into(),
                        freq_hz: 119_200_000,
                        bw_hz: 25_000,
                        mode: TapMode::Am,
                        dynamic_energy: false,
                    },
                ],
                on_contention: ContentionPolicy::Hop,
            },
            created_at: now,
        },
        Watch {
            id: sparks_proto::new_uuid_v7(),
            name: "phx:live-patrol".into(),
            priority: Priority::P2,
            status: WatchStatus::Active,
            spec: WatchSpec {
                kind: WatchKind::BandWatch,
                band: None,
                profile: None,
                site_tag: Some("PHX".into()),
                targets: vec![
                    Target {
                        label: "NOAA WX KEC94".into(),
                        freq_hz: 162_550_000,
                        bw_hz: 25_000,
                        mode: TapMode::Nfm,
                        dynamic_energy: false,
                    },
                    Target {
                        label: "KUPD 97.9 FM RDS".into(),
                        freq_hz: 97_900_000,
                        bw_hz: 200_000,
                        mode: TapMode::WfmMpx,
                        dynamic_energy: false,
                    },
                    Target {
                        label: "Phoenix Approach".into(),
                        freq_hz: 119_200_000,
                        bw_hz: 25_000,
                        mode: TapMode::Am,
                        dynamic_energy: false,
                    },
                    Target {
                        label: "KPHX Tower North".into(),
                        freq_hz: 120_900_000,
                        bw_hz: 25_000,
                        mode: TapMode::Am,
                        dynamic_energy: false,
                    },
                    Target {
                        label: "2m National Calling".into(),
                        freq_hz: 146_520_000,
                        bw_hz: 25_000,
                        mode: TapMode::Nfm,
                        dynamic_energy: false,
                    },
                    Target {
                        label: "ISM 433.92 MHz".into(),
                        freq_hz: 433_920_000,
                        bw_hz: 250_000,
                        mode: TapMode::RawIq,
                        dynamic_energy: false,
                    },
                    Target {
                        label: "1090 MHz ADS-B".into(),
                        freq_hz: 1_090_000_000,
                        bw_hz: 2_000_000,
                        mode: TapMode::RawAdsb,
                        dynamic_energy: false,
                    },
                ],
                on_contention: ContentionPolicy::Hop,
            },
            created_at: now,
        },
    ]
}

/// Idempotently seeds directory profiles, allowlisted triggers, and default watches
/// when starting a fresh observatory with `--bootstrap-profile=phoenix`.
pub async fn apply_bootstrap_profile(
    state: &AppState,
    profile: &str,
) -> anyhow::Result<BootstrapReport> {
    let mut report = BootstrapReport::default();
    let name = profile.trim().to_ascii_lowercase();
    if name.is_empty() || name == "none" {
        return Ok(report);
    }
    if name != "phoenix" {
        anyhow::bail!("unknown bootstrap profile '{profile}' (expected 'phoenix' or 'none')");
    }

    let existing_profiles = state.storage.directory_list().await?;
    if existing_profiles.is_empty() {
        for p in phoenix_directory_profiles() {
            state
                .storage
                .directory_upsert(&p, "bootstrap:phoenix")
                .await?;
            report.profiles_seeded += 1;
        }
    }

    let existing_triggers = state.storage.list_triggers(false).await?;
    if existing_triggers.is_empty() {
        if state
            .webhooks
            .target_ids()
            .iter()
            .any(|t| t == "local-sink")
        {
            let now = Utc::now();
            let triggers = [
                TriggerRecord {
                    id: sparks_proto::new_uuid_v7(),
                    name: "KPHX Orbit Reflex".into(),
                    kind: "adsb_orbit".into(),
                    filter: json!({}),
                    webhook_target: "local-sink".into(),
                    reflex_capture: true,
                    enabled: true,
                    created_at: now,
                    sources: default_trigger_sources(),
                },
                TriggerRecord {
                    id: sparks_proto::new_uuid_v7(),
                    name: "Airband Voice Watch".into(),
                    kind: "keyword".into(),
                    filter: json!({ "band": "airband", "keywords": ["orbit", "emergency", "mayday"] }),
                    webhook_target: "local-sink".into(),
                    reflex_capture: false,
                    enabled: true,
                    created_at: now,
                    sources: default_trigger_sources(),
                },
            ];
            for t in triggers {
                state.storage.insert_trigger(&t).await?;
                report.triggers_seeded += 1;
            }
        } else {
            tracing::info!(
                "bootstrap skipped trigger seeding: no 'local-sink' webhook target configured"
            );
        }
    }

    // Include stopped watches so stopping all seeded watches does not resurrect them on restart.
    let existing_watches = state.storage.list_watches(true).await?;
    if existing_watches.is_empty() {
        for watch in phoenix_default_watches() {
            let plan = state.fleet.plan_watch(&watch);
            state
                .storage
                .insert_watch(&watch_to_record(&watch, &plan))
                .await?;
            state.fleet.restore_watch(watch);
            report.watches_seeded += 1;
        }
    }

    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn phoenix_profiles_and_watches_are_valid() {
        for p in phoenix_directory_profiles() {
            p.validate().expect("profile valid");
        }
        let watches = phoenix_default_watches();
        assert_eq!(watches.len(), 3);
        assert!(watches.iter().any(|w| w.name == "phx:live-patrol"));
        assert!(watches.iter().any(|w| w.name == "airband:kphx"));
        assert!(watches.iter().any(|w| w.name == "adsb:phx"));
        let two_meter: Vec<u32> = watches
            .iter()
            .flat_map(|w| &w.spec.targets)
            .filter(|t| (144_000_000..=148_000_000).contains(&t.freq_hz))
            .map(|t| t.bw_hz)
            .collect();
        assert!(!two_meter.is_empty());
        assert!(two_meter.iter().all(|&bw| bw == 25_000), "{two_meter:?}");
        let pinned: Vec<(i64, Option<f64>, Option<f64>)> = phoenix_directory_profiles()
            .iter()
            .flat_map(|p| &p.channels)
            .map(|c| (c.freq_hz, c.lat, c.lon))
            .collect();
        for (freq, lat, lon) in &pinned {
            match freq {
                118_700_000 | 119_200_000 | 120_900_000 => {
                    assert_eq!((*lat, *lon), (Some(33.4343), Some(-112.0116)), "{freq}")
                }
                162_550_000 | 146_940_000 | 97_900_000 | 98_700_000 => {
                    assert_eq!((*lat, *lon), (Some(33.3336), Some(-112.0628)), "{freq}")
                }
                _ => assert_eq!((*lat, *lon), (None, None), "{freq} stays unpinned"),
            }
        }
        let aprs: Vec<_> = phoenix_directory_profiles()
            .into_iter()
            .flat_map(|p| p.channels)
            .filter(|c| c.mode == "aprs")
            .collect();
        assert_eq!(aprs.len(), 1);
        assert_eq!(aprs[0].freq_hz, sparks_proto::APRS_NA_FREQ_HZ as i64);
        assert_eq!(
            crate::scheduler::TapMode::parse(&aprs[0].mode),
            Some(crate::scheduler::TapMode::Aprs)
        );
        for p in phoenix_directory_profiles() {
            for c in p
                .channels
                .iter()
                .filter(|c| (144_000_000..=148_000_000).contains(&c.freq_hz))
            {
                assert_eq!(c.bw_hz, 25_000, "{}", c.label);
            }
        }
    }

    #[test]
    fn the_hardware_deployments_seed_no_phoenix_profile() {
        for (name, compose) in [
            (
                "docker-compose.hw.yml",
                include_str!("../../../docker-compose.hw.yml"),
            ),
            (
                "deploy/pi-node/docker-compose.pi.yml",
                include_str!("../../../deploy/pi-node/docker-compose.pi.yml"),
            ),
        ] {
            for line in compose.lines().map(str::trim) {
                assert!(
                    !line.contains("--bootstrap-profile"),
                    "{name} seeds a bootstrap profile: {line}"
                );
                if line.starts_with("SPARKS_BOOTSTRAP_PROFILE:") {
                    assert_eq!(
                        line, "SPARKS_BOOTSTRAP_PROFILE: \"${SPARKS_BOOTSTRAP_PROFILE:-none}\"",
                        "{name} seeds a bootstrap profile by default"
                    );
                }
            }
        }
    }
}
