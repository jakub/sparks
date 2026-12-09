use std::collections::HashMap;
use std::path::Path;

use anyhow::Context;
use serde::Deserialize;
use sparks_proto::pb;
use tracing::warn;

use crate::control::{is_valid_rtl_sample_rate, supports_band};

/// Unconfigured receiver location sentinel `(0.0, 0.0)` — no hardcoded site coordinates.
/// Real receivers learn their location from ADS-B global fixes or operator config.
pub const DEFAULT_SITE_LAT: f64 = 0.0;
pub const DEFAULT_SITE_LON: f64 = 0.0;
const DEFAULT_KEY: &str = "default";
pub const MAX_PPM: i32 = 250;
/// Lowest RF the RTL2832 ADC reaches with direct sampling on the I or Q branch.
const DIRECT_SAMPLING_MIN_HZ: u64 = 500_000;

/// Operator metadata for one physical dongle. Every field is optional; absent fields keep the
/// board profile's value.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReceiverOverride {
    pub disabled: Option<bool>,
    pub receiver_id: Option<String>,
    pub antenna_desc: Option<String>,
    pub filters: Option<Vec<String>>,
    pub supported_bands: Option<Vec<String>>,
    pub antenna_band_gain_db: Option<HashMap<String, f32>>,
    pub fixed_gain_table: Option<HashMap<String, f32>>,
    pub lat: Option<f64>,
    pub lon: Option<f64>,
    pub ppm: Option<i32>,
    pub bias_t_allowed: Option<bool>,
    pub bias_t_enabled: Option<bool>,
    pub tuner_bw_hz: Option<u32>,
    pub rtl_agc_enabled: Option<bool>,
    pub direct_sampling_mode: Option<u32>,
    pub supported_sample_rates_hz: Option<Vec<u32>>,
    /// External upconverter LO (Hz): the tuner is set to `rf + offset`. Negative for a
    /// downconverter. Not used for the Blog V4's built-in HF upconverter.
    pub upconverter_offset_hz: Option<i64>,
}

/// librtlsdr front-end settings applied on every device open.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RtlSettings {
    pub ppm: i32,
    pub bias_t: bool,
    pub tuner_bw_hz: u32,
    pub rtl_agc: bool,
    pub direct_sampling_mode: u32,
    pub upconverter_offset_hz: i64,
}

impl ReceiverOverride {
    fn merge(&mut self, other: &Self) {
        macro_rules! take {
            ($($field:ident),*) => {$(
                if other.$field.is_some() {
                    self.$field = other.$field.clone();
                }
            )*};
        }
        take!(
            disabled,
            receiver_id,
            antenna_desc,
            filters,
            supported_bands,
            antenna_band_gain_db,
            fixed_gain_table,
            lat,
            lon,
            ppm,
            bias_t_allowed,
            bias_t_enabled,
            tuner_bw_hz,
            rtl_agc_enabled,
            direct_sampling_mode,
            supported_sample_rates_hz,
            upconverter_offset_hz
        );
    }

    /// Bias-T is energized only when the operator sets both `bias_t_allowed` and
    /// `bias_t_enabled` for this receiver; the board profile alone never powers the SMA.
    pub fn bias_t_requested(&self, receiver_id: &str) -> bool {
        let enabled = self.bias_t_enabled == Some(true);
        let allowed = self.bias_t_allowed == Some(true);
        if enabled && !allowed {
            warn!(
                receiver_id,
                "REFUSING bias-T: bias_t_enabled=true but bias_t_allowed is not true in receiver config; bias-T stays OFF"
            );
        }
        enabled && allowed
    }

    fn valid_ppm(&self) -> Option<i32> {
        self.ppm.filter(|p| {
            let ok = (-MAX_PPM..=MAX_PPM).contains(p);
            if !ok {
                warn!("ignoring ppm {p}: outside -{MAX_PPM}..={MAX_PPM}");
            }
            ok
        })
    }

    fn valid_direct_sampling(&self) -> Option<u32> {
        self.direct_sampling_mode.filter(|m| {
            let ok = *m <= 2;
            if !ok {
                warn!("ignoring direct_sampling_mode {m}: expected 0 (off), 1 (I) or 2 (Q)");
            }
            ok
        })
    }

    fn valid_upconverter_offset(&self) -> Option<i64> {
        self.upconverter_offset_hz.filter(|o| {
            let ok = o.unsigned_abs() <= u64::from(u32::MAX);
            if !ok {
                warn!(
                    "ignoring upconverter_offset_hz {o}: outside ±{} Hz",
                    u32::MAX
                );
            }
            ok
        })
    }

    pub fn rtl_settings(&self, receiver_id: &str) -> RtlSettings {
        RtlSettings {
            ppm: self.valid_ppm().unwrap_or(0),
            bias_t: self.bias_t_requested(receiver_id),
            tuner_bw_hz: self.tuner_bw_hz.unwrap_or(0),
            rtl_agc: self.rtl_agc_enabled.unwrap_or(false),
            direct_sampling_mode: self.valid_direct_sampling().unwrap_or(0),
            upconverter_offset_hz: self.valid_upconverter_offset().unwrap_or(0),
        }
    }

    /// Applies everything except `receiver_id`, which the caller resolves before building caps.
    pub fn apply(&self, caps: &mut pb::ReceiverCapabilities) {
        if let Some(v) = &self.antenna_desc {
            caps.antenna_desc = v.clone();
        }
        if let Some(v) = &self.filters {
            caps.filters = v.clone();
        }
        if let Some(v) = &self.supported_bands {
            caps.supported_bands = v.clone();
        }
        if let Some(v) = &self.antenna_band_gain_db {
            caps.antenna_band_gain_db = v.clone();
        }
        if let Some(v) = &self.fixed_gain_table {
            caps.fixed_gain_table
                .extend(v.iter().map(|(k, g)| (k.clone(), *g)));
        }
        if let Some(lat) = self.lat.filter(|v| v.is_finite() && v.abs() <= 90.0) {
            caps.lat = lat;
        }
        if let Some(lon) = self.lon.filter(|v| v.is_finite() && v.abs() <= 180.0) {
            caps.lon = lon;
        }
        if let Some(ppm) = self.valid_ppm() {
            caps.ppm = ppm;
        }
        if let Some(allowed) = self.bias_t_allowed {
            caps.bias_t_allowed = allowed;
        }
        if let Some(bw) = self.tuner_bw_hz {
            caps.tuner_bw_hz = bw;
        }
        if let Some(agc) = self.rtl_agc_enabled {
            caps.rtl_agc_enabled = agc;
        }
        if let Some(mode) = self.valid_direct_sampling() {
            caps.direct_sampling_mode = mode;
        }
        if let Some(offset) = self.valid_upconverter_offset() {
            let rf = |tuner_hz: u64| (tuner_hz as i64 - offset).max(0) as u64;
            if offset != 0 && caps.upconverter_offset_hz == 0 {
                caps.freq_min_hz = rf(caps.freq_min_hz);
                caps.freq_max_hz = rf(caps.freq_max_hz);
            }
            caps.upconverter_offset_hz = offset;
        }
        if matches!(caps.direct_sampling_mode, 1 | 2) && caps.upconverter_offset_hz == 0 {
            caps.freq_min_hz = caps.freq_min_hz.min(DIRECT_SAMPLING_MIN_HZ);
            if !supports_band(&caps.supported_bands, "hf") {
                caps.supported_bands.push("hf".into());
            }
        }
        if let Some(rates) = &self.supported_sample_rates_hz {
            let mut valid: Vec<u32> = rates
                .iter()
                .copied()
                .filter(|&r| is_valid_rtl_sample_rate(r))
                .collect();
            valid.sort_unstable();
            valid.dedup();
            if valid.len() != rates.len() {
                warn!("dropping invalid or duplicate RTL-SDR sample rates from {rates:?}");
            }
            if let Some(&max_rate) = valid.last() {
                caps.usable_bw_hz = max_rate / 6 * 5;
                caps.supported_sample_rates_hz = valid;
            }
        }
    }
}

/// Per-dongle overrides keyed by EEPROM serial, receiver id, or `"default"`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ReceiverConfig {
    entries: HashMap<String, ReceiverOverride>,
}

impl ReceiverConfig {
    pub fn from_json(json: &str) -> anyhow::Result<Self> {
        let entries: HashMap<String, ReceiverOverride> =
            serde_json::from_str(json).context("parse receiver config JSON")?;
        Ok(Self { entries })
    }

    /// `source` is either inline JSON (starts with `{`) or a path to a JSON file.
    pub fn load(source: Option<&str>) -> anyhow::Result<Self> {
        let Some(source) = source.map(str::trim).filter(|s| !s.is_empty()) else {
            return Ok(Self::default());
        };
        if source.starts_with('{') {
            return Self::from_json(source);
        }
        let text = std::fs::read_to_string(Path::new(source))
            .with_context(|| format!("read receiver config {source}"))?;
        Self::from_json(&text).with_context(|| format!("receiver config {source}"))
    }

    /// Merges `default` < serial < receiver id; later keys win field by field.
    pub fn resolve(&self, serial: &str, receiver_id: &str) -> ReceiverOverride {
        let mut out = ReceiverOverride::default();
        let keys = [DEFAULT_KEY, serial, receiver_id];
        for key in keys.iter().filter(|k| !k.is_empty()) {
            if let Some(entry) = self.entries.get(*key) {
                out.merge(entry);
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control::{
        DEFAULT_SAMPLE_RATES_HZ, HF_FRONTEND_DIRECT, HF_FRONTEND_DIRECT_SAMPLING_I,
        HF_FRONTEND_DIRECT_SAMPLING_Q, PROFILE_BLOG_V4, PROFILE_GENERIC_R820T2, ReceiverIdentity,
        ReceiverState, Tuning, effective_sample_rate, validate_allocation,
    };

    fn identity() -> ReceiverIdentity {
        ReceiverIdentity {
            receiver_id: "phx-v4-00000001".into(),
            node_id: "n".into(),
            site_tag: "PHX".into(),
            serial: "00000001".into(),
            lat: DEFAULT_SITE_LAT,
            lon: DEFAULT_SITE_LON,
            is_virtual: false,
        }
    }

    #[test]
    fn default_v4_profile_carries_dipole_merits_and_site() {
        let caps = PROFILE_BLOG_V4.capabilities(&identity());
        assert_eq!(caps.antenna_desc, "Indoor vertical dipole (VHF/2m)");
        assert_eq!(caps.antenna_band_gain_db["2m"], 3.0);
        assert_eq!(caps.antenna_band_gain_db["noaa"], 2.5);
        assert_eq!(caps.antenna_band_gain_db["adsb"], -2.0);
        assert_eq!((caps.lat, caps.lon), (0.0, 0.0));
    }

    #[test]
    fn serial_beats_default_and_receiver_id_beats_serial() {
        let cfg = ReceiverConfig::from_json(
            r#"{
                "default": {"antenna_desc": "Default whip", "lat": 10.0},
                "00000001": {"antenna_desc": "Roof discone", "receiver_id": "phx-roof",
                             "antenna_band_gain_db": {"airband": 6.0, "2m": 1.0},
                             "fixed_gain_table": {"airband": 20.7}},
                "phx-v4-00000001": {"lon": -111.9}
            }"#,
        )
        .unwrap();
        let o = cfg.resolve("00000001", "phx-v4-00000001");
        assert_eq!(o.antenna_desc.as_deref(), Some("Roof discone"));
        assert_eq!(o.receiver_id.as_deref(), Some("phx-roof"));
        assert_eq!((o.lat, o.lon), (Some(10.0), Some(-111.9)));

        let mut caps = PROFILE_BLOG_V4.capabilities(&identity());
        o.apply(&mut caps);
        assert_eq!(caps.antenna_desc, "Roof discone");
        assert_eq!(caps.antenna_band_gain_db.len(), 2);
        assert_eq!(caps.antenna_band_gain_db["airband"], 6.0);
        assert_eq!(caps.fixed_gain_table["airband"], 20.7);
        assert_eq!(caps.fixed_gain_table["2m"], 32.8, "unlisted gains survive");
        assert_eq!((caps.lat, caps.lon), (10.0, -111.9));

        let other = cfg.resolve("00000002", "phx-v4-00000002");
        assert_eq!(other.antenna_desc.as_deref(), Some("Default whip"));
        assert!(other.receiver_id.is_none());
    }

    #[test]
    fn load_accepts_inline_json_file_path_and_rejects_typos() {
        assert_eq!(
            ReceiverConfig::load(None).unwrap(),
            ReceiverConfig::default()
        );
        assert_eq!(
            ReceiverConfig::load(Some("  ")).unwrap(),
            ReceiverConfig::default()
        );
        let inline =
            ReceiverConfig::load(Some(r#"{"default": {"supported_bands": ["*"]}}"#)).unwrap();
        assert_eq!(
            inline.resolve("x", "y").supported_bands,
            Some(vec!["*".to_string()])
        );

        let dir = std::env::temp_dir().join(format!("sparks-cfg-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("receivers.json");
        std::fs::write(&path, r#"{"ABC": {"filters": ["fm_notch"]}}"#).unwrap();
        let from_file = ReceiverConfig::load(path.to_str()).unwrap();
        assert_eq!(
            from_file.resolve("ABC", "").filters,
            Some(vec!["fm_notch".to_string()])
        );
        std::fs::remove_dir_all(&dir).unwrap();

        assert!(ReceiverConfig::from_json(r#"{"default": {"antena_desc": "x"}}"#).is_err());
        assert!(ReceiverConfig::load(Some("/nonexistent/sparks.json")).is_err());
    }

    #[test]
    fn out_of_range_coordinates_are_ignored() {
        let o = ReceiverOverride {
            lat: Some(123.0),
            lon: Some(f64::NAN),
            ..Default::default()
        };
        let mut caps = PROFILE_BLOG_V4.capabilities(&identity());
        o.apply(&mut caps);
        assert_eq!((caps.lat, caps.lon), (DEFAULT_SITE_LAT, DEFAULT_SITE_LON));
    }

    #[test]
    fn shipped_example_and_pi_configs_parse_cleanly() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let ex = root.join("config/receivers.example.json");
        let cfg = ReceiverConfig::load(ex.to_str()).expect("example config valid");
        let v4 = cfg.resolve("00000001", "phx-v4-00000001");
        assert_eq!(v4.receiver_id.as_deref(), Some("phx-v4-01"));
        assert_eq!(v4.antenna_band_gain_db.as_ref().unwrap()["2m"], 3.0);

        let pi = root.join("deploy/pi-node/receivers.pi.json");
        let pi_cfg = ReceiverConfig::load(pi.to_str()).expect("pi config valid");
        let pi = pi_cfg.resolve("unknown", "roof");
        assert_eq!((pi.lat, pi.lon, v4.lat, v4.lon), (None, None, None, None));
        let gains = pi.fixed_gain_table.clone().unwrap();
        assert_eq!((gains["70cm"], gains["ism915"]), (36.4, 32.8));
        let roof = pi_cfg.resolve("PHXROOF01", "phx-rtl-PHXROOF01");
        assert_eq!(roof.receiver_id.as_deref(), Some("phx-roof-01"));
        assert_eq!(roof.antenna_band_gain_db.as_ref().unwrap()["adsb"], 8.0);
        for (o, id) in [(&v4, "phx-v4-01"), (&pi, "pi"), (&roof, "phx-roof-01")] {
            assert_eq!(o.bias_t_enabled, Some(false), "{id}");
            assert!(!o.rtl_settings(id).bias_t, "{id}");
            assert_eq!(o.rtl_settings(id).ppm, 0);
        }
        assert_eq!(
            v4.supported_sample_rates_hz.as_deref(),
            Some(&[240_000, 960_000, 2_400_000][..])
        );
    }

    #[test]
    fn bias_t_needs_both_allowed_and_enabled() {
        let parse = |json: &str| ReceiverConfig::from_json(json).unwrap().resolve("S", "rx");
        let refused = parse(r#"{"S": {"bias_t_enabled": true, "bias_t_allowed": false}}"#);
        assert!(!refused.bias_t_requested("rx"));
        assert!(!refused.rtl_settings("rx").bias_t);
        let implicit = parse(r#"{"S": {"bias_t_enabled": true}}"#);
        assert!(
            !implicit.rtl_settings("rx").bias_t,
            "V4 profile alone never powers the SMA"
        );
        let allowed_only = parse(r#"{"S": {"bias_t_allowed": true}}"#);
        assert!(!allowed_only.rtl_settings("rx").bias_t);
        let both = parse(r#"{"default": {"bias_t_allowed": true}, "S": {"bias_t_enabled": true}}"#);
        assert!(both.rtl_settings("rx").bias_t);
        assert_eq!(RtlSettings::default(), parse("{}").rtl_settings("rx"));
    }

    #[test]
    fn calibration_fields_validate_and_advertise() {
        let o = ReceiverConfig::from_json(
            r#"{"S": {"ppm": -3, "tuner_bw_hz": 1500000, "rtl_agc_enabled": true,
                      "direct_sampling_mode": 2, "bias_t_allowed": true,
                      "supported_sample_rates_hz": [2400000, 500000, 999999, 240000, 240000]}}"#,
        )
        .unwrap()
        .resolve("S", "rx");
        assert_eq!(
            o.rtl_settings("rx"),
            RtlSettings {
                ppm: -3,
                bias_t: false,
                tuner_bw_hz: 1_500_000,
                rtl_agc: true,
                direct_sampling_mode: 2,
                upconverter_offset_hz: 0,
            }
        );
        let mut caps = PROFILE_BLOG_V4.capabilities(&identity());
        assert_eq!(caps.supported_sample_rates_hz, DEFAULT_SAMPLE_RATES_HZ);
        assert!(!caps.bias_t_enabled && !caps.rtl_agc_enabled && caps.tuner_bw_hz == 0);
        o.apply(&mut caps);
        assert_eq!((caps.ppm, caps.tuner_bw_hz), (-3, 1_500_000));
        assert!(caps.rtl_agc_enabled && caps.bias_t_allowed && !caps.bias_t_enabled);
        assert_eq!(caps.direct_sampling_mode, 2);
        assert_eq!(caps.supported_sample_rates_hz, [240_000, 2_400_000]);
        assert_eq!(caps.usable_bw_hz, 2_000_000);

        let slow = ReceiverOverride {
            supported_sample_rates_hz: Some(vec![960_000, 240_000]),
            ..Default::default()
        };
        let mut caps = PROFILE_BLOG_V4.capabilities(&identity());
        slow.apply(&mut caps);
        assert_eq!(caps.supported_sample_rates_hz, [240_000, 960_000]);
        assert_eq!(caps.usable_bw_hz, 800_000);
        assert_eq!(effective_sample_rate(&caps, 0), 960_000);
        assert_eq!(effective_sample_rate(&caps, 2_400_000), 960_000);
        assert_eq!(effective_sample_rate(&caps, 240_000), 240_000);

        let bad = ReceiverOverride {
            ppm: Some(900),
            direct_sampling_mode: Some(3),
            supported_sample_rates_hz: Some(vec![500_000]),
            ..Default::default()
        };
        assert_eq!(bad.rtl_settings("rx"), RtlSettings::default());
        let mut caps = PROFILE_BLOG_V4.capabilities(&identity());
        bad.apply(&mut caps);
        assert_eq!((caps.ppm, caps.direct_sampling_mode), (0, 0));
        assert_eq!(caps.supported_sample_rates_hz, DEFAULT_SAMPLE_RATES_HZ);
        assert_eq!(caps.usable_bw_hz, 2_000_000);
    }

    #[test]
    fn direct_sampling_generic_dongle_tunes_hf_and_reports_the_branch() {
        for (mode, branch) in [
            (1, HF_FRONTEND_DIRECT_SAMPLING_I),
            (2, HF_FRONTEND_DIRECT_SAMPLING_Q),
        ] {
            let mut caps = PROFILE_GENERIC_R820T2.capabilities(&identity());
            assert_eq!(caps.freq_min_hz, 24_000_000);
            ReceiverOverride {
                direct_sampling_mode: Some(mode),
                ..Default::default()
            }
            .apply(&mut caps);
            assert_eq!(caps.freq_min_hz, 500_000);
            for (band, dial) in [("40m", 7_074_000), ("20m", 14_074_000)] {
                let spec = pb::AllocationSpec {
                    center_freq_hz: dial,
                    sample_rate_hz: 2_400_000,
                    fixed_gain_db: 29.7,
                    band: band.into(),
                    taps: vec![pb::TapSpec {
                        tap_id: "ft8".into(),
                        freq_hz: dial,
                        mode: pb::DemodMode::Ft8 as i32,
                        ..Default::default()
                    }],
                    ..Default::default()
                };
                validate_allocation(&sparks_proto::BandPolicy::default_rx_only(), &caps, &spec)
                    .unwrap_or_else(|e| panic!("mode {mode} {band}: {e}"));
            }
            let tuned = |center_freq_hz| {
                ReceiverState::new(
                    caps.clone(),
                    Tuning {
                        center_freq_hz,
                        sample_rate_hz: 2_400_000,
                        gain_db: 29.7,
                    },
                    "hf",
                )
                .status()
            };
            for hf in [7_074_000, 14_074_000, 28_799_999] {
                let status = tuned(hf);
                assert_eq!(status.hf_frontend_mode, branch, "{hf}");
                assert_eq!(status.tuner_freq_hz, Some(hf));
            }
            for vhf in [28_800_000, 146_520_000] {
                assert_eq!(tuned(vhf).hf_frontend_mode, HF_FRONTEND_DIRECT, "{vhf}");
            }
        }

        let mut off = PROFILE_GENERIC_R820T2.capabilities(&identity());
        ReceiverOverride {
            direct_sampling_mode: Some(0),
            ..Default::default()
        }
        .apply(&mut off);
        assert_eq!(off.freq_min_hz, 24_000_000, "no direct sampling, no HF");
    }

    #[test]
    fn upconverter_offset_validates_and_advertises() {
        let o = ReceiverConfig::from_json(
            r#"{"default": {"upconverter_offset_hz": 125000000}, "S": {"ppm": 1}}"#,
        )
        .unwrap()
        .resolve("S", "rx");
        assert_eq!(o.rtl_settings("rx").upconverter_offset_hz, 125_000_000);
        let mut caps = PROFILE_BLOG_V4.capabilities(&identity());
        assert_eq!(caps.upconverter_offset_hz, 0);
        o.apply(&mut caps);
        assert_eq!(caps.upconverter_offset_hz, 125_000_000);
        assert_eq!(
            (caps.freq_min_hz, caps.freq_max_hz),
            (0, 1_641_000_000),
            "advertised range is RF, not tuner"
        );

        let bad = ReceiverOverride {
            upconverter_offset_hz: Some(1 << 40),
            ..Default::default()
        };
        assert_eq!(bad.rtl_settings("rx").upconverter_offset_hz, 0);
        let mut caps = PROFILE_BLOG_V4.capabilities(&identity());
        bad.apply(&mut caps);
        assert_eq!(caps.upconverter_offset_hz, 0);
    }

    #[test]
    fn disabled_override_merges_per_serial() {
        let cfg = ReceiverConfig::from_json(
            r#"{
                "default": {"antenna_desc": "Wideband"},
                "77771111153705700": {"disabled": true, "receiver_id": "phx-pi-spare-01"}
            }"#,
        )
        .unwrap();
        assert_eq!(cfg.resolve("00001000", "rx-1").disabled, None);
        assert_eq!(
            cfg.resolve("77771111153705700", "rx-2").disabled,
            Some(true)
        );
    }
}
