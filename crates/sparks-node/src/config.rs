use std::collections::HashMap;
use std::path::Path;

use anyhow::Context;
use serde::Deserialize;
use sparks_proto::pb;

pub const DEFAULT_SITE_LAT: f64 = 33.4484;
pub const DEFAULT_SITE_LON: f64 = -112.0740;
const DEFAULT_KEY: &str = "default";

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
            lon
        );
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
    use crate::control::{PROFILE_BLOG_V4, ReceiverIdentity};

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
        assert_eq!((caps.lat, caps.lon), (33.4484, -112.0740));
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
        let gains = pi.fixed_gain_table.unwrap();
        assert_eq!((gains["70cm"], gains["ism915"]), (36.4, 32.8));
        let roof = pi_cfg.resolve("PHXROOF01", "phx-rtl-PHXROOF01");
        assert_eq!(roof.receiver_id.as_deref(), Some("phx-roof-01"));
        assert_eq!(roof.antenna_band_gain_db.as_ref().unwrap()["adsb"], 8.0);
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
