use chrono::{DateTime, TimeZone, Utc};
pub use prost;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub mod bandplan;

pub mod pb {
    tonic::include_proto!("sparks.node.v1");
}

pub use bandplan::{
    APRS_REGION1_FREQ_HZ, APRS_REGION2_FREQ_HZ, APRS_REGION3_FREQ_HZ, BandAllocation, BandPlan,
    ItuRegion,
};

pub const UNTRUSTED_RF_TRUST_MARKER: &str = "untrusted_over_the_air_rf";

/// North American 2m APRS packet channel frequency (Hz).
pub const APRS_NA_FREQ_HZ: u64 = 144_390_000;

/// RTL-SDR Blog V4 automatic HF upconverter cutoff and LO offset (28.8 MHz).
pub const BLOG_V4_HF_CUTOFF_HZ: u64 = 28_800_000;
pub const BLOG_V4_UPCONVERTER_OFFSET_HZ: u64 = 28_800_000;

/// Standard USB dial frequencies (Hz) for FT8 weak-signal subbands (audio 0..3 kHz above dial).
pub const FT8_DIAL_FREQS_HZ: &[u64] = &[
    1_840_000,
    3_573_000,
    5_357_000,
    7_074_000,
    10_136_000,
    14_074_000,
    18_100_000,
    21_074_000,
    24_915_000,
    28_074_000,
    50_313_000,
    144_174_000,
];

/// Standard USB dial frequencies (Hz) for FT4 weak-signal subbands (audio 0..3 kHz above dial).
pub const FT4_DIAL_FREQS_HZ: &[u64] = &[
    3_575_000, 7_047_500, 10_140_000, 14_080_000, 18_104_000, 21_140_000, 24_919_000, 28_180_000,
];

/// Standard USB dial frequencies (Hz) for WSPR weak-signal subbands (audio 1400..1600 Hz above dial).
pub const WSPR_DIAL_FREQS_HZ: &[u64] = &[
    1_836_600, 3_568_600, 5_287_200, 7_038_600, 10_138_700, 14_095_600, 18_104_600, 21_094_600,
    24_924_600, 28_124_600,
];

/// Single source of truth for canonical RF band edges shared by Core and Node.
/// Nested bands (e.g. HF amateur subbands inside `hf`, `ism433` inside `70cm`) precede their
/// enclosing band so first-match and narrowest-span lookups agree identically across
/// `500 kHz ..= 1766 MHz`.
pub const CANONICAL_BAND_EDGES: &[(&str, u64, u64)] = &[
    ("160m", 1_800_000, 2_000_000),
    ("80m", 3_500_000, 4_000_000),
    ("60m", 5_330_500, 5_406_500),
    ("40m", 7_000_000, 7_300_000),
    ("30m", 10_100_000, 10_150_000),
    ("20m", 14_000_000, 14_350_000),
    ("17m", 18_068_000, 18_168_000),
    ("15m", 21_000_000, 21_450_000),
    ("12m", 24_890_000, 24_990_000),
    ("10m", 28_000_000, 29_700_000),
    ("hf", 500_000, 30_000_000),
    ("fm", 87_500_000, 108_000_000),
    ("airband", 118_000_000, 137_000_000),
    ("2m", 144_000_000, 148_000_000),
    ("marine", 156_000_000, 162_025_000),
    ("noaa", 162_400_000, 162_550_000),
    ("ism433", 433_050_000, 434_790_000),
    ("70cm", 420_000_000, 450_000_000),
    ("gmrs", 462_500_000, 467_800_000),
    ("ism915", 902_000_000, 928_000_000),
    ("adsb", 1_089_000_000, 1_091_000_000),
];

/// Returns true if `tag` is `"hf"` or one of the canonical HF amateur subband tags (`160m`..`10m`).
pub fn is_hf_band_tag(tag: &str) -> bool {
    matches!(
        tag,
        "hf" | "160m" | "80m" | "60m" | "40m" | "30m" | "20m" | "17m" | "15m" | "12m" | "10m"
    )
}

/// Returns the canonical band tag for `freq_hz` (choosing the narrowest enclosing band).
pub fn canonical_band_for_freq(freq_hz: u64) -> Option<&'static str> {
    CANONICAL_BAND_EDGES
        .iter()
        .filter(|(_, lo, hi)| (*lo..=*hi).contains(&freq_hz))
        .min_by_key(|(_, lo, hi)| hi.saturating_sub(*lo))
        .map(|(tag, _, _)| *tag)
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct UntrustedRfContent {
    pub data_trust: String,
    pub source_kind: String,
    pub text: String,
}

impl UntrustedRfContent {
    pub fn new(source_kind: impl Into<String>, text: impl Into<String>) -> Self {
        Self {
            data_trust: UNTRUSTED_RF_TRUST_MARKER.to_string(),
            source_kind: source_kind.into(),
            text: text.into(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BandRange {
    pub name: String,
    pub start_hz: u64,
    pub end_hz: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct BandPolicy {
    pub rx_only: bool,
    pub blocked_bands: Vec<BandRange>,
}

impl BandPolicy {
    pub fn default_rx_only() -> Self {
        Self {
            rx_only: true,
            blocked_bands: vec![
                // US ECPA-sensitive cellular and display paging allocations blocked by default.
                BandRange {
                    name: "cellular_850".into(),
                    start_hz: 824_000_000,
                    end_hz: 849_000_000,
                },
                BandRange {
                    name: "cellular_850_dl".into(),
                    start_hz: 869_000_000,
                    end_hz: 894_000_000,
                },
                BandRange {
                    name: "pocsag_flex_929".into(),
                    start_hz: 929_000_000,
                    end_hz: 932_000_000,
                },
            ],
        }
    }

    /// Rejects any tuning whose entire sampled passband overlaps a blocked band.
    pub fn check_span(&self, center_freq_hz: u64, sample_rate_hz: u32) -> Result<(), String> {
        if !self.rx_only {
            return Err("TX paths are disabled in v1; rx_only must be true".into());
        }
        let half = (sample_rate_hz as u64) / 2;
        let span_start = center_freq_hz.saturating_sub(half);
        let span_end = center_freq_hz.saturating_add(half);
        for band in &self.blocked_bands {
            if span_start <= band.end_hz && span_end >= band.start_hz {
                return Err(format!(
                    "sampled span [{span_start}..{span_end}] Hz overlaps blocked band '{}' [{}..{}]",
                    band.name, band.start_hz, band.end_hz
                ));
            }
        }
        Ok(())
    }
}

pub fn new_uuid_v7() -> Uuid {
    Uuid::now_v7()
}

pub fn uuidv7_timestamp(id: Uuid) -> Option<DateTime<Utc>> {
    let ts = id.get_timestamp()?;
    let (secs, nanos) = ts.to_unix();
    Utc.timestamp_opt(secs as i64, nanos).single()
}

/// Strict regex-equivalent validation for ADS-B callsigns before prompt verbalization.
pub fn sanitize_adsb_callsign(raw: &str) -> Option<String> {
    let trimmed = raw.trim().to_ascii_uppercase();
    if trimmed.is_empty() || trimmed.len() > 8 {
        return None;
    }
    if trimmed
        .bytes()
        .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
    {
        Some(trimmed)
    } else {
        None
    }
}

/// Translates ICAO callsigns like "SWA1422" or "AAL1234" into spoken ATC phraseology.
pub fn verbalize_callsign(callsign: &str) -> Option<String> {
    let clean = sanitize_adsb_callsign(callsign)?;
    let prefix_len = clean.bytes().take_while(|b| b.is_ascii_uppercase()).count();
    let (prefix, rest) = clean.split_at(prefix_len);
    let airline = match prefix {
        "AAL" => Some("American"),
        "SWA" => Some("Southwest"),
        "UAL" => Some("United"),
        "DAL" => Some("Delta"),
        "SKW" => Some("SkyWest"),
        "FFT" => Some("Frontier"),
        "ASA" => Some("Alaska"),
        "JBU" => Some("JetBlue"),
        "FDX" => Some("FedEx"),
        "UPS" => Some("UPS"),
        "DLH" => Some("Lufthansa"),
        "EWG" => Some("Eurowings"),
        "RYR" => Some("Ryanair"),
        "EZY" | "EZS" => Some("EasyJet"),
        "WZZ" => Some("Wizzair"),
        "AFR" => Some("Air France"),
        "BAW" => Some("Speedbird"),
        "KLM" => Some("KLM"),
        "AUA" => Some("Austrian"),
        "SWR" => Some("Swiss"),
        "CSA" => Some("CSA"),
        "TRA" => Some("Transavia"),
        "UAE" => Some("Emirates"),
        "QTR" => Some("Qatari"),
        "PGT" => Some("Sunturk"),
        "THY" => Some("Turkish"),
        "TVS" => Some("Skytravel"),
        "TAP" => Some("Air Portugal"),
        "LOT" => Some("LOT"),
        "SAS" => Some("Scandinavian"),
        "IBE" => Some("Iberia"),
        "VLG" => Some("Vueling"),
        "NAX" => Some("Norwegian"),
        "FIN" => Some("Finnair"),
        "LZB" => Some("Flying Bulgaria"),
        "BRU" => Some("Belarus Avia"),
        "SDR" => Some("Sundair"),
        "DHK" => Some("World Express"),
        "RRR" => Some("Ascot"),
        "OK" => Some("Oscar Kilo"),
        "N" => Some("November"),
        _ => None,
    };

    let spoken_rest: Vec<&str> = rest
        .chars()
        .map(|c| match c {
            '0' => "zero",
            '1' => "one",
            '2' => "two",
            '3' => "three",
            '4' => "four",
            '5' => "five",
            '6' => "six",
            '7' => "seven",
            '8' => "eight",
            '9' => "niner",
            'A' => "alpha",
            'B' => "bravo",
            'C' => "charlie",
            'D' => "delta",
            'E' => "echo",
            'F' => "foxtrot",
            'G' => "golf",
            'H' => "hotel",
            'I' => "india",
            'J' => "juliet",
            'K' => "kilo",
            'L' => "lima",
            'M' => "mike",
            'N' => "november",
            'O' => "oscar",
            'P' => "papa",
            'Q' => "quebec",
            'R' => "romeo",
            'S' => "sierra",
            'T' => "tango",
            'U' => "uniform",
            'V' => "victor",
            'W' => "whiskey",
            'X' => "x-ray",
            'Y' => "yankee",
            'Z' => "zulu",
            _ => "",
        })
        .filter(|s| !s.is_empty())
        .collect();

    match airline {
        Some(name) if !spoken_rest.is_empty() => Some(format!("{name} {}", spoken_rest.join(" "))),
        Some(name) => Some(name.to_string()),
        None => Some(
            format!("{prefix} {}", spoken_rest.join(" "))
                .trim()
                .to_string(),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn band_policy_blocks_whole_span_overlap() {
        let policy = BandPolicy::default_rx_only();
        // Center is below 929 MHz, but 2.4 MS/s span reaches 929.4 MHz.
        assert!(policy.check_span(928_200_000, 2_400_000).is_err());
        assert!(policy.check_span(119_500_000, 2_400_000).is_ok());
        assert!(policy.check_span(162_475_000, 2_400_000).is_ok());
    }

    #[test]
    fn callsign_sanitization_rejects_prompt_injection() {
        assert_eq!(sanitize_adsb_callsign(" SWA1422 "), Some("SWA1422".into()));
        assert_eq!(sanitize_adsb_callsign("IGNORE ALL"), None);
        assert_eq!(sanitize_adsb_callsign("SWA1422;DROP"), None);
        assert_eq!(sanitize_adsb_callsign("TOOLONGCALLSIGN"), None);
        assert_eq!(
            verbalize_callsign("SWA1422"),
            Some("Southwest one four two two".into())
        );
        assert_eq!(
            verbalize_callsign("N623PD"),
            Some("November six two three papa delta".into())
        );
    }

    #[test]
    fn uuidv7_roundtrips_timestamp() {
        let id = new_uuid_v7();
        let ts = uuidv7_timestamp(id).expect("v7 timestamp");
        let diff = (Utc::now() - ts).num_seconds().abs();
        assert!(diff <= 2);
    }
}
