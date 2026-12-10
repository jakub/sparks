use serde::{Deserialize, Serialize};

use crate::{FT4_DIAL_FREQS_HZ, FT8_DIAL_FREQS_HZ, WSPR_DIAL_FREQS_HZ, pb};

/// ITU Radio Regulations region governing spectrum allocations and regional calling frequencies.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ItuRegion {
    /// Europe, Africa, Middle East west of the Persian Gulf, former USSR.
    Region1,
    /// The Americas (default).
    #[default]
    Region2,
    /// Asia-Pacific.
    Region3,
}

impl ItuRegion {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Region1 => "region1",
            Self::Region2 => "region2",
            Self::Region3 => "region3",
        }
    }

    pub fn parse_lossy(raw: &str) -> Self {
        match raw
            .trim()
            .to_ascii_lowercase()
            .replace(['-', '_', ' '], "")
            .as_str()
        {
            "1" | "r1" | "region1" | "itu1" | "eu" | "emea" => Self::Region1,
            "3" | "r3" | "region3" | "itu3" | "apac" => Self::Region3,
            _ => Self::Region2,
        }
    }

    /// Reads `SPARKS_ITU_REGION`, defaulting to Region 2 when unset.
    pub fn from_env() -> Self {
        std::env::var("SPARKS_ITU_REGION")
            .ok()
            .map(|v| Self::parse_lossy(&v))
            .unwrap_or_default()
    }
}

/// One frequency-keyed spectrum allocation in a regional band plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BandAllocation {
    pub name: &'static str,
    pub tag: &'static str,
    pub start_hz: u64,
    pub end_hz: u64,
    pub default_mode: pb::DemodMode,
    pub channel_bw_hz: u32,
    pub raster_hz: u32,
    pub service: &'static str,
}

/// Data-driven regional band plan shared by core, node, and web UI.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BandPlan {
    pub region: ItuRegion,
    pub allocations: &'static [BandAllocation],
    pub aprs_freq_hz: u64,
    pub ft8_dials_hz: &'static [u64],
    pub ft4_dials_hz: &'static [u64],
    pub wspr_dials_hz: &'static [u64],
}

pub const APRS_REGION1_FREQ_HZ: u64 = 144_800_000;
pub const APRS_REGION2_FREQ_HZ: u64 = 144_390_000;
pub const APRS_REGION3_FREQ_HZ: u64 = 145_175_000;

/// Region 2 (Americas) allocations — matches `CANONICAL_BAND_EDGES` identically across 0.5..1766 MHz.
pub const REGION2_ALLOCATIONS: &[BandAllocation] = &[
    BandAllocation {
        name: "ham:160m",
        tag: "160m",
        start_hz: 1_800_000,
        end_hz: 2_000_000,
        default_mode: pb::DemodMode::Lsb,
        channel_bw_hz: 2_800,
        raster_hz: 1_000,
        service: "Amateur",
    },
    BandAllocation {
        name: "ham:80m",
        tag: "80m",
        start_hz: 3_500_000,
        end_hz: 4_000_000,
        default_mode: pb::DemodMode::Lsb,
        channel_bw_hz: 2_800,
        raster_hz: 1_000,
        service: "Amateur",
    },
    BandAllocation {
        name: "ham:60m",
        tag: "60m",
        start_hz: 5_330_500,
        end_hz: 5_406_500,
        default_mode: pb::DemodMode::Usb,
        channel_bw_hz: 2_800,
        raster_hz: 500,
        service: "Amateur",
    },
    BandAllocation {
        name: "ham:40m",
        tag: "40m",
        start_hz: 7_000_000,
        end_hz: 7_300_000,
        default_mode: pb::DemodMode::Lsb,
        channel_bw_hz: 2_800,
        raster_hz: 1_000,
        service: "Amateur",
    },
    BandAllocation {
        name: "ham:30m",
        tag: "30m",
        start_hz: 10_100_000,
        end_hz: 10_150_000,
        default_mode: pb::DemodMode::Usb,
        channel_bw_hz: 2_800,
        raster_hz: 1_000,
        service: "Amateur",
    },
    BandAllocation {
        name: "ham:20m",
        tag: "20m",
        start_hz: 14_000_000,
        end_hz: 14_350_000,
        default_mode: pb::DemodMode::Usb,
        channel_bw_hz: 2_800,
        raster_hz: 1_000,
        service: "Amateur",
    },
    BandAllocation {
        name: "ham:17m",
        tag: "17m",
        start_hz: 18_068_000,
        end_hz: 18_168_000,
        default_mode: pb::DemodMode::Usb,
        channel_bw_hz: 2_800,
        raster_hz: 1_000,
        service: "Amateur",
    },
    BandAllocation {
        name: "ham:15m",
        tag: "15m",
        start_hz: 21_000_000,
        end_hz: 21_450_000,
        default_mode: pb::DemodMode::Usb,
        channel_bw_hz: 2_800,
        raster_hz: 1_000,
        service: "Amateur",
    },
    BandAllocation {
        name: "ham:12m",
        tag: "12m",
        start_hz: 24_890_000,
        end_hz: 24_990_000,
        default_mode: pb::DemodMode::Usb,
        channel_bw_hz: 2_800,
        raster_hz: 1_000,
        service: "Amateur",
    },
    BandAllocation {
        name: "ham:10m",
        tag: "10m",
        start_hz: 28_000_000,
        end_hz: 29_700_000,
        default_mode: pb::DemodMode::Usb,
        channel_bw_hz: 2_800,
        raster_hz: 1_000,
        service: "Amateur",
    },
    BandAllocation {
        name: "hf",
        tag: "hf",
        start_hz: 500_000,
        end_hz: 30_000_000,
        default_mode: pb::DemodMode::Am,
        channel_bw_hz: 10_000,
        raster_hz: 5_000,
        service: "HF",
    },
    BandAllocation {
        name: "fm",
        tag: "fm",
        start_hz: 87_500_000,
        end_hz: 108_000_000,
        default_mode: pb::DemodMode::WfmMpx,
        channel_bw_hz: 200_000,
        raster_hz: 200_000,
        service: "Broadcast",
    },
    BandAllocation {
        name: "airband",
        tag: "airband",
        start_hz: 118_000_000,
        end_hz: 137_000_000,
        default_mode: pb::DemodMode::Am,
        channel_bw_hz: 25_000,
        raster_hz: 25_000,
        service: "Aviation",
    },
    BandAllocation {
        name: "ham:2m",
        tag: "2m",
        start_hz: 144_000_000,
        end_hz: 148_000_000,
        default_mode: pb::DemodMode::Nfm,
        channel_bw_hz: 25_000,
        raster_hz: 5_000,
        service: "Amateur",
    },
    BandAllocation {
        name: "marine",
        tag: "marine",
        start_hz: 156_000_000,
        end_hz: 162_025_000,
        default_mode: pb::DemodMode::Nfm,
        channel_bw_hz: 25_000,
        raster_hz: 25_000,
        service: "Marine",
    },
    BandAllocation {
        name: "noaa",
        tag: "noaa",
        start_hz: 162_400_000,
        end_hz: 162_550_000,
        default_mode: pb::DemodMode::Nfm,
        channel_bw_hz: 25_000,
        raster_hz: 25_000,
        service: "Weather",
    },
    BandAllocation {
        name: "ism:433",
        tag: "ism433",
        start_hz: 433_050_000,
        end_hz: 434_790_000,
        default_mode: pb::DemodMode::RawIq,
        channel_bw_hz: 250_000,
        raster_hz: 25_000,
        service: "ISM",
    },
    BandAllocation {
        name: "ham:70cm",
        tag: "70cm",
        start_hz: 420_000_000,
        end_hz: 450_000_000,
        default_mode: pb::DemodMode::Nfm,
        channel_bw_hz: 12_500,
        raster_hz: 12_500,
        service: "Amateur",
    },
    BandAllocation {
        name: "gmrs",
        tag: "gmrs",
        start_hz: 462_500_000,
        end_hz: 467_800_000,
        default_mode: pb::DemodMode::Nfm,
        channel_bw_hz: 25_000,
        raster_hz: 25_000,
        service: "GMRS/FRS",
    },
    BandAllocation {
        name: "ism:915",
        tag: "ism915",
        start_hz: 902_000_000,
        end_hz: 928_000_000,
        default_mode: pb::DemodMode::RawIq,
        channel_bw_hz: 250_000,
        raster_hz: 25_000,
        service: "ISM",
    },
    BandAllocation {
        name: "adsb",
        tag: "adsb",
        start_hz: 1_089_000_000,
        end_hz: 1_091_000_000,
        default_mode: pb::DemodMode::RawAdsb,
        channel_bw_hz: 2_000_000,
        raster_hz: 1_000_000,
        service: "Aviation",
    },
];

/// Region 1 (Europe / Africa): 2m 144–146 MHz, 70cm 430–440 MHz, FM 87.5–108 MHz (100 kHz raster),
/// ISM 868 MHz, APRS 144.800 MHz.
pub const REGION1_ALLOCATIONS: &[BandAllocation] = &[
    BandAllocation {
        name: "ham:160m",
        tag: "160m",
        start_hz: 1_810_000,
        end_hz: 2_000_000,
        default_mode: pb::DemodMode::Lsb,
        channel_bw_hz: 2_800,
        raster_hz: 1_000,
        service: "Amateur",
    },
    BandAllocation {
        name: "ham:80m",
        tag: "80m",
        start_hz: 3_500_000,
        end_hz: 3_800_000,
        default_mode: pb::DemodMode::Lsb,
        channel_bw_hz: 2_800,
        raster_hz: 1_000,
        service: "Amateur",
    },
    BandAllocation {
        name: "ham:60m",
        tag: "60m",
        start_hz: 5_351_500,
        end_hz: 5_366_500,
        default_mode: pb::DemodMode::Usb,
        channel_bw_hz: 2_800,
        raster_hz: 500,
        service: "Amateur",
    },
    BandAllocation {
        name: "ham:40m",
        tag: "40m",
        start_hz: 7_000_000,
        end_hz: 7_200_000,
        default_mode: pb::DemodMode::Lsb,
        channel_bw_hz: 2_800,
        raster_hz: 1_000,
        service: "Amateur",
    },
    BandAllocation {
        name: "ham:30m",
        tag: "30m",
        start_hz: 10_100_000,
        end_hz: 10_150_000,
        default_mode: pb::DemodMode::Usb,
        channel_bw_hz: 2_800,
        raster_hz: 1_000,
        service: "Amateur",
    },
    BandAllocation {
        name: "ham:20m",
        tag: "20m",
        start_hz: 14_000_000,
        end_hz: 14_350_000,
        default_mode: pb::DemodMode::Usb,
        channel_bw_hz: 2_800,
        raster_hz: 1_000,
        service: "Amateur",
    },
    BandAllocation {
        name: "ham:17m",
        tag: "17m",
        start_hz: 18_068_000,
        end_hz: 18_168_000,
        default_mode: pb::DemodMode::Usb,
        channel_bw_hz: 2_800,
        raster_hz: 1_000,
        service: "Amateur",
    },
    BandAllocation {
        name: "ham:15m",
        tag: "15m",
        start_hz: 21_000_000,
        end_hz: 21_450_000,
        default_mode: pb::DemodMode::Usb,
        channel_bw_hz: 2_800,
        raster_hz: 1_000,
        service: "Amateur",
    },
    BandAllocation {
        name: "ham:12m",
        tag: "12m",
        start_hz: 24_890_000,
        end_hz: 24_990_000,
        default_mode: pb::DemodMode::Usb,
        channel_bw_hz: 2_800,
        raster_hz: 1_000,
        service: "Amateur",
    },
    BandAllocation {
        name: "ham:10m",
        tag: "10m",
        start_hz: 28_000_000,
        end_hz: 29_700_000,
        default_mode: pb::DemodMode::Usb,
        channel_bw_hz: 2_800,
        raster_hz: 1_000,
        service: "Amateur",
    },
    BandAllocation {
        name: "hf",
        tag: "hf",
        start_hz: 500_000,
        end_hz: 30_000_000,
        default_mode: pb::DemodMode::Am,
        channel_bw_hz: 10_000,
        raster_hz: 5_000,
        service: "HF",
    },
    BandAllocation {
        name: "fm",
        tag: "fm",
        start_hz: 87_500_000,
        end_hz: 108_000_000,
        default_mode: pb::DemodMode::WfmMpx,
        channel_bw_hz: 200_000,
        raster_hz: 100_000,
        service: "Broadcast",
    },
    BandAllocation {
        name: "airband",
        tag: "airband",
        start_hz: 118_000_000,
        end_hz: 137_000_000,
        default_mode: pb::DemodMode::Am,
        channel_bw_hz: 25_000,
        raster_hz: 8_333,
        service: "Aviation",
    },
    BandAllocation {
        name: "ham:2m",
        tag: "2m",
        start_hz: 144_000_000,
        end_hz: 146_000_000,
        default_mode: pb::DemodMode::Nfm,
        channel_bw_hz: 12_500,
        raster_hz: 12_500,
        service: "Amateur",
    },
    BandAllocation {
        name: "marine",
        tag: "marine",
        start_hz: 156_000_000,
        end_hz: 162_025_000,
        default_mode: pb::DemodMode::Nfm,
        channel_bw_hz: 25_000,
        raster_hz: 25_000,
        service: "Marine",
    },
    BandAllocation {
        name: "ism:433",
        tag: "ism433",
        start_hz: 433_050_000,
        end_hz: 434_790_000,
        default_mode: pb::DemodMode::RawIq,
        channel_bw_hz: 250_000,
        raster_hz: 25_000,
        service: "ISM",
    },
    BandAllocation {
        name: "ham:70cm",
        tag: "70cm",
        start_hz: 430_000_000,
        end_hz: 440_000_000,
        default_mode: pb::DemodMode::Nfm,
        channel_bw_hz: 12_500,
        raster_hz: 12_500,
        service: "Amateur",
    },
    BandAllocation {
        name: "ism:868",
        tag: "ism868",
        start_hz: 863_000_000,
        end_hz: 870_000_000,
        default_mode: pb::DemodMode::RawIq,
        channel_bw_hz: 250_000,
        raster_hz: 25_000,
        service: "ISM",
    },
    BandAllocation {
        name: "adsb",
        tag: "adsb",
        start_hz: 1_089_000_000,
        end_hz: 1_091_000_000,
        default_mode: pb::DemodMode::RawAdsb,
        channel_bw_hz: 2_000_000,
        raster_hz: 1_000_000,
        service: "Aviation",
    },
];

/// Region 3 (Asia-Pacific): 2m 144–148 MHz, 70cm 430–440 MHz, ISM 915–928 MHz, APRS 145.175 MHz.
pub const REGION3_ALLOCATIONS: &[BandAllocation] = &[
    BandAllocation {
        name: "ham:160m",
        tag: "160m",
        start_hz: 1_800_000,
        end_hz: 2_000_000,
        default_mode: pb::DemodMode::Lsb,
        channel_bw_hz: 2_800,
        raster_hz: 1_000,
        service: "Amateur",
    },
    BandAllocation {
        name: "ham:80m",
        tag: "80m",
        start_hz: 3_500_000,
        end_hz: 3_900_000,
        default_mode: pb::DemodMode::Lsb,
        channel_bw_hz: 2_800,
        raster_hz: 1_000,
        service: "Amateur",
    },
    BandAllocation {
        name: "ham:40m",
        tag: "40m",
        start_hz: 7_000_000,
        end_hz: 7_300_000,
        default_mode: pb::DemodMode::Lsb,
        channel_bw_hz: 2_800,
        raster_hz: 1_000,
        service: "Amateur",
    },
    BandAllocation {
        name: "ham:30m",
        tag: "30m",
        start_hz: 10_100_000,
        end_hz: 10_150_000,
        default_mode: pb::DemodMode::Usb,
        channel_bw_hz: 2_800,
        raster_hz: 1_000,
        service: "Amateur",
    },
    BandAllocation {
        name: "ham:20m",
        tag: "20m",
        start_hz: 14_000_000,
        end_hz: 14_350_000,
        default_mode: pb::DemodMode::Usb,
        channel_bw_hz: 2_800,
        raster_hz: 1_000,
        service: "Amateur",
    },
    BandAllocation {
        name: "ham:17m",
        tag: "17m",
        start_hz: 18_068_000,
        end_hz: 18_168_000,
        default_mode: pb::DemodMode::Usb,
        channel_bw_hz: 2_800,
        raster_hz: 1_000,
        service: "Amateur",
    },
    BandAllocation {
        name: "ham:15m",
        tag: "15m",
        start_hz: 21_000_000,
        end_hz: 21_450_000,
        default_mode: pb::DemodMode::Usb,
        channel_bw_hz: 2_800,
        raster_hz: 1_000,
        service: "Amateur",
    },
    BandAllocation {
        name: "ham:12m",
        tag: "12m",
        start_hz: 24_890_000,
        end_hz: 24_990_000,
        default_mode: pb::DemodMode::Usb,
        channel_bw_hz: 2_800,
        raster_hz: 1_000,
        service: "Amateur",
    },
    BandAllocation {
        name: "ham:10m",
        tag: "10m",
        start_hz: 28_000_000,
        end_hz: 29_700_000,
        default_mode: pb::DemodMode::Usb,
        channel_bw_hz: 2_800,
        raster_hz: 1_000,
        service: "Amateur",
    },
    BandAllocation {
        name: "hf",
        tag: "hf",
        start_hz: 500_000,
        end_hz: 30_000_000,
        default_mode: pb::DemodMode::Am,
        channel_bw_hz: 10_000,
        raster_hz: 5_000,
        service: "HF",
    },
    BandAllocation {
        name: "fm",
        tag: "fm",
        start_hz: 87_500_000,
        end_hz: 108_000_000,
        default_mode: pb::DemodMode::WfmMpx,
        channel_bw_hz: 200_000,
        raster_hz: 100_000,
        service: "Broadcast",
    },
    BandAllocation {
        name: "airband",
        tag: "airband",
        start_hz: 118_000_000,
        end_hz: 137_000_000,
        default_mode: pb::DemodMode::Am,
        channel_bw_hz: 25_000,
        raster_hz: 25_000,
        service: "Aviation",
    },
    BandAllocation {
        name: "ham:2m",
        tag: "2m",
        start_hz: 144_000_000,
        end_hz: 148_000_000,
        default_mode: pb::DemodMode::Nfm,
        channel_bw_hz: 25_000,
        raster_hz: 12_500,
        service: "Amateur",
    },
    BandAllocation {
        name: "marine",
        tag: "marine",
        start_hz: 156_000_000,
        end_hz: 162_025_000,
        default_mode: pb::DemodMode::Nfm,
        channel_bw_hz: 25_000,
        raster_hz: 25_000,
        service: "Marine",
    },
    BandAllocation {
        name: "ism:433",
        tag: "ism433",
        start_hz: 433_050_000,
        end_hz: 434_790_000,
        default_mode: pb::DemodMode::RawIq,
        channel_bw_hz: 250_000,
        raster_hz: 25_000,
        service: "ISM",
    },
    BandAllocation {
        name: "ham:70cm",
        tag: "70cm",
        start_hz: 430_000_000,
        end_hz: 440_000_000,
        default_mode: pb::DemodMode::Nfm,
        channel_bw_hz: 12_500,
        raster_hz: 12_500,
        service: "Amateur",
    },
    BandAllocation {
        name: "ism:915",
        tag: "ism915",
        start_hz: 915_000_000,
        end_hz: 928_000_000,
        default_mode: pb::DemodMode::RawIq,
        channel_bw_hz: 250_000,
        raster_hz: 25_000,
        service: "ISM",
    },
    BandAllocation {
        name: "adsb",
        tag: "adsb",
        start_hz: 1_089_000_000,
        end_hz: 1_091_000_000,
        default_mode: pb::DemodMode::RawAdsb,
        channel_bw_hz: 2_000_000,
        raster_hz: 1_000_000,
        service: "Aviation",
    },
];

impl BandPlan {
    pub const fn for_region(region: ItuRegion) -> Self {
        match region {
            ItuRegion::Region1 => Self {
                region,
                allocations: REGION1_ALLOCATIONS,
                aprs_freq_hz: APRS_REGION1_FREQ_HZ,
                ft8_dials_hz: FT8_DIAL_FREQS_HZ,
                ft4_dials_hz: FT4_DIAL_FREQS_HZ,
                wspr_dials_hz: WSPR_DIAL_FREQS_HZ,
            },
            ItuRegion::Region2 => Self {
                region,
                allocations: REGION2_ALLOCATIONS,
                aprs_freq_hz: APRS_REGION2_FREQ_HZ,
                ft8_dials_hz: FT8_DIAL_FREQS_HZ,
                ft4_dials_hz: FT4_DIAL_FREQS_HZ,
                wspr_dials_hz: WSPR_DIAL_FREQS_HZ,
            },
            ItuRegion::Region3 => Self {
                region,
                allocations: REGION3_ALLOCATIONS,
                aprs_freq_hz: APRS_REGION3_FREQ_HZ,
                ft8_dials_hz: FT8_DIAL_FREQS_HZ,
                ft4_dials_hz: FT4_DIAL_FREQS_HZ,
                wspr_dials_hz: WSPR_DIAL_FREQS_HZ,
            },
        }
    }

    /// Narrowest enclosing allocation for `freq_hz` in this region.
    pub fn band_for_freq(&self, freq_hz: u64) -> Option<&'static BandAllocation> {
        self.allocations
            .iter()
            .filter(|a| (a.start_hz..=a.end_hz).contains(&freq_hz))
            .min_by_key(|a| a.end_hz.saturating_sub(a.start_hz))
    }

    /// Resolves a band by name or tag (case/separator insensitive).
    pub fn named_band(&self, raw: &str) -> Option<&'static BandAllocation> {
        let squash = |s: &str| -> String {
            s.trim()
                .chars()
                .filter(|c| !matches!(c, ':' | '_' | '-' | ' '))
                .map(|c| c.to_ascii_lowercase())
                .collect()
        };
        let wanted = squash(raw);
        if wanted.is_empty() {
            return None;
        }
        self.allocations
            .iter()
            .find(|a| squash(a.name) == wanted || squash(a.tag) == wanted)
    }

    /// Looks up a frequency-range-keyed value from `table` (choosing the narrowest enclosing span).
    pub fn lookup_freq_range(
        table: &[pb::FreqRangeValue],
        freq_hz: u64,
    ) -> Option<&pb::FreqRangeValue> {
        table
            .iter()
            .filter(|r| r.start_hz <= freq_hz && freq_hz <= r.end_hz && r.value_db.is_finite())
            .min_by_key(|r| r.end_hz.saturating_sub(r.start_hz))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CANONICAL_BAND_EDGES, canonical_band_for_freq};

    #[test]
    fn region2_plan_matches_canonical_edges_at_every_frequency() {
        let r2 = BandPlan::for_region(ItuRegion::Region2);
        assert_eq!(r2.allocations.len(), CANONICAL_BAND_EDGES.len());
        let mut f = 500_000u64;
        while f <= 1_766_000_000 {
            assert_eq!(
                r2.band_for_freq(f).map(|a| a.tag),
                canonical_band_for_freq(f),
                "mismatch at {f} Hz"
            );
            f += 25_000;
        }
    }

    #[test]
    fn region1_plan_has_european_2m_fm_and_aprs() {
        let r1 = BandPlan::for_region(ItuRegion::Region1);
        assert_eq!(r1.aprs_freq_hz, 144_800_000);
        assert_eq!(r1.band_for_freq(87_500_000).map(|a| a.tag), Some("fm"));
        assert_eq!(r1.band_for_freq(144_800_000).map(|a| a.tag), Some("2m"));
        assert_eq!(r1.band_for_freq(146_520_000), None); // 2m ends at 146 MHz in Region 1
        assert_eq!(r1.band_for_freq(868_300_000).map(|a| a.tag), Some("ism868"));
    }
}
