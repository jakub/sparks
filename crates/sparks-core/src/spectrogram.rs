use std::collections::BTreeMap;

use serde::Serialize;

use crate::storage::SpectrumTile;

const WIDTH: usize = 256;
const MIN_HEIGHT: usize = 64;
const MAX_HEIGHT: usize = 512;
const STOPS: [(f32, [u8; 3]); 5] = [
    (0.0, [68, 1, 84]),
    (0.25, [59, 82, 139]),
    (0.5, [33, 145, 140]),
    (0.75, [94, 201, 98]),
    (1.0, [253, 231, 37]),
];
const NO_DATA: [u8; 3] = [18, 18, 22];

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct RfFeatures {
    pub data_source: &'static str,
    pub tiles_used: usize,
    pub time_span_secs: i64,
    pub freq_hz: u64,
    pub bw_hz: u32,
    pub peak_db: Option<f32>,
    pub noise_floor_db: Option<f32>,
    pub snr_db: Option<f32>,
    pub occupied_bw_hz: Option<u64>,
    pub bin_width_hz: Option<u32>,
    pub resolution_limited: bool,
    pub duty_cycle: Option<f32>,
    pub modulation_hint: &'static str,
}

fn colormap(t: f32) -> [u8; 3] {
    let t = t.clamp(0.0, 1.0);
    for w in STOPS.windows(2) {
        let ((t0, c0), (t1, c1)) = (w[0], w[1]);
        if t <= t1 {
            let f = (t - t0) / (t1 - t0);
            return std::array::from_fn(|i| {
                (c0[i] as f32 + (c1[i] as f32 - c0[i] as f32) * f).round() as u8
            });
        }
    }
    STOPS[STOPS.len() - 1].1
}

fn sample(tile: &SpectrumTile, freq: i64) -> Option<i16> {
    let (lo, hi) = tile.span_hz();
    if freq < lo || freq >= hi || tile.bin_width_hz <= 0 {
        return None;
    }
    let idx = ((freq - lo) / tile.bin_width_hz as i64) as usize;
    tile.max_db_x10.get(idx).copied()
}

pub fn render_png(
    tiles: &[SpectrumTile],
    lo_hz: i64,
    hi_hz: i64,
) -> Result<Vec<u8>, png::EncodingError> {
    let rows = tiles.len().max(1);
    let height = rows.clamp(MIN_HEIGHT, MAX_HEIGHT);
    let span = (hi_hz - lo_hz).max(1);
    let grid: Vec<Vec<Option<i16>>> = tiles
        .iter()
        .map(|t| {
            (0..WIDTH)
                .map(|x| sample(t, lo_hz + span * x as i64 / WIDTH as i64))
                .collect()
        })
        .collect();
    let values = grid.iter().flatten().flatten();
    let (min, max) = values.fold((i16::MAX, i16::MIN), |(a, b), &v| (a.min(v), b.max(v)));
    let range = f32::from(max.saturating_sub(min)).max(1.0);
    let mut data = Vec::with_capacity(WIDTH * height * 3);
    for y in 0..height {
        let row = grid.get(y * rows / height);
        for x in 0..WIDTH {
            let px = row.and_then(|r| r[x]).map_or(NO_DATA, |v| {
                colormap(f32::from(v.saturating_sub(min)) / range)
            });
            data.extend_from_slice(&px);
        }
    }
    let mut out = Vec::new();
    {
        let mut enc = png::Encoder::new(&mut out, WIDTH as u32, height as u32);
        enc.set_color(png::ColorType::Rgb);
        enc.set_depth(png::BitDepth::Eight);
        let mut writer = enc.write_header()?;
        writer.write_image_data(&data)?;
    }
    Ok(out)
}

const COARSE_TILE_MIN_BIN_HZ: u32 = 4_000;
const COARSE_TILE_MAX_BW_HZ: u64 = 25_000;
const OCCUPANCY_MARGIN_DB_X10: i16 = 60;

fn is_resolution_limited(occupied_bw_hz: Option<u64>, bin_width_hz: Option<u32>) -> bool {
    matches!(
        (occupied_bw_hz, bin_width_hz),
        (Some(b), Some(w)) if b > 0 && b <= 2 * u64::from(w)
    )
}

fn modulation_hint(occupied_bw_hz: Option<u64>, bin_width_hz: Option<u32>) -> &'static str {
    let coarse_limited = is_resolution_limited(occupied_bw_hz, bin_width_hz)
        && bin_width_hz.is_some_and(|w| w >= COARSE_TILE_MIN_BIN_HZ);
    match occupied_bw_hz {
        None | Some(0) => "no signal above floor",
        Some(b) if coarse_limited && b <= COARSE_TILE_MAX_BW_HZ => {
            "narrowband (AM / NFM / CW — coarse PSD tile)"
        }
        Some(_) if coarse_limited => "unclassified (coarse PSD tile)",
        Some(b) if b <= 3_000 => "narrow carrier (CW / narrowband data)",
        Some(b) if b <= 12_500 => "narrow voice (AM airband / NFM)",
        Some(b) if b <= 30_000 => "wide NFM or digital voice",
        Some(b) if b <= 250_000 => "broadcast WFM or wideband data",
        Some(_) => "wideband emission (multiple carriers or digital)",
    }
}

fn lower_median<T: Ord + Copy>(mut v: Vec<T>) -> Option<T> {
    if v.is_empty() {
        return None;
    }
    let mid = (v.len() - 1) / 2;
    Some(*v.select_nth_unstable(mid).1)
}

fn tile_contiguous_occupied_hz(
    tile: &SpectrumTile,
    in_lo: i64,
    in_hi: i64,
    near_lo: i64,
    near_hi: i64,
    threshold: i16,
) -> Option<(i16, u64)> {
    let w = i64::from(tile.bin_width_hz);
    let len = tile.p50_db_x10.len().min(tile.p95_db_x10.len());
    let mut best: Option<(usize, i16)> = None;
    for i in 0..len {
        let bf = tile.bin_freq_hz(i);
        let edge_lo = bf - w / 2;
        if edge_lo < in_hi && edge_lo + w > in_lo {
            let p95 = tile.p95_db_x10[i];
            if best.is_none_or(|(_, b)| p95 > b) {
                best = Some((i, p95));
            }
        }
    }
    let (peak_idx, peak_p95) = best?;
    if peak_p95 < threshold {
        return Some((peak_p95, 0));
    }
    let mut lo = peak_idx;
    while lo > 0 {
        let prev = lo - 1;
        if tile.bin_freq_hz(prev) < near_lo || tile.p95_db_x10[prev] < threshold {
            break;
        }
        lo = prev;
    }
    let mut hi = peak_idx;
    while hi + 1 < len {
        let next = hi + 1;
        if tile.bin_freq_hz(next) > near_hi || tile.p95_db_x10[next] < threshold {
            break;
        }
        hi = next;
    }
    let count = (hi - lo + 1) as u64;
    Some((peak_p95, count * w as u64))
}

pub fn features(tiles: &[SpectrumTile], freq_hz: u64, bw_hz: u32) -> RfFeatures {
    let f = freq_hz as i64;
    let bw = i64::from(bw_hz.max(1));
    let in_lo = f - bw / 2;
    let in_hi = in_lo + bw;
    let half = bw / 2;

    struct TileMeasure<'a> {
        receiver_id: &'a str,
        floor: i16,
        peak: i16,
        p95_snr: i16,
        peak_snr: i16,
        occupied_bw_hz: u64,
        bin_width_hz: u32,
    }

    let mut occ_by_rx: BTreeMap<&str, Vec<i16>> = BTreeMap::new();
    let mut occ_all = Vec::new();
    let mut measures: Vec<TileMeasure<'_>> = Vec::new();
    let mut fallback_floors: Vec<i16> = Vec::new();
    let mut fallback_peaks: Vec<i16> = Vec::new();
    let mut covering_widths: Vec<u32> = Vec::new();

    for t in tiles {
        if t.bin_width_hz <= 0 {
            continue;
        }
        let w = i64::from(t.bin_width_hz);
        let near_half = (4 * half).max(20_000).max(6 * w);
        let (near_lo, near_hi) = (f - near_half, f + near_half);
        let mut tile_floor_samples = Vec::new();
        let mut tile_peak: Option<i16> = None;
        let mut overlaps_channel = false;
        for i in 0..t.p50_db_x10.len() {
            let bf = t.bin_freq_hz(i);
            if bf < near_lo || bf > near_hi {
                continue;
            }
            tile_floor_samples.push(t.p50_db_x10[i]);
            let edge_lo = bf - w / 2;
            if edge_lo < in_hi && edge_lo + w > in_lo {
                overlaps_channel = true;
                if let Some(m) = t.max_db_x10.get(i) {
                    tile_peak = Some(tile_peak.map_or(*m, |p| p.max(*m)));
                }
                if let Some(o) = t.occ_pct.get(i) {
                    occ_by_rx
                        .entry(t.receiver_id.as_str())
                        .or_default()
                        .push(*o);
                    occ_all.push(*o);
                }
            }
        }
        let Some(tile_floor) = lower_median(tile_floor_samples) else {
            continue;
        };
        fallback_floors.push(tile_floor);
        if !overlaps_channel {
            continue;
        }
        covering_widths.push(t.bin_width_hz as u32);
        if let Some(pk) = tile_peak {
            fallback_peaks.push(pk);
        }
        // Compute occupied bandwidth against THIS tile's own noise floor so mixing receivers
        // with different noise floors (e.g., virtual stub vs physical dongle) cannot inflate BW/SNR.
        let threshold = tile_floor.saturating_add(OCCUPANCY_MARGIN_DB_X10);
        if let Some((p95, bw_occ)) =
            tile_contiguous_occupied_hz(t, in_lo, in_hi, near_lo, near_hi, threshold)
        {
            let pk = tile_peak.unwrap_or(p95);
            measures.push(TileMeasure {
                receiver_id: t.receiver_id.as_str(),
                floor: tile_floor,
                peak: pk,
                p95_snr: p95.saturating_sub(tile_floor),
                peak_snr: pk.saturating_sub(tile_floor),
                occupied_bw_hz: bw_occ,
                bin_width_hz: t.bin_width_hz as u32,
            });
        }
    }

    let best = measures.into_iter().max_by(|a, b| {
        a.p95_snr
            .cmp(&b.p95_snr)
            .then_with(|| a.peak_snr.cmp(&b.peak_snr))
            .then_with(|| b.bin_width_hz.cmp(&a.bin_width_hz))
    });
    let (peak, floor, occupied, bin_width_hz, occ) = match best {
        Some(m) => (
            Some(m.peak),
            Some(m.floor),
            Some(m.occupied_bw_hz),
            Some(m.bin_width_hz),
            occ_by_rx.remove(m.receiver_id).unwrap_or(occ_all),
        ),
        None => (
            fallback_peaks.into_iter().max(),
            lower_median(fallback_floors),
            None,
            lower_median(covering_widths),
            occ_all,
        ),
    };
    let span = match (
        tiles.iter().map(|t| t.ts).min(),
        tiles.iter().map(|t| t.ts).max(),
    ) {
        (Some(a), Some(b)) => (b - a).num_seconds(),
        _ => 0,
    };
    RfFeatures {
        data_source: if tiles.is_empty() {
            "none"
        } else {
            "spectrum_bins"
        },
        tiles_used: tiles.len(),
        time_span_secs: span,
        freq_hz,
        bw_hz,
        peak_db: peak.map(|p| f32::from(p) / 10.0),
        noise_floor_db: floor.map(|p| f32::from(p) / 10.0),
        snr_db: peak
            .zip(floor)
            .map(|(p, fl)| f32::from(p.saturating_sub(fl)) / 10.0),
        occupied_bw_hz: occupied,
        bin_width_hz,
        resolution_limited: is_resolution_limited(occupied, bin_width_hz),
        duty_cycle: (!occ.is_empty())
            .then(|| occ.iter().map(|&o| f32::from(o)).sum::<f32>() / occ.len() as f32 / 100.0),
        modulation_hint: modulation_hint(occupied, bin_width_hz),
    }
}

pub const DEFAULT_MIN_BASELINE_BIN_TILES: usize = 10;
pub const MATURE_BASELINE_MIN_TILES: usize = 60;

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct BaselineAnomaly {
    pub band: String,
    pub freq_hz: i64,
    pub bin_width_hz: i32,
    pub recent_occ_pct: f32,
    pub baseline_occ_pct: f32,
    pub delta_occ_pct: f32,
    pub recent_p95_db: f32,
    pub baseline_p95_db: Option<f32>,
    pub delta_p95_db: Option<f32>,
    pub recent_tiles: usize,
    pub baseline_tiles: usize,
    pub status: &'static str,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct BaselineDiffReport {
    pub anomalies: Vec<BaselineAnomaly>,
    pub recent_tiles: usize,
    pub baseline_tiles: usize,
    pub baseline_span_hours: f64,
    pub baseline_mature: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

#[derive(Default)]
struct BinAccum {
    occ_sum: f64,
    p95_sum: f64,
    sample_count: usize,
    tile_count: usize,
    last_tile_idx: Option<usize>,
    bin_width_hz: i32,
}

/// A receiver-scoped span (`freq_hz +/- half_bw_hz`) whose PSD bins are ignored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BinMask {
    pub receiver_id: String,
    pub freq_hz: i64,
    pub half_bw_hz: i64,
}

fn bin_masked(masks: &[BinMask], receiver_id: &str, center: i64, bin_width: i64) -> bool {
    let (lo, hi) = (center - bin_width / 2, center + bin_width / 2);
    masks.iter().any(|m| {
        m.receiver_id == receiver_id
            && lo <= m.freq_hz + m.half_bw_hz
            && hi >= m.freq_hz - m.half_bw_hz
    })
}

fn accumulate_bins(tiles: &[SpectrumTile], masks: &[BinMask]) -> BTreeMap<(String, i64), BinAccum> {
    let mut map: BTreeMap<(String, i64), BinAccum> = BTreeMap::new();
    for (tile_idx, tile) in tiles.iter().enumerate() {
        let bw = i64::from(tile.bin_width_hz);
        if bw <= 0 {
            continue;
        }
        let n = tile.occ_pct.len().min(tile.p95_db_x10.len());
        if n == 0 {
            continue;
        }
        let (lo, _) = tile.span_hz();
        // Snap bin centers onto a consistent 25 kHz grid (or tile bin width if coarser)
        // so tiles with slightly shifted centers still compare cleanly.
        let grid = bw.max(25_000);
        for i in 0..n {
            let center = lo + i as i64 * bw + bw / 2;
            if !masks.is_empty() && bin_masked(masks, &tile.receiver_id, center, bw) {
                continue;
            }
            let bucket = (center / grid) * grid;
            let entry = map.entry((tile.band.clone(), bucket)).or_default();
            entry.occ_sum += f64::from(tile.occ_pct[i]);
            entry.p95_sum += f64::from(tile.p95_db_x10[i]) / 10.0;
            entry.sample_count += 1;
            if entry.last_tile_idx != Some(tile_idx) {
                entry.last_tile_idx = Some(tile_idx);
                entry.tile_count += 1;
            }
            if entry.bin_width_hz == 0 {
                entry.bin_width_hz = grid as i32;
            }
        }
    }
    map
}

/// Compare recent spectrum occupancy and p95 power against a historical baseline window
/// to flag newly active emitters or elevated channels, while reporting baseline maturity.
#[allow(clippy::too_many_arguments)]
pub fn compute_baseline_diff_report(
    recent: &[SpectrumTile],
    baseline: &[SpectrumTile],
    baseline_total_tiles: Option<usize>,
    baseline_span_hours_override: Option<f64>,
    requested_baseline_hours: f64,
    min_delta_occ_pct: f32,
    min_delta_db: f32,
    min_baseline_bin_tiles: usize,
    require_mature: bool,
    limit: usize,
) -> BaselineDiffReport {
    compute_baseline_diff_report_masked(
        recent,
        baseline,
        baseline_total_tiles,
        baseline_span_hours_override,
        requested_baseline_hours,
        min_delta_occ_pct,
        min_delta_db,
        min_baseline_bin_tiles,
        require_mature,
        limit,
        &[],
    )
}

/// [`compute_baseline_diff_report`] ignoring every bin a birdie mask covers on its receiver, in
/// both windows, so a known spur never reads as a new or elevated emitter.
#[allow(clippy::too_many_arguments)]
pub fn compute_baseline_diff_report_masked(
    recent: &[SpectrumTile],
    baseline: &[SpectrumTile],
    baseline_total_tiles: Option<usize>,
    baseline_span_hours_override: Option<f64>,
    requested_baseline_hours: f64,
    min_delta_occ_pct: f32,
    min_delta_db: f32,
    min_baseline_bin_tiles: usize,
    require_mature: bool,
    limit: usize,
    masks: &[BinMask],
) -> BaselineDiffReport {
    let recent_tiles = recent.len();
    let baseline_tiles = baseline_total_tiles.unwrap_or(baseline.len());
    let baseline_span_hours = baseline_span_hours_override.unwrap_or_else(|| {
        match (
            baseline.iter().map(|t| t.ts).min(),
            baseline.iter().map(|t| t.ts).max(),
        ) {
            (Some(lo), Some(hi)) => {
                let span_secs = (hi - lo).num_seconds().max(0) as f64;
                ((span_secs / 3600.0) * 100.0).round() / 100.0
            }
            _ => 0.0,
        }
    });
    let required_span_hours = (requested_baseline_hours.max(0.0) * 0.25).clamp(0.5, 4.0);
    let baseline_mature =
        baseline_tiles >= MATURE_BASELINE_MIN_TILES && baseline_span_hours >= required_span_hours;

    let immature_note = (!baseline_mature).then(|| {
        if require_mature {
            format!(
                "Baseline immature ({baseline_span_hours:.2}h / {baseline_tiles} tiles observed; need >= {required_span_hours:.1}h and >= {MATURE_BASELINE_MIN_TILES} tiles). Anomalies suppressed until baseline matures."
            )
        } else {
            format!(
                "Baseline immature ({baseline_span_hours:.2}h / {baseline_tiles} tiles observed; recommended >= {required_span_hours:.1}h and >= {MATURE_BASELINE_MIN_TILES} tiles)."
            )
        }
    });

    if recent.is_empty()
        || baseline.is_empty()
        || limit == 0
        || (require_mature && !baseline_mature)
    {
        return BaselineDiffReport {
            anomalies: Vec::new(),
            recent_tiles,
            baseline_tiles,
            baseline_span_hours,
            baseline_mature,
            note: immature_note,
        };
    }

    let min_bin_tiles = min_baseline_bin_tiles.max(1);
    let rec_map = accumulate_bins(recent, masks);
    let base_map = accumulate_bins(baseline, masks);

    let mut out = Vec::new();
    for ((band, freq_hz), r) in rec_map {
        if r.sample_count == 0 {
            continue;
        }
        let recent_occ = (r.occ_sum / r.sample_count as f64) as f32;
        let recent_p95 = (r.p95_sum / r.sample_count as f64) as f32;
        let Some(b) = base_map
            .get(&(band.clone(), freq_hz))
            .filter(|b| b.sample_count > 0 && b.tile_count >= min_bin_tiles)
        else {
            // Do not fabricate anomalies when the baseline has insufficient samples for this frequency bucket.
            continue;
        };
        let base_occ = (b.occ_sum / b.sample_count as f64) as f32;
        let base_p95 = (b.p95_sum / b.sample_count as f64) as f32;
        let delta_occ = recent_occ - base_occ;
        let delta_db = recent_p95 - base_p95;
        let status = if base_occ < 2.0 && recent_occ >= min_delta_occ_pct {
            "new_emitter"
        } else if delta_occ >= min_delta_occ_pct || (recent_occ >= 5.0 && delta_db >= min_delta_db)
        {
            "elevated"
        } else {
            continue;
        };
        out.push(BaselineAnomaly {
            band,
            freq_hz,
            bin_width_hz: r.bin_width_hz,
            recent_occ_pct: (recent_occ * 10.0).round() / 10.0,
            baseline_occ_pct: (base_occ * 10.0).round() / 10.0,
            delta_occ_pct: (delta_occ * 10.0).round() / 10.0,
            recent_p95_db: (recent_p95 * 10.0).round() / 10.0,
            baseline_p95_db: Some((base_p95 * 10.0).round() / 10.0),
            delta_p95_db: Some((delta_db * 10.0).round() / 10.0),
            recent_tiles: r.tile_count,
            baseline_tiles: b.tile_count,
            status,
        });
    }

    out.sort_by(|a, b| {
        b.delta_occ_pct
            .total_cmp(&a.delta_occ_pct)
            .then_with(|| {
                b.delta_p95_db
                    .unwrap_or(0.0)
                    .total_cmp(&a.delta_p95_db.unwrap_or(0.0))
            })
            .then_with(|| a.freq_hz.cmp(&b.freq_hz))
    });
    out.truncate(limit);
    BaselineDiffReport {
        anomalies: out,
        recent_tiles,
        baseline_tiles,
        baseline_span_hours,
        baseline_mature,
        note: immature_note,
    }
}

/// Compare recent spectrum occupancy and p95 power against a historical baseline window
/// to flag newly active emitters or elevated channels.
pub fn compute_baseline_diff(
    recent: &[SpectrumTile],
    baseline: &[SpectrumTile],
    min_delta_occ_pct: f32,
    min_delta_db: f32,
    limit: usize,
) -> Vec<BaselineAnomaly> {
    compute_baseline_diff_report(
        recent,
        baseline,
        None,
        None,
        0.0,
        min_delta_occ_pct,
        min_delta_db,
        1,
        false,
        limit,
    )
    .anomalies
}

pub const SPUR_MIN_TILES: usize = 10;
pub const SPUR_MAX_BW_HZ: i64 = 50_000;
pub const SPUR_DIRECTORY_GUARD_HZ: i64 = 15_000;

/// A persistent narrowband carrier on one receiver. `p50_db` is that receiver's band noise floor
/// (median bin p50), so `snr_db = p95_db - p50_db`.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct RfiSpur {
    pub receiver_id: String,
    pub site_tag: String,
    pub band: String,
    pub freq_hz: i64,
    pub est_bw_hz: i64,
    pub mean_occ_pct: f32,
    pub p95_db: f32,
    pub p50_db: f32,
    pub snr_db: f32,
    pub tiles_seen: usize,
    pub already_masked: bool,
}

/// A directory channel frequency; `site_tag` `None` (or empty) applies to every receiver.
#[derive(Debug, Clone, PartialEq)]
pub struct ListedChannel {
    pub freq_hz: i64,
    pub site_tag: Option<String>,
}

impl ListedChannel {
    fn applies_to(&self, site_tag: &str) -> bool {
        self.site_tag
            .as_deref()
            .map(str::trim)
            .is_none_or(|t| t.is_empty() || t.eq_ignore_ascii_case(site_tag.trim()))
    }
}

#[derive(Debug, Clone, Copy)]
pub struct SpurParams {
    pub min_occ_pct: f32,
    pub min_tiles: usize,
    pub max_bw_hz: i64,
    pub directory_guard_hz: i64,
    pub limit: usize,
}

impl Default for SpurParams {
    fn default() -> Self {
        Self {
            min_occ_pct: 80.0,
            min_tiles: SPUR_MIN_TILES,
            max_bw_hz: SPUR_MAX_BW_HZ,
            directory_guard_hz: SPUR_DIRECTORY_GUARD_HZ,
            limit: 50,
        }
    }
}

fn round1(v: f64) -> f32 {
    ((v * 10.0).round() / 10.0) as f32
}

/// Persistent unlisted narrowband carriers: per `(receiver, band, bin)` across tiles, bins seen
/// in at least `min_tiles` tiles with mean occupancy >= `min_occ_pct` are clustered with their
/// adjacent hot neighbours; clusters wider than `max_bw_hz` (real wideband signals) and those
/// within `directory_guard_hz` of a channel listed for the receiver's site are dropped.
pub fn detect_rfi_spurs(
    tiles: &[SpectrumTile],
    listed: &[ListedChannel],
    masks: &[BinMask],
    params: SpurParams,
) -> Vec<RfiSpur> {
    #[derive(Default)]
    struct Bin {
        tiles: usize,
        last_tile: Option<usize>,
        occ_sum: f64,
        p95_sum: f64,
        p50_sum: f64,
        samples: usize,
        width: i64,
    }
    #[derive(Default)]
    struct BinEntry {
        overall: Bin,
        /// Per-tune-window stats (keyed by center_freq_hz rounded to 50 kHz) so a spur that sits
        /// in the flat passband of one hopping window and on the attenuated skirt of another is
        /// still caught without lowering the persistence threshold.
        by_window: BTreeMap<i64, Bin>,
    }
    #[derive(Default)]
    struct Group {
        site_tag: String,
        bins: BTreeMap<i64, BinEntry>,
    }
    #[derive(Clone, Copy)]
    struct HotBin {
        freq: i64,
        occ: f64,
        p95: f64,
        tiles: usize,
        width: i64,
    }
    let record_bin = |b: &mut Bin, tile_idx: usize, bw: i64, occ: i16, p95: i16, p50: i16| {
        b.width = b.width.max(bw);
        if b.last_tile != Some(tile_idx) {
            b.last_tile = Some(tile_idx);
            b.tiles += 1;
        }
        b.occ_sum += f64::from(occ);
        b.p95_sum += f64::from(p95) / 10.0;
        b.p50_sum += f64::from(p50) / 10.0;
        b.samples += 1;
    };
    let mut groups: BTreeMap<(String, String), Group> = BTreeMap::new();
    for (tile_idx, t) in tiles.iter().enumerate() {
        let bw = i64::from(t.bin_width_hz);
        let n = t
            .occ_pct
            .len()
            .min(t.p95_db_x10.len())
            .min(t.p50_db_x10.len());
        if bw <= 0 || n == 0 {
            continue;
        }
        let band = crate::scheduler::canonicalize_band(&t.band)
            .unwrap_or(&t.band)
            .to_string();
        let g = groups.entry((t.receiver_id.clone(), band)).or_default();
        if g.site_tag.is_empty() {
            g.site_tag = t.site_tag.clone();
        }
        let win_key = (t.center_freq_hz + 25_000).div_euclid(50_000) * 50_000;
        for i in 0..n {
            let key = (t.bin_freq_hz(i) + 500).div_euclid(1_000) * 1_000;
            let entry = g.bins.entry(key).or_default();
            record_bin(
                &mut entry.overall,
                tile_idx,
                bw,
                t.occ_pct[i],
                t.p95_db_x10[i],
                t.p50_db_x10[i],
            );
            record_bin(
                entry.by_window.entry(win_key).or_default(),
                tile_idx,
                bw,
                t.occ_pct[i],
                t.p95_db_x10[i],
                t.p50_db_x10[i],
            );
        }
    }
    let mut out = Vec::new();
    let min_tiles = params.min_tiles.max(1);
    for ((receiver_id, band), g) in groups {
        let mut floors: Vec<f64> = g
            .bins
            .values()
            .filter(|e| e.overall.samples > 0)
            .map(|e| e.overall.p50_sum / e.overall.samples as f64)
            .collect();
        if floors.is_empty() {
            continue;
        }
        floors.sort_by(f64::total_cmp);
        let floor = floors[floors.len() / 2];
        let hot: Vec<HotBin> = g
            .bins
            .iter()
            .filter_map(|(&freq, entry)| {
                // Prefer the strongest qualifying tune window (catching spurs that sit in the flat
                // passband of one hopping window and on the rolloff skirt of another); fall back
                // to the overall bin aggregate when no single window meets `min_tiles`.
                let best_win = entry
                    .by_window
                    .values()
                    .filter(|b| b.samples > 0 && b.tiles >= min_tiles)
                    .max_by(|a, b| {
                        let oa = a.occ_sum / a.samples as f64;
                        let ob = b.occ_sum / b.samples as f64;
                        oa.total_cmp(&ob).then_with(|| a.tiles.cmp(&b.tiles))
                    });
                let chosen = match best_win {
                    Some(w) => w,
                    None if entry.overall.samples > 0 && entry.overall.tiles >= min_tiles => {
                        &entry.overall
                    }
                    None => return None,
                };
                let n = chosen.samples as f64;
                let hb = HotBin {
                    freq,
                    occ: chosen.occ_sum / n,
                    p95: chosen.p95_sum / n,
                    tiles: chosen.tiles,
                    width: chosen.width,
                };
                (hb.occ >= f64::from(params.min_occ_pct)).then_some(hb)
            })
            .collect();
        let mut clusters: Vec<Vec<HotBin>> = Vec::new();
        for bin in hot {
            match clusters.last_mut() {
                // Bin keys are rounded to 1 kHz, so 9375 Hz bins land 9 or 10 kHz apart.
                Some(c)
                    if c.last()
                        .is_some_and(|p| bin.freq - p.freq <= p.width.max(bin.width) + 1_000) =>
                {
                    c.push(bin)
                }
                _ => clusters.push(vec![bin]),
            }
        }
        for c in clusters {
            let (first, last) = (c[0], c[c.len() - 1]);
            let max_bin_width = c.iter().map(|b| b.width).max().unwrap_or(0);
            let width =
                ((last.freq + last.width / 2) - (first.freq - first.width / 2)).max(max_bin_width);
            if width > params.max_bw_hz {
                continue;
            }
            let peak = c
                .iter()
                .max_by(|a, b| a.p95.total_cmp(&b.p95).then(a.occ.total_cmp(&b.occ)))
                .copied()
                .unwrap_or(c[0]);
            if listed.iter().any(|l| {
                l.applies_to(&g.site_tag)
                    && (l.freq_hz - peak.freq).abs() <= params.directory_guard_hz
            }) {
                continue;
            }
            let mean_occ = c.iter().map(|b| b.occ).sum::<f64>() / c.len() as f64;
            let already_masked = masks.iter().any(|m| {
                m.receiver_id == receiver_id && (m.freq_hz - peak.freq).abs() <= m.half_bw_hz
            });
            out.push(RfiSpur {
                receiver_id: receiver_id.clone(),
                site_tag: g.site_tag.clone(),
                band: band.clone(),
                freq_hz: peak.freq,
                est_bw_hz: width,
                mean_occ_pct: round1(mean_occ),
                p95_db: round1(peak.p95),
                p50_db: round1(floor),
                snr_db: round1(peak.p95 - floor),
                tiles_seen: c.iter().map(|b| b.tiles).min().unwrap_or(0),
                already_masked,
            });
        }
    }
    out.sort_by(|a, b| {
        b.mean_occ_pct
            .total_cmp(&a.mean_occ_pct)
            .then(b.snr_db.total_cmp(&a.snr_db))
            .then(a.receiver_id.cmp(&b.receiver_id))
            .then(a.freq_hz.cmp(&b.freq_hz))
    });
    out.truncate(params.limit.max(1));
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;

    fn tile(center: i64, bins: usize, signal_bin: usize) -> SpectrumTile {
        let mut p50 = vec![-900i16; bins];
        let mut p95 = vec![-880i16; bins];
        let mut max = vec![-860i16; bins];
        let mut occ = vec![0i16; bins];
        for d in 0..2 {
            p50[signal_bin + d] = -600;
            p95[signal_bin + d] = -400;
            max[signal_bin + d] = -350;
            occ[signal_bin + d] = 40;
        }
        SpectrumTile {
            ts: Utc::now(),
            receiver_id: "v4".into(),
            site_tag: "phx".into(),
            band: "airband".into(),
            center_freq_hz: center,
            bin_width_hz: 5_000,
            observed_secs: 60,
            gain_db: 29.7,
            p50_db_x10: p50,
            p95_db_x10: p95,
            max_db_x10: max,
            occ_pct: occ,
            source: "physical".into(),
        }
    }

    #[test]
    fn renders_valid_png_and_extracts_features() {
        let tiles: Vec<_> = (0..10).map(|_| tile(119_000_000, 400, 200)).collect();
        let png = render_png(&tiles, 118_500_000, 119_500_000).unwrap();
        assert_eq!(&png[1..4], b"PNG");
        let f = features(&tiles, 119_002_500, 10_000);
        assert_eq!(f.data_source, "spectrum_bins");
        assert_eq!(f.peak_db, Some(-35.0));
        assert_eq!(f.noise_floor_db, Some(-90.0));
        assert_eq!(f.occupied_bw_hz, Some(10_000));
        assert_eq!(f.bin_width_hz, Some(5_000));
        assert!(f.resolution_limited);
        assert_eq!(
            f.modulation_hint,
            "narrowband (AM / NFM / CW — coarse PSD tile)"
        );
        assert!(f.duty_cycle.unwrap() > 0.0);
    }

    const COARSE_BIN_HZ: i32 = 9_375;
    const COARSE_CENTER: i64 = 119_200_000;

    fn coarse_tile(hot: &[usize]) -> SpectrumTile {
        let bins = 256;
        let mut p50 = vec![-900i16; bins];
        let mut p95 = vec![-880i16; bins];
        let mut max = vec![-860i16; bins];
        let mut occ = vec![0i16; bins];
        for &i in hot {
            p50[i] = -600;
            p95[i] = -400;
            max[i] = -350;
            occ[i] = 40;
        }
        SpectrumTile {
            ts: Utc::now(),
            receiver_id: "v4".into(),
            site_tag: "phx".into(),
            band: "airband".into(),
            center_freq_hz: COARSE_CENTER,
            bin_width_hz: COARSE_BIN_HZ,
            observed_secs: 60,
            gain_db: 29.7,
            p50_db_x10: p50,
            p95_db_x10: p95,
            max_db_x10: max,
            occ_pct: occ,
            source: "physical".into(),
        }
    }

    #[test]
    fn two_coarse_bins_are_resolution_limited_not_wide_nfm() {
        let tiles = vec![coarse_tile(&[127, 128])];
        let f = features(&tiles, 119_200_000, 25_000);
        assert_eq!(f.bin_width_hz, Some(9_375));
        assert_eq!(f.occupied_bw_hz, Some(18_750));
        assert!(f.resolution_limited);
        assert_ne!(f.modulation_hint, "wide NFM or digital voice");
        assert_eq!(
            f.modulation_hint,
            "narrowband (AM / NFM / CW — coarse PSD tile)"
        );
    }

    #[test]
    fn adjacent_carrier_is_not_summed_into_target_channel() {
        let tiles = vec![coarse_tile(&[127, 128, 131, 132])];
        let f = features(&tiles, 119_200_000, 25_000);
        assert_eq!(f.occupied_bw_hz, Some(18_750));
        assert!(f.resolution_limited);
    }

    #[test]
    fn four_bin_signal_is_not_resolution_limited() {
        let tiles = vec![coarse_tile(&[126, 127, 128, 129])];
        let f = features(&tiles, 119_200_000, 25_000);
        assert_eq!(f.occupied_bw_hz, Some(37_500));
        assert!(!f.resolution_limited);
        assert_eq!(f.modulation_hint, "broadcast WFM or wideband data");
    }

    #[test]
    fn channel_narrower_than_a_bin_still_samples_covering_bin() {
        let tiles = vec![coarse_tile(&[128])];
        let f = features(&tiles, (COARSE_CENTER + 6_800) as u64, 4_000);
        assert_eq!(f.peak_db, Some(-35.0));
        assert_eq!(f.noise_floor_db, Some(-90.0));
        assert_eq!(f.snr_db, Some(55.0));
        assert_eq!(f.occupied_bw_hz, Some(9_375));
        assert!((f.duty_cycle.unwrap() - 0.4).abs() < 1e-6);
        assert!(f.resolution_limited);
    }

    #[test]
    fn channel_without_hot_bin_reports_zero_occupancy() {
        let tiles = vec![coarse_tile(&[131, 132])];
        let f = features(&tiles, 119_200_000, 25_000);
        assert_eq!(f.occupied_bw_hz, Some(0));
        assert!(!f.resolution_limited);
        assert_eq!(f.modulation_hint, "no signal above floor");
    }

    #[test]
    fn empty_tiles_render_placeholder() {
        let png = render_png(&[], 0, 1).unwrap();
        assert_eq!(&png[1..4], b"PNG");
        let f = features(&[], 119_000_000, 25_000);
        assert_eq!(f.data_source, "none");
        assert_eq!(f.peak_db, None);
        assert_eq!(f.bin_width_hz, None);
        assert!(!f.resolution_limited);
    }

    #[test]
    fn narrow_channel_with_two_bin_coarse_signal_preserves_noise_floor() {
        let tiles = vec![coarse_tile(&[127, 128])];
        let f = features(&tiles, 119_200_000, 8_330);
        assert_eq!(f.noise_floor_db, Some(-90.0));
        assert_eq!(f.snr_db, Some(55.0));
        assert_eq!(f.occupied_bw_hz, Some(18_750));
        assert!(f.resolution_limited);
        assert_eq!(
            f.modulation_hint,
            "narrowband (AM / NFM / CW — coarse PSD tile)"
        );
    }

    #[test]
    fn shifted_centers_and_mixed_widths_do_not_smear_occupancy() {
        let t1 = coarse_tile(&[127, 128]);
        let mut t2 = coarse_tile(&[127, 128]);
        t2.center_freq_hz += 4_500;
        let f = features(&[t1, t2], 119_200_000, 25_000);
        assert_eq!(f.occupied_bw_hz, Some(18_750));
        assert_eq!(f.bin_width_hz, Some(9_375));
        assert!(f.resolution_limited);
    }

    #[test]
    fn malformed_zero_width_tile_is_ignored_and_exact_edge_is_half_open() {
        let mut bad = coarse_tile(&[128]);
        bad.bin_width_hz = 0;
        let f_bad = features(&[bad], 119_200_000, 25_000);
        assert_eq!(f_bad.occupied_bw_hz, None);
        assert_eq!(f_bad.bin_width_hz, None);
        assert_eq!(f_bad.modulation_hint, "no signal above floor");

        // Half-open [119_000_000, 119_010_000) covers bins 200 and 201, NOT bin 202 [119_010_000, 119_015_000).
        let t = tile(119_000_000, 400, 202);
        let f_edge = features(&[t], 119_005_000, 10_000);
        assert_eq!(f_edge.occupied_bw_hz, Some(0));
        assert_eq!(f_edge.peak_db, Some(-86.0));
    }

    #[test]
    fn very_coarse_resolution_limited_tile_does_not_claim_wideband() {
        let mut t = coarse_tile(&[127, 128]);
        t.bin_width_hz = 20_000;
        let f = features(&[t], 119_200_000, 40_000);
        assert_eq!(f.occupied_bw_hz, Some(40_000));
        assert!(f.resolution_limited);
        assert_eq!(f.modulation_hint, "unclassified (coarse PSD tile)");
    }

    #[test]
    fn baseline_diff_flags_new_and_elevated_channels() {
        let base_quiet = coarse_tile(&[]);
        let mut base_steady = coarse_tile(&[127, 128]);
        base_steady.occ_pct[127] = 50;
        base_steady.occ_pct[128] = 50;

        let mut rec = coarse_tile(&[127, 128, 160]);
        rec.occ_pct[127] = 52;
        rec.occ_pct[128] = 52;
        rec.occ_pct[160] = 65;
        rec.p95_db_x10[160] = -420;

        let anomalies = compute_baseline_diff(&[rec], &[base_quiet, base_steady], 15.0, 8.0, 10);
        assert!(!anomalies.is_empty());
        assert_eq!(anomalies[0].status, "new_emitter");
        assert!(anomalies[0].delta_occ_pct >= 20.0);
    }

    #[test]
    fn baseline_diff_suppresses_immature_baseline_and_enforces_min_bin_tiles() {
        let now = Utc::now();
        let mut rec = coarse_tile(&[160]);
        rec.ts = now;
        rec.occ_pct[160] = 65;
        rec.p95_db_x10[160] = -420;

        // Only 1 hour of history for a 24h baseline -> immature; anomalies suppressed.
        let mut short_base: Vec<SpectrumTile> = (0..65)
            .map(|i| {
                let mut t = coarse_tile(&[]);
                t.ts = now - chrono::Duration::minutes(15 + i);
                t
            })
            .collect();
        let immature = compute_baseline_diff_report(
            &[rec.clone()],
            &short_base,
            None,
            None,
            24.0,
            10.0,
            6.0,
            DEFAULT_MIN_BASELINE_BIN_TILES,
            true,
            10,
        );
        assert!(!immature.baseline_mature);
        assert!(immature.anomalies.is_empty());
        assert!(immature.note.as_deref().unwrap_or("").contains("immature"));

        // Extend oldest tile to 5h ago so span >= 4.0h and >= 60 tiles -> mature!
        short_base[0].ts = now - chrono::Duration::hours(5);
        let mature = compute_baseline_diff_report(
            &[rec.clone()],
            &short_base,
            None,
            None,
            24.0,
            10.0,
            6.0,
            DEFAULT_MIN_BASELINE_BIN_TILES,
            true,
            10,
        );
        assert!(mature.baseline_mature);
        assert!(mature.note.is_none());
        assert!(!mature.anomalies.is_empty());
        assert_eq!(mature.anomalies[0].status, "new_emitter");

        // A frequency bucket with too few baseline tiles is ignored even on a mature baseline.
        let thin_bucket = compute_baseline_diff_report(
            &[rec],
            &short_base[..5],
            Some(100),
            Some(6.0),
            24.0,
            10.0,
            6.0,
            DEFAULT_MIN_BASELINE_BIN_TILES,
            true,
            10,
        );
        assert!(thin_bucket.baseline_mature);
        assert!(thin_bucket.anomalies.is_empty());
    }

    #[test]
    fn mixed_receiver_noise_floors_do_not_inflate_occupied_bw_or_snr() {
        // Virtual stub with quiet -83 dBFS floor and a real 2-bin narrowband AM signal at -55 dBFS.
        let mut sim = coarse_tile(&[]);
        sim.receiver_id = "phx-sim-01".into();
        sim.p50_db_x10.fill(-830);
        sim.p95_db_x10.fill(-810);
        sim.max_db_x10.fill(-790);
        for b in [127, 128] {
            sim.p95_db_x10[b] = -550;
            sim.max_db_x10[b] = -530;
            sim.occ_pct[b] = 40;
        }
        // Physical dongle with 20 dB higher -63 dBFS floor and pure idle noise (no signal).
        let mut hw = coarse_tile(&[]);
        hw.receiver_id = "phx-v4-01".into();
        hw.p50_db_x10.fill(-630);
        hw.p95_db_x10.fill(-610);
        hw.max_db_x10.fill(-590);

        let solo = features(std::slice::from_ref(&sim), 119_200_000, 25_000);
        let f = features(&[sim, hw], 119_200_000, 25_000);
        assert_eq!(f.occupied_bw_hz, Some(18_750));
        assert!(f.resolution_limited);
        assert_eq!(
            f.modulation_hint,
            "narrowband (AM / NFM / CW — coarse PSD tile)"
        );
        assert_eq!(f.noise_floor_db, Some(-83.0));
        assert_eq!(f.snr_db, Some(30.0));
        assert_eq!(
            f.duty_cycle, solo.duty_cycle,
            "idle sibling receiver must not dilute winning receiver duty_cycle"
        );
    }

    fn spur_tile(ts_min: i64, rx: &str, hot: &[(usize, i16)]) -> SpectrumTile {
        let level = |i: usize| hot.iter().find(|(b, _)| *b == i).map(|(_, o)| *o);
        SpectrumTile {
            ts: Utc::now() - chrono::Duration::minutes(ts_min),
            receiver_id: rx.into(),
            site_tag: "PHX".into(),
            band: "2m".into(),
            center_freq_hz: 147_000_000,
            bin_width_hz: 25_000,
            observed_secs: 5,
            gain_db: 29.7,
            p50_db_x10: (0..96)
                .map(|i| if level(i).is_some() { -420 } else { -800 })
                .collect(),
            p95_db_x10: (0..96)
                .map(|i| if level(i).is_some() { -400 } else { -790 })
                .collect(),
            max_db_x10: vec![-780; 96],
            occ_pct: (0..96).map(|i| level(i).unwrap_or(0)).collect(),
            source: "physical".into(),
        }
    }

    #[test]
    fn rfi_spurs_need_persistence_narrowness_and_no_listing() {
        // Bin 67 (147.4875 MHz) is a steady carrier; bins 10..14 are a 125 kHz wide signal; bin
        // 40 is a listed channel; another receiver's bin 80 only bursts in 5 tiles.
        let mut tiles: Vec<SpectrumTile> = (0..30)
            .map(|m| {
                spur_tile(
                    m,
                    "phx-v4-01",
                    &[
                        (67, 95),
                        (10, 99),
                        (11, 99),
                        (12, 99),
                        (13, 99),
                        (14, 99),
                        (40, 100),
                    ],
                )
            })
            .collect();
        tiles.extend((0..5).map(|m| spur_tile(100 + m, "pi-burst", &[(80, 100)])));
        let listed = [ListedChannel {
            freq_hz: tiles[0].bin_freq_hz(40),
            site_tag: Some("phx".into()),
        }];
        let spurs = detect_rfi_spurs(&tiles, &listed, &[], SpurParams::default());
        assert_eq!(spurs.len(), 1, "{spurs:?}");
        let s = &spurs[0];
        assert_eq!(s.receiver_id, "phx-v4-01");
        assert_eq!(s.band, "2m");
        assert_eq!(s.freq_hz, 147_488_000, "bin centre rounded to 1 kHz");
        assert_eq!(s.est_bw_hz, 25_000);
        assert_eq!(s.tiles_seen, 30);
        assert_eq!(s.mean_occ_pct, 95.0);
        assert_eq!((s.p95_db, s.p50_db, s.snr_db), (-40.0, -80.0, 40.0));
        assert!(!s.already_masked);

        let masks = [BinMask {
            receiver_id: "phx-v4-01".into(),
            freq_hz: s.freq_hz,
            half_bw_hz: 15_000,
        }];
        let masked = detect_rfi_spurs(&tiles, &listed, &masks, SpurParams::default());
        assert!(masked[0].already_masked);
        let other_rx = [BinMask {
            receiver_id: "pi-01".into(),
            ..masks[0].clone()
        }];
        assert!(
            !detect_rfi_spurs(&tiles, &listed, &other_rx, SpurParams::default())[0].already_masked
        );
        let strict = SpurParams {
            min_occ_pct: 99.0,
            ..SpurParams::default()
        };
        assert!(detect_rfi_spurs(&tiles, &listed, &[], strict).is_empty());
    }

    #[test]
    fn rfi_spur_directory_exclusion_is_site_scoped() {
        let tiles: Vec<SpectrumTile> = (0..30)
            .map(|m| spur_tile(m, "phx-v4-01", &[(40, 100)]))
            .collect();
        let at = |site: Option<&str>| {
            detect_rfi_spurs(
                &tiles,
                &[ListedChannel {
                    freq_hz: tiles[0].bin_freq_hz(40),
                    site_tag: site.map(String::from),
                }],
                &[],
                SpurParams::default(),
            )
            .len()
        };
        assert_eq!(at(None), 0, "unscoped listing applies everywhere");
        assert_eq!(at(Some("")), 0, "empty site tag applies everywhere");
        assert_eq!(at(Some(" phx ")), 0, "site match is case-insensitive");
        assert_eq!(
            at(Some("TUS")),
            1,
            "another site's listing must not hide a PHX spur"
        );
    }

    #[test]
    fn rfi_spurs_merge_live_9375_hz_bins_of_a_wideband_fm_carrier() {
        let center = 97_900_000;
        let mut t = spur_tile(0, "phx-v4-01", &[]);
        t.band = "fm".into();
        t.center_freq_hz = center;
        t.bin_width_hz = 9_375;
        let n = 256;
        t.p50_db_x10 = vec![-800; n];
        t.p95_db_x10 = vec![-790; n];
        t.max_db_x10 = vec![-780; n];
        t.occ_pct = vec![0; n];
        let mut fm_bins = Vec::new();
        for i in 0..n {
            if (t.bin_freq_hz(i) - center).abs() <= 75_000 {
                fm_bins.push(i);
            }
        }
        let spur_bin = 20;
        for &i in fm_bins.iter().chain([&spur_bin]) {
            t.p50_db_x10[i] = -420;
            t.p95_db_x10[i] = -400;
            t.occ_pct[i] = 99;
        }
        assert!(fm_bins.len() >= 15, "{fm_bins:?}");
        let keys: Vec<i64> = fm_bins
            .iter()
            .map(|&i| (t.bin_freq_hz(i) + 500).div_euclid(1_000) * 1_000)
            .collect();
        assert!(
            keys.windows(2).any(|w| w[1] - w[0] > 9_375),
            "rounded keys must exercise the 1 kHz slack: {keys:?}"
        );
        let tiles: Vec<SpectrumTile> = (0..30)
            .map(|m| SpectrumTile {
                ts: Utc::now() - chrono::Duration::minutes(m),
                ..t.clone()
            })
            .collect();
        let spurs = detect_rfi_spurs(&tiles, &[], &[], SpurParams::default());
        assert_eq!(spurs.len(), 1, "FM carrier fractured into spurs: {spurs:?}");
        let s = &spurs[0];
        assert_eq!(
            s.freq_hz,
            (t.bin_freq_hz(spur_bin) + 500).div_euclid(1_000) * 1_000
        );
        assert_eq!(s.est_bw_hz, 9_375);
        let wide = SpurParams {
            max_bw_hz: 1_000_000,
            ..SpurParams::default()
        };
        let all = detect_rfi_spurs(&tiles, &[], &[], wide);
        assert_eq!(all.len(), 2, "{all:?}");
        let fm = all.iter().find(|s| s.freq_hz != spurs[0].freq_hz).unwrap();
        assert!(
            (140_000..=160_000).contains(&fm.est_bw_hz),
            "one cluster spanning the carrier: {fm:?}"
        );
    }

    #[test]
    fn rfi_spurs_catch_birdie_strong_in_one_hopping_window_and_attenuated_in_another() {
        // Window 1 (118.95 MHz): 120.000 MHz sits on the passband skirt -> 6% occupancy.
        // Window 2 (120.675 MHz): 120.000 MHz sits in the flat passband -> 88% occupancy.
        // Overall mean across both windows would be 47%, below default 80%, yet per-window
        // persistence catches the 120.000 MHz birdie cleanly.
        let mut tiles = Vec::new();
        for m in 0..15 {
            let mut w1 = spur_tile(m * 2, "phx-v4-01", &[]);
            w1.band = "airband".into();
            w1.center_freq_hz = 118_950_000;
            w1.bin_width_hz = 25_000;
            let idx1 = (0..w1.occ_pct.len())
                .min_by_key(|&i| (w1.bin_freq_hz(i) - 120_000_000).abs())
                .unwrap();
            w1.occ_pct[idx1] = 6;
            w1.p95_db_x10[idx1] = -760;
            tiles.push(w1);

            let mut w2 = spur_tile(m * 2 + 1, "phx-v4-01", &[]);
            w2.band = "airband".into();
            w2.center_freq_hz = 120_675_000;
            w2.bin_width_hz = 25_000;
            let idx2 = (0..w2.occ_pct.len())
                .min_by_key(|&i| (w2.bin_freq_hz(i) - 120_000_000).abs())
                .unwrap();
            w2.occ_pct[idx2] = 88;
            w2.p95_db_x10[idx2] = -380;
            tiles.push(w2);
        }
        let spurs = detect_rfi_spurs(&tiles, &[], &[], SpurParams::default());
        assert_eq!(spurs.len(), 1, "{spurs:?}");
        assert!((spurs[0].freq_hz - 120_000_000).abs() <= 15_000);
        assert_eq!(spurs[0].mean_occ_pct, 88.0);
        assert_eq!(spurs[0].tiles_seen, 15);
    }

    #[test]
    fn birdie_masks_suppress_baseline_anomalies_per_receiver() {
        let base: Vec<SpectrumTile> = (0..80)
            .map(|m| spur_tile(30 + m * 4, "rx-a", &[]))
            .collect();
        let recent: Vec<SpectrumTile> = (0..5).map(|m| spur_tile(m, "rx-a", &[(67, 95)])).collect();
        let args = |masks: &[BinMask]| {
            compute_baseline_diff_report_masked(
                &recent,
                &base,
                None,
                None,
                24.0,
                10.0,
                6.0,
                DEFAULT_MIN_BASELINE_BIN_TILES,
                true,
                10,
                masks,
            )
        };
        let unmasked = args(&[]);
        assert!(!unmasked.anomalies.is_empty());
        let spur_hz = recent[0].bin_freq_hz(67);
        let masked = args(&[BinMask {
            receiver_id: "rx-a".into(),
            freq_hz: spur_hz,
            half_bw_hz: 15_000,
        }]);
        assert!(masked.anomalies.is_empty(), "{:?}", masked.anomalies);
        let wrong_rx = args(&[BinMask {
            receiver_id: "rx-b".into(),
            freq_hz: spur_hz,
            half_bw_hz: 15_000,
        }]);
        assert_eq!(wrong_rx.anomalies.len(), unmasked.anomalies.len());
    }
}
