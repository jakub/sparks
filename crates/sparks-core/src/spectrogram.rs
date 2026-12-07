use std::collections::HashMap;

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

fn modulation_hint(occupied_bw_hz: Option<u64>) -> &'static str {
    match occupied_bw_hz {
        None | Some(0) => "no signal above floor",
        Some(b) if b <= 3_000 => "narrow carrier (CW / narrowband data)",
        Some(b) if b <= 12_500 => "narrow voice (AM airband / NFM)",
        Some(b) if b <= 30_000 => "wide NFM or digital voice",
        Some(b) if b <= 250_000 => "broadcast WFM or wideband data",
        Some(_) => "wideband emission (multiple carriers or digital)",
    }
}

fn median(mut v: Vec<i16>) -> Option<i16> {
    if v.is_empty() {
        return None;
    }
    let mid = v.len() / 2;
    Some(*v.select_nth_unstable(mid).1)
}

pub fn features(tiles: &[SpectrumTile], freq_hz: u64, bw_hz: u32) -> RfFeatures {
    let f = freq_hz as i64;
    let half = i64::from(bw_hz.max(1)) / 2;
    let (in_lo, in_hi) = (f - half, f + half);
    let (near_lo, near_hi) = (f - 4 * half.max(5_000), f + 4 * half.max(5_000));
    let mut peak: Option<i16> = None;
    let mut floor_samples = Vec::new();
    let mut occ = Vec::new();
    let mut p95_by_bin: HashMap<i64, (i16, i64)> = HashMap::new();
    for t in tiles {
        for i in 0..t.p50_db_x10.len() {
            let bf = t.bin_freq_hz(i);
            if bf < near_lo || bf > near_hi {
                continue;
            }
            floor_samples.push(t.p50_db_x10[i]);
            let p95 = t.p95_db_x10.get(i).copied().unwrap_or(i16::MIN);
            let e = p95_by_bin
                .entry(bf / i64::from(t.bin_width_hz.max(1)))
                .or_insert((i16::MIN, i64::from(t.bin_width_hz)));
            e.0 = e.0.max(p95);
            if (in_lo..=in_hi).contains(&bf) {
                if let Some(m) = t.max_db_x10.get(i) {
                    peak = Some(peak.map_or(*m, |p| p.max(*m)));
                }
                if let Some(o) = t.occ_pct.get(i) {
                    occ.push(*o);
                }
            }
        }
    }
    let floor = median(floor_samples);
    let occupied = floor.map(|fl| {
        p95_by_bin
            .values()
            .filter(|(p95, _)| *p95 >= fl.saturating_add(60))
            .map(|(_, w)| *w as u64)
            .sum::<u64>()
    });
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
        duty_cycle: (!occ.is_empty())
            .then(|| occ.iter().map(|&o| f32::from(o)).sum::<f32>() / occ.len() as f32 / 100.0),
        modulation_hint: modulation_hint(occupied),
    }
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
        assert_eq!(f.modulation_hint, "narrow voice (AM airband / NFM)");
        assert!(f.duty_cycle.unwrap() > 0.0);
    }

    #[test]
    fn empty_tiles_render_placeholder() {
        let png = render_png(&[], 0, 1).unwrap();
        assert_eq!(&png[1..4], b"PNG");
        let f = features(&[], 119_000_000, 25_000);
        assert_eq!(f.data_source, "none");
        assert_eq!(f.peak_db, None);
    }
}
