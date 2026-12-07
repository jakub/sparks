use anyhow::ensure;

use crate::cu8_to_complex;
use crate::psd::HannFft;

const MIN_DIM: u32 = 16;
const MAX_DIM: u32 = 4096;
const MAX_FRAMES_PER_ROW: usize = 16;
const MIN_DYNAMIC_RANGE_DB: f32 = 30.0;
const GRID_LIGHTEN: f32 = 0.14;

/// Magma-like ramp, dark-first so low-energy regions read as a dark theme.
const PALETTE: [(f32, [f32; 3]); 9] = [
    (0.000, [0.0, 0.0, 4.0]),
    (0.125, [28.0, 16.0, 68.0]),
    (0.250, [79.0, 18.0, 123.0]),
    (0.375, [129.0, 37.0, 129.0]),
    (0.500, [181.0, 54.0, 122.0]),
    (0.625, [229.0, 80.0, 100.0]),
    (0.750, [251.0, 135.0, 97.0]),
    (0.875, [254.0, 194.0, 135.0]),
    (1.000, [252.0, 253.0, 191.0]),
];

fn palette(x: f32) -> [f32; 3] {
    let x = x.clamp(0.0, 1.0);
    let upper = PALETTE
        .iter()
        .position(|&(p, _)| p >= x)
        .unwrap_or(PALETTE.len() - 1)
        .max(1);
    let (p0, c0) = PALETTE[upper - 1];
    let (p1, c1) = PALETTE[upper];
    let t = if p1 > p0 { (x - p0) / (p1 - p0) } else { 0.0 };
    [0, 1, 2].map(|i| c0[i] + (c1[i] - c0[i]) * t)
}

/// Grid spacing from the 1-2-5 series giving roughly `target` divisions across `span`.
fn nice_step(span: f64, target: f64) -> f64 {
    let raw = span / target;
    let magnitude = 10f64.powf(raw.log10().floor());
    [1.0, 2.0, 5.0, 10.0]
        .into_iter()
        .map(|m| m * magnitude)
        .find(|&s| s >= raw)
        .unwrap_or(10.0 * magnitude)
}

fn percentile(values: &mut [f32], p: f64) -> f32 {
    values.sort_by(f32::total_cmp);
    values[((values.len() - 1) as f64 * p).round() as usize]
}

/// Waterfall PNG: frequency increases left to right, time runs top (oldest) to bottom.
/// Vertical gridlines fall on round absolute frequencies; horizontal ones split time into eighths.
pub fn render_spectrogram_png(
    cu8: &[u8],
    sample_rate_hz: u32,
    center_freq_hz: u64,
    width: u32,
    height: u32,
) -> anyhow::Result<Vec<u8>> {
    ensure!(
        (MIN_DIM..=MAX_DIM).contains(&width) && (MIN_DIM..=MAX_DIM).contains(&height),
        "spectrogram dimensions {width}x{height} outside {MIN_DIM}..={MAX_DIM}"
    );
    ensure!(sample_rate_hz > 0, "sample rate must be non-zero");
    let samples = cu8_to_complex(cu8);
    ensure!(!samples.is_empty(), "no IQ samples to render");

    let (w, h) = (width as usize, height as usize);
    let fft_len = w.next_power_of_two().clamp(256, 8192);
    let mut fft = HannFft::new(fft_len);
    let span = samples.len().saturating_sub(fft_len);
    let row_hop = span as f64 / (h.max(2) - 1) as f64;
    let frames_per_row = ((row_hop / fft_len as f64).floor() as usize).clamp(1, MAX_FRAMES_PER_ROW);

    let mut frame_power = vec![0.0f64; fft_len];
    let mut row_power = vec![0.0f64; fft_len];
    let mut grid_db = vec![0.0f32; w * h];
    for row in 0..h {
        row_power.iter_mut().for_each(|p| *p = 0.0);
        let row_start = row as f64 * row_hop;
        for f in 0..frames_per_row {
            let start =
                ((row_start + f as f64 * row_hop / frames_per_row as f64) as usize).min(span);
            let end = (start + fft_len).min(samples.len());
            fft.power_shifted(&samples[start..end], &mut frame_power);
            row_power
                .iter_mut()
                .zip(&frame_power)
                .for_each(|(r, p)| *r += p);
        }
        for col in 0..w {
            // Max-pool so narrowband carriers survive downsampling to the image width.
            let lo = col * fft_len / w;
            let hi = ((col + 1) * fft_len / w).max(lo + 1);
            let peak = row_power[lo..hi].iter().copied().fold(0.0, f64::max);
            grid_db[row * w + col] = (10.0 * (peak / frames_per_row as f64 + 1e-20).log10()) as f32;
        }
    }

    let mut sorted = grid_db.clone();
    let floor = percentile(&mut sorted, 0.10) - 3.0;
    let ceiling = (percentile(&mut sorted, 0.999) + 3.0).max(floor + MIN_DYNAMIC_RANGE_DB);

    let rate = f64::from(sample_rate_hz);
    let low_edge = center_freq_hz as f64 - rate / 2.0;
    let step = nice_step(rate, 8.0);
    let mut grid_cols = vec![false; w];
    let mut f = (low_edge / step).ceil() * step;
    while f < low_edge + rate {
        let col = ((f - low_edge) / rate * w as f64).round() as usize;
        if let Some(c) = grid_cols.get_mut(col) {
            *c = true;
        }
        f += step;
    }
    let grid_rows: Vec<bool> = (0..h).map(|r| r > 0 && (r * 8) % h < 8).collect();

    let mut rgba = Vec::with_capacity(w * h * 4);
    for row in 0..h {
        for col in 0..w {
            let level = (grid_db[row * w + col] - floor) / (ceiling - floor);
            let mut rgb = palette(level);
            if grid_cols[col] || grid_rows[row] {
                rgb = rgb.map(|c| c + (255.0 - c) * GRID_LIGHTEN);
            }
            rgba.extend(rgb.map(|c| c.round() as u8));
            rgba.push(255);
        }
    }

    let mut png_bytes = Vec::new();
    {
        let mut encoder = png::Encoder::new(&mut png_bytes, width, height);
        encoder.set_color(png::ColorType::Rgba);
        encoder.set_depth(png::BitDepth::Eight);
        let mut writer = encoder.write_header()?;
        writer.write_image_data(&rgba)?;
        writer.finish()?;
    }
    Ok(png_bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::virtual_iq::{AudioSource, VirtualIq};

    #[test]
    fn renders_valid_png_with_requested_dimensions() {
        let rate = 240_000;
        let cu8 = VirtualIq::new(rate, 21)
            .noise_floor_dbfs(-45.0)
            .tone(-60_000.0, -20.0)
            .nfm(40_000.0, -25.0, 3_000.0, AudioSource::VoiceLike)
            .next_cu8(rate as usize / 2);
        let png_bytes = render_spectrogram_png(&cu8, rate, 162_400_000, 640, 360).unwrap();
        assert_eq!(&png_bytes[..8], b"\x89PNG\r\n\x1a\n");

        let decoder = png::Decoder::new(std::io::Cursor::new(&png_bytes));
        let mut reader = decoder.read_info().unwrap();
        let info = reader.info();
        assert_eq!((info.width, info.height), (640, 360));
        assert_eq!(info.color_type, png::ColorType::Rgba);

        let mut pixels = vec![0; reader.output_buffer_size()];
        reader.next_frame(&mut pixels).unwrap();
        // Tone column (-60 kHz of a 240 kHz span → x = 0.25 * 640) must outshine the median pixel.
        let luminance = |x: usize, y: usize| {
            let i = (y * 640 + x) * 4;
            pixels[i..i + 3].iter().map(|&c| u32::from(c)).sum::<u32>()
        };
        let mut row: Vec<u32> = (0..640).map(|x| luminance(x, 180)).collect();
        let tone = (158..=162).map(|x| luminance(x, 180)).max().unwrap();
        row.sort_unstable();
        assert!(tone > row[320] + 200, "tone {tone} vs median {}", row[320]);
    }

    #[test]
    fn rejects_bad_dimensions_and_empty_input() {
        assert!(render_spectrogram_png(&[127; 4096], 240_000, 0, 8, 100).is_err());
        assert!(render_spectrogram_png(&[], 240_000, 0, 64, 64).is_err());
        assert!(render_spectrogram_png(&[127, 128], 240_000, 0, 64, 64).is_ok());
    }
}
