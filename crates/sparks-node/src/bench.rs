use std::path::PathBuf;
use std::time::{Duration, Instant};

use anyhow::Context;
use sparks_dsp::{
    ChannelizerConfig, Complex32, NcoFirChannelizer, compute_psd_tile, cu8_to_complex,
    detect_energy_peaks, encode_wav_16k, nfm_demod, render_spectrogram_png,
};

use crate::rtlsdr::{BoardVariant, DeviceId, READ_BLOCK_BYTES, RtlSdr};

const SAMPLE_RATE_HZ: u32 = 2_400_000;
const THROUGHPUT_SECS: f64 = 2.0;
const CAPTURE_SECS: f64 = 2.0;
const SETTLE_WINDOW: Duration = Duration::from_millis(1_500);
const SETTLE_TOLERANCE_DB: f64 = 1.5;
const FLUSH_DISCARD: Duration = Duration::from_millis(300);
const NOAA_CENTER_HZ: u32 = 162_475_000;
const NOAA_CHANNEL_OFFSET_HZ: f64 = 75_000.0;

const RETUNE_TARGETS: [(&str, u32); 4] = [
    ("HF 1.000 MHz", 1_000_000),
    ("Airband 119.500 MHz", 119_500_000),
    ("ADS-B 1090.000 MHz", 1_090_000_000),
    ("NOAA 162.475 MHz", NOAA_CENTER_HZ),
];

#[derive(Debug, Clone)]
pub struct BenchOptions {
    pub serial: Option<String>,
    pub gain_db: f32,
    pub out_dir: Option<PathBuf>,
}

fn block_power_db(block: &[u8]) -> f64 {
    let mean_sq = block
        .iter()
        .map(|&b| {
            let v = (f64::from(b) - 127.5) / 127.5;
            v * v
        })
        .sum::<f64>()
        / block.len().max(1) as f64;
    10.0 * (2.0 * mean_sq + 1e-20).log10()
}

/// Time at which every later block stays within tolerance of the steady-state level.
fn settled_at(levels: &[(Duration, f64)]) -> Option<(Duration, f64)> {
    let tail = &levels[levels.len().checked_sub(levels.len() / 4 + 1)?..];
    let steady = tail.iter().map(|(_, db)| db).sum::<f64>() / tail.len() as f64;
    let last_bad = levels
        .iter()
        .rposition(|(_, db)| (db - steady).abs() > SETTLE_TOLERANCE_DB);
    let first_good = last_bad.map_or(0, |i| i + 1);
    levels.get(first_good).map(|(t, _)| (*t, steady))
}

fn drain(sdr: &mut RtlSdr, quiet_for: Duration) -> anyhow::Result<()> {
    let until = Instant::now() + quiet_for;
    let mut buf = vec![0u8; READ_BLOCK_BYTES];
    while Instant::now() < until {
        sdr.read_sync(&mut buf)?;
    }
    Ok(())
}

fn read_for(
    mut read: impl FnMut(&mut [u8]) -> anyhow::Result<usize>,
    secs: f64,
) -> anyhow::Result<(Vec<u8>, u64, u64)> {
    let (mut errors, mut short_reads) = (0, 0);
    let start = Instant::now();
    let mut out = Vec::with_capacity((secs * f64::from(SAMPLE_RATE_HZ) * 2.0) as usize);
    let mut buf = vec![0u8; READ_BLOCK_BYTES];
    while start.elapsed().as_secs_f64() < secs {
        match read(&mut buf) {
            Ok(n) => {
                short_reads += u64::from(n != buf.len());
                out.extend_from_slice(&buf[..n & !1]);
            }
            Err(error) => {
                errors += 1;
                if errors == 1 {
                    tracing::warn!(%error,"benchmark capture read failed");
                }
                std::thread::sleep(Duration::from_millis(1));
            }
        }
    }
    anyhow::ensure!(
        !out.is_empty(),
        "capture received no samples ({errors} errors, {short_reads} short reads)"
    );
    Ok((out, errors, short_reads))
}

pub fn run(options: &BenchOptions) -> anyhow::Result<()> {
    let id = match options.serial.as_deref() {
        Some(serial) => DeviceId::Serial(serial),
        None => DeviceId::Index(0),
    };
    let mut sdr = RtlSdr::open(id).context("open RTL-SDR")?;
    let descriptor = sdr.descriptor().clone();

    let board = match sdr.board_variant() {
        BoardVariant::RtlSdrBlogV4 => "RtlSdrBlogV4",
        BoardVariant::Generic => "Generic",
    };
    let tuner = format!("{:?}", sdr.tuner_type());
    println!(
        "device      index={} serial={} ({} {})",
        descriptor.index,
        if descriptor.serial.is_empty() {
            "<none>"
        } else {
            &descriptor.serial
        },
        descriptor.manufacturer,
        descriptor.product
    );
    println!("board       {board}");
    println!("tuner       {tuner}");

    sdr.set_sample_rate(SAMPLE_RATE_HZ)?;
    sdr.set_center_freq(NOAA_CENTER_HZ)?;
    let gain_db = sdr.set_gain_manual((options.gain_db * 10.0).round() as i32)? as f32 / 10.0;
    sdr.reset_buffer()?;

    let start = Instant::now();
    let mut bytes = 0u64;
    let mut blocks = 0u64;
    let mut buf = vec![0u8; READ_BLOCK_BYTES];
    while start.elapsed().as_secs_f64() < THROUGHPUT_SECS {
        let n = sdr.read_sync(&mut buf)?;
        bytes += n as u64;
        blocks += 1;
    }
    let msps = bytes as f64 / 2.0 / start.elapsed().as_secs_f64() / 1e6;
    println!(
        "throughput  {msps:.3} MS/s over {THROUGHPUT_SECS:.0}s ({blocks} blocks, block={READ_BLOCK_BYTES}B)"
    );

    println!("retune      target                  cmd      first-block  settled   steady");
    for (label, freq_hz) in RETUNE_TARGETS {
        let t0 = Instant::now();
        // Reset the RTL2832U USB FIFO before I2C tuning; otherwise EP0 stalls (-9) after bulk reads on Blog V4.
        sdr.reset_buffer()?;
        sdr.set_center_freq(freq_hz)
            .with_context(|| format!("tune {label}"))?;
        sdr.reset_buffer()?;
        let cmd = t0.elapsed();
        let mut first_block = None;
        let mut levels = Vec::new();
        while t0.elapsed() < SETTLE_WINDOW {
            let n = sdr.read_sync(&mut buf)?;
            let at = t0.elapsed();
            first_block.get_or_insert(at);
            levels.push((at, block_power_db(&buf[..n])));
        }
        let (settled, steady) = settled_at(&levels).unwrap_or((SETTLE_WINDOW, f64::NAN));
        println!(
            "            {label:<22} {:>5.1}ms  {:>8.1}ms  {:>6.1}ms  {steady:>6.1} dBFS",
            cmd.as_secs_f64() * 1e3,
            first_block.unwrap_or_default().as_secs_f64() * 1e3,
            settled.as_secs_f64() * 1e3,
        );
    }

    drain(&mut sdr, FLUSH_DISCARD)?;
    let (cu8, read_errors, short_reads) = read_for(|buf| sdr.read_sync(buf), CAPTURE_SECS)?;
    drop(sdr);

    let summary = compute_psd_tile(&cu8, SAMPLE_RATE_HZ, u64::from(NOAA_CENTER_HZ), gain_db);
    let peaks = detect_energy_peaks(
        &summary.spectrum_dbfs,
        SAMPLE_RATE_HZ,
        u64::from(NOAA_CENTER_HZ),
        summary.noise_floor_dbfs,
        6.0,
        12_500.0,
    );
    println!(
        "capture     {:.2}s @ {NOAA_CENTER_HZ} Hz, {} samples, read errors {read_errors}, short reads {short_reads}",
        cu8.len() as f64 / 2.0 / f64::from(SAMPLE_RATE_HZ),
        cu8.len() / 2
    );
    println!("noise floor {:.1} dBFS/bin", summary.noise_floor_dbfs);
    match peaks
        .iter()
        .max_by(|a, b| a.power_dbfs.total_cmp(&b.power_dbfs))
    {
        Some(peak) => println!(
            "top peak    {:.4} MHz  {:.1} dBFS/bin  (+{:.1} dB over floor)",
            peak.freq_hz as f64 / 1e6,
            peak.power_dbfs,
            peak.snr_db
        ),
        None => println!("top peak    none above floor + 6 dB"),
    }
    println!("clipping    {:.3} %", summary.adc_clip_pct);

    let mut channelizer = NcoFirChannelizer::new(ChannelizerConfig::new(
        SAMPLE_RATE_HZ,
        NOAA_CHANNEL_OFFSET_HZ,
    ))?;
    let baseband: Vec<Complex32> = cu8
        .chunks(1 << 20)
        .flat_map(|block| channelizer.process(&cu8_to_complex(block)))
        .collect();
    let audio = nfm_demod(&baseband, &mut Complex32::default());
    let wav = encode_wav_16k(&audio)?;
    let png = render_spectrogram_png(&cu8, SAMPLE_RATE_HZ, u64::from(NOAA_CENTER_HZ), 1024, 512)?;
    println!(
        "nfm 162.550 {} audio samples -> WAV {} bytes",
        audio.len(),
        wav.len()
    );
    println!("spectrogram PNG {} bytes", png.len());

    if let Some(dir) = &options.out_dir {
        std::fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
        let wav_path = dir.join("noaa_162550.wav");
        let png_path = dir.join("noaa_162475_spectrogram.png");
        std::fs::write(&wav_path, &wav).with_context(|| format!("write {}", wav_path.display()))?;
        std::fs::write(&png_path, &png).with_context(|| format!("write {}", png_path.display()))?;
        println!("saved       {}", wav_path.display());
        println!("saved       {}", png_path.display());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    #[test]
    fn settling_finds_the_last_excursion() {
        let mut levels: Vec<(Duration, f64)> = (0..20).map(|i| (ms(i * 10), -40.0)).collect();
        levels[0].1 = -10.0;
        levels[1].1 = -25.0;
        levels[2].1 = -39.0;
        levels[3].1 = -39.5;
        let (at, steady) = settled_at(&levels).unwrap();
        assert_eq!(at, ms(20));
        assert!((steady + 40.0).abs() < 0.01);
    }

    #[test]
    fn already_steady_signal_settles_at_first_block() {
        let levels: Vec<(Duration, f64)> = (0..10).map(|i| (ms(i * 10), -45.0)).collect();
        assert_eq!(settled_at(&levels).unwrap().0, ms(0));
        assert!(settled_at(&[]).is_none());
    }

    #[test]
    fn capture_counts_short_reads_and_errors() {
        let mut attempts = 0;
        let (iq, errors, short) = read_for(
            |_| {
                attempts += 1;
                match attempts {
                    1 => Ok(3),
                    2 => Ok(READ_BLOCK_BYTES),
                    _ => anyhow::bail!("read failed"),
                }
            },
            0.02,
        )
        .unwrap();
        assert_eq!((iq.len(), short), (READ_BLOCK_BYTES + 2, 1));
        assert_eq!(errors, attempts - 2);
        assert!(errors > 0);
    }

    #[test]
    fn block_power_reads_dbfs() {
        let full_scale = [255u8, 0, 255, 0];
        assert!((block_power_db(&full_scale) - 3.0).abs() < 0.1);
        let quiet = [128u8; 64];
        assert!(block_power_db(&quiet) < -40.0);
    }
}
