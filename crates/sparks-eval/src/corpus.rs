use std::path::Path;

use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use sparks_dsp::{
    AdsbDecoder, BASEBAND_RATE_HZ, ChannelSpec, ModulationHint, OverlapSaveChannelizer,
    PsdTileBuilder, SquelchConfig, SquelchGate, detect_energy_peaks_with_floor,
    estimate_ppm_from_carrier, extract_channel_rf_features,
};

use crate::report::{Outcome, Scorecard};

#[derive(Debug, Deserialize)]
struct Manifest {
    captures: Vec<ManifestCapture>,
}

#[derive(Debug, Deserialize)]
struct ManifestCapture {
    file: String,
    center_freq_hz: u64,
    sample_rate_hz: u32,
    #[serde(default)]
    gain_db: f32,
    #[serde(default)]
    captured_unix_ms: i64,
}

#[derive(Debug, Deserialize)]
struct TruthFile {
    captures: Vec<TruthCapture>,
}

#[derive(Debug, Deserialize)]
struct TruthCapture {
    file: String,
    dc_freq_hz: u64,
    #[serde(default)]
    birdies_hz: Vec<u64>,
    #[serde(default)]
    steady_signals: Vec<ExpectedSignal>,
    #[serde(default)]
    burst_emitters: Vec<ExpectedBurst>,
    max_am_false_clip_secs: Option<f64>,
    max_nfm_false_opens: Option<usize>,
    expected_adsb_frames_min: Option<usize>,
    expected_adsb_frames_max: Option<usize>,
}

#[derive(Debug, Deserialize)]
struct ExpectedSignal {
    label: String,
    freq_hz: u64,
    tolerance_hz: u64,
    expected_modulation: String,
    expected_ppm: Option<f64>,
    ppm_tolerance: Option<f64>,
}

#[derive(Debug, Deserialize)]
struct ExpectedBurst {
    label: String,
    freq_hz: u64,
    tolerance_hz: u64,
}

fn channel_floor_db(
    floor_dbfs: &[f32],
    center_freq_hz: u64,
    sample_rate_hz: u32,
    freq_hz: u64,
    bw_hz: f64,
) -> f32 {
    let n = floor_dbfs.len();
    let bin_hz = f64::from(sample_rate_hz) / n as f64;
    let offset = freq_hz as f64 - center_freq_hz as f64;
    let bin = ((n / 2) as f64 + offset / bin_hz)
        .round()
        .clamp(0.0, (n - 1) as f64) as usize;
    let bin_enbw = 1.5 * bin_hz;
    floor_dbfs[bin] + (10.0 * (bw_hz / bin_enbw).log10()) as f32
}

fn run_voice_squelch_secs(
    cu8: &[u8],
    center_freq_hz: u64,
    sample_rate_hz: u32,
    floor_dbfs: &[f32],
    freqs: &[u64],
    is_am: bool,
) -> Result<(usize, f64)> {
    let bw = if is_am { 12_500.0 } else { 15_000.0 };
    let specs: Vec<ChannelSpec> = freqs
        .iter()
        .enumerate()
        .map(|(i, &f)| ChannelSpec::new(format!("ch-{i}"), f as f64 - center_freq_hz as f64, bw))
        .collect();
    let mut bank = OverlapSaveChannelizer::new(sample_rate_hz, specs)?;
    let mut gates: Vec<SquelchGate> = freqs
        .iter()
        .map(|&f| {
            let mut g = SquelchGate::new(SquelchConfig::default(), BASEBAND_RATE_HZ);
            if is_am {
                g.enable_am_modulation();
            } else {
                g.enable_nfm_quieting(bw);
            }
            g.seed_noise_floor(channel_floor_db(
                floor_dbfs,
                center_freq_hz,
                sample_rate_hz,
                f,
                bw,
            ));
            g
        })
        .collect();

    let mut total_clips = 0usize;
    let mut total_samples = 0u64;
    for chunk in cu8.chunks(1 << 20) {
        let channels = bank.process_cu8(&chunk[..chunk.len() & !1]);
        for (g, bb) in gates.iter_mut().zip(channels) {
            for seg in g.process(&bb) {
                total_clips += 1;
                total_samples += seg.end_sample.saturating_sub(seg.start_sample);
            }
        }
    }
    for g in &mut gates {
        if let Some(seg) = g.flush() {
            total_clips += 1;
            total_samples += seg.end_sample.saturating_sub(seg.start_sample);
        }
    }
    Ok((
        total_clips,
        total_samples as f64 / f64::from(BASEBAND_RATE_HZ),
    ))
}

pub fn run(sc: &mut Scorecard, corpus_dir: &Path) {
    let manifest_path = corpus_dir.join("manifest.json");
    let truth_path = corpus_dir.join("truth.json");
    let started = std::time::Instant::now();
    let loaded: Result<(Manifest, TruthFile)> = (|| {
        let m: Manifest = serde_json::from_str(
            &std::fs::read_to_string(&manifest_path)
                .with_context(|| format!("reading {}", manifest_path.display()))?,
        )?;
        let t: TruthFile = serde_json::from_str(
            &std::fs::read_to_string(&truth_path)
                .with_context(|| format!("reading {}", truth_path.display()))?,
        )?;
        Ok((m, t))
    })();
    let (manifest, truth) = match loaded {
        Ok(pair) => pair,
        Err(e) => {
            sc.record("corpus", "corpus.load", started, Err(e));
            return;
        }
    };

    let mut dc_reported_captures = 0usize;
    let mut birdies_reported = 0usize;
    let mut total_birdies_checked = 0usize;
    let mut bursts_found = 0usize;
    let mut bursts_expected = 0usize;
    let mut steady_found = 0usize;
    let mut steady_expected = 0usize;
    let mut am_false_secs = 0.0f64;
    let mut nfm_false_opens = 0usize;
    let mut adsb_checks_ok = true;
    let mut adsb_details = Vec::new();
    let mut burst_details = Vec::new();
    let mut birdie_details = Vec::new();
    let mut steady_details = Vec::new();
    let mut ppm_details = Vec::new();
    let mut ppm_ok = true;
    let mut recurring_162_719_interval: Option<(usize, f32)> = None;

    for tc in &truth.captures {
        let Some(mc) = manifest.captures.iter().find(|c| c.file == tc.file) else {
            sc.record(
                "corpus",
                &format!("corpus.{}", tc.file),
                std::time::Instant::now(),
                Err(anyhow::anyhow!("missing {} in manifest.json", tc.file)),
            );
            continue;
        };
        let path = corpus_dir.join(&tc.file);
        let cu8 = match std::fs::read(&path) {
            Ok(b) => b,
            Err(e) => {
                sc.record(
                    "corpus",
                    &format!("corpus.{}", tc.file),
                    std::time::Instant::now(),
                    Err(anyhow::anyhow!("reading {}: {e}", path.display())),
                );
                continue;
            }
        };

        let mut builder = PsdTileBuilder::new(mc.sample_rate_hz, mc.center_freq_hz, mc.gain_db);
        builder.push_cu8(&cu8);
        let summary = builder.finish();

        // Non-spur peaks + non-spur RF hits.
        let spur_freqs: Vec<u64> = summary
            .rf_hits
            .iter()
            .filter(|h| h.is_static_spur)
            .map(|h| h.freq_hz)
            .collect();
        let peaks = detect_energy_peaks_with_floor(
            &summary.spectrum_dbfs,
            &summary.floor_dbfs,
            mc.sample_rate_hz,
            mc.center_freq_hz,
            10.0,
            12_500.0,
            |f| !spur_freqs.iter().any(|&sf| sf.abs_diff(f) <= 3_000),
        );
        let active_hits: Vec<_> = summary
            .rf_hits
            .iter()
            .filter(|h| !h.is_static_spur)
            .collect();

        // 1. Check DC reported as signal.
        let dc_in_peaks = peaks
            .iter()
            .any(|p| p.freq_hz.abs_diff(tc.dc_freq_hz) <= 5_000);
        let dc_in_hits = active_hits
            .iter()
            .any(|h| h.freq_hz.abs_diff(tc.dc_freq_hz) <= 5_000);
        if dc_in_peaks || dc_in_hits {
            dc_reported_captures += 1;
        }

        // 2. Check birdies reported as signals.
        for &bf in &tc.birdies_hz {
            total_birdies_checked += 1;
            let in_peaks = peaks.iter().any(|p| p.freq_hz.abs_diff(bf) <= 3_000);
            let in_hits = active_hits.iter().any(|h| h.freq_hz.abs_diff(bf) <= 3_000);
            if in_peaks || in_hits {
                birdies_reported += 1;
                birdie_details.push(format!("{}:{}Hz leaked", tc.file, bf));
            }
        }

        // 3. Check expected steady signals.
        for sig in &tc.steady_signals {
            steady_expected += 1;
            let detected = peaks
                .iter()
                .any(|p| p.freq_hz.abs_diff(sig.freq_hz) <= sig.tolerance_hz)
                || active_hits
                    .iter()
                    .any(|h| h.freq_hz.abs_diff(sig.freq_hz) <= sig.tolerance_hz);
            let feat = extract_channel_rf_features(
                &cu8,
                mc.sample_rate_hz,
                mc.center_freq_hz,
                Some(sig.freq_hz),
                None,
            );
            let mod_ok = feat.modulation_hint.as_str() == sig.expected_modulation
                && feat.modulation_hint != ModulationHint::WidebandNoise;
            if detected && mod_ok {
                steady_found += 1;
            } else {
                steady_details.push(format!(
                    "{} ({}): detected={detected}, hint={}",
                    sig.label, tc.file, feat.modulation_hint
                ));
            }
            if let (Some(exp_ppm), Some(tol_ppm)) = (sig.expected_ppm, sig.ppm_tolerance) {
                if let Some(est) = estimate_ppm_from_carrier(
                    &cu8,
                    mc.sample_rate_hz,
                    mc.center_freq_hz,
                    sig.freq_hz,
                    5_000.0,
                ) {
                    let err = (est.ppm - exp_ppm).abs();
                    if err > tol_ppm {
                        ppm_ok = false;
                    }
                    ppm_details.push(format!(
                        "{}: {:.2} ppm (expect {:.2}±{:.2})",
                        sig.label, est.ppm, exp_ppm, tol_ppm
                    ));
                } else {
                    ppm_ok = false;
                    ppm_details.push(format!("{}: PPM estimation returned None", sig.label));
                }
            }
        }

        // 4. Check expected burst emitters.
        for b in &tc.burst_emitters {
            bursts_expected += 1;
            let matched = active_hits
                .iter()
                .find(|h| h.freq_hz.abs_diff(b.freq_hz) <= b.tolerance_hz);
            if let Some(h) = matched {
                bursts_found += 1;
                burst_details.push(format!(
                    "{}: found @ {} Hz (+{:.1} dB, {} ms)",
                    b.label, h.freq_hz, h.snr_db, h.duration_ms
                ));
            } else {
                burst_details.push(format!("{}: MISSED ({} Hz)", b.label, b.freq_hz));
            }
        }

        // 5. Empty airband AM squelch check (including the 120.000 MHz birdie & standard ATC channels).
        if let Some(max_secs) = tc.max_am_false_clip_secs {
            let channels = [118_700_000, 119_200_000, 120_000_000, 120_900_000];
            if let Ok((_, secs)) = run_voice_squelch_secs(
                &cu8,
                mc.center_freq_hz,
                mc.sample_rate_hz,
                &summary.floor_dbfs,
                &channels,
                true,
            ) {
                am_false_secs += secs;
                if secs > max_secs {
                    sc.record(
                        "corpus",
                        &format!("corpus.am_squelch.{}", tc.file),
                        started,
                        Err(anyhow::anyhow!(
                            "AM false clips {secs:.2}s > {max_secs:.2}s"
                        )),
                    );
                }
            }
        }

        // 6. NFM false open check on 2m and ISM.
        if tc.max_nfm_false_opens.is_some() {
            let channels = [
                mc.center_freq_hz - 400_000,
                mc.center_freq_hz - 150_000,
                mc.center_freq_hz + 150_000,
                mc.center_freq_hz + 400_000,
            ];
            if let Ok((clips, _)) = run_voice_squelch_secs(
                &cu8,
                mc.center_freq_hz,
                mc.sample_rate_hz,
                &summary.floor_dbfs,
                &channels,
                false,
            ) {
                nfm_false_opens += clips;
            }
        }

        // 6b. Recurring 162.719 MHz emitter clustering check on phx_noaa_162550_2400k.cu8.
        if tc.file == "phx_noaa_162550_2400k.cu8" {
            let chunk_bytes = (mc.sample_rate_hz as usize / 2) * 2; // 0.5 s slices
            let mut burst_times_ms: Vec<i64> = Vec::new();
            for (idx, slice) in cu8.chunks(chunk_bytes).enumerate() {
                if slice.len() < sparks_dsp::PSD_FFT_LEN * 2 {
                    continue;
                }
                let mut b = PsdTileBuilder::new(mc.sample_rate_hz, mc.center_freq_hz, mc.gain_db);
                b.push_cu8(slice);
                let s = b.finish();
                if let Some(hit) = s
                    .rf_hits
                    .iter()
                    .find(|h| !h.is_static_spur && h.freq_hz.abs_diff(162_719_500) <= 5_000)
                {
                    let t_ms = (idx as i64) * 500 + i64::from(hit.start_offset_ms);
                    // Deduplicate a burst straddling a 500 ms boundary.
                    if burst_times_ms.last().is_none_or(|&prev| t_ms - prev >= 400) {
                        burst_times_ms.push(t_ms);
                    }
                }
            }
            if burst_times_ms.len() >= 3 {
                let mut diffs: Vec<f32> = burst_times_ms
                    .windows(2)
                    .map(|w| (w[1] - w[0]) as f32 / 1000.0)
                    .collect();
                diffs.sort_by(f32::total_cmp);
                let median_s = diffs[diffs.len() / 2];
                recurring_162_719_interval = Some((burst_times_ms.len(), median_s));
            }
        }

        // 7. ADS-B unlocated global decode check.
        if let (Some(min_f), Some(max_f)) =
            (tc.expected_adsb_frames_min, tc.expected_adsb_frames_max)
        {
            let mut dec = AdsbDecoder::unlocated();
            let frames = dec.process_cu8(&cu8, mc.sample_rate_hz, mc.captured_unix_ms);
            let n = frames.len();
            let ok = n >= min_f && n <= max_f;
            if !ok {
                adsb_checks_ok = false;
            }
            adsb_details.push(format!(
                "{}: {n} frames (expect {min_f}..={max_f})",
                tc.file
            ));
        }
    }

    sc.record(
        "corpus",
        "corpus.dc_spike_signals",
        started,
        (|| -> Result<Outcome> {
            ensure!(
                dc_reported_captures == 0,
                "DC reported as signal in {dc_reported_captures}/{} captures",
                truth.captures.len()
            );
            Ok(
                Outcome::new(format!("0 of {} captures", truth.captures.len()))
                    .metric("dc_captures", dc_reported_captures),
            )
        })(),
    );

    sc.record(
        "corpus",
        "corpus.birdies_suppressed",
        started,
        (|| -> Result<Outcome> {
            ensure!(
                birdies_reported == 0,
                "{birdies_reported}/{total_birdies_checked} birdies leaked: {}",
                birdie_details.join("; ")
            );
            Ok(Outcome::new(format!(
                "0 of {total_birdies_checked} birdies reported as signals"
            ))
            .metric("birdies_reported", birdies_reported))
        })(),
    );

    sc.record(
        "corpus",
        "corpus.steady_signals",
        started,
        (|| -> Result<Outcome> {
            ensure!(
                steady_found == steady_expected,
                "{steady_found}/{steady_expected} steady signals: {}",
                steady_details.join("; ")
            );
            Ok(Outcome::new(format!(
                "{steady_found}/{steady_expected} steady signals verified"
            ))
            .metric("steady_found", steady_found))
        })(),
    );

    sc.record(
        "corpus",
        "corpus.burst_emitters",
        started,
        (|| -> Result<Outcome> {
            ensure!(
                bursts_found == bursts_expected,
                "{bursts_found}/{bursts_expected} bursts found: {}",
                burst_details.join("; ")
            );
            Ok(Outcome::new(format!(
                "{bursts_found}/{bursts_expected} bursts found ({})",
                burst_details.join("; ")
            ))
            .metric("bursts_found", bursts_found))
        })(),
    );

    sc.record(
        "corpus",
        "corpus.am_empty_airband",
        started,
        (|| -> Result<Outcome> {
            ensure!(
                am_false_secs == 0.0,
                "empty 20s airband produced {am_false_secs:.2}s of AM clips"
            );
            Ok(Outcome::new("0.0s false AM clips on empty 20s airband")
                .metric("am_false_clip_secs", am_false_secs))
        })(),
    );

    sc.record(
        "corpus",
        "corpus.nfm_false_opens",
        started,
        (|| -> Result<Outcome> {
            ensure!(
                nfm_false_opens == 0,
                "{nfm_false_opens} NFM false opens on 2m/ISM"
            );
            Ok(Outcome::new("0 NFM false opens on 2m and ISM")
                .metric("nfm_false_opens", nfm_false_opens))
        })(),
    );

    sc.record(
        "corpus",
        "corpus.adsb_unlocated",
        started,
        (|| -> Result<Outcome> {
            ensure!(
                adsb_checks_ok,
                "ADS-B count mismatch: {}",
                adsb_details.join("; ")
            );
            Ok(Outcome::new(adsb_details.join("; ")))
        })(),
    );

    if !ppm_details.is_empty() {
        sc.record(
            "corpus",
            "corpus.ppm_calibration",
            started,
            (|| -> Result<Outcome> {
                ensure!(ppm_ok, "PPM out of tolerance: {}", ppm_details.join("; "));
                Ok(Outcome::new(ppm_details.join("; ")))
            })(),
        );
    }

    sc.record(
        "corpus",
        "corpus.recurring_emitter_162_719",
        started,
        (|| -> Result<Outcome> {
            let (count, median_s) = recurring_162_719_interval
                .ok_or_else(|| anyhow::anyhow!("162.719 MHz recurring bursts not observed"))?;
            ensure!(
                (median_s - 1.0).abs() <= 0.15,
                "162.719 MHz median interval {median_s:.3}s outside 1.00±0.15s ({count} bursts)"
            );
            Ok(Outcome::new(format!(
                "1 recurring emitter @ 162.719 MHz: {count} bursts, median interval {median_s:.3}s"
            ))
            .metric("burst_count", count as f64)
            .metric("median_interval_s", f64::from(median_s)))
        })(),
    );

    let mod_started = std::time::Instant::now();
    sc.record(
        "corpus",
        "corpus.modulation_50_capture_eval",
        mod_started,
        run_modulation_50_eval(),
    );
}

fn run_modulation_50_eval() -> Result<Outcome> {
    use sparks_dsp::{AudioSource, ModulationHint, VirtualIq, extract_channel_rf_features};

    let rate = 240_000u32;
    let center = 146_000_000u64;
    let n_samples = rate as usize / 2; // 0.5 s each

    let mut labelled_total = 0usize;
    let mut labelled_correct = 0usize;
    let mut artifacts_total = 0usize;
    let mut artifacts_false_signals = 0usize;

    // 10 CwCarrier captures
    for i in 0..10u64 {
        let offset = 15_000.0 + (i as f64) * 5_000.0;
        let cu8 = VirtualIq::new(rate, 100 + i)
            .noise_floor_dbfs(-55.0)
            .tone(offset, -25.0 - (i as f32) * 1.0)
            .next_cu8(n_samples);
        let f = extract_channel_rf_features(
            &cu8,
            rate,
            center,
            Some(center + offset as u64),
            Some(12_500),
        );
        labelled_total += 1;
        if f.modulation_hint == ModulationHint::CwCarrier {
            labelled_correct += 1;
        }
    }

    // 10 AM captures
    for i in 0..10u64 {
        let offset = 20_000.0 + (i as f64) * 4_000.0;
        let cu8 = VirtualIq::new(rate, 200 + i)
            .noise_floor_dbfs(-55.0)
            .am(
                offset,
                -22.0,
                0.75,
                AudioSource::Tone {
                    freq_hz: 700.0 + (i as f64) * 80.0,
                },
            )
            .next_cu8(n_samples);
        let f = extract_channel_rf_features(
            &cu8,
            rate,
            center,
            Some(center + offset as u64),
            Some(12_500),
        );
        labelled_total += 1;
        if f.modulation_hint == ModulationHint::Am {
            labelled_correct += 1;
        }
    }

    // 10 NFM captures
    for i in 0..10u64 {
        let offset = -20_000.0 - (i as f64) * 4_000.0;
        let cu8 = VirtualIq::new(rate, 300 + i)
            .noise_floor_dbfs(-55.0)
            .nfm(
                offset,
                -22.0,
                3_000.0 + (i as f64) * 150.0,
                AudioSource::Tone {
                    freq_hz: 800.0 + (i as f64) * 70.0,
                },
            )
            .next_cu8(n_samples);
        let f = extract_channel_rf_features(
            &cu8,
            rate,
            center,
            Some((center as i64 + offset as i64) as u64),
            Some(15_000),
        );
        labelled_total += 1;
        if f.modulation_hint == ModulationHint::Fm {
            labelled_correct += 1;
        }
    }

    // 8 FSK captures
    for i in 0..8u64 {
        let offset = 25_000.0 + (i as f64) * 4_000.0;
        let cu8 = VirtualIq::new(rate, 400 + i)
            .noise_floor_dbfs(-55.0)
            .fsk(offset, -22.0, 2_400.0 + (i as f64) * 200.0, 1_200.0)
            .next_cu8(n_samples);
        let f = extract_channel_rf_features(
            &cu8,
            rate,
            center,
            Some(center + offset as u64),
            Some(15_000),
        );
        labelled_total += 1;
        if matches!(f.modulation_hint, ModulationHint::Fsk | ModulationHint::Fm) {
            labelled_correct += 1;
        }
    }

    // 7 OOK/ASK captures (250..600 baud, 35% duty cycle)
    for i in 0..7u64 {
        let offset = 25_000.0 + (i as f64) * 5_000.0;
        let cu8 = VirtualIq::new(rate, 500 + i)
            .noise_floor_dbfs(-55.0)
            .ook(offset, -20.0, 250.0 + (i as f64) * 50.0, 0.35)
            .next_cu8(n_samples);
        let f = extract_channel_rf_features(
            &cu8,
            rate,
            center,
            Some(center + offset as u64),
            Some(20_000),
        );
        labelled_total += 1;
        if f.modulation_hint == ModulationHint::OokAsk {
            labelled_correct += 1;
        }
    }

    // 5 pure-noise / DC-offset artifact controls (must produce 0 signal detections!).
    for i in 0..5u64 {
        let mut cu8 = VirtualIq::new(rate, 600 + i)
            .noise_floor_dbfs(-55.0)
            .next_cu8(n_samples);
        // Inject a strong DC bias artifact (+8 LSB on I, -6 LSB on Q).
        for pair in cu8.chunks_exact_mut(2) {
            pair[0] = pair[0].saturating_add(8);
            pair[1] = pair[1].saturating_sub(6);
        }
        let mut b = PsdTileBuilder::new(rate, center, 29.7);
        b.push_cu8(&cu8);
        let s = b.finish();
        let peaks = detect_energy_peaks_with_floor(
            &s.spectrum_dbfs,
            &s.floor_dbfs,
            rate,
            center,
            10.0,
            12_500.0,
            |_| true,
        );
        let active_hits = s.rf_hits.iter().filter(|h| !h.is_static_spur).count();
        artifacts_total += 1;
        if !peaks.is_empty() || active_hits > 0 {
            artifacts_false_signals += 1;
        }
    }

    let total_captures = labelled_total + artifacts_total;
    let accuracy_pct = 100.0 * labelled_correct as f64 / labelled_total.max(1) as f64;
    ensure!(
        total_captures >= 50,
        "expected >= 50 captures, ran {total_captures}"
    );
    ensure!(
        accuracy_pct >= 90.0,
        "modulation accuracy {accuracy_pct:.1}% ({labelled_correct}/{labelled_total}) below 90%"
    );
    ensure!(
        artifacts_false_signals == 0,
        "{artifacts_false_signals}/{artifacts_total} artifacts classified as signals"
    );
    Ok(Outcome::new(format!(
        "{total_captures} captures: {labelled_correct}/{labelled_total} ({accuracy_pct:.1}%) modulations right, 0/{artifacts_total} artifacts as signals"
    ))
    .metric("captures", total_captures as f64)
    .metric("accuracy_pct", accuracy_pct)
    .metric("artifact_false_signals", artifacts_false_signals as f64))
}
