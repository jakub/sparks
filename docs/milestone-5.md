# Milestone 5: the system measures what it can hear

Rebased onto `2fe23fc` after feature milestones 4A (calibration, CTCSS, spur hunter, directory), 4B (Listen Live), 4C (APRS and digital voice), and 4D (HF and weak signal) shipped on `main`. Milestone 5 replaces typed-in RF facts with measured ones, so that a person with no radio expertise can plug in an SDR and an antenna and get useful collection without writing `receivers.json`.

Everything that 4A to 4D builds stays. Milestone 5 changes how the system learns about its hardware and the spectrum. It does not remove features.

## Why this milestone exists

A six-model review of the foundation at `82ee482` scored it 4 to 5.5 out of 10 against the goal of hands-off, full-spectrum collection. After re-checking against `2fe23fc`, every core finding still holds (4C and 4D synchronized band edges between core and node and laid down RF-vs-LO provenance and declarative decoder contracts, but none of the measurement, detection, squelch, or search gaps were touched):

- Every RF fact the scheduler acts on is typed in: gain, antenna merit, PPM, usable bandwidth, sample rate, and site location. The node measures noise floor and ADC clipping, and nothing acts on those measurements.
- The detector reports the RTL-SDR's own artifacts as signals. `cu8_level` still has no DC blocker and `psd.rs` has no DC mask. On the nine-capture Phoenix corpus (`data/corpus/`, unchanged since the review), the DC spike is reported as a signal in 7 captures, and the detector finds 0 of the 2 real burst emitters.
- The AM squelch opens on noise. An empty 20-second airband capture produces 55.8 seconds of clips. 4B also landed a second squelch path in `LiveDemodulator` (`crates/sparks-dsp/src/live.rs`), and 4D extended both paths to USB/LSB/CW.
- Band names (now 20, including `hf` and `160m`..`10m`) are still the key for gain, merit, compatibility, and legacy decoder choice (`rtl_433`, `redsea`, ADS-B). 4C/4D synced edges between core and node via `sparks_proto::CANONICAL_BAND_EDGES` (both now start FM at 87.5 MHz), but core still duplicates `NAMED_BANDS` for mode/bandwidth, `web/bandplan.js` keeps a third hardcoded US-only table (still starting FM at 88.0 MHz), and nothing is ITU-region-aware (including `APRS_NA_FREQ_HZ = 144.390 MHz`).
- There is no search function. Core sends one allocation per hop at 1 Hz with a fixed 5-second dwell, and `span_targets` still caps surveys at 96 slices.
- A receiver belongs to one watch at a time (`ReceiverEntry.assignment: Option<Assignment>`).
- Phoenix and NOAA defaults are still wired into node and core (`DEFAULT_SITE_LAT`/`DEFAULT_SITE_LON`, `DEFAULT_SITE_CENTER`, `DEFAULT_CENTER_HZ`, and the unsquelched `default-noaa` periodic clip when idle).

The full council synthesis and the six reports are in `.flow-scratch/council-synthesis/` in the main checkout.

## Capability discovery: measure, with config as a prior

Each node surveys its own receive chain. A config value is a starting guess with wide uncertainty, and measurement replaces it. Config stays authoritative only for safety and intent.

| Fact | Source after Milestone 5 | Role of config |
|---|---|---|
| Frequency range, sample rates, gain steps, sample format | Device capability query | None |
| Antenna merit per frequency cell | Gain-ladder floor test (where tuner gain exists), reference emitters (FM, NOAA, WWV/WWVH), ADS-B range by bearing, FT8/FT4/WSPR decode yield on HF, comparison with other receivers at the site | Prior that fades as data arrives |
| Filters (SAW, notch) | A cliff in the floor curve | Optional label |
| Upconverter offset | Known stations shifted by the offset (built on 4D's `resolve_hf_tuning` / `upconverter_offset_hz`) | Optional hint |
| PPM | Carrier error on a known station (NOAA, FM, WWV/WWVH), stored with residual and uncertainty | Override |
| Gain | Node controller: the knee of floor against gain, backed off on clipping or a failed linearity test (skipped on direct-sampling HF cells where the tuner is bypassed) | Override |
| Birdies and combs | The 4A spur finder proposes. An offset retune of `tuner_freq_hz` confirms: a real signal keeps its RF frequency, and a spur moves with the local oscillator (tagged with `hf_frontend_mode` so upconverter and direct paths stay separate). | Operator confirm or veto |
| Site location | Median of ADS-B global position fixes | Override |
| Bias-T | Never measured, never turned on automatically | Authoritative |
| Pins and intent, for example "this antenna is for ADS-B" | None | Authoritative |
| Band policy and denylist | None | Authoritative, fails closed |

### The first-attach survey

When a receiver attaches, the node runs this survey:

1. **Identify.** Query the device for tuner, ranges, rates, and gain steps. Match it to a stored survey by serial and USB path.
2. **Sweep the floor.** Step across the receiver's tunable range in cells of the usable width (`0.5..1766 MHz` on a Blog V4, `24..1766 MHz` on a generic R820T2, respecting 4D's `resolve_hf_tuning` boundary at 28.8 MHz). In each cell with tuner gain control, take three gain steps. A floor that rises about 1 dB per dB of gain means outside noise dominates, so the antenna delivers energy there. A flat floor means the antenna is deaf there. This test needs no signals. On direct-sampling HF cells (`direct_sampling_i`/`q`), the tuner is bypassed and has no gain ladder, so record baseline floor only and rely on reference emitters and decode yield.
3. **Find static carriers.** Record narrow carriers that never modulate. Confirm each one with an offset retune of `tuner_freq_hz`, then write it to the birdie table as learned (scoped by `hf_frontend_mode` so upconverter spurs don't alias across modes).
4. **Measure references.** Measure carrier error on NOAA, strong FM stations, and (on HF-capable dongles) WWV/WWVH to get PPM. Measure SNR on reference emitters. Start ADS-B self-location when the 1090 MHz cell shows activity, and fold FT8/FT4/WSPR decode yield into HF cell merit.
5. **Pick gain.** Choose a gain per cell at the knee of the floor curve, and store the curve.
6. **Publish.** Send the survey to core. Core updates the merit map, and the scheduler starts routing on it.

The target is about 10 minutes for 24 to 1766 MHz on one RTL-SDR: 871 cells of 2 MHz each (~15 cells extra for `0.5..28.8 MHz` on a Blog V4). The target assumes a node-local hop loop and a settle time near 300 ms.

After the first survey, normal operation keeps refining the map. Every PSD tile and every decode is a measurement. A sudden jump in merit on one receiver means the antenna changed. That starts a new survey and raises a health finding.

The survey depends on 5A. On today's detector, a survey would learn the DC spike as strong reception at every centre frequency.

## Work packages

Each package ships alone and has acceptance evidence. The baseline numbers come from the council's runs of the production `sparks-dsp` code over `data/corpus/`.

### 5A: honest detector and a labelled corpus

Changes:

- Add a truth file beside `data/corpus/manifest.json` and a `sparks-eval --suite corpus` that checks it. Label the DC spike, the 120.000 MHz and 161.9975 MHz birdies, KEC94, KUPD, the 119.2 MHz transmission, the 433.892 MHz and 162.719 MHz bursts, and the ADS-B frame counts. Correct the description of `phx_adsb_1090000_2400k_30s.cu8`, which holds no pulses.
- Add a DC blocker at IQ ingress in `sparks-dsp`. Mask the DC bins in detection, occupancy, and feature extraction.
- Replace the scalar floor in `psd.rs` with a per-bin floor (OS-CFAR). Add floor and tune-epoch fields to PSD tiles.
- Detect bursts on 20 to 50 ms max-hold frames. Record an RF-hit event even when the hit is shorter than the 300 ms clip minimum.
- Rewind dynamic taps into the current tune epoch, so a new tap has pre-roll.
- Use one squelch implementation for taps, replay, and Listen Live (`LiveDemodulator` from 4B). Keep mode-specific gates across all 6 voice modes: AM requires modulation evidence to open or hold, NFM keeps ultrasonic noise-quieting, and suppressed-carrier USB/LSB and narrow CW stay unaffected by AM carrier checks. Seed each gate from the per-bin floor when it is created (preserving `PowerMeter`'s unbiased small-sample estimator where short frames are used).
- In `extract_channel_rf_features`, window on in-channel energy after channelization. Return a confidence and an `Unknown` class.
- Remove the `"noaa"` default-band fallback (`hardware.rs`), the Phoenix default site (`DEFAULT_SITE_LAT`/`DEFAULT_SITE_LON` in `config.rs`, `DEFAULT_SITE_CENTER` in `http_api.rs`), and the unsquelched `default-noaa` idle clip. Ensure APRS and HF propagation endpoints handle an unknown QTH cleanly until ADS-B or config supplies one.

Accept when the corpus suite shows:

| Check | Baseline | Target |
|---|---|---|
| Captures where DC is reported as a signal | 7 of 9 | 0 |
| Birdies reported as signals | 2 | 0 |
| Real burst emitters found | 0 of 2 | 2 of 2 |
| AM clip-seconds on the empty 20 s airband capture | 55.8 | 0 |
| NFM false opens on the 2 m and ISM captures | 0 | 0 |
| Live airband clips that ASR returns as `no_speech` | ~23% | under 5% |

### 5B: frequency is the key, a band is a label

4C and 4D already extracted `CANONICAL_BAND_EDGES` and `canonical_band_for_freq` into `sparks-proto` and synced core and node edges across 0.5 to 1766 MHz. 5B completes the move from band-keyed logic to frequency-keyed data:

Changes:

- Promote `CANONICAL_BAND_EDGES` in `sparks-proto` into a full data-driven band plan: ITU region, allocations, default mode and channel raster, and region-dependent decoder hints (e.g., APRS `144.390 MHz` in Region 2 vs `144.800 MHz` in Region 1, plus FT8/FT4/WSPR dial tables). Remove the duplicated `NAMED_BANDS` table in `scheduler.rs`, and serve or generate `web/bandplan.js` from the same source so the web UI stops drifting on its own US-only table (currently still starting FM at 88.0 MHz).
- Add frequency-range-keyed gain and merit to `ReceiverCapabilities`. The band-keyed maps (`fixed_gain_table`, `antenna_band_gain_db`) stay readable until 5C replaces them.
- Add per-epoch receiver quality to `ReceiverStatus`: epoch ID, sample count, ADC rail count, 99.9th-percentile headroom, and floor. `sync_live` (`hardware.rs`) already clears `noise_floor_dbfs` on retune or USB fault; clear `adc_clip_pct` and the new epoch counters on the same transition.

Accept when:

- Node, core, and web map every frequency from 0.5 to 1766 MHz through the same plan.
- A Region 1 plan (FM from 87.5 MHz, 2 m at 144 to 146 MHz, APRS at 144.800 MHz) schedules and triggers decoders correctly.
- A clipped epoch followed by a quiet epoch never shows the old clip alarm.
- All bands and decoders added by 4C and 4D resolve through the new plan with no `NAMED_BANDS` duplication.

### 5C: a receiver that surveys itself

Changes:

- Add a device trait with a capability descriptor, and port the RTL-SDR backend to it. Add a SoapySDR backend only when a second device family is on the bench.
- Re-enumerate devices on a timer, so hot-plugged dongles join without a node restart.
- Negotiate sample rates, and add a rational resampler so voice taps, WFM, Listen Live (`LiveDemodulator` / `live.rs::in_span`), and contract decoders (`NarrowFmFrontEnd` for APRS/DSD-FME and `WeakSignalPipe` for FT8/FT4/WSPR) accept 2.0, 2.048, and 2.4 MS/s instead of requiring integer multiples of 48 kHz / 240 kHz.
- Run the first-attach survey (aware of 4D's `resolve_hf_tuning` / `hf_frontend_mode` boundary at 28.8 MHz and direct-sampling cells without tuner gain steps). Add the node-side gain controller and measured PPM (from NOAA, FM, and WWV/WWVH).
- Feed learned birdies, confirmed by offset retune of `tuner_freq_hz`, into the 4A birdie table (recording `hf_frontend_mode`).
- Store a `merit_estimate` per receiver and frequency cell: mean, uncertainty, sample count, and sources. The scheduler routes on the mean minus an uncertainty penalty, so an unmeasured receiver gets work but does not beat a measured one.
- Add ADS-B range by bearing, HF weak-signal decode yield as an HF merit source, and antenna-change detection.

Accept when:

- With an empty `receivers.json`, measured merit routes ADS-B to the FlightAware stick and 2 m to the whip, which matches today's hand-written routing.
- PPM measured from the NOAA capture is within 0.3 ppm of −1.2 ppm.
- The 13.5 dB floor outlier on `phx-pi-vhf-01` raises a health finding.
- A dongle plugged into a running node appears in `/api/v1/fleet` within 30 seconds.
- A Blog V4 first-attach survey crosses the 28.8 MHz HF/VHF upconverter boundary cleanly, and a direct-sampling receiver completes its survey without failing the gain-ladder step.

### 5D: search, collect, cue

Changes:

- Add a sweep allocation that the node runs locally from one plan, with no per-hop RPC. Emit `Emission::Status` when `settled` transitions (today `sync_live` in `hardware.rs` only emits on `hardware_failed` transitions), not on the 10-second status interval.
- Store detections, and build an activity map by frequency and hour of day.
- Keep the interval-cover planner for tasked watches. Add a second layer that spends free receiver time by expected value (recent activity, burst length, time since the last visit) and reports probability of intercept.
- Make dwell adapt to activity, while respecting UTC-aligned slot boundaries (15 s FT8, 7.5 s FT4, 120 s WSPR) on tasked weak-signal targets and keeping passive Listen Live sessions clean across hops.
- Let several watches share one tuned window. Today `ReceiverEntry.assignment` holds one watch.
- When a detection matches a rule, cue the best free receiver. Use HOLD and COVER as the model.
- Check the requested capture bandwidth against the sampled span.
- Remove the 96-slice survey path in `span_targets`.

Accept when:

- No span inside a receiver's range returns `Unsatisfiable`.
- One RTL-SDR sweeps 24 to 1766 MHz in under 3 minutes.
- The share of time that live hopping receivers report as `unsettled` falls from about 22% to under 3%.
- After 24 hours with no directory, the activity map holds 90% of the channels that the hand-written watches produced clips on.

### 5E: emissions, decoder registry, unknowns

Changes:

- Add an `emissions` table that clips, packets, and frames link to. Features include burst timing, symbol rate, deviation, and the 4A CTCSS tone.
- Extend 4C/4D's `DecoderContract` (`crates/sparks-node/src/decoders.rs`, which already wraps `direwolf`, `dsd-fme`, `ft8_lib`, and `wsprd`) into a unified decoder registry by migrating the hand-wired legacy decoders (`rtl_433`, `redsea`, native `AdsbPipeline`), adding `RawCu8` / `WfmMpx` / `ChannelIq` input formats, and sharing the registry between `hardware.rs` and `replay.rs`.
- For each detected emission, run a cascade: band-plan prior, then features, then a trial decode (allowing `rtl_433` on non-433/915 ISM bursts like 315 MHz and automatic `dsd-fme` trial decode on narrowband digital-voice-like emissions without requiring an explicit tap mode).
- When the cascade can't identify an emission, store a SigMF snippet and add the emission to an unknowns queue. Cluster unknowns into recurring emitters. `record_judgment` stays the write path for identity.
- Use the 4A ham directory and FCC ULS data as identity priors.
- Calibrate power across receivers from emitters that several receivers hear, and raise drift alerts.

Accept when:

- The 162.719 MHz emitter is reported as one recurring emitter with a 1.0-second interval.
- On a corpus of at least 50 labelled captures, at least 90% of labelled modulations are classified correctly, and no artifact is classified as a signal.
- `rtl_433` decodes a 315 MHz burst. Today it only runs on the two ISM band tags.

## Order

4A to 4D are complete on `main` (`2fe23fc`), so Milestone 5 is unblocked to start at 5A and run 5A → 5B → 5C → 5D → 5E, with these dependencies:

- 5B can start once the 5A corpus harness exists. 5B works in proto, core, and web, and 5A works in dsp and node. The shared files are `hardware.rs` and `control.rs`: 5A removes the `"noaa"` fallback first, then 5B finishes the band-plan and per-epoch status cleanup.
- 5C needs 5A and 5B. A survey on the old detector learns artifacts, and merit keyed by band name falls back into fixed band buckets.
- 5D needs 5C. Value-weighted scheduling needs measured merit and the node-local hop loop.
- 5E's decoder registry migration (`rtl_433`, `redsea`, ADS-B onto `DecoderContract`) can start immediately now that 4C/4D landed `DecoderContract`. The `emissions` table and trial-decode cascade wait for 5A's RF-hit events.

## Status of the 4C and 4D compatibility rules

These five rules were sent to the feature thread on 2026-12-09 and verified against `2fe23fc`:

| # | Rule | Status at `2fe23fc` | Remaining in Milestone 5 |
|---|---|---|---|
| 1 | Sync `NAMED_BANDS` and `CANONICAL_BANDS` with a 0.5–1766 MHz test | **Done** (`sparks_proto::CANONICAL_BAND_EDGES`, 20 bands, FM at 87.5 MHz, tested in core & node) | 5B: add ITU region, mode/raster, and unify `NAMED_BANDS` + `web/bandplan.js` |
| 2 | Key new per-frequency data by Hz, not band tag | **Done** (`APRS_NA_FREQ_HZ`, `FT8`/`FT4`/`WSPR_DIAL_FREQS_HZ`, `DecoderTrigger`) | 5B/5E: make APRS region-aware; migrate legacy `rtl_433` off `is_ism_band` |
| 3 | Carry RF frequency and tuner LO separately | **Done** (`resolve_hf_tuning`, `upconverter_offset_hz`, `tuner_freq_hz`, `hf_frontend_mode`) | 5C: make floor sweep & offset-retune birdie check frontend-mode aware |
| 4 | Declare each new decoder's input contract in one place | **Done** (`DecoderContract` for `direwolf`, `dsd-fme`, `ft8_lib`, `wsprd`) | 5E: migrate `rtl_433`, `redsea`, ADS-B onto `DecoderContract` and share with `replay.rs` |
| 5 | Add no new squelch / noise-floor implementation | **Done in 4C/4D** (4D reused `SquelchGate` + `LiveDemodulator`; 4B's `LiveDemodulator` was already in flight) | 5A: unify `SquelchGate` and `LiveDemodulator` across all 6 voice modes |

## What stays as it is

- Everything 4A to 4D delivers. CTCSS becomes an emission feature. The spur finder becomes the candidate source for learned birdies. The ham directory and FCC ULS become identity priors. Listen Live keeps its protocol and UI and loses only its private squelch.
- The control plane: generation fencing, offline leases, HOLD and COVER, and the spool.
- The tune-epoch ring, the overlap-save channelizer, the native ADS-B decoder, and the NFM quieting squelch.
- The interval-cover planner, for tasked watches.
- Immutable observations, separate judgments, the untrusted RF envelope, and allowlisted webhooks.
- RTL-SDR as the only backend until a second device family is on the bench.

## Open questions

- **Settle time.** The 300 ms figure is the node's discard constant, not a measurement. 5C measures the real value per tuner. The 10-minute survey target depends on it.
- **Floor test under local interference.** A noisy power supply raises the floor the same way a good antenna does. Reference emitters and learned combs are meant to separate the two cases. Nobody has tested that on the live fleet.
- **Merit is relative.** It ranks antennas at one site. It does not give dBi, and routing does not need dBi.
- **Reference transmitter data.** The FCC ULS import holds amateur licences, not transmitter sites or power. Expected-power checks on FM stations need the FCC broadcast database (LMS) as a new import.
- **HF merit under man-made noise and direct sampling.** Below 30 MHz, external atmospheric/man-made noise often dominates even on a poor antenna, and direct-sampling receivers (`direct_sampling_i`/`q`) have no tuner gain ladder. HF cell merit will lean more heavily on WWV/WWVH SNR, FT8/FT4/WSPR decode yield, and cross-receiver comparison than on the gain-ladder test alone.
