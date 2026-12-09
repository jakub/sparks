# Milestone 5: the system measures what it can hear

Milestone 5 starts after the feature milestones 4B (Listen Live), 4C (APRS and digital voice), and 4D (HF and weak signal) ship. It replaces typed-in RF facts with measured ones, so that a person with no radio expertise can plug in an SDR and an antenna and get useful collection without writing `receivers.json`.

Everything that 4A to 4D builds stays. Milestone 5 changes how the system learns about its hardware and the spectrum. It does not remove features.

## Why this milestone exists

A six-model review of the foundation at `82ee482` scored it 4 to 5.5 out of 10 against the goal of hands-off, full-spectrum collection. The reviewers agreed on the cause:

- Every RF fact the scheduler acts on is typed in: gain, antenna merit, PPM, usable bandwidth, sample rate, and site location. The node measures noise floor and ADC clipping, and nothing acts on those measurements.
- The detector reports the RTL-SDR's own artifacts as signals. On the nine-capture Phoenix corpus, the DC spike is reported as a signal in 7 captures, and the detector finds 0 of the 2 real burst emitters.
- The AM squelch opens on noise. An empty 20-second airband capture produces 55.8 seconds of clips.
- Ten band names are the key for gain, merit, compatibility, and decoder choice. Core (`NAMED_BANDS` in `scheduler.rs`) and the node (`CANONICAL_BANDS` in `control.rs`) keep separate copies, and the copies disagree on where FM starts.
- There is no search function. Core sends one allocation per hop at 1 Hz with a fixed 5-second dwell, and the planner refuses any survey span wider than about 95 MHz.
- A receiver belongs to one watch at a time.

The full council synthesis and the six reports are in `.flow-scratch/council-synthesis/` in the main checkout.

## Capability discovery: measure, with config as a prior

Each node surveys its own receive chain. A config value is a starting guess with wide uncertainty, and measurement replaces it. Config stays authoritative only for safety and intent.

| Fact | Source after Milestone 5 | Role of config |
|---|---|---|
| Frequency range, sample rates, gain steps, sample format | Device capability query | None |
| Antenna merit per frequency cell | Gain-ladder floor test, reference emitters, ADS-B range by bearing, decode yield, comparison with other receivers at the site | Prior that fades as data arrives |
| Filters (SAW, notch) | A cliff in the floor curve | Optional label |
| Upconverter offset | Known stations shifted by the offset | Optional hint |
| PPM | Carrier error on a known station, stored with residual and uncertainty | Override |
| Gain | Node controller: the knee of floor against gain, backed off on clipping or a failed linearity test | Override |
| Birdies and combs | The 4A spur finder proposes. An offset retune confirms: a real signal keeps its RF frequency, and a spur moves with the local oscillator. | Operator confirm or veto |
| Site location | Median of ADS-B global position fixes | Override |
| Bias-T | Never measured, never turned on automatically | Authoritative |
| Pins and intent, for example "this antenna is for ADS-B" | None | Authoritative |
| Band policy and denylist | None | Authoritative, fails closed |

### The first-attach survey

When a receiver attaches, the node runs this survey:

1. **Identify.** Query the device for tuner, ranges, rates, and gain steps. Match it to a stored survey by serial and USB path.
2. **Sweep the floor.** Step across the range in cells of the usable width. In each cell, take three gain steps. A floor that rises about 1 dB per dB of gain means outside noise dominates, so the antenna delivers energy there. A flat floor means the antenna is deaf there. This test needs no signals.
3. **Find static carriers.** Record narrow carriers that never modulate. Confirm each one with an offset retune, then write it to the birdie table as learned.
4. **Measure references.** Measure carrier error on NOAA and strong FM stations to get PPM. Measure SNR on reference emitters. Start ADS-B self-location when the 1090 MHz cell shows activity.
5. **Pick gain.** Choose a gain per cell at the knee of the floor curve, and store the curve.
6. **Publish.** Send the survey to core. Core updates the merit map, and the scheduler starts routing on it.

The target is about 10 minutes for 24 to 1766 MHz on one RTL-SDR: 871 cells of 2 MHz each. The target assumes a node-local hop loop and a settle time near 300 ms.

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
- Use one squelch implementation for taps, replay, and Listen Live (`LiveDemodulator` from 4B). The AM gate requires modulation evidence to open or hold. Each gate is seeded from the per-bin floor when it is created.
- In `extract_channel_rf_features`, window on in-channel energy after channelization. Return a confidence and an `Unknown` class.
- Remove the `"noaa"` default-band fallback, the Phoenix default site, and the unsquelched NOAA idle clip.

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

Changes:

- Move the band plan into `sparks-proto` as data: ITU region, allocations, default mode and channel raster, and decoder hints. Node and core share one `band_for_freq`.
- Add frequency-range-keyed gain and merit to `ReceiverCapabilities`. The band-keyed maps (`fixed_gain_table`, `antenna_band_gain_db`) stay readable until 5C replaces them.
- Add per-epoch receiver quality to receiver status: epoch ID, sample count, ADC rail count, 99.9th-percentile headroom, and floor. A retune or USB fault clears the values.

Accept when:

- Node and core map every frequency from 0.5 to 1766 MHz to the same band.
- A Region 1 plan (FM from 87.5 MHz, 2 m at 144 to 146 MHz) schedules correctly.
- A clipped epoch followed by a quiet epoch never shows the old clip alarm.
- The bands and decoders that 4C and 4D add resolve through the new plan.

### 5C: a receiver that surveys itself

Changes:

- Add a device trait with a capability descriptor, and port the RTL-SDR backend to it. Add a SoapySDR backend only when a second device family is on the bench.
- Re-enumerate devices on a timer, so hot-plugged dongles join without a node restart.
- Negotiate sample rates, and add a rational resampler so the voice and WFM paths accept 2.0, 2.048, and 2.4 MS/s.
- Run the first-attach survey. Add the node-side gain controller and measured PPM.
- Feed learned birdies, confirmed by offset retune, into the 4A birdie table.
- Store a `merit_estimate` per receiver and frequency cell: mean, uncertainty, sample count, and sources. The scheduler routes on the mean minus an uncertainty penalty, so an unmeasured receiver gets work but does not beat a measured one.
- Add ADS-B range by bearing and antenna-change detection.

Accept when:

- With an empty `receivers.json`, measured merit routes ADS-B to the FlightAware stick and 2 m to the whip, which matches today's hand-written routing.
- PPM measured from the NOAA capture is within 0.3 ppm of −1.2 ppm.
- The 13.5 dB floor outlier on `phx-pi-vhf-01` raises a health finding.
- A dongle plugged into a running node appears in `/api/v1/fleet` within 30 seconds.

### 5D: search, collect, cue

Changes:

- Add a sweep allocation that the node runs locally from one plan, with no per-hop RPC. The node reports settled on each transition, not on the 10-second status interval.
- Store detections, and build an activity map by frequency and hour of day.
- Keep the interval-cover planner for tasked watches. Add a second layer that spends free receiver time by expected value (recent activity, burst length, time since the last visit) and reports probability of intercept.
- Make dwell adapt to activity.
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
- Add a decoder registry that wraps the 4C decoders, `rtl_433`, `redsea`, the native ADS-B decoder, and the 4D HF decoders behind one input contract.
- For each detected emission, run a cascade: band-plan prior, then features, then a trial decode.
- When the cascade can't identify an emission, store a SigMF snippet and add the emission to an unknowns queue. Cluster unknowns into recurring emitters. `record_judgment` stays the write path for identity.
- Use the 4A ham directory and FCC ULS data as identity priors.
- Calibrate power across receivers from emitters that several receivers hear, and raise drift alerts.

Accept when:

- The 162.719 MHz emitter is reported as one recurring emitter with a 1.0-second interval.
- On a corpus of at least 50 labelled captures, at least 90% of labelled modulations are classified correctly, and no artifact is classified as a signal.
- `rtl_433` decodes a 315 MHz burst. Today it only runs on the two ISM band tags.

## Order

The feature thread runs 4B, 4C, and 4D first. Milestone 5 then runs 5A, 5B, 5C, 5D, and 5E, with these dependencies:

- 5B can start once the 5A corpus harness exists. 5B works in proto and core, and 5A works in dsp and node. The one shared file is `control.rs`: 5A removes the `"noaa"` fallback first, then 5B rewrites the file.
- 5C needs 5A and 5B. A survey on the old detector learns artifacts, and merit keyed by band name falls back into ten bands.
- 5D needs 5C. Value-weighted scheduling needs measured merit and the node-local hop loop.
- 5E can start the decoder registry once 4C lands. The `emissions` table waits for the 5A RF-hit events.

## Rules for 4C and 4D

These rules were sent to the feature thread on 2026-12-09. They change no 4C or 4D deliverable, and they reduce Milestone 5 rework.

1. Add new bands to both `NAMED_BANDS` and `CANONICAL_BANDS`. Add a test that maps every frequency from 0.5 to 1766 MHz through both and requires the same tag.
2. Key new per-frequency data by frequency range, not by band tag. APRS triggers on 144.390 MHz, not on `2m`.
3. Carry RF frequency and tuner frequency as separate values in the tuning path and in provenance. The 4D upconverter and direct-sampling paths make them differ.
4. Declare each new decoder's input in one place: channelized complex IQ or audio, the sample rate, and the trigger frequency.
5. Add no new squelch or noise-floor implementation. Reuse `SquelchGate` or the `LiveDemodulator` gate.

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
