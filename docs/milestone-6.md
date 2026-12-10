# Milestone 6: close the loops

Milestone 6 connects and corrects what Milestone 5 built. The round-2 council review of `27a2cfe` scored the foundation 5 to 6.5 out of 10. The reviewers agreed on three causes:

- **Built but unconnected.** `plan_free_sweep`, `record_visit`, `cue_detection`, `judge_emission`, `trial_decoders_for_emission`, `run_survey_with` (offset-retune birdies), ADS-B self-location and `SdrDevice` have no production caller.
- **Bad evidence.** Core folds the same survey into `MeritStore` on every node snapshot. `analyze_gain_ladder` reports overload as a deaf antenna. A configured SAW filter becomes a measurement. The detector cuts steady signals into hundreds of bursts. Four of the six Milestone 5 tables are never read or written.
- **Wrong clock.** The node steps sweeps on a 1 Hz tick, and core's 5-second `hop_tick` resets them. Live hopping receivers are unsettled about 24% of the time.

The round-2 reports are in `.flow-scratch/council2-synthesis/reports/` in the main checkout.

## Acceptance rule

Every acceptance check in this milestone runs the production path: the live stack, or node and core replay end to end. A unit test of one function is regression coverage, not acceptance. A test must never assert a value that the test itself supplies.

## 6A: honest evidence

Changes:

- Give each node survey a revision. Core folds a survey revision into `MeritStore` once. Repeated snapshots with the same revision change nothing.
- A configured filter exclusion (`saw_1090`, `saw_978`) is a prior with zero measured samples, not a measurement.
- A receiver with no measurement for a frequency carries a wide-uncertainty prior, not a merit of 0.0.
- `analyze_gain_ladder` reports overload as overload. An overloaded cell keeps its last linear slope, or reports unknown, and never maps to −4 dB.
- ADS-B and other per-frame observations update merit at a bounded rate, so a stream of frames can't collapse the estimate.
- Routing compatibility uses frequency ranges and measured merit. `supported_bands` is a prior, not a hard gate, except for dedicated filtered receivers.
- `rebalance()` accounts for `shared_assignments` and doesn't resend an unchanged allocation.
- Persist merit, health findings and power offsets in the Milestone 5 tables. Load them on core start.

Accept when:

- Replaying one survey snapshot 100 times leaves sample count, uncertainty and findings unchanged.
- A core restart keeps merit estimates and findings.
- All live GMRS targets on `uhf:phx-70cm-gmrs` are covered.
- FM on `phx-v4-01` reports overload, not deaf.

## 6B: the node owns the clock

Changes:

- The reader thread signals when settle ends. Settle time is measured per tuner instead of the fixed 300 ms discard.
- A per-dongle dwell timer steps hop windows and sweep cells. The 1-second supervisor tick no longer paces them.
- Each sweep cell gets its own PSD before the node leaves it.
- Core's `hop_tick` skips allocations that the node steps locally.
- An idle receiver sweeps: core calls `plan_free_sweep` and records each visited cell with `record_visit`.
- Replace the acceptance test that asserts its own `max_cycle_secs`.

Accept when:

- Live hopping receivers are unsettled less than 3% of the time.
- One 24–1766 MHz sweep finishes in under 180 seconds of wall time on `phx-v4-01`.
- With no watches on a receiver, the activity map gains at least 800 visited cells within 15 minutes.

## 6C: one transmission, one emission

Changes:

- Detect events in time and frequency. Threshold the 30 ms slices and merge connected cells into one event, with minimum on and off durations.
- Steady signals are not bursts. A carrier that stays on is one long event, not hundreds.
- Steadiness alone does not make a spur. A spur needs offset-retune confirmation or a match to a known clock harmonic. Unconfirmed steady carriers stay candidates.
- The node attaches a modulation hint and confidence to every RF hit.
- Node replay emits RF hits the same way the live node does.
- Core recognizes interference families: equally spaced comb teeth become one family.
- A protocol or directory prior never overwrites a recorded judgment. A frequency match alone does not identify an emission inside an interference family.
- Persist emissions and emission observations.

Accept when:

- Node and core replay of the 162.719 MHz capture gives 6 hits and 1 cluster with a median interval of 1.00 ± 0.15 s.
- Replay of the 6-second FM capture gives one emission per station, not 1,085 burst hits.
- On the live stack, the Pi power-supply comb is one interference family and is not labelled as a repeater.
- Live emissions carry modulation hints.

## 6D: self-healing and true zero config

Changes:

- A sample-progress watchdog marks a receiver failed when reads return no bytes or stall. Recovery reopens it with a bounded retry.
- A receiver plugged into a running node gets a survey and PPM calibration.
- Two receivers with the same factory serial (`00000001`) are both used, told apart by USB path.
- ADS-B self-location sets the receiver site when no site is configured. The compose files no longer default to Phoenix.
- PPM uses references beyond the US NOAA 162.550 MHz channel: all seven NOAA channels and the FM 19 kHz pilot. PPM is applied with the measured sign and is not reverted after the survey.
- The channelizer rejects aliases at 2.0 and 2.048 MS/s as well as at 2.4 MS/s.

Accept when:

- An injected zero-byte read fault recovers within 30 seconds.
- A node started with no site variables reports aircraft positions and a self-located site.
- A dongle replugged into a running node is surveyed and calibrated without a restart.
- A blocker 46.5 kHz from a voice channel at 2.0 MS/s is rejected by at least 60 dB.

## 6E: capability

Changes:

- The trial-decode cascade runs on live emissions: band-plan prior, then features, then a trial decode.
- `cue_detection` runs on rule matches.
- Unknown emissions keep a SigMF IQ snippet.
- `rtl_433` runs on OOK and FSK bursts at any frequency, not only on the two ISM band tags.
- `judge_emission` runs, and a decoder success labels the emission.

Accept when:

- On a labelled replay set, the share of emissions labelled unknown drops, with the before and after counts reported.
- `rtl_433` decodes a 315 MHz burst.
- An unknown emission on the live stack has a retrievable SigMF snippet.

## Out of scope

- A SoapySDR backend. It waits until a second device family is on the bench.
- TDOA and direction finding. They need a second site and coherent hardware.
- A learned classifier. It needs the stored, labelled IQ that 6E starts to collect.
