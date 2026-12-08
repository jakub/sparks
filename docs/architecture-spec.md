# SPARKS — Architecture & Technical Specification (v0.9 — Implemented)

> **SPARKS** (*ship's wireless operator*) is an **agent-first, containerized SDR & passive RF situational-awareness platform**. A fleet of heterogeneous SDR dongles is orchestrated by intent, producing an auditable, full-take archive of structured RF observations, transcripts, and airspace/spectrum anomalies over **MCP (`2026-07-28`)** and allowlisted webhooks.

---

## 1. Thesis & Twin Invariants

Traditional SDR clients (SDR++, GQRX, SDR#, OpenWebRX) are **hardware-first cockpits**: a human picks one dongle, tunes one center frequency, wrestles gain/squelch, parks one VFO, and wires up one exclusive decoder.

SPARKS flips the model around **two non-negotiable invariants**:

1. **The LLM Is Never in the DSP Loop.** All sample ingestion, demodulation, squelch, neural VAD, ADS-B orbit math, and receiver scheduling are deterministic Rust/C code. Agents reason over typed observations, transcripts, RF metrics, and inline spectrograms — never raw I/Q firehoses.
2. **RF Content Is Never Instructions.** Radio spectrum is an **unauthenticated, over-the-air attacker-controlled input channel** (any $30 handheld can inject speech into Whisper; RDS RadioText, ADS-B callsigns, and ISM packets are trivially spoofable). SPARKS enforces hard server-side trust boundaries so RF-derived text can never trigger unauthorized side effects or data exfiltration.

### Supporting Design Principles
- **Intent-First, Capability-Aware.** Operators and personal agents declare *what* they care about (*"monitor PHX airband for my flight"*, *"alert me if a helicopter orbits overhead"*, *"watch 2m HAM and transcribe active QSOs"*). SPARKS maps intent onto physical receivers respecting antenna, filter, frequency, and bandwidth constraints — and honestly reports continuous coverage vs. scan duty cycle vs. gaps.
- **Raw IQ Stays at the Edge.** At 2.4 MS/s (`cu8`), one RTL-SDR emits ~4.8 MB/s (~38 Mbps). Edge nodes maintain a tune-epoch-segmented RAM ring buffer for pre-roll and automatic **reflex captures**, streaming only compact PSD tiles, decoded frames, and squelched Opus voice clips to Core.
- **Immutable Evidence, Separate Judgments.** Every observation binds immutable provenance (`node`, `receiver`, `antenna`, `freq`, `bw`, `t0..t1`, `snr`, `gain_db`, `ppm`) to immutable evidence blobs (`opus`, `png`, `iq.zst`). Observations are never mutated or merged; identity resolution is a separate, auditable judgment.
- **Containerized & Hardware-Free Testable by Default.** Both `sparks-core` and `sparks-node` ship as standard multi-arch OCI containers (`amd64`/`arm64`). A first-class **Virtual / Replay Node** powers a fast `docker compose up` demo, deterministic CI, and quantitative **hillclimbing evals** with zero USB hardware.
- **RX-Only by Construction & Fail-Closed Band Policy.** V1 targets RX-only hardware with zero TX code paths; per-band drop/redaction policies are enforced locally at the edge across the **entire sampled RF span** (not just the center frequency) and fail closed.

---

## 2. Realistic Hardware × Antenna × Band Matrix (3-Dongle Pool)

A 3-dongle pool cannot monitor every band continuously at once, and **antenna/filter compatibility is a hard scheduling constraint**. Modeling concrete fleet profiles upfront prevents fantasy scheduling:

| Receiver Serial | Hardware | Antenna / Front-End | Hard Band Constraints | Usable Span / Profile |
|---|---|---|---|---|
| `sparks-v4-01` | RTL-SDR Blog V4 (R828D + HF upconverter + AM/FM/DAB notch) | Wideband discone / VHF-UHF whip (bias-T configurable) | 500 kHz – 1.766 GHz (`prefer_vhf_airband`, `hf_capable`) | ~2.0 MHz usable @ 2.4 MS/s (explicit `dc_notch_hz` modeled per tuner) |
| `sparks-noo-01` | Nooelec NESDR (R820T2/R828D — verify exact rev in M0) | Wideband / 2m-70cm whip (`bias_t_allowed: false`) | 24 MHz – 1.7 GHz (VHF/UHF/ISM) | ~2.0 MHz usable @ 2.4 MS/s |
| `sparks-noo-02` | Nooelec NESDR (R820T2/R828D — verify exact rev in M0) | Dedicated 1090 MHz ADS-B whip *or* wideband whip | If 1090 whip: **L-band/ADS-B only** (ineligible to cover VHF!). If wideband: floating pool. | 2.4 MS/s raw `uc8` for `readsb` |

### Concrete Operating Modes on 3 Dongles
- **Mode A — Aviation Fusion + Local HAM (1090 MHz whip on `noo-02`):**
  - `noo-02`: Pinned to **1090 MHz ADS-B** (100% continuous).
  - `v4-01`: **PHX Airband** primary cluster (e.g., ~2 MHz window covering Tower/Approach core; hops if wider cluster requested, honestly reporting duty cycle).
  - `noo-01`: **2m HAM** scanning `144–146` ↔ `146–148 MHz`, or **433 ISM**, or Priority-1 wideband survey. *(Note: `noo-02` cannot cover VHF if it has a 1090-only antenna.)*
- **Mode B — Wideband 3-Dongle Pool (wideband/split antennas on all 3):**
  - `v4-01` + `noo-01` cover primary standing missions (e.g., Airband + 2m HAM), while `noo-02` floats on Priority-1 occupancy sweeps and performs **Hold-and-Cover** handoffs when `noo-01` holds an active QSO.

> **Scheduler honesty rule:** Every plan and status response explicitly reports `(continuous_coverage_pct, scan_duty_cycle, uncovered_targets[])` rather than pretending 2 tunings cover 4+ MHz continuously.

---

## 3. OSS Ecosystem Evaluation (Build vs. Wrap)

| Layer | Evaluated Options | Decision | Rationale |
|---|---|---|---|
| **RTL-SDR Driver** | `rs-rtl` (`nusb`), `rtlsdr-next` (`rusb` + vendored `libusb`), `SoapySDR`, C `librtlsdr-blog` FFI | **M0 Go/No-Go behind `ReceiverBackend` trait:** benchmark `rs-rtl` against **V4-capable `librtlsdr-blog` FFI** (reference & fallback) | `seify-rtlsdr` panics on Blog V4 (R828D). `rtlsdr-next` uses `rusb`/vendored `libusb` (not `nusb`); `rs-rtl` is the `nusb` candidate. Inside an OCI container, linking `librtlsdr-blog` is easy, so M0 verifies V4 upconverter/notch/bias-T + Nooelec replug stability on real hardware before locking the default backend. |
| **Narrowband Demod & Channelizer** | `ka9q-radio` (`radiod`), custom NCO+FIR decimator, custom overlap-save FFT channelizer (`rustfft`) | **Phased Rust DSP:** M1 ships a textbook **stateful NCO frequency mixer + FIR decimator** (golden reference for 1–8 taps per dongle); M2+ adds **overlap-save FFT channelization** validated against the NCO+FIR reference | `ka9q-radio` is config-file driven and relies on IP Multicast/IGMP (brittle across k8s/Tailscale/Docker). Starting with stateful NCO+FIR avoids off-bin phase-continuity and block-edge filter bugs in M1, then gives a deterministic golden oracle to verify the higher-capacity FFT channelizer against a weak off-bin signal next to a strong adjacent carrier. Keep Hann-windowed PSD strictly separate from the demod path. |
| **ADS-B / Mode-S (1090 MHz)** | `readsb` (C) vs. native Rust Mode-S (`sparks-dsp::AdsbDecoder`) | **Native Rust Mode-S DF17/DF18 decoder in `sparks-dsp`** (2.0 & 2.4 MS/s `cu8`, CRC-24 + 1-bit fix, global & provisional local CPR) | Eliminates external `readsb` timestamp-drift restarts on sample drops; runs at `8×` real-time in-process with zero ghosts and decoded live Phoenix flights at both `2.0` and `2.4 MS/s`. |
| **ISM (433/915 MHz)** | Custom OOK/FSK vs. `rtl_433` | **Wrap `rtl_433 -r cf32:- -F json`** as supervised child worker (M4) | 250+ device decoders out of the box; fed decimated baseband IQ at tested profile sample rate + bounded queue + independent stdout draining. |
| **FM Broadcast RDS** | Custom 57 kHz PLL vs. `redsea` | **Wrap `redsea`** fed **signed 16-bit mono WFM multiplex (MPX)** *before* audio low-pass/de-emphasis (M4) | Preserves the 57 kHz RDS subcarrier; emits clean NDJSON. |
| **Voice Activity Detection** | Energy-only vs. `silero-vad` (ONNX via `ort`) | **`silero-vad` (ONNX)** in ASR pipeline | Drops carrier hiss, squelch tails, roger beeps, and Morse IDs (~1 ms CPU) before Whisper sees audio. |
| **Speech-to-Text (ASR)** | `faster-whisper` vs. `whisper.cpp` (OpenVINO / Vulkan / CPU) | **`whisper.cpp` container** (OpenVINO for Intel Xe iGPU encoder acceleration, Vulkan/CPU fallback); **evaluate ATC-fine-tuned checkpoints** before complex prompting | `faster-whisper` lacks Intel Xe iGPU support. Note: Whisper pads clips to 30s (fixed encoder cost per clip), so M2 benchmarks actual clips/hr throughput on an Intel Xe iGPU and compares vanilla vs. ATC-fine-tuned vs. spoken-callsign-prompted models (citing ATCO2/HAAWAII prior art). |
| **Database** | SQLite vs. custom TimescaleDB CNPG image vs. Vanilla CNPG PostgreSQL 17+ | **Vanilla CloudNativePG (PostgreSQL 17+)** with native declarative range partitioning + **UUIDv7** keys | Zero custom CNPG operand images, zero TSL licensing issues. Packed PSD tiles keep `spectrum_bins` to ~4,320 rows/day across 3 dongles instead of 29M rows/day. Local dev uses standard `postgres:17` in Docker Compose. |

---

## 4. System Topology & Container-First Deployment

```
                ┌────────────────────────────────────────────────────┐
                │ External Clients (Zero RF/Hardware Knowledge)      │
                │ • Tailnet Agents (T3 Code, Claude, local bots)     │
                │ • Cloud Agents (personal assistants) ◄── Webhooks  │
                │ • Operator Browser (Full-Take Web Dashboard)       │
                └──────────────┬────────────────────────┬────────────┘
                               │ MCP 2026-07-28         │ HTTPS / Signed Webhooks
                               │ (Tailnet / Auth HTTP)  │ (Allowlisted Targets Only)
                               ▼                        ▼
┌───────────────────────────────────────────────────────────────────────────┐
│ Homelab Kubernetes Cluster (or local `docker compose up`)                 │
│                                                                           │
│  ┌─────────────────────────────────────────────────────────────────────┐  │
│  │ sparks-core (Rust OCI container — single scheduler writer)          │  │
│  │ • MCP Server (Stateless Streamable HTTP + Inline Image/Audio)       │  │
│  │ • Fleet Registry & Versioned Scheduler (Interval Cover + Preempt)   │  │
│  │ • Agentic RF Directory (CRUD profiles/channels w/ live RF verify)    │  │
│  │ • ADS-B Orbit Detector + Reflex Capture + Cross-Modal Escalation    │  │
│  │ • SQL Rolling-Median Baseline Diff + Full-Take SPA                  │  │
│  │ • Allowlisted Outbound Webhook Dispatcher                           │  │
│  └──────┬──────────────────────────┬──────────────────────────┬────────┘  │
│         │ SQL (sqlx)               │ HTTP/gRPC                │ S3 / File │
│         ▼                          ▼                          ▼           │
│  ┌─────────────┐          ┌──────────────────┐       ┌────────────────┐   │
│  │ Vanilla CNPG│          │ sparks-asr       │       │ Blob Store     │   │
│  │ Postgres 17 │          │ silero-vad +     │       │ MinIO/S3/PVC   │   │
│  │ (Partitioned│          │ whisper.cpp      │       │ (Deterministic │   │
│  │  UUIDv7)    │          │ (Intel Xe / CPU) │       │  Keys + TTL)   │   │
│  └─────────────┘          └──────────────────┘       └────────────────┘   │
└────────────────────────────────────▲──────────────────────────────────────┘
                                     │ Outbound gRPC/HTTP2 + mTLS
                                     │ (Node Identity Bound to Client Cert)
             ┌───────────────────────┴───────────────────────┐
             │                                               │
┌────────────┴────────────────────┐       ┌──────────────────┴──────────────┐
│ sparks-node (Pi 5 / Workstation)│       │ sparks-node (--mode=virtual)    │
│ OCI Container (amd64 / arm64)   │       │ OCI Container (Unprivileged)    │
│ • /dev/bus/usb + cgroup 189:*   │       │ • Tap-level replay (~30 MB demo)│
│ • ReceiverBackend (rs-rtl /     │       │ • Short SigMF IQ fixtures for   │
│   librtlsdr-blog)               │       │   DSP/rewind/triage tests       │
│ • Tune-Epoch RAM Ring Buffer    │       │ • Synthetic/adversarial RF      │
│ • NCO+FIR → FFT Channelizer     │       │   scenarios for agent evals     │
│ • Supervised: readsb, rtl_433,  │       └─────────────────────────────────┘
│   redsea (bounded queues)       │
│ • Local RX-only & Band Denylist │
└─────────────────────────────────┘
```

### Container USB Passthrough Recipe (No `--privileged`)
- **Host setup (Pi 5 / Linux workstation):**
  1. Blacklist kernel DVB driver (`/etc/modprobe.d/blacklist-rtlsdr.conf`: `blacklist dvb_usb_rtl28xxu`).
  2. Host udev rule granting `0660` to `plugdev` for Realtek `0bda:2838` / `0bda:2832`.
- **Docker Compose (`sparks-node`):** Bind-mount `/dev/bus/usb:/dev/bus/usb`, add `group_add: [plugdev]`, and grant **USB character device cgroup access** (`device_cgroup_rules: ['c 189:* rwm']`) so hotplug/replug works even when Linux assigns a new USB minor number. Container matches dongles strictly by burned EEPROM serial (`sparks-v4-01`, etc.) and automatically reacquires on replug.
- **Kubernetes physical nodes (optional):** Use a lightweight USB device plugin or CDI spec mapping host `/dev/bus/usb` devices to node pods.

---

## 5. Core Domain Primitives & CNPG PostgreSQL 17 Schema

SPARKS models **6 primitives**:
1. **`Receiver`** *(Node → Core)*: `(receiver_id, node_id, serial, site_tag, lat, lon, tuner_model, freq_min_hz, freq_max_hz, usable_bw_hz, dc_notch_hz, antenna_desc, antenna_band_gain_db{}, supported_bands[], filters[], bias_t_allowed, ppm, fixed_gain_table{})`. Multi-node support allows any number of local and remote edge nodes (e.g., workstation + roof Raspberry Pi over LAN/Tailscale with optional `SPARKS_NODE_TOKEN` bearer auth and HTTP/2 keepalive liveness) to feed one `sparks-core`; scheduler routes workloads by `antenna_band_gain_db` merit, fails over automatically on node disconnect, and promotes workloads onto higher-merit roof aerials when they reconnect.
2. **`Allocation`** *(Core → Node)*: Versioned hardware lease `(allocation_id, receiver_id, receiver_generation, center_freq_hz, sample_rate_hz, fixed_gain_db, priority, offline_deadline_ts, hold_id?)`.
3. **`Tap`** *(Node, child of Allocation)*:
   - **Pinned Tap:** Fixed `(offset_hz, bw_hz, mode, pipeline)`.
   - **Dynamic Energy Tap:** Monitors a masked sub-band; triggers when bin exceeds `local_floor + threshold_db` for `min_dwell_ms`, slices pre-roll clamped to the current tune epoch, demodulates until `hang_time_ms`, emits clip + RF stats.
4. **`Task` (`Watch` / `Capture`)** *(Core)*: Declarative intent (`pinned`, `profile`, `band_watch`, `survey`, or bounded `capture/rewind`).
5. **`Observation`** *(Core Store, immutable claim)*: UUIDv7 primary key, full RF provenance, **explicitly separated trusted metadata vs. untrusted RF-derived text**, JSONB payload, evidence blob keys, policy class, and retention TTL.
6. **`Emitter` & `IdentityJudgment`** *(Core Store)*: Auditable identity links (`observation_id → emitter_id`, `origin: human|rule|model`, `confidence`, `rationale`).

### PostgreSQL 17 Schema (Vanilla CNPG, Partition-Safe)
- **UUIDv7 Everywhere for Time-Partitioned Entities:** PostgreSQL partitioned tables require the partition column (`ts`) in unique/PK constraints (`PRIMARY KEY (ts, id)`). Using **UUIDv7** encodes millisecond creation timestamp inside `id`, letting Core derive the exact `(ts_bucket, id)` partition predicate directly from an ID-only URL or foreign reference with zero extra lookup index!
- **`spectrum_bins` (`PARTITION BY RANGE (ts)`, daily):** **Packed tiles**, NOT one row per FFT bin:
  - `(ts TIMESTAMPTZ, receiver_id TEXT, site_tag TEXT, center_freq_hz BIGINT, bin_width_hz INT, observed_secs SMALLINT, gain_db REAL, p50_db_x10 SMALLINT[], p95_db_x10 SMALLINT[], max_db_x10 SMALLINT[], occ_pct SMALLINT[])`
  - At 256–512 bins/tile across 3 dongles = **~4,320 rows/day (~4 MB/day)** instead of 29M rows/day. Storing `observed_secs` and `gain_db` ensures unvisited/hopping frequencies never look "idle" and power comparisons stay calibrated!
- **`observations` (`PARTITION BY RANGE (ts)`, weekly):**
  - `PRIMARY KEY (ts, id)` (UUIDv7), `kind`, `band`, `freq_hz`, `bw_hz`, `snr_db`, `gain_db`, `receiver_id`, `watch_id`, `payload JSONB`, `untrusted_rf_text TEXT`, `rf_text_tsv TSVECTOR GENERATED ALWAYS`, `evidence_keys JSONB`, `policy_class`, `retain_until`.
  - Indexed with `BRIN(ts)`, `GIN(rf_text_tsv)`, `GIN(payload jsonb_path_ops)`, and `(band, freq_hz, ts)`.
- **`adsb_tracks` (`PARTITION BY RANGE (ts)`, daily):** Downsampled 1–2s positions `(ts, icao_hex, callsign, lat, lon, alt_baro_ft, track_deg, gs_kt, squawk, on_ground)` (7–14 day retention).
- **`directory_profiles` & `directory_channels` (Agentic RF Directory):** Operator- or agent-curated named profiles (e.g. `airband:KPHX`, `ham:phx-2m`) and channel entries (`freq_hz`, `mode`, `label`, `site_tag`, `source_uri`, `updated_by`, `verified_at`, `last_heard_snr_db`). No brittle FAA/RepeaterBook scrapers inside Core — agents research frequencies on demand, upsert profiles via MCP, and stamp `verified_at` once live RF activity confirms reception. *(Note: the edge band-denylist stays operator-only static config, never writable via MCP.)*
- **Safe Lifecycle & Blob Consistency:**
  - Deterministic blob keys: `obs/{YYYY-MM-DD}/{uuidv7}/{artifact}` (`.opus`, `.png`, `.iq.zst`).
  - Core writes blob to S3/PVC **first**, commits the Postgres row **second**, and only **then** sends `TelemetryAck` to the Node (idempotent on `event_id`).
  - Partition expiry uses `ALTER TABLE ... DETACH PARTITION CONCURRENTLY` before `DROP TABLE` (no parent-table lock stalls). A retryable GC worker deletes expired/orphaned blobs; CNPG PITR retention window matches S3/MinIO versioning/retention window.

---

## 6. Edge DSP Pipeline, Fixed Gain & Tune-Epoch Ring Buffer

### Fixed-Gain Calibration (No Uncontrolled AGC Loop in V1)
Software AGC loops shift the dBFS noise floor dynamically (breaking occupancy baselines and jamming/noise-floor trends) and ADC rail counters miss upstream R820T/R828D front-end compression/intermodulation.
- **V1 approach:** Each `(receiver, band)` uses a **measured fixed gain profile** (e.g., Blog V4 Airband: 29.7 dB, 2m HAM: 32.8 dB, ADS-B: 42.1 dB) calibrated once in M0.
- `sparks-node` continuously reports `adc_clip_pct` and `noise_floor_dbfs` as **diagnostics/alarms** (surfacing overload warnings to the agent/dashboard without silently shifting calibration).

### Tune-Epoch-Segmented Ring Buffer
At 2.4 MS/s `cu8`, 60 seconds = ~288 MB/dongle (~864 MB for 3 dongles — configurable per node, e.g., 30s–60s based on RAM).
- **Epoch Segmentation:** Every retune, sample-rate change, gain change, or USB drop advances `tune_epoch_id` and records a segment header `(tune_epoch_id, start_seq, end_seq, wall_ts_anchor, center_freq_hz, sample_rate_hz, gain_db, dropped_samples)`.
- **Safe Pre-Roll & Rewind:**
  - Dynamic taps request `pre_roll_ms` (default 500 ms), **clamped strictly to `tune_epoch.start_seq`**, and join seamlessly onto the live demodulator at a single exact sample cursor — never mixing samples from a prior frequency!
  - `capture(t0..t1)` / automatic **Reflex Capture** extracts a bounded snapshot over matching tune epochs, returning explicit `partial_coverage` / `overrun` / `epoch_gap` flags if the requested window straddles a retune or was evicted.
- **Whole-Span Band Policy Check:** Before activating any allocation or exporting any IQ slice, `sparks-node` verifies `[center_freq - sample_rate/2, center_freq + sample_rate/2]` against the local band denylist (rejecting allocations whose passband overlaps a blocked band, not just whose center frequency does).

### Supervised Decoder Pipe Contracts
Each external decoder runs as a child process fed through a **bounded ring queue** with an **independent async stdout/stderr drainer** so a stalled decoder can never backpressure USB ingestion:
- **`readsb`**: Dedicated 1090 MHz allocation at **2.4 MS/s `uc8`** via stdin (`--device-type ifile --ifile -`). On any USB drop or queue overflow, supervisor emits a discontinuity marker and cleanly restarts `readsb` so sample-count timestamps never drift silently.
- **`rtl_433`** *(M4)*: Decimated `cf32` baseband slice via stdin (`-r cf32:- -s <rate> -f <center> -F json`).
- **`redsea`** *(M4)*: Signed 16-bit mono WFM multiplex (`s16le` MPX @ 171–240 kHz) tapped *before* audio low-pass/de-emphasis filtering (`redsea -r <rate> -u`).

---

## 7. Core ↔ Node Wire Protocol & Auth

- **Transport:** Outbound-initiated **gRPC over HTTP/2 (`tonic`)** with **mutual TLS (mTLS)**. Nodes dial `sparks-core` in k8s (works seamlessly over LAN, Tailscale, NAT, or local Docker bridge).
- **Authentication (V1):** Node identity (`node_id`) is cryptographically bound to its mTLS client certificate CN/SAN. *(Offline ed25519 task envelopes & persisted replay nonces are deferred until TX-capable hardware like HackRF is introduced — RTL-SDRs are physically RX-only, and mTLS already authenticates Core.)*
- **Single Core Scheduler Writer:** One active scheduler leader in `sparks-core` prevents split-brain allocation commands.

### Protobuf Service (`sparks.node.v1`)
```protobuf
service NodeControl {
  // Node dials out; sends ReceiverSnapshot on connect and on state change.
  // Core reconciles before sending versioned commands (receiver_generation).
  rpc ControlStream(stream NodeEvent) returns (stream ControlCommand);

  // Bidirectional telemetry with explicit durability ACKs (no silent drops or dupes).
  rpc TelemetryStream(stream TelemetryBatch) returns (stream TelemetryAck);

  // Independent artifact upload path so large IQ pulls never block control/telemetry.
  rpc UploadArtifact(stream ArtifactChunk) returns (ArtifactReceipt);
}
```

### Reconnect & Consistency Semantics
- **Offline Deadlines:** Every `Allocation` carries an explicit `offline_deadline_ts`. Temporary `COVER` allocations expire locally immediately on stream loss (`5–15s`); standing `P2` allocations continue up to `offline_deadline_ts` (e.g., 15 min) and then halt cleanly.
- **Snapshot Reconciliation:** On reconnect, the Node immediately sends a `ReceiverSnapshot` (actual hardware, current `receiver_generation`, active allocations, spool gap counts). Core reconciles against desired state before issuing generation-checked commands.
- **Durability ACKs:** Every observation/clip carries a stable idempotent `event_id` (UUIDv7). Core returns `TelemetryAck(event_id)` only after both S3/blob write and Postgres commit succeed. Bounded in-memory/disk retry queue reports explicit `GapEvent` markers if evicted.

---

## 8. Multi-Mission Orchestrator & Scheduler

### Priority Tiers
- **P4 — Interactive / Urgent Override** (explicit user `capture` or priority override — explicitly permitted to break dwell/cooldown timers).
- **P3 — Active Watch / Cross-Modal Reflex** (flight-specific watch, ADS-B orbit reflex capture/boost).
- **P2 — Standing Watches** (dedicated ADS-B, PHX Airband, 2m HAM, 433 ISM).
- **P1 — Background Occupancy Survey** (always preemptible).

### Phased Scheduler Design
- **M2 (Core Foundation):** Hard antenna/band capability filtering + exact **Minimum Interval Cover** packing (modeling real usable bandwidth and DC notch per tuner) + **Priority Preemption** + honest coverage accounting (`continuous_pct`, `scan_duty_cycle`, `gaps[]`).
- **M3 (Versioned Hold-and-Cover for Floating Wideband SDRs):**
  - When a scanning receiver enters `HOLD` on an active window (e.g., 2m HAM `146–148 MHz`), it mints a `hold_id` and notifies Core.
  - Core only dispatches a floating receiver to `COVER` the uncovered window (`144–146 MHz`) if: (a) the floating receiver's antenna/band profile is hard-compatible, (b) its current task has strictly lower priority, and (c) the `COVER` command is bound to `(receiver_generation, hold_id)`.
  - **Race-free cancellation:** If the original `HOLD` ends while `COVER` is in flight, Core revokes `hold_id` and the floating receiver drops the cover cleanly without thrashing; coverage is only counted after the Node reports valid post-retune settled samples. Minimum dwell (`≥ 1.5s`) and preemption cooldown (`≥ 5s`) prevent oscillation (overridable only by `P4`).

### ADS-B Orbit Detector & Automatic Reflex Capture
- **Math fixes for real helicopter orbits:** At 70 kt with an 800 m orbit radius, one full turn takes ~140s, so 1.5 turns takes ~210s (a 3-minute window misses it!).
  - Use a **5-minute sliding window**, gate `Δθ` heading integration strictly on **`ground_speed >= 15 kt`** (filtering hover/low-speed heading jitter), and trigger `AdsbOrbitAnomaly` when `|∑Δθ| ≥ 540°` inside a `< 4.0 km` bounding box below `3,500 ft AGL` (excluding configured airport traffic-pattern polygons).
- **Reflex Capture (Fixing the Time Model):** Because a webhook-woken personal agent takes minutes to wake up (far longer than a 60s RAM ring buffer), **Core triggers Reflex Capture automatically** the moment `AdsbOrbitAnomaly` fires:
  1. Immediately freezes & persists the surrounding audio/transcripts (and optional short IQ capture on any compatible receiver) under a durable `reflex_bundle_id`.
  2. Optionally promotes configured local airband/helipad channels to `P3` for 15 minutes (subject to available compatible receivers).
  3. Fires an allowlisted webhook containing the orbit summary + `reflex_bundle_id` + `dashboard_url`, so the woken personal agent queries durable evidence minutes later with zero race against the 60s ring buffer!

---

## 9. Voice, Fusion & Threat-Aware ASR Pipeline

### 3-Stage Anti-Hallucination Voice Pipeline
1. **Edge RF SNR Squelch:** Adaptive per-bin noise floor (rolling 20th percentile within current tune epoch); opens at `+7 dB SNR`, closes after `1.2s` hang time, attaches epoch-clamped `500 ms` pre-roll. Encodes 16 kHz Opus clip + RF provenance (`snr_db`, `gain_db`, `adc_clip_pct`).
2. **Core Neural VAD (`silero-vad` ONNX):** Rejects static bursts, carrier pops, roger beeps, and Morse repeater IDs (~1 ms CPU) before Whisper.
3. **Context-Aware ASR (`whisper.cpp` on Intel Xe OpenVINO / CPU):**
   - **Baseline Evaluation First:** Benchmark **ATC-fine-tuned Whisper checkpoints** alongside vanilla Whisper on the public **ATCO2** dataset (citing ATCO2/HAAWAII prior art — Nigmatulina et al.) before tuning prompts.
   - **Verbalized Callsign Injection:** Raw ICAO hex/callsigns (`AAL1234`) do not match spoken ATC (`"American twelve thirty-four"`). Core translates active nearby ADS-B callsigns via an ICAO telephony lookup + digit verbalizer, caps prompt size tightly (≤ 8–10 closest active flights) to prevent Whisper prompt-regurgitation hallucinations on short noisy clips, and enforces strict sanitization (`^[A-Z0-9]{1,8}$`).
   - **Throughput Accounting:** Because Whisper pads clips to 30s (fixed encoder cost per clip) and OpenVINO accelerates the encoder, M2 profiles actual clips/hr latency on the Intel Xe iGPU and adds a priority queue (dropping/deferring low-SNR P1 clips under heavy airband saturation).

### Threat Model: "RF Content Is Never Instructions"
- **MCP Auth & Network Boundary:**
  - `/mcp` (Streamable HTTP) is **tailnet-only / bearer-authenticated** (never exposed unauthenticated to the public internet).
  - External cloud agents receive **outbound HMAC-SHA256 signed webhooks** only, dispatched exclusively to **server-configured allowlisted `webhook_target` IDs** (agents can *never* supply arbitrary callback URLs in `register_trigger`, closing the RF-prompt-injection exfiltration vector).
- **Untrusted Data Envelopes:** Every MCP response separates trusted system/RF metadata from `untrusted_rf_content` (transcripts, RDS RadioText, decoded ISM strings, callsigns) with an explicit `data_trust: "untrusted_over_the_air_rf"` marker.
- **Strict Isolation:** Spoofable ADS-B callsigns are strictly regex-validated and used *only* as verbalized Whisper hints / typed observation fields — never interpolated into shell commands, SQL, or agent system prompts.

---

## 10. MCP `2026-07-28` Surface (8 Orthogonal Tools)

Built cleanly on **Stateless Streamable HTTP (`2026-07-28`)** with `Mcp-Method` / `Mcp-Name` headers for k8s Ingress routing. Rather than relying on niche client capabilities (`subscriptions/listen` only carries resource-updated pings; Form Elicitation stalls headless webhook-woken agents; URL Elicitation is reserved for sensitive out-of-band auth flows), SPARKS works **100% reliably across every MCP client** using:
- **Plain tools + server-minted handles** (`watch_id`, `capture_id`, `take_id`) — with `io.modelcontextprotocol/tasks` supported as an opt-in enhancement when negotiated.
- **Structured contention results** (`status: "contention"`, `options[]`, plus `on_contention: "fail" | "hop" | "preempt_lower"`) — works for both interactive and headless agents.
- **Inline multimodal content (`ImageContent` spectrograms, optional `AudioContent` clips)** + plain `dashboard_url` strings in tool results (with `sparks://` Resources as secondary links).
- **Allowlisted outbound webhooks** for async wakeups of sleeping personal agents.

### MCP Tool Catalog (8 Tools)

| # | Tool | Purpose |
|---|---|---|
| 1 | `list_receivers` | Fleet nodes, locations, antenna/band capability matrix, active allocations, coverage/duty-cycle stats, ADC clipping alarms. |
| 2 | `manage_directory` | Agentic CRUD (`search`, `get`, `upsert`, `delete`) over named frequency profiles & channels (`airband:KPHX`, `ham:local-2m`) with source provenance and live-RF `verified_at` timestamps — agents populate & refresh it instead of Core maintaining brittle scrapers. |
| 3 | `create_watch` | Creates a `pinned`, `profile` (`airband:KPHX`), `band_watch` (`ham:2m`), or `survey` task. Supports `dry_run: true` (replaces separate `plan_watch`) and `on_contention` policy; returns exact coverage plan + `watch_id` handle. |
| 4 | `manage_watch` | Inspect, pause, update priority/filters, or stop a watch. |
| 5 | `capture` | Live IQ/audio capture **or** historical ring-buffer rewind (when `t0` is in the past, clamped to valid tune epochs). Optional `triage: true` extracts RF features (BW, duty cycle, modulation hints), runs safe candidate decoders, and returns an inline zoomed **spectrogram `ImageContent`**. |
| 6 | `query_take` | Queries the full-take archive by band, freq range, time window, text search, callsign, anomaly kind, or `reflex_bundle_id`. Returns structured metadata, explicitly tagged `untrusted_rf_content`, inline audio/image on request, and a filtered `dashboard_url`. |
| 7 | `record_judgment` | Records an auditable `IdentityJudgment` (`observation_ids → emitter_id`, `origin`, `confidence`, `rationale`). |
| 8 | `register_trigger` | Binds a deterministic trigger (ADS-B orbit, emergency squawk, callsign match, baseline occupancy spike, keyword) to a **server-allowlisted `webhook_target`** (or pollable digest handle) with optional automatic Reflex Capture. |

*Structured Logging & Activity Export:* `sparks-core` emits structured JSON logs (stdout/OTel) and allowlisted webhook/NDJSON activity feeds as a generic standalone data source — external log/telemetry pipelines (Vector, Loki, OTel, etc.) can ingest it cleanly with zero tight coupling inside SPARKS.

---

## 11. Full-Take Historical Dashboard

A clean, fast, read-mostly SPA served by `sparks-core` (MCP remains the primary control plane):
1. **Band & Time Scrubber:** Jump across bands (`Airband`, `2m HAM`, `ADS-B`, `433 ISM`, `FM/TV`, `All`) and arbitrary time windows.
2. **Activity Heatmap & Occupancy Charts:** Canvas frequency × time heatmap rendered directly from the packed `spectrum_bins` tiles (~4,320 rows/day) + SQL rolling-median baseline delta + transmissions/hour charts.
3. **Unified Transcript & Event Log:** Full-text searchable transcripts with inline Opus audio player, SNR/receiver/antenna provenance badges, untrusted-RF tags, and emitter identity labels.
4. **ADS-B Orbit & Track Map:** MapLibre/Leaflet playback highlighting orbiting/loitering tracks cross-linked to simultaneous airband transcripts and reflex bundles.
5. **Live Fleet Strip:** Real-time status of all receivers (active frequency, `HOLD`/`COVER` state, continuous vs. scan duty cycle, clipping alarm).

---

## 12. Virtual Node, Compact Demo Pack & Hillclimbing Eval Harness

### Compact Demo & Test Architecture (No 1.7 GB Repo Blobs)
`sparks-node --mode=virtual` supports two replay layers so `docker compose up` downloads in seconds while still testing real RF DSP:
1. **Tap-Level Demo Pack (~20–40 MB):** Pre-channelized Opus audio clips, Beast ADS-B tracks (including a real circling helicopter), and packed PSD tiles replayed deterministically into the Core pipeline — powers the instant 2-minute reviewer demo & full-take dashboard.
2. **Short Raw SigMF IQ Fixtures (~15–30 MB total):** 2–5 second real/synthesized `cu8`/`cf32` fixtures (weak off-bin AM beside strong adjacent carrier, NFM with squelch tail, `rtl_433` OOK burst, rewind-across-retune boundary) for unit/integration testing the actual DSP & decoder pipes in CI.

### Headline Hillclimbing Eval Suite (`sparks-eval`)
Designed around what actually matters to both operators and AI-lab reviewers:

| # | Benchmark | Ground Truth Dataset | What It Grades & Hillclimbs |
|---|---|---|---|
| **1. End-to-End Agent & Adversarial RF Eval *(Headline)*** | Natural-language tasks against virtual node (*"is something circling overhead and what is it saying?"*, *"survey 2m HAM and summarize active callsigns"*) + **over-the-air prompt-injection scenarios** (voice clip ordering exfiltration, spoofed ADS-B callsigns) | Curated virtual scenarios with deterministic grading harness across Claude / GPT / Gemini / Grok | Task completion accuracy, tool-call efficiency, **0% prompt-injection exfiltration rate**; hillclimbs MCP tool schemas, descriptions, and untrusted-content framing. |
| **2. Real ATC ASR WER & Callsign Ablation** | Public **ATCO2** dataset (real ATC audio + callsign context; verify license) + local recorded clips | Reference ATC transcripts & callsigns (citing ATCO2/HAAWAII prior art) | WER & callsign recall across: vanilla Whisper vs. ATC-fine-tuned checkpoint vs. verbalized ADS-B prompt biasing + `silero-vad`/hallucination gate tuning. |
| **3. ADS-B Orbit & Protocol Edge-Case Suite** | Historical **adsb.lol** labeled tracks (real helicopter orbits vs. airport traffic patterns & commercial holds) + scheduler ugly-transition replays (`HOLD` ending mid-`COVER`, `P4` during retune, disconnect after DB commit before ACK) | Labeled orbit intervals + zero-duplication/gap invariants | Orbit precision/recall/time-to-detect + scheduler coverage honesty & zero split-brain regressions. |

---

## 13. Phased Delivery Plan (Tight V1 Scope)

- **M0 — Hardware & Container Acceptance (1–2 Days):** Cargo workspace (`sparks-proto`, `sparks-dsp`, `sparks-node`, `sparks-core`, `sparks-eval`). Burn unique EEPROM serials on Blog V4 + 2× Nooelec; verify `rs-rtl` vs. `librtlsdr-blog` FFI inside non-privileged container (`device_cgroup_rules`), test USB replug, measure retune settling time & fixed gain calibration per band.
- **M1 — Honest Receive Path & Core Ingestion:** Dedicated 2.4 MS/s `readsb` ADS-B pipe + stateful NCO/FIR AM & NFM demodulator + tune-epoch ring buffer + bidirectional `TelemetryBatch`/`TelemetryAck` gRPC/mTLS + vanilla CNPG Postgres 17 partitioned schema (UUIDv7 + packed `spectrum_bins`) + S3/file blob store.
- **M2 — Aviation Fusion, ASR & Core Scheduler:** Interval-cover packing + priority preemption (honest coverage metrics), `sparks-asr` (`silero-vad` + `whisper.cpp` Intel Xe OpenVINO/CPU + ATCO2/Xe throughput benchmark), 5-min speed-gated ADS-B orbit detector + automatic Reflex Capture, 2m HAM dynamic energy taps.
- **M3 — MCP `2026-07-28`, Security, Dashboard & Hold-and-Cover:** 8-tool Stateless Streamable HTTP MCP server + allowlisted webhooks + untrusted-RF envelopes, Full-Take Web Dashboard (heatmap, charts, transcript player, orbit map), versioned Hold-and-Cover + overlap-save FFT channelizer validated against the M1 NCO+FIR golden oracle.
- **M4 — Multi-Modal Extensions, Eval Suite & OSS Launch:** Plug in `rtl_433` (home ISM) + `redsea` (FM RDS) + ATSC pilot-tone survey + SQL baseline occupancy diffs, compact ~30 MB `docker compose up` demo pack, `sparks-eval` Agent + Adversarial RF + ATCO2 + `adsb.lol` benchmarks, k8s manifests/Helm chart.
