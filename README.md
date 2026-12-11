# Sparks

**Sparks** (*ship's wireless operator*) is an agent-first, containerized Software Defined Radio (SDR) and passive RF situational-awareness platform.

Traditional SDR clients are hardware-first cockpits: pick a USB stick, set a center frequency, tweak gain and squelch, park one VFO, and wire up one exclusive decoder. Sparks flips the model — operators and AI agents declare **intent** over **MCP** (Streamable HTTP) and allowlisted webhooks (*"monitor local airband"*, *"alert me if an aircraft orbits overhead"*, *"capture and triage that burst"*), while Sparks handles receiver self-calibration, multi-node antenna-merit routing, interval-cover packing, deterministic DSP, voice transcription, anomaly detection, and a full-take PostgreSQL 17 archive.

## Core Invariants

1. **The LLM is never in the DSP loop.** Sample ingestion, DC-blocked OS-CFAR detection, overlap-save FFT channelization, Mode-S ADS-B decoding, WFM MPX / `redsea` / `rtl_433` / `direwolf` / `dsd-fme` / `ft8_lib` / `wsprd` piping, squelch, ADS-B orbit math, and receiver scheduling are deterministic Rust/C code. Agents reason over typed observations, transcripts, RF features, SigMF snippets, and inline PNG spectrograms.
2. **RF content is never instructions.** Radio spectrum is an unauthenticated, over-the-air attacker-controlled input channel. Every RF-derived text payload (transcripts, callsigns, RDS RadioText, APRS comments, decoded ISM packets) is isolated inside an explicit `untrusted_rf_content` envelope (`data_trust: "untrusted_over_the_air_rf"`), ADS-B callsigns are strictly sanitized before prompt verbalization, and outbound triggers accept only server-allowlisted `webhook_target` IDs (never raw URLs from tool arguments).
3. **RX-only by construction & fail-closed band policy.** V1 has no TX paths. Whole-span band denylist checks (`[center - sample_rate/2, center + sample_rate/2]`) run locally on both `sparks-core` and `sparks-node` and fail closed.

## Highlights

- **Zero-config, self-surveying receivers:** On attach (including USB hot-plug and same-serial multi-dongle disambiguation by USB path), each dongle runs a 3-step gain-ladder survey across bands, measures crystal error (PPM) against NOAA or FM 19 kHz pilot references, adjusts gain automatically from per-epoch ADC headroom, and feeds a Bayesian per-frequency `MeritStore` (`mean ± uncertainty`). Unconfigured hardware nodes infer their site coordinates automatically via ADS-B global CPR fixes.
- **Multi-node, antenna-merit scheduling:** Combines exact minimum interval cover, multi-watch sharing inside one tuned span, priority preemption, versioned `HOLD`/`COVER`, free-time activity-weighted wideband sweeps, rule-triggered cueing, and automatic failover/promotion across local and remote Raspberry Pi nodes.
- **Honest detection & emissions ledger:** DC-blocked OS-CFAR Welch PSD + 30 ms burst detector catches short sensor pulses without reporting DC spikes or steady birdies as bursts, runs an automatic trial-decode cascade (`rtl_433`, `redsea`, `direwolf`, `dsd-fme`, `ft8_lib`, `wsprd`, native ADS-B), clusters recurring unknown emitters, and captures SigMF v1.2.0 IQ snippets for triage.
- **Unified Web Observatory:** Zero-build-step SPA with Growing Sightings timeline, offline MapLibre/PMTiles tactical map (ADS-B tracks, APRS paths, HF propagation arcs), Spectrum waterfalls & frequency ruler, Stations/Directory (CHIRP/RepeaterBook import, offline FCC ULS lookup, RFI spur hunter, birdie masks), passive **Listen Live** WebSocket audio, and live Missions & Fleet routing map.

## 2-Minute Zero-Hardware Demo

Run the full 4-service containerized stack (`postgres:17`, `sparks-core`, `sparks-asr` with `whisper.cpp` + native Silero VAD v5.1.2, and a 3-receiver virtual Phoenix RF node) with zero SDR hardware required:

```bash
docker compose up --build -d
```

> **Tip:** `docker-compose.yml` defaults `SPARKS_BOOTSTRAP_PROFILE=none`. To also pre-seed the Phoenix demo directory profiles and standing watches on startup, run `SPARKS_BOOTSTRAP_PROFILE=phoenix docker compose up --build -d`.

- **Web Observatory UI:** `http://127.0.0.1:8080`
- **Live SSE Event Stream:** `http://127.0.0.1:8080/api/v1/stream`
- **MCP Streamable HTTP Endpoint:** `http://127.0.0.1:8080/mcp` (negotiates `2026-07-28`, `2025-11-25`, `2025-06-18`, `2025-03-26`)
- **Local Voice ASR Service (`whisper.cpp` + Silero VAD):** `http://127.0.0.1:8081`

### Verification & Eval Suite (`sparks-eval`)

```bash
# Offline DSP/FFT/ADS-B/WFM/RF-triage/policy + live MCP/sightings/audit/baseline/security + scripted agent
cargo run --release -p sparks-eval -- --core-url http://127.0.0.1:8080

# Offline DSP & policy suite only (no Docker stack needed)
cargo run --release -p sparks-eval -- --suite offline

# Live LLM agent & adversarial RF prompt-injection eval over MCP (anthropic | openai | gemini)
cargo run --release -p sparks-eval -- --suite agent \
  --core-url http://127.0.0.1:8080 --agent-provider anthropic

# Real recorded-speech ASR WER, callsign recall & RF static hallucination ablation
cargo run --release -p sparks-eval -- --suite asr \
  --asr-url http://127.0.0.1:8081 --asr-manifest path/to/manifest.jsonl
```

## Live RTL-SDR Hardware, Hybrid Multi-Node & Remote Raspberry Pi Mode

Sparks runs against real RTL-SDR dongles (including RTL-SDR Blog V4 R828D with built-in HF upconverter) inside non-privileged OCI containers using USB character-device cgroups (`c 189:* rwm`), supports hybrid pools combining physical hardware with virtual stubs (`SPARKS_LOCAL_STUBS`), and supports multiple local and remote edge nodes:

```bash
# 1. One-time Linux host udev/blacklist setup (same helper works on workstation or Pi)
sudo ./deploy/pi-node/setup-pi.sh

# 2. Optional native hardware acceptance benchmark (2.4 MS/s throughput, retune settling, demod + spectrogram)
cargo run --release -p sparks-node -- bench --gain-db 29.7

# 3. Containerized live hardware overlay (no --privileged required)
RTLSDR_GID=$(getent group rtlsdr | cut -d: -f3) \
  docker compose -f docker-compose.yml -f docker-compose.hw.yml up --build -d
```

- **Optional Receiver Priors & Overrides:** Copy [`config/receivers.example.json`](config/receivers.example.json) (keyed by EEPROM serial, USB path, or `default`) if you want to pin antenna descriptions, SAW filter exclusions, or fixed gain/merit priors. Receivers self-survey on attach even without custom config; `bias_t_enabled` is never enabled automatically and stays strictly opt-in.
- **Remote Raspberry Pi Roof Node:** See [`deploy/pi-node/README.md`](deploy/pi-node/README.md) for the standalone `arm64`/`amd64` compose file, roof antenna template, `setup-pi.sh`, and `SPARKS_NODE_TOKEN` bearer authentication over Tailscale, trusted LAN, or TLS-terminated gRPC (`https://` + optional `SPARKS_CA_CERT`).
- **Offline Replay of Captured `.cu8` Corpora:** Mount a local directory containing a replay manifest and run `replay-corpus`:
  ```bash
  docker compose -f docker-compose.yml -f docker-compose.hw.yml run --rm \
    -v ./path/to/corpus:/corpus:ro sparks-node \
    replay-corpus --manifest /corpus/manifest.json --core-url http://sparks-core:50051
  ```
- **Bare-Metal Rust Builds:** Building `sparks-node` outside Docker requires Rust `1.88+`, `protobuf-compiler`, `librtlsdr-dev`, `libusb-1.0-0-dev`, and `pkg-config`. Note that `crates/sparks-node/src/rtlsdr.rs` reads `libusb_device_handle` directly from `struct rtlsdr_dev` for timeout-bounded bulk reads, matching osmocom `librtlsdr` and the pinned `rtl-sdr-blog` commit in `docker/Dockerfile.node`.

## Kubernetes & Published Packages

Tagged SemVer releases (`vX.Y.Z`) publish multi-arch (`linux/amd64`, `linux/arm64`) OCI images and a validated Helm chart to GHCR:

- **Images:** `ghcr.io/jakub/sparks-core`, `ghcr.io/jakub/sparks-asr`, `ghcr.io/jakub/sparks-node`
- **Helm Chart:** `oci://ghcr.io/jakub/charts/sparks` (see [`chart/sparks/README.md`](chart/sparks/README.md))

```bash
helm upgrade --install sparks oci://ghcr.io/jakub/charts/sparks \
  --version 0.1.4 \
  --namespace sparks --create-namespace \
  --set database.existingSecret=sparks-db-app \
  --set auth.existingSecret=sparks-auth
```

Physical RTL-SDR edge nodes stay outside the cluster and dial outbound into `grpcService` (`50051`) with native hot-reloading rustls TLS (`grpcTls.mode=certManager` or `secret`) or over Tailscale/WireGuard.

## Optional Offline Datasets

- **Offline Regional Vector Map (PMTiles + Glyphs):** Provision a local basemap extract into `./data/maps` (mounted read-only by `sparks-core`, zero external map requests at runtime):
  ```bash
  BBOX="-113.2,32.5,-111.0,34.4" MAXZOOM=14 ./scripts/fetch-map-extract.sh
  ```
- **Offline FCC ULS Amateur License Database:** Populate `fcc_licenses` in PostgreSQL for offline callsign lookup and identity enrichment:
  ```bash
  ./scripts/fetch-fcc-uls.sh
  ```

## Security & Network Exposure

Copy [`.env.example`](.env.example) to `.env` before customizing passwords, tokens, or network bindings:

- **Loopback by default:** `docker-compose.yml` binds HTTP (`8080`), ASR (`8081`), and gRPC (`50051`) to `127.0.0.1`.
- **Fail-closed MCP & node auth:** If you bind `SPARKS_HTTP_BIND` or `SPARKS_GRPC_BIND` off loopback (or run in Kubernetes), `sparks-core` refuses to start unless `SPARKS_MCP_TOKEN` and `SPARKS_NODE_TOKEN` are set (or `SPARKS_ALLOW_UNAUTHENTICATED_MCP=true` / `SPARKS_ALLOW_UNAUTHENTICATED_NODES=true` are explicitly opted in for a trusted private network).
- **Encrypted transport for remote nodes:** Enable native hot-reloading rustls TLS on `:50051` (`SPARKS_GRPC_TLS_CERT` + `SPARKS_GRPC_TLS_KEY`, or `grpcTls.mode=certManager`/`secret` in Helm) and point edge nodes at `https://<grpc-host>:50051`, or run plaintext gRPC exclusively inside Tailscale/WireGuard.

See [`SECURITY.md`](SECURITY.md) for the full threat model and vulnerability reporting instructions.

## MCP Surface (22 Tools)

`POST /mcp` serves a stateless Streamable HTTP MCP endpoint with structured JSON outputs, inline `ImageContent` spectrograms, `sparks://` resources, prompt templates, and full audit logging (`mcp_audit_log`):

| Domain | Tools |
|---|---|
| **Fleet & Coverage** | `list_receivers`, `receiver_coverage` |
| **Watches & Captures** | `create_watch`, `manage_watch`, `list_watches`, `capture`, `get_capture` |
| **Archive & Analysis** | `query_take`, `query_aircraft`, `spectrum_activity`, `render_spectrogram` |
| **Directory & Identity** | `manage_directory`, `search_directory`, `record_judgment`, `search_identity`, `manage_emitter`, `lookup_fcc_callsign` |
| **Triggers & Webhooks** | `register_trigger`, `list_triggers`, `manage_trigger` |
| **RFI & Calibration** | `detect_rfi_spurs`, `manage_birdies` |

## Architecture

| Crate / Dir | Responsibility |
|---|---|
| `crates/sparks-proto` | `sparks.node.v1` gRPC/protobuf (`ControlStream`, bidirectional `TelemetryStream` with durability ACKs, `UploadArtifact`), ITU-region `BandPlan` (0.5–1766 MHz), whole-span `BandPolicy`, UUIDv7 helpers, callsign sanitizer & ATC verbalizer |
| `crates/sparks-dsp` | Tune-epoch-segmented RAM ring buffer (epoch-clamped pre-roll + rewind), DC-blocked OS-CFAR Welch PSD + 30 ms burst detector, gain-ladder/PPM survey DSP, stateful NCO+FIR oracle, **overlap-save FFT channelizer** & rational resampler, **native Mode-S 1090 MHz DF17/DF18 ADS-B decoder** (2.0 & 2.4 MS/s, CRC-24 + global/local CPR), WFM MPX discriminator, unified AM/NFM/USB/LSB/CW squelch & demodulators, 50-tone Goertzel CTCSS, pure-Rust magma spectrogram renderer, deterministic `VirtualIq` |
| `crates/sparks-node` | Multi-dongle edge daemon (`--mode=hardware` via Blog V4-patched `librtlsdr` with hot-plug, sample-progress watchdog & USB recovery, `--mode=virtual`, `--virtual-stubs=N`, `--receiver-config`, `--node-token`), first-attach self-survey & online auto-gain, node-local sweep loop, unified `DecoderContract` registry (native ADS-B, `rtl_433`, `redsea`, `direwolf`, `dsd-fme`, `ft8_lib`, `wsprd`), passive Listen Live stream, `replay-corpus` & `bench` CLIs, local band-denylist gate, reconnect spool |
| `crates/sparks-core` | Partitioned PostgreSQL 17 archive (UUIDv7 keys, packed `spectrum_bins`, `emissions`, `merit_estimates`, `fcc_licenses`, `mcp_audit_log`, `DETACH PARTITION CONCURRENTLY`), Growing Sightings sessionizer, emissions/unknowns clustering & SigMF snippet requests, HTTP `Range` (`206`) blob store, **multi-node Bayesian-merit scheduler** (interval cover, shared windows, preemption, `HOLD`/`COVER`, free-time sweeps, cueing), gRPC `SPARKS_NODE_TOKEN` auth, rolling-baseline occupancy diff, live SSE `/api/v1/stream`, passive Listen Live WebSocket proxy, 5-min ADS-B orbit detector + Reflex Capture, HMAC-SHA256 allowlisted webhooks, RF-conditioned `whisper.cpp` ASR pipeline, 22-tool MCP server, REST API |
| `crates/sparks-eval` | Offline DSP/FFT/ADS-B/WFM/triage/policy checks, labelled corpus suite (`--suite corpus`), live MCP/sightings/audit/baseline/security/orbit suite (`--suite live`), real recorded-speech ASR WER/callsign ablation (`--suite asr`), and scripted + live LLM MCP agent & adversarial RF prompt-injection benchmark (`--suite agent`) |
| `docker/` | Multi-arch (`amd64`/`arm64`) non-privileged `Dockerfile.core`, `Dockerfile.node` (shipping `rtl-sdr-blog`, `redsea`, `rtl_433`, `direwolf`, `dsd-fme`/`mbelib`, `ft8_lib`, `wsprd`), and `Dockerfile.asr` (`whisper.cpp` CPU or Vulkan via `--build-arg WHISPER_BACKEND=vulkan` + Silero VAD v5.1.2 with SHA-256 verification) |
| `web/` | Zero-build-step SPA: Sightings timeline & histogram, offline MapLibre/PMTiles map (`web/vendor/`), Spectrum waterfalls & frequency ruler, Stations/Directory/RFI/FCC explorer, Listen Live audio monitor, and Missions & Fleet routing map |
| `scripts/` | Offline provisioning helpers for regional Protomaps PMTiles basemaps (`fetch-map-extract.sh`) and FCC ULS amateur licenses (`fetch-fcc-uls.sh`) |
| `chart/sparks/` | Helm chart deploying single-writer `sparks-core` + optional `sparks-asr` onto Kubernetes with external PostgreSQL 17, Gateway API (`HTTPRoute`/`GRPCRoute`) and `Ingress` support |
| `deploy/pi-node/` | Ready-to-deploy remote Raspberry Pi edge node kit (`docker-compose.pi.yml`, `receivers.pi.json`, `setup-pi.sh`, deployment guide) |

## Verified Tests & Benchmarks

- **Workspace Test Suite:**
  - `cargo test --workspace`: **801 unit tests passing** across all 5 crates (`sparks-core`: 338, `sparks-node`: 264 + 1 optional `ft8_lib` test, `sparks-dsp`: 144, `sparks-eval`: 50, `sparks-proto`: 5) plus **62 PostgreSQL 17 integration tests** (`pg_integration`: 47, `capability_pg`: 15) when `SPARKS_TEST_DATABASE_URL` is set.
  - `cargo clippy --workspace --all-targets -- -D warnings` and `cargo fmt --all -- --check`: clean.
- **DSP & Hardware Highlights** (measured on RTL-SDR Blog V4 R828D and the containerized Docker Compose stack):
  - **Overlap-save FFT channelizer:** `0.996–0.9997` baseband correlation vs. `NcoFirChannelizer` oracle across off-bin channels at `2.4 MS/s`, `95.9 dB` adjacent-channel rejection, `5.7e-7 rad` worst phase error, `49×` real-time for 8 simultaneous channels on 1 core.
  - **Native Mode-S 1090 MHz ADS-B decoder:** `200/200` synthetic frames decoded at `14 dB` @ `2.4 MS/s`, `0` noise ghosts in `100 s` white noise, `8×` real-time; verified against live `2.0` and `2.4 MS/s` Blog V4 IQ captures.
  - **WFM MPX + `redsea` RDS:** `62 dB` synthetic 19 kHz pilot SNR, `44 dB` 57 kHz subcarrier; verified decoding live FM broadcast RDS over `redsea -r 240000 -u`.
  - **Live Blog V4 hardware:** `2.401 MS/s` steady throughput, `0` dropped chunks, `0.000%` ADC clip; live airband and NOAA Weather Radio demodulated in the non-privileged hardware container and transcribed via `sparks-asr`.

### Real-Speech RF ASR Ablation (`--suite asr`)

Evaluated on 25 real ATC radio recordings (ATCO2 validation split) + 5 live RTL-SDR Blog V4 off-channel VHF static clips using `ggml-small.en-q5_1` + native Silero VAD v5.1.2:

| Pipeline Variant | Aviation WER | Callsign Recall | VHF Static Hallucinations | Mean Latency | RTF |
|---|---:|---:|---:|---:|---:|
| `raw` | 60.2% | 5.6% | 0.0% (0/5) | 4,021 ms | 0.563 |
| `conditioned` (300–3400 Hz BPF + RMS + limiter + quality gate) | **49.7% (-10.5 pp)** | **16.7% (3×)** | **0.0% (0/5)** | **4,002 ms** | **0.560** |
| `conditioned + unranked sector top-8 prompt` | 51.3% | 16.7% | 0.0% (0/5) | 4,131 ms | 0.578 |

## Third-Party Decoders, Licensing & Legal Compliance

- **Sparks source code:** Licensed under the [MIT License](LICENSE). Vendored browser libraries in `web/vendor/` (`maplibre-gl`, `pmtiles`) are BSD-3-Clause (see [`web/vendor/VERSIONS.txt`](web/vendor/VERSIONS.txt)).
- **Containerized native dependencies:** [`docker/Dockerfile.node`](docker/Dockerfile.node) builds and installs third-party radio tools under their respective open-source licenses — including GPLv2/GPLv3 software (`rtl-sdr-blog` / `librtlsdr`, `rtl_433`, `direwolf`, `wsprd`, `dsd-fme`) as well as MIT/ISC projects (`redsea`, `ft8_lib`, `mbelib`). Note that `sparks-node` dynamically links `librtlsdr` (GPLv2), and upstream `mbelib` carries vocoder patent notices; if you redistribute compiled binaries or prebuilt container images, you are responsible for complying with those upstream licenses and patent considerations.
- **Radio reception laws:** Sparks is strictly receive-only and blocks US ECPA cellular (`824–849 MHz`, `869–894 MHz`) and paging (`929–932 MHz`) allocations by default in [`BandPolicy`](crates/sparks-proto/src/lib.rs). Radio reception, decoding, and recording regulations vary by country and jurisdiction — operators are solely responsible for ensuring compliance with applicable local laws.

## Documentation

- [Kubernetes Helm Chart Guide](chart/sparks/README.md)
- [Remote Raspberry Pi Node Deployment Guide](deploy/pi-node/README.md)
- [Milestone 5 Design Notes — Self-Surveying Receivers & Honest Detection](docs/milestone-5.md)
- [Milestone 6 Design Notes — Closed-Loop Calibration & Emissions](docs/milestone-6.md)
- [Security Policy](SECURITY.md)
- [Contributing](CONTRIBUTING.md)
- [MIT License](LICENSE)
