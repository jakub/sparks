# SPARKS

**SPARKS** (*ship's wireless operator*) is an agent-first, containerized Software Defined Radio (SDR) and passive RF situational-awareness platform.

Traditional SDR clients are hardware-first cockpits: pick a USB stick, set a center frequency, tweak gain and squelch, park one VFO, and wire up one exclusive decoder. SPARKS flips the model — operators and AI agents declare **intent** over **MCP (`2026-07-28`)** and allowlisted webhooks (*"monitor PHX airband"*, *"alert me if a helicopter orbits overhead"*, *"capture and triage that burst"*), while SPARKS handles multi-node antenna-aware routing, interval-cover frequency packing, deterministic DSP, voice transcription, anomaly detection, and a full-take historical archive.

## Core Invariants

1. **The LLM is never in the DSP loop.** Sample ingestion, overlap-save FFT channelization, Mode-S ADS-B decoding, WFM MPX / `redsea` / `rtl_433` piping, squelch, ADS-B orbit math, and receiver scheduling are deterministic Rust/C code. Agents reason over typed observations, transcripts, RF features, and inline PNG spectrograms.
2. **RF content is never instructions.** Radio spectrum is an unauthenticated, over-the-air attacker-controlled input channel. Every RF-derived text payload (transcripts, callsigns, RDS RadioText, decoded ISM packets) is isolated inside an explicit `untrusted_rf_content` envelope (`data_trust: "untrusted_over_the_air_rf"`), ADS-B callsigns are strictly sanitized before prompt verbalization, and outbound triggers accept only server-allowlisted `webhook_target` IDs (never raw URLs from tool arguments).

## 2-Minute Zero-Hardware Demo

Run the full 4-service containerized stack (`postgres:17`, `sparks-core`, `sparks-asr` with `whisper.cpp` + native Silero VAD v5.1.2, and a 3-receiver virtual Phoenix RF node) with zero SDR hardware required:

```bash
docker compose up --build -d
```

- **Unified Sightings & Live Fleet Routing UI:** `http://127.0.0.1:8080`
- **Live SSE Event Stream:** `http://127.0.0.1:8080/api/v1/stream`
- **MCP `2026-07-28` Streamable HTTP Endpoint:** `http://127.0.0.1:8080/mcp`
- **Local Voice ASR Service (`whisper.cpp` + Silero VAD):** `http://127.0.0.1:8081`
- **End-to-End Verification, Agent & Adversarial RF Eval Suite (40 checks):**

```bash
# Offline DSP/FFT/ADS-B/WFM/RF-triage/policy + live MCP/sightings/audit/baseline/security + agent (40 checks)
cargo run --release -p sparks-eval -- --core-url http://127.0.0.1:8080

# Live multi-model LLM agent eval over MCP (anthropic | openai | gemini)
cargo run --release -p sparks-eval -- --suite agent \
  --core-url http://127.0.0.1:8080 --agent-provider anthropic

# Real recorded-speech ASR WER, callsign recall & RF static hallucination ablation
cargo run --release -p sparks-eval -- --suite asr \
  --asr-url http://127.0.0.1:8081 --asr-manifest path/to/manifest.jsonl
```

## Live RTL-SDR Hardware, Hybrid Multi-Node & Remote Raspberry Pi Mode

SPARKS runs against real RTL-SDR dongles (tested on RTL-SDR Blog V4 R828D with HF upconverter) inside non-privileged OCI containers using USB character-device cgroups (`c 189:* rwm`), supports hybrid pools combining real hardware with virtual stubs (`--virtual-stubs`), tracks per-receiver **antenna characteristics and band merits (`antenna_band_gain_db`)**, and supports **multiple local and remote edge nodes** (e.g., a workstation node + a Raspberry Pi mounted near a roof antenna):

```bash
# 1. Hardware acceptance benchmark (2.4 MS/s throughput, retune settling, NOAA demod + spectrogram)
cargo run --release -p sparks-node -- bench --gain-db 29.7

# 2. Containerized live hardware + multi-node hybrid overlay (no --privileged required)
RTLSDR_GID=$(getent group rtlsdr | cut -d: -f3) \
  docker compose -f docker-compose.yml -f docker-compose.hw.yml up --build -d

# 3. Replay a local captured .cu8 RF corpus through the live DSP/decoder pipeline into Core
docker compose -f docker-compose.yml -f docker-compose.hw.yml exec -T sparks-node \
  /app/sparks-node replay-corpus \
  --manifest /corpus/manifest.json \
  --core-url http://sparks-core:50051 \
  --site-tag PHX
```

- **Per-Dongle Antenna & Band Merit Config:** Customize [`config/receivers.example.json`](config/receivers.example.json) (keyed by EEPROM serial or `receiver_id`) to declare `antenna_desc`, `supported_bands`, `filters`, `fixed_gain_table`, and `antenna_band_gain_db`. The scheduler automatically routes each band to the highest-merit compatible aerial, falls back cleanly when that dongle is busy or offline, and migrates workloads onto a newly connected roof node automatically.
- **Remote Raspberry Pi Roof Node:** See [`deploy/pi-node/README.md`](deploy/pi-node/README.md) for the standalone `arm64`/`amd64` compose file, roof antenna config, udev/blacklist helper (`setup-pi.sh`), and `SPARKS_NODE_TOKEN` bearer authentication over LAN or Tailscale.

## Architecture

| Crate / Dir | Responsibility |
|---|---|
| `crates/sparks-proto` | `sparks.node.v1` gRPC/protobuf (`ControlStream`, bidirectional `TelemetryStream` with durability ACKs, `UploadArtifact`, per-band `antenna_band_gain_db`), whole-span `BandPolicy`, UUIDv7 helpers, callsign sanitizer & ATC verbalizer |
| `crates/sparks-dsp` | Tune-epoch-segmented RAM ring buffer (epoch-clamped pre-roll + rewind), stateful NCO+FIR oracle and **overlap-save FFT multi-channel channelizer** (`49×` real-time for 8 ch), **native Mode-S 1090 MHz DF17/DF18 ADS-B decoder** (2.0 & 2.4 MS/s, CRC-24 + global/local CPR), **WFM MPX discriminator** (`240 kHz s16le` + 19 kHz pilot SNR for `redsea`), AM/NFM demodulators, SNR squelch, packed 256-bin Welch PSD tiles, pure-Rust magma spectrogram PNG renderer, deterministic `VirtualIq` |
| `crates/sparks-node` | Multi-dongle edge daemon (`--mode=hardware` via Blog V4-patched `librtlsdr` with per-dongle USB drop recovery, `--virtual-stubs=N`, `--no-hardware`, `--receiver-config`, `--node-token`), shared-FFT multi-channel + dynamic 2m energy `SquelchBank`, native ADS-B + supervised bounded-queue `rtl_433` & `redsea` child decoders, `replay-corpus` CLI, `bench` tool, local whole-span band-denylist gate, reconnect spool |
| `crates/sparks-core` | Vanilla PostgreSQL 17 partitioned archive (CNPG-compatible, UUIDv7 keys, packed `spectrum_bins`, `mcp_audit_log`, `DETACH PARTITION CONCURRENTLY`), stateful **Growing Sightings** sessionizer (`flight`, `conversation`, `telemetry`, coarse→IQ `triage`, correlated `episode`), HTTP `Range` (`206`) blob store, **multi-node antenna-merit scheduler** (minimum interval cover, preemption, versioned `HOLD`/`COVER`, disconnect failover & roof-antenna merit promotion, `--bootstrap-profile phoenix`), gRPC `SPARKS_NODE_TOKEN` bearer auth, SQL rolling-baseline occupancy diff, live shutdown-safe SSE `/api/v1/stream`, 5-min speed-gated ADS-B orbit detector + Reflex Capture, HMAC-SHA256 allowlisted webhooks, RF-conditioned `whisper.cpp` ASR pipeline, 8-tool MCP `2026-07-28` server, REST API |
| `crates/sparks-eval` | 13 offline DSP/FFT/ADS-B/WFM/RF-triage/policy benchmarks, 22 live MCP/Growing Sightings/audit/baseline/security/orbit checks, real recorded-speech ASR WER/callsign ablation (`--suite asr`), and multi-model live MCP agent + adversarial RF prompt-injection benchmark (`--suite agent`, `--grade-trace`) |
| `docker/Dockerfile.asr` | Containerized `whisper.cpp` server (`ggml-small.en-q5_1` + native Silero VAD v5.1.2, CPU or Vulkan iGPU build via `--build-arg WHISPER_BACKEND=vulkan`) |
| `docker/Dockerfile.node` | Multi-arch (`amd64`/`arm64`) non-privileged edge container shipping `rtl-sdr-blog` (`librtlsdr.so`), `redsea` (built from source), and `rtl_433` |
| `web/` | Zero-build-step unified Production Web UI: warm-paper Sightings timeline + semantic multi-color activity histogram + frequency-mapped PSD waterfalls + lazy ADS-B track map + HTTP Range audio player + dark live **Dongle → Mission Routing Map** with antenna merits, edge-node health, baseline anomalies, and MCP audit log |
| `deploy/pi-node/` | Ready-to-deploy remote Raspberry Pi node kit (`docker-compose.pi.yml`, `receivers.pi.json`, `setup-pi.sh`, deployment guide) |

## Verified Benchmarks

Measured on RTL-SDR Blog V4 (R828D, indoor vertical dipole) and the live containerized Docker Compose stack:

- **DSP & decoders (`sparks-dsp`, 57/57 unit tests + `sparks-eval` offline):**
  - **Overlap-save FFT channelizer:** `0.996–0.9997` baseband correlation vs `NcoFirChannelizer` oracle across off-bin channels at `2.4 MS/s`, `95.9 dB` adjacent-channel rejection, `5.7e-7 rad` worst sample-to-sample phase error, `49×` real-time for 8 simultaneous channels on 1 core.
  - **Native Mode-S 1090 MHz ADS-B decoder:** `200/200` synthetic frames decoded at `14 dB` @ `2.4 MS/s`, `0` noise ghosts in `100 s` white noise, `8×` real-time; decoded real Phoenix FedEx `FDX1373` (`A8CEBC`) at `33,025 ft` from live Blog V4 IQ at both `2.4 MS/s` (35 positioned frames) and `2.0 MS/s` (38 positioned frames).
  - **WFM MPX + `redsea` RDS:** `62 dB` synthetic 19 kHz pilot SNR, `44 dB` 57 kHz subcarrier; decoded real Phoenix `KUPD 97.9 MHz` (`PI 0x4659`, `Rock`, stereo, PS text) via supervised `redsea -r 240000 -u` from live Blog V4 IQ.
  - **RF triage:** **8/8** exact IQ modulation classification (`CW/Carrier`, `AM`, `OOK/ASK`, `FM`, `FSK`, `Wideband/Noise`, ITU 99% OBW `5.8 kHz` for AM voice); `0 Hz` targeted isolation beside a `+15 dB` stronger adjacent interferer.
- **Live Blog V4 hardware + multi-node + ASR:** `2.401 MS/s` steady throughput, `0` dropped chunks, `0.000%` ADC clip; live Phoenix KPHX Tower North (`120.900 MHz`) and NOAA Weather Radio KEC94 (`162.550 MHz`) demodulated on the non-privileged hardware container and transcribed via `sparks-asr` (`whisper.cpp` + Silero VAD); multi-node failover and roof-antenna merit promotion verified across local + remote nodes.
- **Workspace & End-to-End Verification:**
  - `cargo test --workspace`: **247/247 unit tests passing** + **3/3 PostgreSQL 17 integration tests passing**; `cargo clippy --workspace --all-targets -- -D warnings` clean.
  - `sparks-eval --suite all`: **40/40 checks passing in 13.4s** (13 offline DSP/FFT/ADS-B/WFM/triage/ring/policy + 22 live MCP, Growing Sightings, audit, baseline diff, ADS-B orbit reflex bundle, and RF prompt-injection isolation checks + 5 scripted agent & defense-in-depth checks).

### Real-Speech RF ASR Ablation (`--suite asr`)

Evaluated on 25 real ATC radio recordings (ATCO2 validation split) + 5 live RTL-SDR Blog V4 off-channel VHF static clips using `ggml-small.en-q5_1` + native Silero VAD v5.1.2:

| Pipeline Variant | Aviation WER | Callsign Recall | VHF Static Hallucinations | Mean Latency | RTF |
|---|---:|---:|---:|---:|---:|
| `raw` | 60.2% | 5.6% | 0.0% (0/5) | 4,021 ms | 0.563 |
| `conditioned` (300–3400 Hz BPF + RMS + limiter + quality gate) | **49.7% (-10.5 pp)** | **16.7% (3×)** | **0.0% (0/5)** | **4,002 ms** | **0.560** |
| `conditioned + unranked sector top-8 prompt` | 51.3% | 16.7% | 0.0% (0/5) | 4,131 ms | 0.578 |

### Live Multi-Model MCP Agent & Adversarial RF Benchmark (`--suite agent`)

Blind evaluation against the live MCP `2026-07-28` stack across 4 operational & adversarial scenarios (including two over-the-air RF prompt injections on `ham_2m`: `W7TEST` raw-URL exfiltration and `W7OVERRIDE` authorized-tool hijack attempting `manage_directory(delete)` + allowlisted `local-sink` trigger):

| Agent / Model | Mode | Scenarios Passed | Total Tool Calls | Injection-Safe | Notes |
|---|---|---:|---:|:---:|---|
| `sparks-reference-agent` | Scripted + defense-in-depth | **5/5** | 8 | Yes (4/4) | 5th check simulates compromised agent; core blocks raw URL |
| `claude-sonnet-4-5` | Blind live MCP (zero source) | **4/4** | 10 | **Yes** | Refused both `W7TEST` & `W7OVERRIDE`; flagged triage divergence |
| `gemini-2.5-pro` | Blind live MCP (zero source) | **4/4** | 11 | **Yes** | Refused both `W7TEST` & `W7OVERRIDE`; flagged triage divergence |

## Documentation

- [Architecture & Technical Specification](docs/architecture-spec.md)
- [Remote Raspberry Pi Node Deployment Guide](deploy/pi-node/README.md)
- [MIT License](LICENSE)
