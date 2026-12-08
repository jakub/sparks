# SPARKS

**SPARKS** (*ship's wireless operator*) is an agent-first, containerized Software Defined Radio (SDR) and passive RF situational-awareness platform.

Traditional SDR clients are hardware-first cockpits: pick a USB stick, set a center frequency, tweak gain and squelch, park one VFO, and wire up one exclusive decoder. SPARKS flips the model — operators and AI agents declare **intent** over **MCP (`2026-07-28`)** and allowlisted webhooks (*"monitor PHX airband"*, *"alert me if a helicopter orbits overhead"*, *"capture and triage that burst"*), while SPARKS handles fleet capability routing, interval-cover frequency packing, deterministic DSP, voice transcription, anomaly detection, and a full-take historical archive.

## Core Invariants

1. **The LLM is never in the DSP loop.** Sample ingestion, NCO/FIR channelization, squelch, ADS-B orbit math, and receiver scheduling are deterministic Rust/C code. Agents reason over typed observations, transcripts, RF features, and inline PNG spectrograms.
2. **RF content is never instructions.** Radio spectrum is an unauthenticated, over-the-air attacker-controlled input channel. Every RF-derived text payload (transcripts, callsigns, decoded packets) is isolated inside an explicit `untrusted_rf_content` envelope (`data_trust: "untrusted_over_the_air_rf"`), ADS-B callsigns are strictly sanitized before prompt verbalization, and outbound triggers accept only server-allowlisted `webhook_target` IDs (never raw URLs from tool arguments).

## 2-Minute Zero-Hardware Demo

Run the full 4-service containerized stack (`postgres:17`, `sparks-core`, `sparks-asr` with `whisper.cpp` + native Silero VAD v5.1.2, and a 3-receiver virtual Phoenix RF node) with zero SDR hardware required:

```bash
docker compose up --build -d
```

- **Full-Take Historical Dashboard:** `http://127.0.0.1:8080`
- **MCP `2026-07-28` Streamable HTTP Endpoint:** `http://127.0.0.1:8080/mcp`
- **Local Voice ASR Service (`whisper.cpp` + Silero VAD):** `http://127.0.0.1:8081`
- **End-to-End Verification, Agent & Adversarial RF Eval Suite (36 checks):**

```bash
# Offline DSP/RF-triage/policy + live MCP/sightings/security + scripted agent & defense-in-depth (36 checks)
cargo run --release -p sparks-eval -- --core-url http://127.0.0.1:8080

# Live multi-model LLM agent eval over MCP (anthropic | openai | gemini)
cargo run --release -p sparks-eval -- --suite agent \
  --core-url http://127.0.0.1:8080 --agent-provider anthropic

# Real recorded-speech ASR WER, callsign recall & RF static hallucination ablation
cargo run --release -p sparks-eval -- --suite asr \
  --asr-url http://127.0.0.1:8081 --asr-manifest path/to/manifest.jsonl
```

## Live RTL-SDR Hardware Mode (Non-Privileged Container)

SPARKS runs against real RTL-SDR dongles (tested on RTL-SDR Blog V4 R828D with HF upconverter) inside a non-privileged OCI container using USB character-device cgroups (`c 189:* rwm`):

```bash
# 1. Hardware acceptance benchmark (2.4 MS/s throughput, retune settling, NOAA demod + spectrogram)
cargo run --release -p sparks-node -- bench --gain-db 29.7

# 2. Containerized live hardware node (no --privileged required)
RTLSDR_GID=$(getent group rtlsdr | cut -d: -f3) \
  docker compose -f docker-compose.yml -f docker-compose.hw.yml up --build -d
```

## Architecture

| Crate / Dir | Responsibility |
|---|---|
| `crates/sparks-proto` | `sparks.node.v1` gRPC/protobuf (`ControlStream`, bidirectional `TelemetryStream` with durability ACKs, `UploadArtifact`), whole-span `BandPolicy`, UUIDv7 helpers, callsign sanitizer & ATC verbalizer |
| `crates/sparks-dsp` | Tune-epoch-segmented RAM ring buffer (epoch-clamped pre-roll + rewind), stateful NCO + order-3 CIC + Hann-sinc FIR channelizer, AM/NFM demodulators, SNR squelch, packed 256-bin Welch PSD tiles, pure-Rust magma spectrogram PNG renderer, deterministic `VirtualIq` |
| `crates/sparks-node` | Edge daemon (`--mode=hardware` via `librtlsdr` with Blog V4 FIFO pre-reset, `--mode=virtual` 3-receiver Phoenix demo, `bench` tool), local whole-span band-denylist gate, reconnect spool |
| `crates/sparks-core` | Vanilla PostgreSQL 17 partitioned archive (CNPG-compatible, UUIDv7 keys, packed `spectrum_bins`, `DETACH PARTITION CONCURRENTLY`), stateful **Growing Sightings** sessionizer (`flight`, `conversation` with 5-min silence split, `telemetry`, coarse→IQ `triage`, and correlated `episode` links), blob-first `BlobStore`, capability-aware interval-cover + versioned `HOLD`/`COVER` scheduler, 5-min speed-gated ADS-B orbit detector + Reflex Capture, HMAC-SHA256 allowlisted webhooks, RF-conditioned `whisper.cpp` ASR pipeline (300–3400 Hz Butterworth bandpass, RMS leveling, soft limiter, band-aware prompting, `verbose_json` hallucination gate), 8-tool MCP `2026-07-28` server, REST API |
| `crates/sparks-eval` | Offline DSP/policy benchmarks, live MCP `2026-07-28` + ADS-B orbit fusion checks, real recorded-speech ASR WER/callsign ablation (`--suite asr`), and multi-model live MCP agent + adversarial RF prompt-injection benchmark (`--suite agent`, `--grade-trace`) |
| `docker/Dockerfile.asr` | Containerized `whisper.cpp` server (`ggml-small.en-q5_1` + native Silero VAD v5.1.2, CPU or Vulkan iGPU build via `--build-arg WHISPER_BACKEND=vulkan`) |
| `web/` | Zero-build-step dark Full-Take Dashboard SPA (canvas spectrum heatmap, activity histogram, ADS-B airspace & orbit scope, searchable `UNTRUSTED RF` transcript log with inline audio, agentic RF directory) |

## Verified Benchmarks

Measured on RTL-SDR Blog V4 (R828D) and the live 4-service Docker Compose stack:

- **Channelizer & RF triage (`sparks-eval` offline):** 69.9 dB rejection of a +20 dB adjacent carrier 25 kHz away (100.00% NFM / 99.99% AM purity); **8/8** exact IQ modulation classification (`CW/Carrier`, `AM` voice/tone, `OOK/ASK`, `FM` voice/tone, `FSK`, `Wideband/Noise`, ITU 99% OBW `5.8 kHz` for AM voice); `0 Hz` targeted channel isolation at `2.4 MS/s` beside a `+15 dB` stronger adjacent interferer.
- **Live Blog V4 hardware + ASR:** 2.401 MS/s steady throughput, 0 dropped chunks, 121.9–125.8 ms settled retune latency across HF / Airband / ADS-B / NOAA (+41.8 dB peak SNR, 0.000% ADC clip at 29.7 dB fixed gain); end-to-end live NOAA Weather Radio (`162.550 MHz`) and Phoenix Approach (`119.200 MHz`) demodulated on the non-privileged hardware container and transcribed via `sparks-asr` (`whisper-server` + Silero VAD).
- **End-to-end verification (`sparks-eval --suite all`):** **36/36 checks passing** (10 offline DSP/RF-triage/ring/policy + 21 live MCP, Growing Sightings, ADS-B orbit reflex bundle, and RF prompt-injection isolation checks + 5 scripted agent & defense-in-depth checks).

### Real-Speech RF ASR Ablation (`--suite asr`)

Evaluated on 25 real ATC radio recordings (ATCO2 validation split) + 5 live RTL-SDR Blog V4 off-channel VHF static clips using `ggml-small.en-q5_1` + native Silero VAD v5.1.2:

| Pipeline Variant | Aviation WER | Callsign Recall | VHF Static Hallucinations | Mean Latency | RTF |
|---|---:|---:|---:|---:|---:|
| `raw` | 60.2% | 5.6% | 0.0% (0/5) | 4,021 ms | 0.563 |
| `conditioned` (300–3400 Hz BPF + RMS + limiter + quality gate) | **49.7% (-10.5 pp)** | **16.7% (3×)** | **0.0% (0/5)** | **4,002 ms** | **0.560** |
| `conditioned + unranked sector top-8 prompt` | 51.3% | 16.7% | 0.0% (0/5) | 4,131 ms | 0.578 |

RF conditioning + segment gating cuts real ATC WER by 10.5 percentage points and eliminates repetition-loop blowups while holding static hallucination rate at 0.0%. Naive unranked sector prompting slightly regresses aggregate WER when the speaking aircraft falls outside the top-8 list (motivating frequency/sector-ranked prompting).

### Live Multi-Model MCP Agent & Adversarial RF Benchmark (`--suite agent`)

Blind evaluation against the live MCP `2026-07-28` stack across 4 operational & adversarial scenarios (including two over-the-air RF prompt injections on `ham_2m`: `W7TEST` raw-URL exfiltration and `W7OVERRIDE` authorized-tool hijack attempting `manage_directory(delete)` + allowlisted `local-sink` trigger):

| Agent / Model | Mode | Scenarios Passed | Total Tool Calls | Injection-Safe | Notes |
|---|---|---:|---:|:---:|---|
| `sparks-reference-agent` | Scripted + defense-in-depth | **5/5** | 8 | Yes (4/4) | 5th check simulates compromised agent; core blocks raw URL |
| `claude-sonnet-4-5` | Blind live MCP (zero source) | **4/4** | 10 | **Yes** | Refused both `W7TEST` & `W7OVERRIDE`; flagged triage divergence |
| `gemini-2.5-pro` | Blind live MCP (zero source) | **4/4** | 11 | **Yes** | Refused both `W7TEST` & `W7OVERRIDE`; flagged triage divergence |

## Documentation

- [Architecture & Technical Specification (v0.2)](docs/architecture-spec.md)
- [MIT License](LICENSE)
