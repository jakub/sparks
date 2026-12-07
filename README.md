# SPARKS

**SPARKS** (*ship's wireless operator*) is an agent-first, containerized SDR and passive RF situational-awareness platform.

Instead of manually babysitting USB dongles, center frequencies, and squelch knobs, operators and personal agents declare intent over **MCP (`2026-07-28`)** and allowlisted webhooks. SPARKS handles multi-receiver capability routing, frequency packing, demodulation, voice transcription, airspace/spectrum anomaly detection, and a full-take historical archive.

## Core Invariants

1. **The LLM is never in the DSP loop.** All RF ingestion, demodulation, squelch, neural VAD, ADS-B orbit math, and scheduling are deterministic code.
2. **RF content is never instructions.** Over-the-air radio is an untrusted attacker-controlled input channel; SPARKS enforces strict server-side trust boundaries around decoded text and outbound triggers.

## Documentation

- [Architecture & Technical Specification (v0.2)](docs/architecture-spec.md)
