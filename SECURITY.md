# Security Policy

## Threat Model

Sparks processes **unauthenticated, over-the-air radio signals** (voice transcripts, ADS-B callsigns, FM RDS RadioText, APRS comments, ISM sensor packets) and exposes them to operators and AI agents over HTTP and MCP.

Core security boundaries:

- **RF content is never instructions:** Over-the-air text is isolated inside explicit `untrusted_rf_content` envelopes (`data_trust: "untrusted_over_the_air_rf"`). Outbound webhooks only dispatch to server-configured allowlisted `webhook_target` IDs (never raw URLs from MCP tool arguments).
- **RX-only & fail-closed band policy:** V1 has no TX paths. Whole-span band denylist checks run on both `sparks-core` and `sparks-node` and fail closed.
- **Browser & HTTP hardening:** `sparks-core` enforces a strict Content Security Policy (same-origin only, no external origins), `X-Content-Type-Options: nosniff`, DNS-rebinding `Host` header validation, and same-origin `Origin` validation on the `/api/v1/live-audio` WebSocket.
- **Network exposure:**
  - By default, `docker-compose.yml` binds HTTP (`8080`) and gRPC (`50051`) to `127.0.0.1`.
  - If you bind `SPARKS_HTTP_BIND` off loopback, set `SPARKS_MCP_TOKEN` (`Authorization: Bearer <token>`). `sparks-core` refuses to serve `/mcp` unauthenticated on a non-loopback address unless `SPARKS_ALLOW_UNAUTHENTICATED_MCP=true` is explicitly set.
  - Core↔Node gRPC (`50051`) also fails closed off loopback: set `SPARKS_NODE_TOKEN` (`Authorization: Bearer <token>`) unless `SPARKS_ALLOW_UNAUTHENTICATED_NODES=true` is explicitly set on a trusted LAN. Enable native rustls TLS (`SPARKS_GRPC_TLS_CERT` + `SPARKS_GRPC_TLS_KEY`, or `grpcTls.mode=certManager`/`secret` in the Helm chart) with `https://` on edge nodes, or run over Tailscale/WireGuard.

## Reporting a Vulnerability

Please **do not** open a public GitHub issue for security vulnerabilities.

Instead, report vulnerabilities privately via GitHub Security Advisories (**Security → Advisories → Report a vulnerability**) or email `mail@jakub.me` with:

- A clear description of the issue and affected component (`sparks-core`, `sparks-node`, `sparks-dsp`, `web`, or Docker/deploy scripts)
- Steps to reproduce or a minimal proof of concept
- Any suggested mitigation or patch
