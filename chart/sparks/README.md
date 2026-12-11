# Sparks Helm Chart

Deploys the **Sparks** core stack (`sparks-core` + optional `sparks-asr`) onto Kubernetes, connecting to an external PostgreSQL 17 database (such as CloudNativePG).

Physical RTL-SDR edge nodes (`sparks-node`) stay outside the cluster on your workstation or Raspberry Pi and dial outbound into `grpcService` (port `50051`).

## Prerequisites

- Kubernetes 1.28+ with a default StorageClass (or explicit `persistence.storageClass`)
- External PostgreSQL 17 database and a Secret holding its connection URI (for CloudNativePG, `<cluster>-app` with key `uri`)
- Auth Secret holding `SPARKS_MCP_TOKEN` and `SPARKS_NODE_TOKEN` (unless explicitly opting into `auth.allowUnauthenticatedMcp=true` / `auth.allowUnauthenticatedNodes=true` on a trusted private network)

## Install from OCI Registry

```bash
helm upgrade --install sparks oci://ghcr.io/jakub/charts/sparks \
  --version 0.1.3 \
  --namespace sparks --create-namespace \
  --set database.existingSecret=sparks-db-app \
  --set auth.existingSecret=sparks-auth \
  --set httpRoute.enabled=true \
  --set httpRoute.parentRef.name=traefik-gateway \
  --set httpRoute.parentRef.namespace=traefik \
  --set httpRoute.hostnames[0]=sparks.example.com
```

## Key Design Constraints

- **Single writer (`replicas: 1`):** `sparks-core` runs as a single-replica `StatefulSet` because it holds live gRPC node streams, scheduler leases, in-memory tracking state, and `/data/blobs` (RWO PVC).
- **Rootless & read-only rootfs:** Both `sparks-core` and `sparks-asr` run as `10001:10001` with `readOnlyRootFilesystem: true`, `allowPrivilegeEscalation: false`, and `capabilities.drop: [ALL]`.
- **Probes & annotations:** `sparks-core` exposes `GET /livez` and `GET /readyz` (`core.probes.*`), and `sparks-asr` exposes `GET /health` (`asr.probes.*`). Workload metadata annotations can be set via `core.annotations` and `asr.annotations` (e.g. `reloader.stakater.com/auto: "true"`).
- **Retention & blob pruning:** `config.retainBlobDays` (default `30`) prunes on-disk audio/spectrogram/IQ blobs independently of `config.retainObservationDays` (`365`), keeping Postgres observation rows, transcripts, sightings, and held evidence (`evidence_hold` / `retain_until`) intact.
- **Public URL (`SPARKS_PUBLIC_URL`):** Auto-derived from the first `httpRoute.hostnames` or `ingress.hosts` entry if `config.publicUrl` is left empty. Must match the browser `Host`/`Origin` header.
- **Exposing gRPC (`50051`) to remote edge nodes (fail-closed `SPARKS_NODE_TOKEN`):**
  - **Recommended — Native TLS + LoadBalancer:** Set `grpcService.type=LoadBalancer` (optionally `grpcService.externalTrafficPolicy=Local`) and `grpcTls.mode=certManager` (with `grpcTls.certManager.issuerRef.name` + `grpcTls.certManager.dnsNames`) or `grpcTls.mode=secret` (with `grpcTls.secretName`). `sparks-core` serves HTTP/2 over native rustls TLS on `:50051` and hot-reloads rotated cert-manager Secrets in place (`grpcTls.reloadIntervalSecs`, default `300`). Point edge nodes at `SPARKS_CORE_URL=https://<grpc-host>:50051` — `sparks-node` trusts Let's Encrypt / system / WebPKI roots automatically (add `SPARKS_CA_CERT` only for private CAs).
  - **Tailscale Operator (WireGuard-encrypted):** Set `grpcService.annotations` (`tailscale.com/expose: "true"`) with `grpcTls.mode=none` and point edge nodes at `http://<grpc-host>:50051` with `SPARKS_NODE_TOKEN`.
  - **Gateway API (`GRPCRoute`):** Set `grpcRoute.enabled=true` (with `grpcTls.mode=none`, h2c backend) and point edge nodes at `https://<grpc-host>`. Note: reverse proxies with short idle read timeouts (such as Traefik's 60 s default `readTimeout`) will drop long-lived client-streaming `TelemetryStream` and large `UploadArtifact` RPCs — prefer Native TLS + `LoadBalancer` unless your gateway allows long-lived streaming gRPC.
- **Offline maps & FCC ULS:** Enable `maps.enabled=true` to mount a `/data/maps` PVC populated by `scripts/fetch-map-extract.sh`. Run `scripts/fetch-fcc-uls.sh` with `DATABASE_URL` (e.g. in a weekly `CronJob`) to populate `fcc_licenses`.
