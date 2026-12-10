# Sparks Helm Chart

Deploys the **Sparks** core stack (`sparks-core` + optional `sparks-asr`) onto Kubernetes, connecting to an external PostgreSQL 17 database (such as CloudNativePG).

Physical RTL-SDR edge nodes (`sparks-node`) stay outside the cluster on your workstation or Raspberry Pi and dial outbound into `grpcService` (port `50051`).

## Prerequisites

- Kubernetes 1.28+ with a default StorageClass (or explicit `persistence.storageClass`)
- External PostgreSQL 17 database and a Secret holding its connection URI (for CloudNativePG, `<cluster>-app` with key `uri`)
- Auth Secret holding `SPARKS_MCP_TOKEN` and `SPARKS_NODE_TOKEN` (unless explicitly opting into `auth.allowUnauthenticatedMcp=true` on a private tailnet)

## Install from OCI Registry

```bash
helm upgrade --install sparks oci://ghcr.io/jakub/charts/sparks \
  --version 0.1.0 \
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
- **Probes:** `sparks-core` exposes `GET /livez` (process liveness) and `GET /readyz` (PostgreSQL readiness + version). `sparks-asr` exposes `GET /health` with a generous `startupProbe` for first-boot model download.
- **Public URL (`SPARKS_PUBLIC_URL`):** Auto-derived from the first `httpRoute.hostnames` or `ingress.hosts` entry if `config.publicUrl` is left empty. Must match the browser `Host`/`Origin` header.
- **Exposing gRPC (`50051`) to remote edge nodes:**
  - **Tailscale Operator / MetalLB:** Set `grpcService.annotations` (e.g. `tailscale.com/expose: "true"`) or `grpcService.type=LoadBalancer` and point edge nodes at `http://<grpc-host>:50051` with `SPARKS_NODE_TOKEN`.
  - **Gateway API TLS (`GRPCRoute`):** Set `grpcRoute.enabled=true` and point edge nodes at `https://<grpc-host>` (plus `--ca-cert` / `SPARKS_CA_CERT` if using a private CA).
- **Offline maps & FCC ULS:** Enable `maps.enabled=true` to mount a `/data/maps` PVC populated by `scripts/fetch-map-extract.sh`. Run `scripts/fetch-fcc-uls.sh` with `DATABASE_URL` (e.g. in a weekly `CronJob`) to populate `fcc_licenses`.
