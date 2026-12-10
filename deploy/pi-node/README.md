# Remote Raspberry Pi Roof Node Deployment

Sparks supports any number of local and remote `sparks-node` instances dialing one `sparks-core` over gRPC (`50051`). Because edge nodes initiate the outbound gRPC stream, a Raspberry Pi mounted near a roof antenna needs **zero inbound ports** and works over LAN or Tailscale.

## 1. Enable Remote Node Access on Your Core Host

On the workstation/server running `sparks-core`, set a shared bearer token and bind port `50051` to your Tailscale IP (recommended, since Tailscale encrypts the gRPC transport end-to-end and avoids exposing port `50051` to untrusted LANs):

```bash
export SPARKS_GRPC_BIND=100.x.y.z         # preferred: Tailscale IP (or LAN IP / 0.0.0.0 on trusted LAN)
export SPARKS_NODE_TOKEN="$(openssl rand -hex 24)"
RTLSDR_GID=$(getent group rtlsdr | cut -d: -f3) \
  docker compose -f docker-compose.yml -f docker-compose.hw.yml up -d
```

> **Note:** Always set `SPARKS_NODE_TOKEN` whenever binding `50051` off `127.0.0.1`. Direct Core connections use plaintext HTTP/2 on the wire (run over Tailscale / WireGuard or a trusted LAN). When connecting through a TLS-terminating Kubernetes Gateway (`GRPCRoute`), set `SPARKS_CORE_URL="https://<grpc-host>"` (and optionally `SPARKS_CA_CERT=/path/to/ca.pem` for a private CA).

## 2. One-Time Raspberry Pi USB Setup

```bash
cd deploy/pi-node
sudo ./setup-pi.sh
```

Unplug and replug the RTL-SDR (or reboot once). Optional: burn a descriptive EEPROM serial on the roof dongle (`rtl_eeprom -s PHXROOF01`) so multi-dongle setups stay pinned across reboots.

## 3. Configure Your Roof Antenna Characteristics

Edit [`receivers.pi.json`](receivers.pi.json) to match your roof antenna's bands and relative gain merits (`antenna_band_gain_db`).

- **Roof wideband discone:** leave `default` with all VHF/UHF/ADS-B bands and higher merits (`+4` to `+6 dB`) than indoor whips.
- **Dedicated 1090 MHz collinear + SAW filter:** restrict `supported_bands` to `["adsb"]` and set `"adsb": 8.0`.

When the Pi connects, `sparks-core` automatically migrates higher-merit workloads (such as `adsb:phx` or airband) onto the roof antenna and frees your indoor desk SDR for other bands. If the Pi ever drops offline, `sparks-core` automatically fails active watches back over to surviving local receivers and reclaims them when the Pi reconnects.

## 4. Launch the Pi Node

```bash
export RTLSDR_GID=$(getent group rtlsdr | cut -d: -f3)
export SPARKS_CORE_URL="http://<core-lan-or-tailscale-ip>:50051"
export SPARKS_NODE_TOKEN="<same-token-as-core>"
export SPARKS_NODE_ID="node-phx-roof-pi"

docker compose -f docker-compose.pi.yml up -d --build
```

Verify in the web dashboard (`Missions & Fleet` → **Edge nodes** and **Dongle routing**): `node-phx-roof-pi` and `phx-roof-01` will appear automatically and begin receiving live leases.

If you previously started the opt-in simulated roof node (`sparks-node-roof-sim`, under `--profile sim`) on the Core host, you can stop and remove it:

```bash
docker compose -f docker-compose.yml -f docker-compose.hw.yml --profile sim rm -sf sparks-node-roof-sim
```
