#!/usr/bin/env bash
set -euo pipefail

# One-time host setup for a Raspberry Pi (Debian / Raspberry Pi OS) running sparks-node
# inside a non-privileged Docker container with USB character-device cgroup passthrough.

if [[ "${EUID}" -ne 0 ]]; then
  echo "Please run as root: sudo $0" >&2
  exit 1
fi

groupadd -f rtlsdr

cat >/etc/modprobe.d/blacklist-rtlsdr.conf <<'EOF'
blacklist dvb_usb_rtl28xxu
blacklist rtl2832
blacklist rtl2830
blacklist rtl2832_sdr
EOF

# Priority 99 ensures this runs after Debian's /usr/lib/udev/rules.d/60-librtlsdr0.rules,
# which otherwise resets GROUP back to plugdev on boot.
rm -f /etc/udev/rules.d/20-rtlsdr.rules
cat >/etc/udev/rules.d/99-rtlsdr.rules <<'EOF'
SUBSYSTEM=="usb", ATTRS{idVendor}=="0bda", ATTRS{idProduct}=="2832", GROUP="rtlsdr", MODE="0660"
SUBSYSTEM=="usb", ATTRS{idVendor}=="0bda", ATTRS{idProduct}=="2838", GROUP="rtlsdr", MODE="0660"
EOF

if [[ -n "${SUDO_USER:-}" ]]; then
  usermod -aG rtlsdr "${SUDO_USER}" || true
fi

udevadm control --reload-rules
udevadm trigger

if grep -q '^dvb_usb_rtl28xxu ' /proc/modules 2>/dev/null; then
  modprobe -r dvb_usb_rtl28xxu || true
fi

GID_VAL="$(getent group rtlsdr | cut -d: -f3)"
echo "Done! rtlsdr GID=${GID_VAL}. Unplug and replug the RTL-SDR (or reboot once)."
echo "Next: export RTLSDR_GID=${GID_VAL} SPARKS_CORE_URL=http://<core-ip>:50051 SPARKS_NODE_TOKEN=<shared-secret>"
echo "      docker compose -f docker-compose.pi.yml up -d --build"
