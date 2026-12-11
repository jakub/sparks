#!/usr/bin/env bash
set -euo pipefail

MODEL_DIR="${SPARKS_ASR_MODEL_DIR:-/models}"
MODEL_FILE="${SPARKS_ASR_MODEL:-ggml-small.en-q5_1.bin}"
MODEL_URL="${SPARKS_ASR_MODEL_URL:-https://huggingface.co/ggerganov/whisper.cpp/resolve/main/${MODEL_FILE}}"

VAD_ENABLED="${SPARKS_VAD_ENABLED:-true}"
VAD_FILE="${SPARKS_VAD_MODEL:-ggml-silero-v5.1.2.bin}"
VAD_URL="${SPARKS_VAD_MODEL_URL:-https://huggingface.co/ggml-org/whisper-vad/resolve/main/${VAD_FILE}}"
VAD_THRESHOLD="${SPARKS_VAD_THRESHOLD:-0.45}"
VAD_PAD_MS="${SPARKS_VAD_PAD_MS:-300}"

HOST="${SPARKS_ASR_HOST:-0.0.0.0}"
THREADS="${SPARKS_ASR_THREADS:-4}"
WHISPER_BIN="${SPARKS_ASR_WHISPER_BIN:-/app/whisper-server}"

# Prefer SPARKS_ASR_LISTEN_PORT so Kubernetes service links (which inject
# SPARKS_ASR_PORT=tcp://<clusterIP>:8081 whenever a Service named sparks-asr exists
# with enableServiceLinks=true) can never break startup.
if [[ -n "${SPARKS_ASR_LISTEN_PORT:-}" ]]; then
  PORT="$SPARKS_ASR_LISTEN_PORT"
elif [[ -n "${SPARKS_ASR_PORT:-}" ]]; then
  if [[ "$SPARKS_ASR_PORT" == *"://"* ]]; then
    echo "Ignoring Kubernetes service-link SPARKS_ASR_PORT='${SPARKS_ASR_PORT}'; using default listen port 8081 (set SPARKS_ASR_LISTEN_PORT to override)" >&2
    PORT="8081"
  else
    PORT="$SPARKS_ASR_PORT"
  fi
else
  PORT="8081"
fi

if [[ ! "$PORT" =~ ^[0-9]+$ ]] || (( 10#$PORT < 1 || 10#$PORT > 65535 )); then
  echo "Invalid ASR listen port '${PORT}': expected an integer between 1 and 65535 (set SPARKS_ASR_LISTEN_PORT)" >&2
  exit 1
fi
PORT="$((10#$PORT))"

mkdir -p "$MODEL_DIR"

verify_model() (
  local dest="$1" url="$2" digest="$3"
  if [[ ! "$digest" =~ ^[0-9a-fA-F]{64}$ ]]; then
    echo "a 64-digit sha256 is required for $(basename "$dest")" >&2
    exit 1
  fi
  if [[ -f "$dest" ]]; then
    printf '%s  %s\n' "$digest" "$dest" | sha256sum --check --status || {
      echo "cached model checksum mismatch: $dest" >&2
      exit 1
    }
    return
  fi
  local tmp
  tmp=$(mktemp -- "$dest.XXXXXXXX")
  trap 'rm -f -- "$tmp"' EXIT
  curl -fSL --retry 3 --retry-delay 2 -o "$tmp" "$url"
  printf '%s  %s\n' "$digest" "$tmp" | sha256sum --check --status || {
    echo "downloaded model checksum mismatch: $dest" >&2
    exit 1
  }
  mv -- "$tmp" "$dest"
)

model_digest="${SPARKS_ASR_MODEL_SHA256:-}"
if [[ -z "$model_digest" && "$MODEL_FILE" == "ggml-small.en-q5_1.bin" ]]; then
  model_digest=bfdff4894dcb76bbf647d56263ea2a96645423f1669176f4844a1bf8e478ad30
fi
verify_model "${MODEL_DIR}/${MODEL_FILE}" "$MODEL_URL" "$model_digest"

ARGS=(
  --host "$HOST"
  --port "$PORT"
  --threads "$THREADS"
  --language "${SPARKS_ASR_LANG:-en}"
  --model "${MODEL_DIR}/${MODEL_FILE}"
)

if [ "$VAD_ENABLED" = "true" ]; then
  vad_digest="${SPARKS_VAD_MODEL_SHA256:-}"
  if [[ -z "$vad_digest" && "$VAD_FILE" == "ggml-silero-v5.1.2.bin" ]]; then
    vad_digest=29940d98d42b91fbd05ce489f3ecf7c72f0a42f027e4875919a28fb4c04ea2cf
  fi
  verify_model "${MODEL_DIR}/${VAD_FILE}" "$VAD_URL" "$vad_digest"
  help_out=$("$WHISPER_BIN" --help 2>&1 || true)
  if grep -q -- "--vad-model" <<<"$help_out"; then
    ARGS+=(--vad --vad-model "${MODEL_DIR}/${VAD_FILE}" --vad-threshold "$VAD_THRESHOLD" --vad-speech-pad-ms "$VAD_PAD_MS")
  else
    echo "Warning: whisper-server build does not expose --vad-model; running without built-in VAD"
  fi
fi

exec "$WHISPER_BIN" "${ARGS[@]}"
