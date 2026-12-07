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
PORT="${SPARKS_ASR_PORT:-8081}"
THREADS="${SPARKS_ASR_THREADS:-4}"

mkdir -p "$MODEL_DIR"

download_if_missing() {
  local dest="$1"
  local url="$2"
  if [ ! -f "$dest" ]; then
    echo "Downloading $(basename "$dest") from $url ..."
    curl -fSL --retry 3 --retry-delay 2 -o "${dest}.tmp" "$url"
    mv "${dest}.tmp" "$dest"
  fi
}

download_if_missing "${MODEL_DIR}/${MODEL_FILE}" "$MODEL_URL"

ARGS=(
  --host "$HOST"
  --port "$PORT"
  --threads "$THREADS"
  --language "${SPARKS_ASR_LANG:-en}"
  --model "${MODEL_DIR}/${MODEL_FILE}"
)

if [ "$VAD_ENABLED" = "true" ]; then
  download_if_missing "${MODEL_DIR}/${VAD_FILE}" "$VAD_URL"
  if /app/whisper-server --help 2>&1 | grep -q -- "--vad-model"; then
    ARGS+=(--vad --vad-model "${MODEL_DIR}/${VAD_FILE}" --vad-threshold "$VAD_THRESHOLD" --vad-speech-pad-ms "$VAD_PAD_MS")
  else
    echo "Warning: whisper-server build does not expose --vad-model; running without built-in VAD"
  fi
fi

exec /app/whisper-server "${ARGS[@]}"
