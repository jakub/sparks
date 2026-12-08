#!/usr/bin/env bash
set -euo pipefail

entrypoint="$(dirname "$0")/../../../docker/asr-entrypoint.sh"
SPARKS_ASR_MODEL_DIR=$(dirname "$entrypoint")
SPARKS_ASR_MODEL=$(basename "$entrypoint")
SPARKS_VAD_MODEL=$SPARKS_ASR_MODEL
SPARKS_ASR_MODEL_SHA256=$(sha256sum "$entrypoint" | cut -d' ' -f1)
SPARKS_VAD_MODEL_SHA256=$SPARKS_ASR_MODEL_SHA256
SPARKS_VAD_ENABLED=true

function /app/whisper-server {
  [[ "$1" == --help ]] || return 1
  if [[ "$vad_supported" == true ]]; then
    echo '  --vad-model FILE' >&2
  fi
  printf '%131072s\n' 'end of help' >&2
  return 2
}

function exec {
  [[ "$1" == /app/whisper-server ]]
  shift
  local arg has_vad=false
  for arg in "$@"; do
    if [[ "$arg" == --vad-model ]]; then
      has_vad=true
    fi
  done
  [[ "$has_vad" == "$vad_supported" ]]
}

for vad_supported in true false; do
  (source "$entrypoint")
done
