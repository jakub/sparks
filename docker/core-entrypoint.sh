#!/bin/sh
set -eu

if [ -n "${SPARKS_WEBHOOK_SECRET:-}" ] && [ -z "${SPARKS_WEBHOOK_TARGETS:-}" ]; then
    SPARKS_WEBHOOK_TARGETS=$(jq -cn '{"local-sink": {
        url: "http://127.0.0.1:8080/api/v1/webhooks/local-sink",
        secret: env.SPARKS_WEBHOOK_SECRET
    }}')
    export SPARKS_WEBHOOK_TARGETS
fi
exec "$@"
