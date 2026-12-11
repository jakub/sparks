#!/bin/sh
set -eu

# Inside Docker Compose, sparks-core listens on 0.0.0.0 while the host port
# bindings default to 127.0.0.1. Auto-allow unauthenticated /mcp and gRPC only
# when the corresponding host bind is loopback; non-loopback binds (or direct
# container runs without SPARKS_HOST_*_BIND) fail closed unless a bearer token
# or explicit SPARKS_ALLOW_UNAUTHENTICATED_*=true opt-in is set.
if [ -z "${SPARKS_ALLOW_UNAUTHENTICATED_MCP:-}" ]; then
    case "${SPARKS_HOST_HTTP_BIND:-}" in
        127.0.0.1|::1|"[::1]"|localhost)
            export SPARKS_ALLOW_UNAUTHENTICATED_MCP=true
            ;;
        *)
            export SPARKS_ALLOW_UNAUTHENTICATED_MCP=false
            ;;
    esac
fi

if [ -z "${SPARKS_ALLOW_UNAUTHENTICATED_NODES:-}" ]; then
    case "${SPARKS_HOST_GRPC_BIND:-}" in
        127.0.0.1|::1|"[::1]"|localhost)
            export SPARKS_ALLOW_UNAUTHENTICATED_NODES=true
            ;;
        *)
            export SPARKS_ALLOW_UNAUTHENTICATED_NODES=false
            ;;
    esac
fi

if [ -n "${SPARKS_WEBHOOK_SECRET:-}" ] && [ -z "${SPARKS_WEBHOOK_TARGETS:-}" ]; then
    SPARKS_WEBHOOK_TARGETS=$(jq -cn '{"local-sink": {
        url: "http://127.0.0.1:8080/api/v1/webhooks/local-sink",
        secret: env.SPARKS_WEBHOOK_SECRET
    }}')
    export SPARKS_WEBHOOK_TARGETS
fi
exec "$@"
