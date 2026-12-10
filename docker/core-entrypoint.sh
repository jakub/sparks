#!/bin/sh
set -eu

# Inside Docker Compose, sparks-core listens on 0.0.0.0:8080 while the host port
# binding defaults to 127.0.0.1. Auto-allow unauthenticated /mcp only when the host
# bind is loopback; non-loopback binds require SPARKS_MCP_TOKEN or an explicit
# SPARKS_ALLOW_UNAUTHENTICATED_MCP=true opt-in.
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

if [ -z "${SPARKS_NODE_TOKEN:-}" ]; then
    case "${SPARKS_HOST_GRPC_BIND:-127.0.0.1}" in
        127.0.0.1|::1|"[::1]"|localhost) ;;
        *)
            echo "WARNING: SPARKS_GRPC_BIND (${SPARKS_HOST_GRPC_BIND}) is non-loopback without SPARKS_NODE_TOKEN" >&2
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
