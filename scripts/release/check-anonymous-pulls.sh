#!/usr/bin/env bash
# Pull a release's container images and Helm chart from ghcr.io with no credentials.
set -euo pipefail

[[ $# -eq 3 ]] || { echo "usage: check-anonymous-pulls.sh TAG IMAGE_OWNER CHART_REPOSITORY" >&2; exit 2; }
tag=$1
owner=$2
chart_repository=$3

refs=$(python3 "$(dirname "${BASH_SOURCE[0]}")/release_version.py" "$tag") || exit 2
read -r version image_tag <<<"$refs"
[[ "$chart_repository" == oci://* ]] || { echo "not an OCI chart repository: $chart_repository" >&2; exit 2; }

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export DOCKER_CONFIG="$work/docker"
export HELM_REGISTRY_CONFIG="$work/helm/registry/config.json"
export HELM_CONFIG_HOME="$work/helm/config"
export HELM_CACHE_HOME="$work/helm/cache"
export HELM_DATA_HOME="$work/helm/data"
mkdir -p "$DOCKER_CONFIG" "$(dirname "$HELM_REGISTRY_CONFIG")" "$HELM_CONFIG_HOME" "$HELM_CACHE_HOME" "$HELM_DATA_HOME" "$work/chart"
unset DOCKER_AUTH_CONFIG REGISTRY_AUTH_FILE

retry() {
  local attempt
  for attempt in 1 2 3; do
    if "$@"; then return 0; fi
    echo "attempt $attempt failed: $*" >&2
    [[ $attempt -eq 3 ]] || sleep $((attempt * 10))
  done
  return 1
}

for component in sparks-core sparks-asr sparks-node; do
  image="ghcr.io/${owner}/${component}:${image_tag}"
  echo "== anonymous docker pull $image"
  retry docker pull "$image"
  docker image inspect --format '{{.Id}} {{.Os}}/{{.Architecture}}{{range .RepoDigests}} {{.}}{{end}}' "$image"
done

chart="${chart_repository}/sparks"
echo "== anonymous helm pull $chart --version $version"
retry helm pull "$chart" --version "$version" --destination "$work/chart"
helm show chart "$work/chart/sparks-${version}.tgz"
values=$(helm show values "$work/chart/sparks-${version}.tgz")

python3 - "$values" "$owner" "$image_tag" <<'PY'
import re
import sys

values, owner, expected_tag = sys.argv[1], sys.argv[2], sys.argv[3]
repos = re.findall(r"^\s+repository:\s+(\S+)\s*$", values, re.M)
tags = re.findall(r'^\s+tag:\s+"?([^"\s]+)"?\s*$', values, re.M)
expected = [
    (f"ghcr.io/{owner}/sparks-core", expected_tag),
    (f"ghcr.io/{owner}/sparks-asr", expected_tag),
]
actual = list(zip(repos, tags))
if actual != expected:
    raise SystemExit(f"chart images mismatch: got {actual}, expected {expected}")
print(f"verified chart deploys {actual}")
PY

echo "all images and chart pulled with no credentials"
