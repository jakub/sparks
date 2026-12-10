#!/usr/bin/env bash
# Package chart/sparks with exact versioned core and ASR image tags.
# Never edits the source chart in place.
set -euo pipefail

release_tag=${1:?usage: package-chart.sh RELEASE_TAG IMAGE_TAG SOURCE_CHART DESTINATION}
image_tag=${2:?usage: package-chart.sh RELEASE_TAG IMAGE_TAG SOURCE_CHART DESTINATION}
source_chart=${3:?usage: package-chart.sh RELEASE_TAG IMAGE_TAG SOURCE_CHART DESTINATION}
destination=${4:?usage: package-chart.sh RELEASE_TAG IMAGE_TAG SOURCE_CHART DESTINATION}

version=${release_tag#v}
work_dir=$(mktemp -d)
trap 'rm -rf "$work_dir"' EXIT

cp -R "$source_chart" "$work_dir/sparks"

python3 - "$work_dir/sparks/values.yaml" "$image_tag" <<'PY'
import json
import re
import sys
from pathlib import Path

tag = sys.argv[2]
if re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}", tag) is None or tag == "latest":
    raise SystemExit(f"expected a valid versioned Docker image tag, got {tag!r}")

values = Path(sys.argv[1])
source = values.read_text()
placeholder = '    tag: ""\n'
if source.count(placeholder) != 2:
    raise SystemExit(
        f"expected exactly 2 empty image.tag placeholders (core + asr), found {source.count(placeholder)}"
    )
values.write_text(source.replace(placeholder, f"    tag: {json.dumps(tag)}\n"))
PY

mkdir -p "$destination"
helm package "$work_dir/sparks" \
  --destination "$destination" \
  --version "$version" \
  --app-version "$version"
