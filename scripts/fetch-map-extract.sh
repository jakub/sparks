#!/usr/bin/env bash
# Run from the repo root. Override OUT_DIR, BBOX, MAXZOOM, BUILD_URL or PMTILES_VERSION in the environment.
set -euo pipefail
umask 022
out=${OUT_DIR:-./data/maps}
bbox=${BBOX:--113.2,32.5,-111.0,34.4}
maxzoom=${MAXZOOM:-14}
build=${BUILD_URL:-}
version=${PMTILES_VERSION:-1.31.2}
version=${version#v}
cache=${XDG_CACHE_HOME:-$HOME/.cache}/sparks/pmtiles

die() { echo "$*" >&2; exit 1; }
fetch() { curl --fail --silent --show-error --location --retry 3 --retry-all-errors "$@"; }
checksum() { printf '%s  %s\n' "$1" "$2" | sha256sum --check --status || die "checksum mismatch: $2"; }

bounds=$(jq -cen --arg bbox "$bbox" '$bbox | split(",") | map(tonumber) |
    select(length == 4 and -180 <= .[0] and .[0] < .[2] and .[2] <= 180
           and -85.051129 <= .[1] and .[1] < .[3] and .[3] <= 85.051129)') || die "invalid BBOX: $bbox"
[[ $maxzoom =~ ^([0-9]|1[0-5])$ ]] || die "invalid MAXZOOM (supported: 0-15): $maxzoom"
[[ $version =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || die "invalid PMTILES_VERSION: $version"

mkdir -p "$out" "$cache"
exec 9<"$out"
flock -x 9
cache_tmp=''
stage=$(mktemp -d "$out/.extract.XXXXXXXX")
trap 'rm -rf -- "$stage" ${cache_tmp:+"$cache_tmp"}' EXIT

case $(uname -sm) in
    'Linux x86_64') arch=x86_64 ;;
    'Linux aarch64') arch=arm64 ;;
    *) die 'go-pmtiles provisioning supports Linux x86_64 and arm64' ;;
esac
cli="$cache/$version-$arch/pmtiles"
if [[ ! -x $cli ]]; then
    name="go-pmtiles_${version}_Linux_${arch}.tar.gz"
    release="https://github.com/protomaps/go-pmtiles/releases/download/v$version"
    case "$version-$arch" in
        1.31.2-x86_64) digest=3ed7dbf4ec2e6dfe5e25b6f70d1ffc932729f93c86db353bf514dd71010a312f ;;
        1.31.2-arm64) digest=f8bd47e7ea866863489cad588fbaf2f31f42e5821f7a03f009b3769f05801cb1 ;;
        *) digest=$(fetch "https://api.github.com/repos/protomaps/go-pmtiles/releases/tags/v$version" |
               jq -er --arg name "$name" '.assets[] | select(.name == $name) | .digest | sub("^sha256:";"")') ;;
    esac
    fetch "$release/$name" -o "$stage/cli.tgz"
    checksum "$digest" "$stage/cli.tgz"
    tar -xzf "$stage/cli.tgz" -C "$stage" pmtiles
    mkdir -p "${cli%/*}"
    cache_tmp=$(mktemp "${cli%/*}/.pmtiles.XXXXXXXX")
    install -m 755 "$stage/pmtiles" "$cache_tmp"
    mv -f "$cache_tmp" "$cli"
    cache_tmp=''
fi

if [[ -z $build ]]; then
    for days in {0..14}; do
        day=$(date -u -d "$days days ago" +%Y%m%d)
        candidate="https://build.protomaps.com/$day.pmtiles"
        if fetch -I "$candidate" >/dev/null 2>&1; then
            build=$candidate
            break
        fi
    done
    [[ -n $build ]] || die 'no recent Protomaps planet build found. Set BUILD_URL to an archive URL.'
fi

archive="$stage/basemap.pmtiles.tmp"
echo "extracting $build, bbox $bbox, through zoom $maxzoom" >&2
"$cli" extract "$build" "$archive" --bbox="$bbox" --maxzoom="$maxzoom"
"$cli" show "$archive" --header-json > "$stage/header.json"
"$cli" show "$archive" --metadata > "$stage/metadata.json"
jq -e --argjson z "$maxzoom" '.tile_type == "mvt" and .maxzoom == $z' "$stage/header.json" >/dev/null ||
    die 'extract is missing the requested zoom level or vector tiles'
layers=$(jq -ce '[.vector_layers[].id] | select(length > 0)' "$stage/metadata.json")

assets=028c18f713baecad011301ff7a69acc39bcc2ae7
fonts=('Noto Sans Regular' 'Noto Sans Medium' 'Noto Sans Bold')
glyphs="$stage/glyphs"
mkdir "$glyphs"
fetch "https://codeload.github.com/protomaps/basemaps-assets/tar.gz/$assets" -o "$stage/assets.tgz"
tar -xzf "$stage/assets.tgz" -C "$glyphs" --strip-components=2 \
    "basemaps-assets-$assets/fonts/${fonts[0]}" "basemaps-assets-$assets/fonts/${fonts[1]}" \
    "basemaps-assets-$assets/fonts/OFL.txt"
# Protomaps publishes regular and medium. OpenMapTiles v2.0 supplies the missing bold face.
fetch https://github.com/openmaptiles/fonts/releases/download/v2.0/noto-sans.zip -o "$stage/bold.zip"
checksum d117316544b43a5dde7ee761b36e17701e9f85574e181d76a74814240fdbaf34 "$stage/bold.zip"
unzip -qo "$stage/bold.zip" 'Noto Sans Bold/*.pbf' -d "$glyphs"
fetch https://raw.githubusercontent.com/openmaptiles/fonts/v2.0/noto-sans/LICENSE -o "$glyphs/Noto Sans Bold/LICENSE"
for font in "${fonts[@]}"; do
    for ((lo=0; lo<65536; lo+=256)); do
        [[ -s "$glyphs/$font/$lo-$((lo+255)).pbf" ]] || die "missing glyph range: $font $lo"
    done
done

digest=$(sha256sum "$archive")
jq -n --arg date "$(date -u +%FT%TZ)" --argjson bbox "$bounds" --argjson zoom "$maxzoom" \
    --arg build "$build" --arg sha "${digest%% *}" --argjson bytes "$(stat -c %s "$archive")" \
    --argjson layers "$layers" --args \
    '{generated_at:$date,bbox:$bbox,maxzoom:$zoom,build_url:$build,sha256:$sha,
      size_bytes:$bytes,vector_layers:$layers,fonts:$ARGS.positional}' "${fonts[@]}" > "$stage/manifest.json"

chmod -R a+rX "$stage"
mkdir -p "$out/glyphs"
chmod a+rX "$out" "$out/glyphs"
for font in "${fonts[@]}"; do
    if [[ -d "$out/glyphs/$font" ]]; then
        mv -f "$glyphs/$font/"* "$out/glyphs/$font/"
    else
        mv "$glyphs/$font" "$out/glyphs/"
    fi
done
mv -f "$glyphs/OFL.txt" "$out/glyphs/"
mv -f "$archive" "$out/basemap.pmtiles"
mv -f "$stage/manifest.json" "$out/manifest.json"
chmod a+r "$out/basemap.pmtiles" "$out/manifest.json"
cat "$out/manifest.json"
