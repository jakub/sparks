#!/usr/bin/env bash
# Load the FCC ULS amateur database (l_amat.zip) into Postgres fcc_licenses. Run from anywhere.
#   --local-zip PATH   parse an existing zip instead of downloading
#   --tsv-out PATH     parse only and write the COPY-ready TSV to PATH (no database access)
#   --no-prune         keep rows for callsigns absent from this import (use for weekly/daily delta files)
# Environment: FCC_ULS_URL, DATABASE_URL (psql), else POSTGRES_CONTAINER (docker exec, default sparks-postgres-1),
#   FCC_MIN_PRUNE_ROWS (default 100000): refuse to prune when the import has fewer rows than this.
set -euo pipefail

url=${FCC_ULS_URL:-https://data.fcc.gov/download/pub/uls/complete/l_amat.zip}
container=${POSTGRES_CONTAINER:-sparks-postgres-1}
local_zip=''
tsv_out=''
prune=1
min_prune_rows=${FCC_MIN_PRUNE_ROWS:-100000}

die() { echo "fetch-fcc-uls: $*" >&2; exit 1; }
log() { echo "fetch-fcc-uls: $*" >&2; }

while (($#)); do
    case $1 in
        --local-zip) [[ $# -ge 2 ]] || die '--local-zip needs a path'; local_zip=$2; shift 2 ;;
        --tsv-out) [[ $# -ge 2 ]] || die '--tsv-out needs a path'; tsv_out=$2; shift 2 ;;
        --no-prune) prune=0; shift ;;
        -h|--help) sed -n '2,7p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
        *) die "unknown argument: $1" ;;
    esac
done

command -v python3 >/dev/null || die 'python3 is required'
[[ $min_prune_rows =~ ^[0-9]+$ ]] || die "FCC_MIN_PRUNE_ROWS must be a non-negative integer, got '$min_prune_rows'"

work=$(mktemp -d "${TMPDIR:-/tmp}/fcc-uls.XXXXXXXX")
trap 'rm -rf -- "$work"' EXIT

if [[ -n $local_zip ]]; then
    [[ -f $local_zip ]] || die "no such file: $local_zip"
    zip=$local_zip
else
    command -v curl >/dev/null || die 'curl is required'
    zip="$work/l_amat.zip"
    log "downloading $url"
    curl --fail --silent --show-error --location --connect-timeout 20 --max-time 600 --retry 3 --retry-all-errors \
        -o "$zip" "$url"
fi

cat >"$work/parse_uls.py" <<'PY'
import datetime
import io
import re
import sys
import zipfile

STATUS = {"A": "Active", "E": "Expired", "C": "Cancelled", "T": "Terminated"}
CLASS = {"E": "Amateur Extra", "G": "General", "T": "Technician", "P": "Technician Plus", "A": "Advanced", "N": "Novice"}
DATE_RE = re.compile(r"^(\d{2})/(\d{2})/(\d{4})$")
CALL_RE = re.compile(r"^[A-Z0-9/]{3,12}$")


def member(zf, name):
    for info in zf.infolist():
        if info.filename.rsplit("/", 1)[-1].upper() == name:
            return info.filename
    raise SystemExit(f"{name} missing from archive")


def records(raw, record):
    # ULS free-text fields carry raw CR/LF, so a physical line that does not open a new
    # record continues the previous one.
    prefix = record + "|"
    buf = None
    for line in io.TextIOWrapper(raw, encoding="latin-1", newline=""):
        line = line.replace("\x00", "").rstrip("\r\n")
        if line.startswith(prefix):
            if buf is not None:
                yield buf
            buf = line
        elif buf is not None and line:
            buf += " " + line
    if buf is not None:
        yield buf


def rows(zf, name, record, min_fields):
    with zf.open(member(zf, name)) as raw:
        for rec in records(raw, record):
            f = rec.split("|")
            if len(f) >= min_fields:
                yield f


def date(v):
    m = DATE_RE.match(v.strip())
    if not m:
        return None
    try:
        return datetime.date(int(m.group(3)), int(m.group(1)), int(m.group(2))).isoformat()
    except ValueError:
        return None


def clean(v, limit=200):
    return " ".join(v.split())[:limit]


def tsv(v):
    if v is None:
        return "\\N"
    return v.replace("\x00", "").replace("\\", "\\\\").replace("\t", "\\t").replace("\n", "\\n").replace("\r", "\\r")


def rank(status, grant):
    return (status == "Active", grant or "")


def main(path, out):
    with zipfile.ZipFile(path) as zf:
        best = {}
        for f in rows(zf, "HD.DAT", "HD", 9):
            usi = f[1].strip()
            call = f[4].strip().upper()
            if not usi or not CALL_RE.match(call):
                continue
            code = f[5].strip().upper()
            status = STATUS.get(code, code)
            grant = date(f[7])
            cur = best.get(call)
            if cur is None or rank(status, grant) > rank(cur[1], cur[2]):
                best[call] = (usi, status, grant, date(f[8]))
        wanted = {v[0]: k for k, v in best.items()}

        entity = {}
        for f in rows(zf, "EN.DAT", "EN", 23):
            usi = f[1].strip()
            if usi not in wanted:
                continue
            etype = f[5].strip().upper()
            if usi in entity and etype != "L":
                continue
            name = clean(f[7]) or clean(" ".join(p for p in (f[8], f[9], f[10], f[11]) if p.strip()))
            entity[usi] = (f[22].strip()[:20], name, clean(f[16], 80), clean(f[17], 4).upper(), clean(f[18], 12))

        amateur = {}
        for f in rows(zf, "AM.DAT", "AM", 16):
            usi = f[1].strip()
            if usi not in wanted:
                continue
            code = f[5].strip().upper()
            opclass = CLASS.get(code, code)
            if not opclass and f[8].strip():
                opclass = "Club"
            amateur[usi] = (opclass, f[15].strip().upper()[:12])

    n = 0
    for call in sorted(best):
        usi, status, grant, expired = best[call]
        frn, name, city, state, zipc = entity.get(usi, ("", "", "", "", ""))
        opclass, prev = amateur.get(usi, ("", ""))
        out.write("\t".join(tsv(v) for v in (call, frn, name, city, state, zipc, opclass, status, grant, expired, prev)))
        out.write("\n")
        n += 1
    if n == 0:
        raise SystemExit("no HD records parsed")
    print(f"parsed {n} unique callsigns", file=sys.stderr)


if __name__ == "__main__":
    with open(sys.argv[2], "w", encoding="utf-8", newline="\n") as fh:
        main(sys.argv[1], fh)
PY

tsv="$work/fcc_licenses.tsv"
log "parsing $(basename -- "$zip")"
python3 -I "$work/parse_uls.py" "$zip" "$tsv"

if [[ -n $tsv_out ]]; then
    cp -- "$tsv" "$tsv_out"
    log "wrote $(wc -l <"$tsv_out") rows to $tsv_out (database untouched)"
    exit 0
fi

if [[ -n ${DATABASE_URL:-} ]]; then
    command -v psql >/dev/null || die 'DATABASE_URL is set but psql is not installed'
    run_psql() { psql "$DATABASE_URL" -X -q -v ON_ERROR_STOP=1; }
else
    command -v docker >/dev/null || die 'set DATABASE_URL or install docker for the container fallback'
    run_psql() { docker exec -i "$container" psql -X -q -v ON_ERROR_STOP=1 -U sparks -d sparks; }
fi

rows=$(wc -l <"$tsv")
if ((prune && rows < min_prune_rows)); then
    die "parsed only $rows rows (< FCC_MIN_PRUNE_ROWS=$min_prune_rows); refusing to prune fcc_licenses. Pass --no-prune for delta or partial files, or set FCC_MIN_PRUNE_ROWS=0 to override"
fi

cols='callsign, frn, entity_name, city, state, zip, operator_class, license_status, grant_date, expired_date, previous_callsign'
prune_sql=''
((prune)) && prune_sql='DELETE FROM fcc_licenses WHERE imported_at < NOW();'

log "loading into fcc_licenses"
{
    printf 'BEGIN;\nCREATE TEMP TABLE fcc_stage (LIKE fcc_licenses INCLUDING DEFAULTS) ON COMMIT DROP;\n'
    printf 'COPY fcc_stage (%s) FROM STDIN;\n' "$cols"
    cat -- "$tsv"
    printf '\\.\n'
    cat <<SQL
INSERT INTO fcc_licenses ($cols, imported_at)
SELECT DISTINCT ON (callsign) $cols, NOW() FROM fcc_stage ORDER BY callsign
ON CONFLICT (callsign) DO UPDATE SET
    frn = EXCLUDED.frn,
    entity_name = EXCLUDED.entity_name,
    city = EXCLUDED.city,
    state = EXCLUDED.state,
    zip = EXCLUDED.zip,
    operator_class = EXCLUDED.operator_class,
    license_status = EXCLUDED.license_status,
    grant_date = EXCLUDED.grant_date,
    expired_date = EXCLUDED.expired_date,
    previous_callsign = EXCLUDED.previous_callsign,
    imported_at = EXCLUDED.imported_at;
$prune_sql
COMMIT;
SELECT 'fcc_licenses rows: ' || COUNT(*) FROM fcc_licenses;
SQL
} | run_psql
log done
