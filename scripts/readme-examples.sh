#!/usr/bin/env bash
# Extracts every README code block marked `<!-- example: NAME -->` (the marker
# line directly before a fence tagged okkama or typescript) to .test/readme/NAME.ok, so the
# checks run the README's own text.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
OUT="${1:-$ROOT/.test/readme}"
mkdir -p "$OUT"
awk -v out="$OUT" '
    /^<!-- example: [a-z0-9_-]+ -->$/ { name = $3; next }
    name != "" && /^```(okkama|typescript)$/ { file = out "/" name ".ok"; printf "" > file; inside = 1; next }
    inside && /^```$/ { inside = 0; close(file); print file; name = ""; next }
    inside { print >> file; next }
    { name = "" }
' "$ROOT/README.md"
