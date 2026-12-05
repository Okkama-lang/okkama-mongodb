#!/usr/bin/env bash
# An independent Okkama project that depends on this package the way a user's
# would: a clean copy of the committed package (git archive HEAD), declared
# as a pinned path dependency, installed into pkg/mongodb by `blade sync`, built
# and run by the released `blade`. Nothing refers back into this checkout.
#
#   scripts/consumer-smoke.sh MAIN.ok [EXPECTED_OUTPUT_FILE]
#
# OKKAMA_BIN    directory with the released okkama and blade (default: PATH)
# OKKAMA_SDK_CANDIDATE
#               where Cargo finds the unpublished Rust SDK (#1238): an OUT_DIR
#               of scripts/sdk-candidate.sh. Its config.toml (crates.io
#               replaced by a directory with the packed SDK and the locked
#               crates) becomes the project's .cargo/config.toml.
# OKKAMA_SDK_PUBLISHED=1
#               okkama-ext 0.1.0 is on crates.io; Cargo needs no help.
#               With neither, the project is synced and compiled, and the
#               native build is reported as BLOCKED (exit 3).
# SMOKE_DIR     where to build (default: a new temporary directory)
# SMOKE_COMPILE_ONLY=1
#               stop after `blade sync` and `okkama check` (no SDK needed)
# MONGODB_*     passed to the program.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
MAIN="$(cd "$(dirname "$1")" && pwd)/$(basename "$1")"
EXPECTED="${2:-}"
if [[ -n "$EXPECTED" ]]; then EXPECTED="$(cd "$(dirname "$EXPECTED")" && pwd)/$(basename "$EXPECTED")"; fi
if [[ -n "${OKKAMA_BIN:-}" ]]; then export PATH="$OKKAMA_BIN:$PATH"; fi
WORK="${SMOKE_DIR:-$(mktemp -d)}"
rm -rf "$WORK/okkama-mongodb-0.1.0" "$WORK/app"
mkdir -p "$WORK/okkama-mongodb-0.1.0"
git -C "$ROOT" archive HEAD | tar -x -C "$WORK/okkama-mongodb-0.1.0"
cd "$WORK"
blade new app >/dev/null
cd app
cat >> blade.toml <<'TOML'
mongodb = { path = "../okkama-mongodb-0.1.0", version = "0.1.0" }

[native]
allow = ["mongodb"]
TOML
cp "$MAIN" src/main.ok
echo "== blade sync"
blade sync
echo "== okkama check (compiled against pkg/mongodb)"
okkama check src/main.ok
okkama lint src/main.ok
if [[ "${SMOKE_COMPILE_ONLY:-0}" == "1" ]]; then
    echo "compiled against pkg/mongodb (native build not attempted)"
    exit 0
fi
if [[ -n "${OKKAMA_SDK_CANDIDATE:-}" ]]; then
    mkdir -p .cargo
    cp "$OKKAMA_SDK_CANDIDATE/config.toml" .cargo/config.toml
    echo "== SDK candidate packed locally: $OKKAMA_SDK_CANDIDATE"
elif [[ "${OKKAMA_SDK_PUBLISHED:-0}" != "1" ]]; then
    echo "BLOCKED: the Okkama Rust SDK (okkama-ext 0.1.0) is not published (Okkama-lang/okkama#1238)," >&2
    echo "BLOCKED: so the native library cannot be built here. Pack a candidate with" >&2
    echo "BLOCKED: scripts/sdk-candidate.sh and set OKKAMA_SDK_CANDIDATE to its output." >&2
    exit 3
fi
echo "== blade build"
blade build
echo "== blade run"
blade run | tee "$WORK/output.txt"
if [[ -n "$EXPECTED" ]]; then
    diff -u "$EXPECTED" "$WORK/output.txt"
fi
echo "== blade run --no-native refuses cleanly"
if blade run --no-native >/dev/null 2>&1; then
    echo "expected a refusal without the native library" >&2
    exit 1
fi
echo "consumer smoke passed in $WORK/app"
