#!/usr/bin/env bash
# Installs a released Okkama (default 0.7.2) for this machine into PREFIX,
# after checking the archive against the release's .sha256.
#
#   scripts/install-okkama.sh PREFIX [VERSION]
set -euo pipefail
PREFIX="$1"
VERSION="${2:-0.7.2}"
case "$(uname -s)-$(uname -m)" in
    Linux-x86_64) TARGET=linux-x86_64 ;;
    Darwin-arm64) TARGET=macos-aarch64 ;;
    Darwin-x86_64) TARGET=macos-x86_64 ;;
    *) echo "no Okkama release archive for $(uname -s)-$(uname -m)" >&2; exit 1 ;;
esac
ARCHIVE="okkama-$VERSION-$TARGET.tar.gz"
BASE="https://github.com/Okkama-lang/okkama/releases/download/v$VERSION"
WORK="$(mktemp -d)"
curl -fsSL -o "$WORK/$ARCHIVE" "$BASE/$ARCHIVE"
curl -fsSL -o "$WORK/$ARCHIVE.sha256" "$BASE/$ARCHIVE.sha256"
(cd "$WORK" && if command -v sha256sum >/dev/null; then sha256sum -c "$ARCHIVE.sha256"; else shasum -a 256 -c "$ARCHIVE.sha256"; fi)
mkdir -p "$WORK/x"
tar -xzf "$WORK/$ARCHIVE" -C "$WORK/x"
bash "$WORK/x/okkama-$VERSION-$TARGET/install.sh" --prefix "$PREFIX"
"$PREFIX/bin/okkama" --version
