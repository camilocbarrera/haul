#!/usr/bin/env bash
# Downloads the prebuilt DuckDB library the `duckdb` crate links against when
# the `bundled` feature is off. The version must match the crate's pregenerated
# bindings: libduckdb-sys 1.10505.0 targets DuckDB v1.5.5.
set -euo pipefail

VERSION="${DUCKDB_VERSION:-1.5.5}"
DEST="$(cd "$(dirname "$0")/.." && pwd)/vendor/libduckdb"

case "$(uname -s)-$(uname -m)" in
  Darwin-*)        ASSET="libduckdb-osx-universal.zip" ;;
  Linux-x86_64)    ASSET="libduckdb-linux-amd64.zip" ;;
  Linux-aarch64)   ASSET="libduckdb-linux-arm64.zip" ;;
  *) echo "unsupported platform $(uname -s)-$(uname -m); build with --features bundled instead" >&2; exit 1 ;;
esac

# The library ships inside every haul release, so the download is checked
# against a pinned sha256 (the digest GitHub records for the DuckDB release
# asset). Moving to another DuckDB version means updating these pins, or
# passing DUCKDB_SHA256 for a one-off.
if [ -n "${DUCKDB_SHA256:-}" ]; then
  EXPECTED="$DUCKDB_SHA256"
elif [ "$VERSION" = "1.5.5" ]; then
  case "$ASSET" in
    libduckdb-osx-universal.zip) EXPECTED="7b5b8915cc382d0708636fe6385c0cdad5a61c9ff8ba2638b3e2141640783155" ;;
    libduckdb-linux-amd64.zip)   EXPECTED="1fb8ce388157d84a25abe685a8a2520bf00c00321821968e4bb398fd766e7abb" ;;
    libduckdb-linux-arm64.zip)   EXPECTED="abe4f6f005ee0b448a058322f4263584b4bd1b6faf7ab4637b79eeaf978f8e9c" ;;
  esac
else
  echo "no pinned checksum for DuckDB v$VERSION: update the pins in $0, or set DUCKDB_SHA256" >&2
  exit 1
fi

mkdir -p "$DEST"
echo "fetching DuckDB v$VERSION ($ASSET) into $DEST"
curl -fsSL -o "$DEST/libduckdb.zip" "https://github.com/duckdb/duckdb/releases/download/v$VERSION/$ASSET"
if command -v sha256sum >/dev/null; then
  ACTUAL="$(sha256sum "$DEST/libduckdb.zip" | cut -d' ' -f1)"
else
  ACTUAL="$(shasum -a 256 "$DEST/libduckdb.zip" | cut -d' ' -f1)"
fi
if [ "$ACTUAL" != "$EXPECTED" ]; then
  rm -f "$DEST/libduckdb.zip"
  echo "checksum mismatch for $ASSET: expected $EXPECTED, got $ACTUAL" >&2
  exit 1
fi
unzip -o -q "$DEST/libduckdb.zip" -d "$DEST"
rm "$DEST/libduckdb.zip"

if [ "$(uname -s)" = "Darwin" ]; then
  # Let binaries find the library through an rpath instead of a fixed path.
  install_name_tool -id "@rpath/libduckdb.dylib" "$DEST/libduckdb.dylib"
fi

ls -la "$DEST"
