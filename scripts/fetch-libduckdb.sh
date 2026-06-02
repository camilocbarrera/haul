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

mkdir -p "$DEST"
echo "fetching DuckDB v$VERSION ($ASSET) into $DEST"
curl -sSL -o "$DEST/libduckdb.zip" "https://github.com/duckdb/duckdb/releases/download/v$VERSION/$ASSET"
unzip -o -q "$DEST/libduckdb.zip" -d "$DEST"
rm "$DEST/libduckdb.zip"

if [ "$(uname -s)" = "Darwin" ]; then
  # Let binaries find the library through an rpath instead of a fixed path.
  install_name_tool -id "@rpath/libduckdb.dylib" "$DEST/libduckdb.dylib"
fi

ls -la "$DEST"
