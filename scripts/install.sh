#!/usr/bin/env bash
# Installs haul from a GitHub release: the binary and the DuckDB library it
# links against, unpacked into ~/.haul and linked into a directory on PATH.
#
#   curl -fsSL https://raw.githubusercontent.com/camilocbarrera/haul/main/scripts/install.sh | bash
#   curl -fsSL .../scripts/install.sh | bash -s -- v0.1.0     one release
#   scripts/install.sh [tag]                                   from a checkout
#
# Releases download over plain HTTPS. A fork that keeps its releases private
# works too: when HTTPS is refused and the GitHub CLI is signed in, the
# download goes through `gh`. HAUL_REPO names the repository, HAUL_HOME
# (~/.haul) and HAUL_BIN_DIR (~/.local/bin) choose where it lands.
set -euo pipefail

REPO="${HAUL_REPO:-camilocbarrera/haul}"
HAUL_HOME="${HAUL_HOME:-$HOME/.haul}"
BIN_DIR="${HAUL_BIN_DIR:-$HOME/.local/bin}"

fail() {
  echo "install: $1" >&2
  exit 1
}

case "$(uname -s)-$(uname -m)" in
  Darwin-arm64) TARGET="macos-arm64" ;;
  Linux-x86_64) TARGET="linux-x64" ;;
  *) fail "no release for $(uname -s)-$(uname -m). Build from source: scripts/fetch-libduckdb.sh && cargo build --release -p haul-cli" ;;
esac

command -v curl >/dev/null || fail "curl is needed"
command -v tar >/dev/null || fail "tar is needed"

has_gh() {
  command -v gh >/dev/null && gh auth status >/dev/null 2>&1
}

latest_tag() {
  local url
  url="$(curl -fsSL -o /dev/null -w '%{url_effective}' "https://github.com/$REPO/releases/latest" 2>/dev/null)" || url=""
  case "$url" in
    */releases/tag/*) echo "${url##*/}" ;;
    *) has_gh && gh release view --repo "$REPO" --json tagName --jq .tagName 2>/dev/null ;;
  esac
}

download() {
  curl -fsSL --retry 3 -o "$SCRATCH/$1" "https://github.com/$REPO/releases/download/$TAG/$1" 2>/dev/null && return 0
  has_gh && gh release download "$TAG" --repo "$REPO" --pattern "$1" --dir "$SCRATCH" --clobber 2>/dev/null
}

TAG="${1:-}"
if [ -z "$TAG" ]; then
  TAG="$(latest_tag)" || TAG=""
  [ -n "$TAG" ] || fail "no release found in $REPO. Name one: install.sh v0.1.0"
fi

NAME="haul-$TAG-$TARGET"
SCRATCH="$(mktemp -d)"
trap 'rm -rf "$SCRATCH"' EXIT

echo "installing $NAME"
download "$NAME.tar.gz" || fail "$TAG has no build for $TARGET in $REPO"
download "$NAME.tar.gz.sha256" || fail "$TAG has no checksum for $TARGET in $REPO"

(
  cd "$SCRATCH"
  if command -v sha256sum >/dev/null; then
    sha256sum -c "$NAME.tar.gz.sha256" >/dev/null
  else
    shasum -a 256 -c "$NAME.tar.gz.sha256" >/dev/null
  fi
) || fail "the download does not match its checksum"

VERSION_DIR="$HAUL_HOME/versions/$TAG"
rm -rf "$VERSION_DIR"
mkdir -p "$HAUL_HOME/versions" "$BIN_DIR"
tar -xzf "$SCRATCH/$NAME.tar.gz" -C "$HAUL_HOME/versions"
mv "$HAUL_HOME/versions/$NAME" "$VERSION_DIR"
ln -sfn "$VERSION_DIR" "$HAUL_HOME/current"
ln -sfn "$HAUL_HOME/current/bin/haul" "$BIN_DIR/haul"

"$BIN_DIR/haul" --version

case ":$PATH:" in
  *":$BIN_DIR:"*) ;;
  *) echo "add it to your PATH: export PATH=\"$BIN_DIR:\$PATH\"" ;;
esac
