#!/usr/bin/env bash
# Installs haul from a GitHub release: the binary and the DuckDB library it
# links against, unpacked into ~/.haul and linked into a directory on PATH.
#
#   scripts/install.sh              the latest release
#   scripts/install.sh v0.1.0       one release
#
# The repository is private, so this uses the GitHub CLI and whatever account
# `gh auth status` reports. HAUL_HOME (~/.haul) and HAUL_BIN_DIR (~/.local/bin)
# choose where it lands.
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
  *) fail "no release for $(uname -s)-$(uname -m). Build from source: cargo build --release -p haul-cli" ;;
esac

command -v gh >/dev/null || fail "the GitHub CLI is needed for a private repository: brew install gh, then gh auth login"
command -v tar >/dev/null || fail "tar is needed"

TAG="${1:-}"
if [ -z "$TAG" ]; then
  TAG="$(gh release view --repo "$REPO" --json tagName --jq .tagName)" ||
    fail "no release yet in $REPO. Tag one: git tag v0.1.0 && git push origin v0.1.0"
fi

NAME="haul-$TAG-$TARGET"
SCRATCH="$(mktemp -d)"
trap 'rm -rf "$SCRATCH"' EXIT

echo "installing $NAME"
gh release download "$TAG" --repo "$REPO" --pattern "$NAME.tar.gz" --pattern "$NAME.tar.gz.sha256" --dir "$SCRATCH" ||
  fail "$TAG has no build for $TARGET"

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
