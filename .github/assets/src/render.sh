#!/usr/bin/env bash
# Renders the brand images from banner.html: the README banner and the image
# for the repository's social preview. macOS, for Helvetica Neue and sips.
#   .github/assets/src/render.sh [output directory]
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
out="${1:-$here/..}"
chrome="${CHROME:-/Applications/Google Chrome.app/Contents/MacOS/Google Chrome}"
scratch="$(mktemp -d)"
trap 'rm -rf "$scratch"' EXIT
render() { # name width height
  "$chrome" --headless=new --disable-gpu --hide-scrollbars --user-data-dir="$scratch/profile" \
    --force-device-scale-factor=2 --window-size="$2,$3" --screenshot="$scratch/$1.png" \
    "file://$here/banner.html#$2x$3" 2>/dev/null
  sips -s format jpeg -s formatOptions 82 "$scratch/$1.png" --out "$out/$1.jpg" >/dev/null
  echo "$out/$1.jpg"
}
render banner 1600 520
render social 1280 640
