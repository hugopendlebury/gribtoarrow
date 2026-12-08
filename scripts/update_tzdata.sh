#!/usr/bin/env bash
# Refresh gribtoarrow/_tzdata: the IANA time zone database (source text files) and CLDR's windowsZones.xml.
# On Windows pyarrow has no timezone database of its own, so the wheel carries one and gribtoarrow/_winpath.py points
# pyarrow at it (pyarrow.set_timezone_db_path). Linux and macOS use the operating system's database and ignore it.
# Usage: scripts/update_tzdata.sh [tzdata-release such as 2025b, or "latest" (the default)]
# The scheduled workflow .github/workflows/update-tzdata.yml runs this and opens a pull request when the data changed.
set -euo pipefail

VERSION="${1:-latest}"
DEST="$(cd "$(dirname "$0")/.." && pwd)/gribtoarrow/_tzdata"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

if [ "$VERSION" = latest ]; then
  URL="https://data.iana.org/time-zones/tzdata-latest.tar.gz"
else
  URL="https://data.iana.org/time-zones/releases/tzdata${VERSION}.tar.gz"
fi
curl -fsSL --retry 3 -o "$WORK/tzdata.tar.gz" "$URL"
mkdir "$WORK/tz" && tar -xz -C "$WORK/tz" < "$WORK/tzdata.tar.gz"

rm -rf "$DEST" && mkdir -p "$DEST"
# the data files only: no Makefile, awk scripts, NEWS or theory.html
for f in africa antarctica asia australasia backward backzone etcetera europe factory northamerica southamerica \
         iso3166.tab zone.tab zone1970.tab zonenow.tab leapseconds leap-seconds.list version; do
  cp "$WORK/tz/$f" "$DEST/$f"
done
cp "$WORK/tz/LICENSE" "$DEST/LICENSE.tzdata"

curl -fsSL --retry 3 -o "$DEST/windowsZones.xml" \
  https://raw.githubusercontent.com/unicode-org/cldr/main/common/supplemental/windowsZones.xml
curl -fsSL --retry 3 -o "$DEST/LICENSE.cldr" https://raw.githubusercontent.com/unicode-org/cldr/main/LICENSE

echo "tzdata $(cat "$DEST/version") and windowsZones.xml written to $DEST"
