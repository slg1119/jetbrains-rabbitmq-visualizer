#!/bin/sh
# Re-vendors ui/src from a tag of the Orca plugin repo (github.com/slg1119/orca-rabbitmq-visualizer).
# Usage: scripts/sync-ui.sh <path-to-orca-plugin-checkout> <tag>
# ui/bridge/ and the build files are ours and are kept.
set -eu
repo=$1
tag=$2
root=$(cd "$(dirname "$0")/.." && pwd)
rm -rf "$root/ui/src"
git -C "$repo" archive "$tag" src | tar -x -C "$root/ui"
printf '%s\n' "$tag" > "$root/ui/ORCA_VERSION"
echo "ui/src now matches $tag"
