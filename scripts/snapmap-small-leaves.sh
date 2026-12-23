#!/usr/bin/env bash
#
# Runs the snapmap tests against a temporary copy with very small leaves and index nodes. Splits and
# merges are then far more common, which shows some ordering bugs that the normal sizes hide.
#
# Usage: scripts/snapmap-small-leaves.sh [go test flags, such as -race]
set -euo pipefail

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
copy=$(mktemp -d)
trap 'rm -rf "$copy"' EXIT

# set_constant changes one constant, and fails if the file does not have it exactly once.
set_constant() {
	local file=$1 name=$2 value=$3
	local pattern="^([[:space:]]*(const )?$name +=) [0-9]+$"
	if [[ $(grep -cE "$pattern" "$copy/$file") != 1 ]]; then
		echo "snapmap-small-leaves: $name is not in snapmap/$file exactly once" >&2
		exit 1
	fi
	sed -E "s/$pattern/\\1 $value/" "$copy/$file" >"$copy/$file.new"
	mv "$copy/$file.new" "$copy/$file"
}

cp "$repo/snapmap/leaf.go" "$repo/snapmap/index.go" "$copy"
set_constant leaf.go maxEntries 4
set_constant leaf.go minEntries 2
set_constant leaf.go maxMergedEntries 3
set_constant index.go maxChildren 4

cat >"$copy/overlay.json" <<EOF
{"Replace": {
	"$repo/snapmap/leaf.go": "$copy/leaf.go",
	"$repo/snapmap/index.go": "$copy/index.go"
}}
EOF

cd "$repo"
go test -count=1 -overlay "$copy/overlay.json" "$@" ./snapmap
