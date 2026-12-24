#!/usr/bin/env bash
#
# Runs the snapmap tests against a temporary copy with very small leaves and index nodes, whose
# writers pause at random after each pointer that they store. Splits, merges, and reads in the
# middle of a write are then far more common, which shows ordering bugs that a normal run often
# misses.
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

cp "$repo"/snapmap/*.go "$copy"
rm "$copy"/*_test.go
set_constant leaf.go maxEntries 4
set_constant leaf.go minEntries 2
set_constant leaf.go maxMergedEntries 3
set_constant index.go maxChildren 4

# In the overlay, this package takes the place of sync/atomic.
mkdir "$copy/atomic"
cat >"$copy/atomic/atomic.go" <<'EOF'
package atomic

import (
	"math/rand/v2"
	"runtime"
	"sync/atomic"
)

type Uint64 = atomic.Uint64

type Pointer[T any] struct {
	atomic.Pointer[T]
}

// Store pauses for a random time, so that each step can outlast the steps of other writers.
func (p *Pointer[T]) Store(value *T) {
	p.Pointer.Store(value)
	for range rand.IntN(20) {
		runtime.Gosched()
	}
}
EOF
replacements="\"$repo/snapmap/atomic/atomic.go\": \"$copy/atomic/atomic.go\""
for path in "$copy"/*.go; do
	file=${path##*/}
	sed 's|"sync/atomic"|"github.com/freshdresch/go-data-structures/snapmap/atomic"|' \
		"$path" >"$path.new"
	mv "$path.new" "$path"
	if grep -q 'sync/atomic' "$path"; then
		echo "snapmap-small-leaves: cannot replace sync/atomic in snapmap/$file" >&2
		exit 1
	fi
	replacements+=", \"$repo/snapmap/$file\": \"$path\""
done
echo "{\"Replace\": {$replacements}}" >"$copy/overlay.json"

cd "$repo"
# Vet fails on a package that exists only in the overlay.
go test -count=1 -vet=off -overlay "$copy/overlay.json" "$@" ./snapmap
