package rangemap

import (
	"cmp"
	"fmt"
	"math/bits"
	"runtime"
	"slices"
	"testing"
	"unsafe"
	"weak"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// tree is what the structure check finds below a node.
type tree[K cmp.Ordered, V comparable] struct {
	entries []entry[K, V]
	leaves  int
	height  int
}

// sameKey also compares the memory of strings, because equal strings can have different bytes.
func sameKey[K cmp.Ordered](a, b K) bool {
	first, isString := any(a).(string)
	if !isString {
		return a == b
	}
	second := any(b).(string)
	return first == second && unsafe.StringData(first) == unsafe.StringData(second)
}

func requireUnusedZero[E comparable](t *testing.T, used []E) {
	t.Helper()
	var zero E
	for _, unused := range used[len(used):cap(used)] {
		// A direct comparison, because require is slow in a loop over every place.
		if unused != zero {
			require.Equal(t, zero, unused, "unused place")
		}
	}
}

func requireNode[K cmp.Ordered, V comparable](
	t *testing.T,
	current *node[K, V],
	isRoot, isLast bool,
) tree[K, V] {
	t.Helper()
	require.LessOrEqual(t, current.count(), maxEntries)
	requireUnusedZero(t, current.ranges)
	requireUnusedZero(t, current.children)
	requireUnusedZero(t, current.ends)
	if current.isLeaf() {
		if !isRoot {
			smallest := minEntries
			if isLast {
				smallest = 1
			}
			require.GreaterOrEqual(t, len(current.ranges), smallest)
			require.Equal(t, nodeCapacity, cap(current.ranges))
		}
		return tree[K, V]{entries: current.ranges, leaves: 1}
	}

	smallest := minEntries
	if isRoot {
		smallest = 2
	}
	require.GreaterOrEqual(t, len(current.children), smallest)
	require.Len(t, current.ends, len(current.children))
	require.Empty(t, current.ranges)
	require.Equal(t, nodeCapacity, cap(current.children))
	require.Equal(t, nodeCapacity, cap(current.ends))
	var all tree[K, V]
	for i, child := range current.children {
		below := requireNode(t, child, false, isLast && i == len(current.children)-1)
		if i > 0 {
			require.Equal(t, all.height, below.height+1, "leaves at different depths")
		}
		all.height = below.height + 1
		all.leaves += below.leaves
		all.entries = append(all.entries, below.entries...)
		end := below.entries[len(below.entries)-1].high
		stored := current.ends[i]
		require.True(t, sameKey(end, stored), "stored end %v, not that of %v", stored, end)
	}
	return all
}

func nodesOf[K cmp.Ordered, V comparable](current *node[K, V]) []*node[K, V] {
	nodes := []*node[K, V]{current}
	for _, child := range current.children {
		nodes = append(nodes, nodesOf(child)...)
	}
	return nodes
}

func requireSpareNodes[K cmp.Ordered, V comparable](t *testing.T, ranges *Map[K, V]) {
	t.Helper()
	var inTree []*node[K, V]
	if ranges.root != nil {
		inTree = nodesOf(ranges.root)
	}
	if leaf := ranges.spare.leaf; leaf != nil {
		require.False(t, slices.Contains(inTree, leaf), "spare leaf in the tree")
		require.True(t, leaf.isLeaf())
		require.Empty(t, leaf.ranges)
		require.Equal(t, nodeCapacity, cap(leaf.ranges))
		require.Zero(t, cap(leaf.ends))
		requireUnusedZero(t, leaf.ranges)
	}
	if inner := ranges.spare.inner; inner != nil {
		require.False(t, slices.Contains(inTree, inner), "spare inner node in the tree")
		require.False(t, inner.isLeaf())
		require.Empty(t, inner.children)
		require.Empty(t, inner.ends)
		require.Equal(t, nodeCapacity, cap(inner.children))
		require.Equal(t, nodeCapacity, cap(inner.ends))
		require.Zero(t, cap(inner.ranges))
		requireUnusedZero(t, inner.children)
		requireUnusedZero(t, inner.ends)
	}
}

func requireStructure[K cmp.Ordered, V comparable](t *testing.T, ranges *Map[K, V]) tree[K, V] {
	t.Helper()
	requireSpareNodes(t, ranges)
	if ranges.root == nil {
		require.Zero(t, ranges.Len())
		return tree[K, V]{}
	}
	if ranges.root.isLeaf() {
		capacity := cap(ranges.root.ranges)
		require.GreaterOrEqual(t, capacity, firstCapacity)
		require.LessOrEqual(t, capacity, nodeCapacity)
		require.Equal(t, 1, bits.OnesCount(uint(capacity)), "capacity %d", capacity)
	}

	all := requireNode(t, ranges.root, true, true)
	require.Len(t, all.entries, ranges.Len())
	for i, item := range all.entries {
		if item.low >= item.high {
			require.Fail(t, "empty range", "%v", item)
		}
		if i == 0 {
			continue
		}
		previous := all.entries[i-1]
		areOneRange := previous.high == item.low && previous.value == item.value
		if previous.high > item.low || areOneRange {
			require.Fail(t, "wrong neighbors", "%v and %v", previous, item)
		}
	}
	return all
}

func TestAscendingRangesFillLeaves(t *testing.T) {
	t.Parallel()
	for name, overlap := range map[string]int{"touching": 0, "overlapping the last one": 1} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			const count = 100_000
			var ranges Map[int, int]
			for i := range count {
				ranges.Set(3*i, 3*i+3+overlap, i)
			}
			require.Equal(t, count, ranges.Len())
			assert.LessOrEqual(t, requireStructure(t, &ranges).leaves, count/maxEntries+1)
		})
	}
}

// An end that is stored only near the leaf shows with at least three levels of inner nodes.
func TestChangesBelowThreeInnerLevels(t *testing.T) {
	t.Parallel()
	const count = 300_000
	var ranges Map[int, int]
	for i := range count {
		ranges.Set(4*i, 4*i+2, i)
	}
	require.GreaterOrEqual(t, requireStructure(t, &ranges).height, 3)

	requireFind := func(key, low, high, value int) {
		t.Helper()
		span, got, found := ranges.Find(key)
		require.True(t, found, "key %d", key)
		require.Equal(t, Range[int]{Low: low, High: high}, span)
		require.Equal(t, value, got)
	}
	for _, position := range []int{count - 1, 0, count / 2} {
		low := 4 * position
		ranges.Set(low, low+3, -1)
		requireFind(low+2, low, low+3, -1)
		ranges.Set(low+3, low+4, -2)
		requireFind(low+3, low+3, low+4, -2)
		ranges.Delete(low, low+4)
		_, _, found := ranges.Find(low)
		require.False(t, found, "key %d", low)
	}
	requireStructure(t, &ranges)
}

func requireRootGrowsAndStays[V comparable](t *testing.T, valueOf func(int) V) {
	t.Helper()
	var ranges Map[int, V]
	for i := range maxEntries {
		ranges.Set(2*i, 2*i+1, valueOf(i))
		requireStructure(t, &ranges)
		require.Less(t, cap(ranges.root.ranges), max(2*firstCapacity, 2*(i+1)))
	}

	for i := range maxEntries {
		_, value, found := ranges.Find(2 * i)
		require.True(t, found)
		require.Equal(t, valueOf(i), value)
		ranges.Delete(2*i, 2*i+1)
		requireStructure(t, &ranges)
	}
	require.Zero(t, ranges.Len())
	assert.Equal(t, nodeCapacity, cap(ranges.root.ranges), "the empty root was replaced")
}

func TestRootLeafGrowsAndStays(t *testing.T) {
	assert.Equal(t, uintptr(16), unsafe.Sizeof(entry[int64, struct{}]{}))
	requireRootGrowsAndStays(t, func(int) struct{} { return struct{}{} })
	requireRootGrowsAndStays(t, func(i int) byte { return byte(i) })
	requireRootGrowsAndStays(t, func(i int) [5]int { return [5]int{4: i} })
}

// requireNoAllocations counts over all steps, because an average would hide a rare allocation.
func requireNoAllocations(t *testing.T, step func()) {
	t.Helper()
	const steps = 20_000
	allocations := testing.AllocsPerRun(1, func() {
		for range steps {
			step()
		}
	})
	require.Zero(t, allocations)
}

func TestSteadyWritesDoNotAllocate(t *testing.T) {
	if testing.CoverMode() == "atomic" {
		t.Skip("skipped like the other allocation test, whose counts atomic coverage changes")
	}

	t.Run("ranges that move forward", func(t *testing.T) {
		// With 4,000 ranges, no inner node below the root ever splits.
		const count = 6000
		var ranges Map[int, int]
		next := 0
		add := func() {
			ranges.Set(4*next, 4*next+2, next)
			next++
		}
		for range count {
			add()
		}
		requireNoAllocations(t, func() {
			add()
			oldest := 4 * (next - 1 - count)
			ranges.Delete(oldest, oldest+2)
		})
		require.Equal(t, count, ranges.Len())
	})

	// The first count makes the root an inner node and a leaf by turns.
	for _, count := range []int{maxEntries, 64 * maxEntries} {
		t.Run(fmt.Sprintf("last leaf by turns after %d ranges", count), func(t *testing.T) {
			var ranges Map[int, int]
			for i := range count {
				ranges.Set(4*i, 4*i+2, i)
			}
			leaves := requireStructure(t, &ranges).leaves
			ranges.Set(4*count, 4*count+2, count)
			require.Equal(t, leaves+1, requireStructure(t, &ranges).leaves)

			requireNoAllocations(t, func() {
				ranges.Delete(4*count, 4*count+2)
				ranges.Set(4*count, 4*count+2, count)
			})
		})
	}
}

func TestEmptiedMapReleasesNodes(t *testing.T) {
	const count = 10_000
	var ranges Map[int, int]
	for i := range count {
		ranges.Set(4*i, 4*i+2, i)
	}
	var nodes []weak.Pointer[node[int, int]]
	for _, current := range nodesOf(ranges.root) {
		nodes = append(nodes, weak.Make(current))
	}

	ranges.Delete(0, 4*count)
	runtime.GC()
	held := 0
	for _, pointer := range nodes {
		if pointer.Value() != nil {
			held++
		}
	}
	assert.LessOrEqual(t, held, 3, "more than the root, one leaf, and one inner node")
	runtime.KeepAlive(&ranges)
}
