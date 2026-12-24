package intervalmap

import (
	"fmt"
	"math/rand/v2"
	"runtime"
	"slices"
	"strings"
	"testing"
	"unsafe"
	"weak"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// subtree is what the leaves below a node hold.
type subtree struct {
	spans  []Range[string]
	height int
	// keys holds the memory of every key, because equal strings can have different bytes.
	keys map[*byte]bool
}

func requireUnusedZero[E comparable](t *testing.T, unused []E) {
	t.Helper()
	var zero E
	for _, entry := range unused {
		require.Equal(t, zero, entry, "unused place")
	}
}

func largestHigh(spans []Range[string]) string {
	largest := spans[0].High
	for _, span := range spans {
		largest = max(largest, span.High)
	}
	return largest
}

// requireStructure checks n and every node below it, and returns what the leaves hold.
func requireStructure(t *testing.T, n *node[string, *int], isRoot, isLast bool) subtree {
	t.Helper()
	requireUnusedZero(t, n.lows[n.count:])
	requireUnusedZero(t, n.highs[n.count:])
	leaves := subtree{keys: make(map[*byte]bool)}
	if n.isLeaf() {
		smallest := minEntries
		if isLast {
			smallest = 1
		}
		require.GreaterOrEqual(t, n.count, smallest)
		requireUnusedZero(t, n.values[n.count:])
		for i := range n.count {
			leaves.spans = append(leaves.spans, Range[string]{Low: n.lows[i], High: n.highs[i]})
			leaves.keys[unsafe.StringData(n.lows[i])] = true
			leaves.keys[unsafe.StringData(n.highs[i])] = true
		}
		return leaves
	}

	smallest := minEntries
	if isRoot {
		smallest = 2
	}
	require.GreaterOrEqual(t, n.count, smallest)
	requireUnusedZero(t, n.inner.children[n.count:])
	requireUnusedZero(t, n.inner.firstHighs[n.count:])
	for i := range n.count {
		below := requireStructure(t, n.inner.children[i], false, isLast && i == n.count-1)
		if i > 0 {
			require.Equal(t, leaves.height, below.height+1, "leaves at different depths")
		}
		leaves.height = below.height + 1

		require.Equal(t, below.spans[0], Range[string]{Low: n.lows[i], High: n.inner.firstHighs[i]})
		require.Equal(t, largestHigh(below.spans), n.highs[i])
		for _, key := range []string{n.lows[i], n.highs[i], n.inner.firstHighs[i]} {
			require.True(t, below.keys[unsafe.StringData(key)], "key %q is not from a leaf", key)
		}
		leaves.spans = append(leaves.spans, below.spans...)
		for key := range below.keys {
			leaves.keys[key] = true
		}
	}
	return leaves
}

func requireMapStructure(t *testing.T, ranges *Map[string, *int]) subtree {
	t.Helper()
	if ranges.Len() == 0 {
		require.Nil(t, ranges.root)
		return subtree{}
	}
	leaves := requireStructure(t, ranges.root, true, true)
	require.Len(t, leaves.spans, ranges.Len())
	for i := range len(leaves.spans) - 1 {
		span, next := leaves.spans[i], leaves.spans[i+1]
		ordered := span.Low < next.Low || (span.Low == next.Low && span.High < next.High)
		require.True(t, ordered, "%v is before %v", span, next)
	}
	return leaves
}

func testKey(position int) string {
	return fmt.Sprintf("%04d", position)
}

func TestStructureAfterRandomChanges(t *testing.T) {
	random := rand.New(rand.NewPCG(1, 2))
	var ranges Map[string, *int]
	var spans []Range[string]
	grow := func(count int) {
		for i := range count {
			low := random.IntN(100)
			span := Range[string]{Low: testKey(low), High: testKey(low + 1 + random.IntN(60))}
			if i%4 == 0 {
				span = Range[string]{Low: testKey(200 + i), High: testKey(3000 + i/8)}
			}
			if _, replaced := ranges.Set(span.Low, span.High, new(int)); !replaced {
				spans = append(spans, span)
			}
			if i%32 == 0 {
				requireMapStructure(t, &ranges)
			}
		}
	}
	// Half of the deletes are at the right edge of the tree.
	shrink := func(count int) {
		for i := range count {
			index := random.IntN(len(spans))
			if i%2 == 0 {
				last := slices.MaxFunc(spans, func(a, b Range[string]) int {
					return strings.Compare(a.Low+a.High, b.Low+b.High)
				})
				index = slices.Index(spans, last)
			}
			_, deleted := ranges.Delete(spans[index].Low, spans[index].High)
			require.True(t, deleted)
			spans = slices.Delete(spans, index, index+1)
			if i%32 == 0 || len(spans) < 40 {
				requireMapStructure(t, &ranges)
			}
		}
	}

	grow(2500)
	require.GreaterOrEqual(t, requireMapStructure(t, &ranges).height, 2)
	shrink(len(spans) / 2)
	grow(1000)
	shrink(len(spans))
	assert.Nil(t, ranges.root)
}

func TestAscendingRangesFillLeaves(t *testing.T) {
	var ranges Map[int, int]
	for i := range 10 * maxEntries {
		ranges.Set(i, i+1, i)
	}
	assert.Equal(t, 10, ranges.root.count)
}

func TestOnlyLastLeafSplitsUnevenly(t *testing.T) {
	var ranges Map[string, *int]
	set := func(low, high int) {
		ranges.Set(testKey(low), testKey(high), nil)
	}
	for i := range 2 * maxEntries * maxEntries {
		set(4*i, 4*i+1)
	}
	first := ranges.root.inner.children[0]
	require.False(t, first.isLeaf())

	leaf := first.inner.children[first.count-1]
	require.Equal(t, maxEntries, leaf.count)
	afterLast := leaf.lows[leaf.count-1]
	ranges.Set(afterLast+"x", afterLast+"y", nil)
	requireMapStructure(t, &ranges)
}

// cutOff sets the pointers to all children that no matching range is stored under to nil.
func cutOff(n *node[int, int], mustEnter func(low, high int) bool) {
	if n.isLeaf() {
		return
	}
	for i := range n.count {
		if !mustEnter(n.lows[i], n.highs[i]) {
			n.inner.children[i] = nil
			continue
		}
		cutOff(n.inner.children[i], mustEnter)
	}
}

func TestQueriesSkipOtherChildren(t *testing.T) {
	newMap := func() *Map[int, int] {
		ranges := new(Map[int, int])
		for i := range 3000 {
			ranges.Set(i, i+2, i)
		}
		return ranges
	}
	for _, low := range []int{-5, 0, 1234, 2999, 5000} {
		ranges := newMap()
		cutOff(ranges.root, func(first, last int) bool { return first <= low && last > low })
		assert.NotPanics(t, func() {
			for range ranges.Containing(low) {
				continue
			}
		}, "containing %d", low)

		ranges = newMap()
		cutOff(ranges.root, func(first, last int) bool { return first < low+90 && last > low })
		assert.NotPanics(t, func() {
			for range ranges.Overlapping(low, low+90) {
				continue
			}
		}, "overlapping %d", low)
	}
}

func TestDeletedValueIsNotKeptAlive(t *testing.T) {
	var ranges Map[int, *[64]int]
	for i := range 100 {
		ranges.Set(i, i+1, new([64]int))
	}
	value, found := ranges.Get(50, 51)
	require.True(t, found)
	deleted := weak.Make(value)
	ranges.Delete(50, 51)

	runtime.GC()
	assert.Nil(t, deleted.Value())
	runtime.KeepAlive(&ranges)
}

func TestEvenDivisionStoresEqualHighAgain(t *testing.T) {
	var ranges Map[string, *int]
	for i := range 3 * maxEntries {
		ranges.Set(testKey(i), testKey(1000), nil)
	}
	for i := range maxEntries + minEntries {
		_, deleted := ranges.Delete(testKey(i), testKey(1000))
		require.True(t, deleted)
		requireMapStructure(t, &ranges)
	}
}

func TestDeletedKeyIsNotKeptAlive(t *testing.T) {
	longKey := func(position int) string {
		return strings.Repeat("k", 100) + testKey(position)
	}
	var ranges Map[string, int]
	set := func(low, high int) {
		ranges.Set(longKey(low), longKey(high), 0)
	}
	for i := range maxEntries {
		set(10*i, 10*i+1)
	}
	set(5, 6)
	require.Equal(t, 2, ranges.root.count)

	// Both ranges end at equal strings. The root keeps the one that it stored first. This setup
	// follows the current rules for inserts and splits, and has to change with them.
	set(149, 999)
	set(1, 999)
	stored := weak.Make(unsafe.StringData(ranges.root.highs[0]))
	for i := range 14 {
		set(21+i, 50)
	}
	require.Equal(t, 3, ranges.root.count, "the first leaf did not split")

	_, deleted := ranges.Delete(longKey(149), longKey(999))
	require.True(t, deleted)
	runtime.GC()
	assert.Nil(t, stored.Value())
	runtime.KeepAlive(&ranges)
}
