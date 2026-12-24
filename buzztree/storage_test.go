package buzztree

import (
	"runtime"
	"strings"
	"testing"
	"time"
	"unsafe"
	"weak"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Each map gets its own copy of the leaf, and at most one copy can append to the shared buffer.
func TestAppendSplitOfSharedSmallLeaf(t *testing.T) {
	original := newSortedMap(maxEntries)
	shared := (*leaf[int])(original.root)
	require.True(t, shared.small)
	require.Greater(t, cap(shared.buffer), len(shared.buffer), "an insert must fit the buffer")

	trees := []*Map[string, int]{original, original.Clone()}
	for _, tree := range trees {
		tree.Set(sortedKey(maxEntries), maxEntries)
	}
	checkBuffers(t, trees...)
	for _, tree := range trees {
		checkMap(t, tree)
		checkView(t, "map", tree, sortedContents(maxEntries+1))
	}
}

func longKey(position int) string {
	return strings.Repeat("k", maxInlineKeySize) + sortedKey(position)
}

func TestLongKeysReusePlaces(t *testing.T) {
	const size = 3
	var tree Map[string, int]
	for i := range size {
		tree.Set(longKey(i), i)
	}
	for i := range 2 * maxEntries {
		tree.Delete(longKey(i))
		tree.Set(longKey(i+size), i)
	}
	assert.Len(t, (*leaf[int])(tree.root).longKeys, size)
}

func TestSmallLeafBufferStaysWithinLimit(t *testing.T) {
	var tree Map[string, int]
	for i := range maxEntries {
		position := sortedKey(i)
		tree.Set(strings.Repeat("k", maxInlineKeySize-len(position))+position, i)
	}
	checkMap(t, &tree)
}

func TestStoredStringsHaveOwnMemory(t *testing.T) {
	var tree Map[string, int]
	key := longKey(0)
	tree.Set(key, 0)
	stored, _, _ := tree.Min()
	require.Equal(t, key, stored)
	assert.NotSame(t, unsafe.StringData(key), unsafe.StringData(stored))

	// A separator is a prefix of the first key to its right, so shared memory would start at the
	// same address.
	split := newSortedMap(maxEntries)
	key = sortedKey(maxEntries)
	split.Set(key, 0)
	separator := (*inner)(split.root).separators[0]
	require.True(t, strings.HasPrefix(key, separator))
	assert.NotSame(t, unsafe.StringData(key), unsafe.StringData(separator))
}

func TestLiveIteratorDoesNotKeepRemovedValues(t *testing.T) {
	var tree Map[string, *contents[int]]
	for i := range 2 * maxEntries {
		tree.Set(sortedKey(i), &contents[int]{})
	}
	require.Equal(t, 1, tree.height)
	_, last, _ := tree.Max()
	removed := weak.Make(last)

	steps := 0
	for range tree.All() {
		steps++
		switch steps {
		case 1:
			// The new tree is a single leaf, so it is lower than the old one.
			tree.Clear()
			tree.Set(sortedKey(1), &contents[int]{})
		case 2:
			assert.Eventually(t, func() bool {
				runtime.GC()
				return removed.Value() == nil
			}, 10*time.Second, time.Millisecond, "a removed value is still reachable")
		}
	}
	require.Equal(t, 2, steps)
}
