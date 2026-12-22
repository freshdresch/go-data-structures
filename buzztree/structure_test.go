package buzztree

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func sortedKey(position int) string {
	return fmt.Sprintf("tenant-0001/orders/%08d", position)
}

// newSortedMap returns a map with the keys sortedKey(0) to sortedKey(size-1), inserted in order, so
// that every node except the last one on each level is full.
func newSortedMap(size int) *Map[string, int] {
	tree := &Map[string, int]{}
	for i := range size {
		tree.Set(sortedKey(i), i)
	}
	return tree
}

// rootChildSizes returns the number of entries or children of each child of the root.
func rootChildSizes(tree *Map[string, int]) []int {
	root := (*inner)(tree.root)
	sizeOf := innerSize
	if tree.height == 1 {
		sizeOf = leafSize[int]
	}
	var sizes []int
	for _, child := range root.children[:root.childCount] {
		sizes = append(sizes, sizeOf(child))
	}
	return sizes
}

func TestSortedInsertsFillLeaves(t *testing.T) {
	tree := newSortedMap(maxEntries * maxChildren)
	checkMap(t, tree)
	require.Equal(t, 1, tree.height)

	sizes := rootChildSizes(tree)
	require.Len(t, sizes, maxChildren)
	for _, size := range sizes {
		assert.Equal(t, maxEntries, size)
	}
}

// mergeLevel describes a tree whose root has two full nodes of one kind below it. A unit is what
// one of these nodes counts, an entry or a full leaf. A full leaf disappears only when its last key
// is deleted, because its full neighbors are too large to merge with.
type mergeLevel struct {
	name           string
	entriesPerUnit int
	fullSize       int
	minSize        int
	maxMergedSize  int
	height         int
	rootSize       func(tree *Map[string, int]) int
}

// deleteUnits deletes the units in [from, to) of one of the two nodes.
func (l mergeLevel) deleteUnits(t *testing.T, tree *Map[string, int], node, from, to int) {
	t.Helper()
	start := node * l.fullSize * l.entriesPerUnit
	for i := from * l.entriesPerUnit; i < to*l.entriesPerUnit; i++ {
		_, deleted := tree.Delete(sortedKey(start + i))
		require.True(t, deleted)
	}
}

func mergeLevels() []mergeLevel {
	return []mergeLevel{
		{
			name:           "leaves",
			entriesPerUnit: 1,
			fullSize:       maxEntries,
			minSize:        minEntries,
			maxMergedSize:  maxMergedEntries,
			height:         1,
			rootSize: func(tree *Map[string, int]) int {
				return leafSize[int](tree.root)
			},
		},
		{
			name:           "inner nodes",
			entriesPerUnit: maxEntries,
			fullSize:       maxChildren,
			minSize:        minChildren,
			maxMergedSize:  maxMergedChildren,
			height:         2,
			rootSize: func(tree *Map[string, int]) int {
				return innerSize(tree.root)
			},
		},
	}
}

func TestMergeLimits(t *testing.T) {
	for _, level := range mergeLevels() {
		for shrinking := range 2 {
			small := level.minSize - 1
			fitting := level.maxMergedSize - small
			t.Run(fmt.Sprintf("%s/node=%d", level.name, shrinking), func(t *testing.T) {
				t.Run("sum at the limit", func(t *testing.T) {
					testMerge(t, level, shrinking, small, fitting, true)
				})
				t.Run("sum above the limit", func(t *testing.T) {
					testMerge(t, level, shrinking, small, fitting+1, false)
				})
				t.Run("smaller one at the minimum", func(t *testing.T) {
					testMerge(t, level, shrinking, small+1, fitting-1, false)
				})
			})
		}
	}
}

// testMerge shrinks one of two full neighbors to otherSize, then the one at index shrinking to
// size, and checks whether the last step merges them.
func testMerge(
	t *testing.T,
	level mergeLevel,
	shrinking int,
	size, otherSize int,
	wantMerge bool,
) {
	t.Helper()
	tree := newSortedMap(2 * level.fullSize * level.entriesPerUnit)
	level.deleteUnits(t, tree, 1-shrinking, otherSize, level.fullSize)
	level.deleteUnits(t, tree, shrinking, size+1, level.fullSize)
	require.Equal(t, level.height, tree.height, "merged too early")

	level.deleteUnits(t, tree, shrinking, size, size+1)
	checkMap(t, tree)
	if wantMerge {
		require.Equal(t, level.height-1, tree.height)
		assert.Equal(t, size+otherSize, level.rootSize(tree))
		return
	}
	wantSizes := []int{otherSize, otherSize}
	wantSizes[shrinking] = size
	require.Equal(t, level.height, tree.height)
	assert.Equal(t, wantSizes, rootChildSizes(tree))
}

// TestSmallNodeStaysBetweenLargeNeighbors shrinks a node that fits neither neighbor. Its right
// neighbor would fit the node after it, but a delete merges only the node that shrank.
func TestSmallNodeStaysBetweenLargeNeighbors(t *testing.T) {
	for _, level := range mergeLevels() {
		t.Run(level.name, func(t *testing.T) {
			small := level.minSize - 1
			rightNeighbor := level.maxMergedSize - small + 1
			last := level.maxMergedSize - rightNeighbor
			require.Positive(t, last)

			tree := newSortedMap(4 * level.fullSize * level.entriesPerUnit)
			level.deleteUnits(t, tree, 3, last, level.fullSize)
			level.deleteUnits(t, tree, 2, rightNeighbor, level.fullSize)
			level.deleteUnits(t, tree, 1, small, level.fullSize)
			checkMap(t, tree)
			assert.Equal(t, []int{level.fullSize, small, rightNeighbor, last}, rootChildSizes(tree))
		})
	}
}

// TestInnerSplitAtEverySlot splits a full inner node by splitting each of its children in turn. The
// new key goes to the right half of the child, so its path leads through the added child.
func TestInnerSplitAtEverySlot(t *testing.T) {
	full := newSortedMap(maxEntries * maxChildren)
	for slot := range maxChildren {
		key := sortedKey(slot*maxEntries+maxEntries/2) + "/new"
		tree := full.Clone()
		before := takeSnapshot(tree, key)
		expected := predictInsert(before, key)
		require.True(t, expected.has(leafMiddleSplit), "slot %d", slot)
		require.Equal(t, 2, expected.height, "slot %d", slot)

		tree.Set(key, slot)
		checkPrediction(t, tree, key, before, expected)
		checkMap(t, tree)
		for i := range full.Len() {
			require.Equal(t, i, tree.Get(sortedKey(i)), "slot %d", slot)
		}
		require.Equal(t, slot, tree.Get(key), "slot %d", slot)
	}
}

func TestAppendSplitKeepsSharedLeaf(t *testing.T) {
	const size = 2 * maxEntries
	tree := newSortedMap(size)
	clone := tree.Clone()
	fullLeaf := (*inner)(tree.root).children[1]

	clone.Set(sortedKey(size), size)
	require.Equal(t, []int{maxEntries, maxEntries, 1}, rootChildSizes(clone))
	assert.Equal(t, fullLeaf, (*inner)(clone.root).children[1])
	assert.Equal(t, fullLeaf, (*inner)(tree.root).children[1])
}

// leafFill returns the share of the entry slots in all leaves that hold an entry.
func leafFill(tree *Map[string, int]) float64 {
	leaves := 0
	eachLeaf(tree.root, tree.height, func(*leaf[int]) { leaves++ })
	return float64(tree.Len()) / float64(leaves*maxEntries)
}

// TestInterleavedRunsFillLeaves inserts keys that ascend within each of several tenants, one key
// per tenant in turn. If every split in the middle of the map were a middle split, the leaves would
// be 52% full.
func TestInterleavedRunsFillLeaves(t *testing.T) {
	const tenants, keysPerTenant = 200, 500
	tree := &Map[string, int]{}
	for i := range keysPerTenant {
		for tenant := range tenants {
			tree.Set(fmt.Sprintf("tenant-%04d/orders/%08d", tenant, i), i)
		}
	}
	checkMap(t, tree)
	fill := leafFill(tree)
	t.Logf("leaves are %.1f%% full", 100*fill)
	assert.Greater(t, fill, 0.75)
}

// TestDescendingKeysAfterFullLeaf inserts keys that descend toward the end of a full leaf. They
// differ in one byte, so each one is less than the separator that a split before it made. A split
// that puts one of them into a new leaf must not repeat for the others.
func TestDescendingKeysAfterFullLeaf(t *testing.T) {
	for _, withClone := range []bool{false, true} {
		t.Run(fmt.Sprintf("clone=%t", withClone), func(t *testing.T) {
			tree := newSortedMap(maxEntries + 1)
			if withClone {
				tree = newSortedMap(maxEntries).Clone()
				tree.Set(sortedKey(maxEntries), maxEntries)
			}
			for i := maxEntries / 2; i > 0; i-- {
				tree.Set(sortedKey(maxEntries-1)+string(rune(i)), i)
			}
			checkMap(t, tree)
			assert.LessOrEqual(t, (*inner)(tree.root).childCount, 4)
		})
	}
}
