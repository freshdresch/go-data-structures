package buzztree

import (
	"fmt"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func sortedKey(position int) string {
	return fmt.Sprintf("tenant-0001/orders/%08d", position)
}

// newSortedMap inserts in order, so that every node except the last one on each level is full.
func newSortedMap(size int) *Map[string, int] {
	tree := &Map[string, int]{}
	for i := range size {
		tree.Set(sortedKey(i), i)
	}
	return tree
}

func sortedContents(size int) contents[int] {
	var result contents[int]
	for i := range size {
		result.set(sortedKey(i), i)
	}
	return result
}

// levelSizes returns the sizes of the nodes at a height, where the leaves are at 0.
func levelSizes(tree *Map[string, int], height int) []int {
	nodes := []unsafe.Pointer{tree.root}
	for range tree.height - height {
		var children []unsafe.Pointer
		for _, node := range nodes {
			parent := (*inner)(node)
			children = append(children, parent.children[:parent.childCount]...)
		}
		nodes = children
	}

	sizeOf := innerSize
	if height == 0 {
		sizeOf = leafSize[int]
	}
	var sizes []int
	for _, node := range nodes {
		sizes = append(sizes, sizeOf(node))
	}
	return sizes
}

// mergeLevel has units of what one node counts, an entry or a full leaf. A full leaf disappears
// only when its last key is deleted, because its full neighbors are too large to merge with.
type mergeLevel struct {
	name                         string
	height                       int // levels below the nodes
	entriesPerUnit               int
	fullSize, minSize, maxMerged int
}

// shrink deletes the last units of a node that has from units.
func (l mergeLevel) shrink(tree *Map[string, int], node, from, to int) {
	start := node * l.fullSize * l.entriesPerUnit
	for i := to * l.entriesPerUnit; i < from*l.entriesPerUnit; i++ {
		tree.Delete(sortedKey(start + i))
	}
}

func TestMergeLimits(t *testing.T) {
	levels := []mergeLevel{
		{
			name:           "leaves",
			height:         0,
			entriesPerUnit: 1,
			fullSize:       maxEntries,
			minSize:        minEntries,
			maxMerged:      maxMergedEntries,
		},
		{
			name:           "inner nodes",
			height:         1,
			entriesPerUnit: maxEntries,
			fullSize:       maxChildren,
			minSize:        minChildren,
			maxMerged:      maxMergedChildren,
		},
	}
	for _, level := range levels {
		full, small := level.fullSize, level.minSize-1
		fits := level.maxMerged - small
		tests := []struct {
			name          string
			before, after []int
			shrinking     int // index of the node that loses one unit
		}{
			{"right fits", []int{small + 1, fits}, []int{small + fits}, 0},
			{"left fits", []int{fits, small + 1}, []int{small + fits}, 1},
			{"only right fits", []int{full, small + 1, fits}, []int{full, small + fits}, 1},
			{"right is too large", []int{small + 1, fits + 1}, []int{small, fits + 1}, 0},
			{"left is too large", []int{fits + 1, small + 1}, []int{fits + 1, small}, 1},
			{"not small enough", []int{small + 2, fits - 1}, []int{small + 1, fits - 1}, 0},
			{
				// The third node would fit the fourth, but only the node that shrank can merge.
				"small node between large neighbors",
				[]int{full, small + 1, fits + 1, small - 1},
				[]int{full, small, fits + 1, small - 1},
				1,
			},
		}
		for _, tc := range tests {
			t.Run(level.name+"/"+tc.name, func(t *testing.T) {
				tree := newSortedMap(len(tc.before) * full * level.entriesPerUnit)
				for node := len(tc.before) - 1; node >= 0; node-- {
					level.shrink(tree, node, full, tc.before[node])
				}
				require.Equal(t, tc.before, levelSizes(tree, level.height))

				clone := tree.Clone()
				size := tc.before[tc.shrinking]
				level.shrink(tree, tc.shrinking, size, size-1)
				checkMap(t, tree)
				assert.Equal(t, tc.after, levelSizes(tree, level.height))
				path, _ := tree.descend(nil, sortedKey(tc.shrinking*full*level.entriesPerUnit))
				for _, current := range path {
					assert.Same(t, tree.owner, current.node.owner, "the next write must not copy")
				}
				checkMap(t, clone)
				assert.Equal(t, tc.before, levelSizes(clone, level.height))
			})
		}
	}
}

func TestInnerSplitAtEverySlot(t *testing.T) {
	const size, half = maxEntries * maxChildren, maxChildren / 2
	full := newSortedMap(size)
	require.Equal(t, []int{maxChildren}, levelSizes(full, 1))
	for slot := range maxChildren {
		key := sortedKey(slot*maxEntries+maxEntries/2) + "/new"
		tree := full.Clone()
		tree.Set(key, -1)
		checkMap(t, tree)
		for i := range size {
			require.Equal(t, i, tree.Get(sortedKey(i)), "slot %d", slot)
		}
		require.Equal(t, -1, tree.Get(key), "slot %d", slot)

		want := []int{half, half + 1}
		switch {
		case slot == maxChildren-1:
			want = []int{maxChildren, 1}
		case slot < half:
			want = []int{half + 1, half}
		}
		require.Equal(t, want, levelSizes(tree, 1), "slot %d", slot)
	}
	checkView(t, "the original", full, sortedContents(size))
}

func TestInsertKeyEqualToSeparator(t *testing.T) {
	var tree Map[string, int]
	for i := range maxEntries {
		tree.Set(sortedKey(i)+"/order", i)
	}
	// The split makes this key the separator, and it belongs to the right leaf.
	key := sortedKey(maxEntries / 2)
	tree.Set(key, -1)
	require.Equal(t, key, (*inner)(tree.root).separators[0])
	checkMap(t, &tree)
	assert.Equal(t, -1, tree.Get(key))
}

func TestAppendSplitOnlyAtEndOfMap(t *testing.T) {
	tree := newSortedMap(3 * maxEntries)
	// This key goes to the end of the first leaf. An append split there would leave a tiny leaf.
	tree.Set(sortedKey(maxEntries-1)+"/new", -1)
	const half = maxEntries / 2
	assert.Equal(t, []int{half, half + 1, maxEntries, maxEntries}, levelSizes(tree, 0))
}

func TestAppendSplitKeepsSharedLeaf(t *testing.T) {
	const size = 2 * maxEntries
	tree := newSortedMap(size)
	clone := tree.Clone()
	fullLeaf := (*inner)(tree.root).children[1]

	clone.Set(sortedKey(size), size)
	require.Equal(t, []int{maxEntries, maxEntries, 1}, levelSizes(clone, 0))
	assert.Equal(t, fullLeaf, (*inner)(clone.root).children[1])
	assert.Equal(t, fullLeaf, (*inner)(tree.root).children[1])
}
