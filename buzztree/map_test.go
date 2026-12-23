package buzztree

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestInsertIntoLastFullLeaf(t *testing.T) {
	const size = maxEntries * maxChildren
	// This key belongs in the middle of the last leaf.
	newKey := sortedKey(size-maxEntries/2) + "/new"

	for _, withClone := range []bool{false, true} {
		name := "without a clone"
		if withClone {
			name = "with a clone"
		}
		t.Run(name, func(t *testing.T) {
			tree := newSortedMap(size)
			var clone *Map[string, int]
			if withClone {
				clone = tree.Clone()
			}

			_, replaced := tree.Set(newKey, -1)
			assert.False(t, replaced)
			checkMap(t, tree)
			assert.Equal(t, size-maxEntries/2+1, tree.Index(newKey))
			assert.Equal(t, 2, tree.height)
			assert.Equal(t, []int{maxChildren, 1}, rootChildSizes(tree))

			if withClone {
				checkMap(t, clone)
				checkBuffers(t, tree, clone)
				assert.Equal(t, size, clone.Len())
				assert.False(t, clone.Contains(newKey))
			}
		})
	}
}

func TestDeleteMissingKeyChangesNothing(t *testing.T) {
	tree := newSortedMap(maxEntries * maxChildren)
	clone := tree.Clone()
	root, changes := tree.root, tree.changes

	_, deleted := tree.Delete("missing")
	assert.False(t, deleted)
	assert.Equal(t, root, tree.root)
	assert.Equal(t, changes, tree.changes)
	assert.Equal(t, root, clone.root)
}

func TestNilMapPanics(t *testing.T) {
	var missing *Map[string, int]
	calls := map[string]func(){
		"Set":      func() { missing.Set("a", 1) },
		"Get":      func() { missing.Get("a") },
		"Lookup":   func() { missing.Lookup("a") },
		"Contains": func() { missing.Contains("a") },
		"Delete":   func() { missing.Delete("a") },
		"Len":      func() { missing.Len() },
		"Clear":    func() { missing.Clear() },
		"Clone":    func() { missing.Clone() },
		"Min":      func() { missing.Min() },
		"Max":      func() { missing.Max() },
		"Nth":      func() { missing.Nth(0) },
		"Index":    func() { missing.Index("a") },
		"All":      func() { missing.All() },
		"Backward": func() { missing.Backward() },
		"Keys":     func() { missing.Keys() },
		"Values":   func() { missing.Values() },
		"From":     func() { missing.From("a") },
		"Above":    func() { missing.Above("a") },
		"To":       func() { missing.To("a") },
		"Below":    func() { missing.Below("a") },
		"Prefix":   func() { missing.Prefix("a") },
	}
	for name, call := range calls {
		assert.Panics(t, call, name)
	}
}

func TestNthPanicsOutOfRange(t *testing.T) {
	tree := newSortedMap(3)
	assert.PanicsWithValue(t, "buzztree: index 3 is out of range for length 3", func() {
		tree.Nth(3)
	})
	assert.PanicsWithValue(t, "buzztree: index -1 is out of range for length 3", func() {
		tree.Nth(-1)
	})
}

func TestClear(t *testing.T) {
	tree := newSortedMap(maxEntries * 2)
	clone := tree.Clone()
	changes := tree.changes

	tree.Clear()
	checkMap(t, tree)
	assert.Zero(t, tree.Len())
	assert.False(t, tree.Contains(sortedKey(0)))
	assert.Greater(t, tree.changes, changes)

	tree.Set("a", 1)
	checkMap(t, tree)
	assert.Equal(t, 1, tree.Get("a"))
	checkMap(t, clone)
	assert.Equal(t, maxEntries*2, clone.Len())
}

func TestCloneOfEmptyMap(t *testing.T) {
	var original Map[string, int]
	first := original.Clone()
	second := first.Clone()

	original.Set("a", 1)
	first.Set("b", 2)
	checkMap(t, &original)
	checkMap(t, first)
	checkMap(t, second)
	assert.Equal(t, 1, original.Get("a"))
	assert.False(t, original.Contains("b"))
	assert.Equal(t, 2, first.Get("b"))
	assert.False(t, first.Contains("a"))
	assert.Zero(t, second.Len())
}

func TestAllocations(t *testing.T) {
	const runs = 100
	small, large := newSortedMap(1), newSortedMap(maxEntries*maxChildren+1)
	require.Equal(t, 2, large.height)
	key := sortedKey(maxEntries)

	assert.Zero(t, testing.AllocsPerRun(runs, func() {
		var empty Map[string, int]
		empty.Get(key)
		empty.Delete(key)
	}), "an empty map")
	assert.Zero(t, testing.AllocsPerRun(runs, func() {
		large.Set(key, 1)
	}), "replacing a value in an owned node")

	cloneAndWrite := func(source *Map[string, int], writes int) float64 {
		var clone *Map[string, int]
		return testing.AllocsPerRun(runs, func() {
			clone = source.Clone()
			for i := range writes {
				clone.Set(key, i)
			}
		})
	}
	cloneOnly := cloneAndWrite(large, 0)
	assert.Equal(t, cloneAndWrite(small, 0), cloneOnly, "Clone of a small and a large map")
	nodesPerPath := float64(large.height + 1)
	assert.Equal(t, cloneOnly+nodesPerPath, cloneAndWrite(large, 1), "first write after Clone")
	assert.Equal(t, cloneOnly+nodesPerPath, cloneAndWrite(large, 2), "second write after Clone")

	// The clone above left every node shared.
	assert.Zero(t, testing.AllocsPerRun(runs, func() {
		large.Delete("missing")
	}), "deleting a missing key right after Clone")
}

// TestConcurrentClones writes to a map and to a clone of its clone while two goroutines read a
// third clone. The race detector reports a write to a node that the maps share.
func TestConcurrentClones(t *testing.T) {
	const size, stride = maxEntries * maxChildren, maxEntries
	original := newSortedMap(size)
	first := original.Clone()
	second := first.Clone()
	reader := original.Clone()

	// The inserts split every leaf and the root. The deletes shrink all nodes evenly, so that leaves
	// and then inner nodes merge.
	write := func(tree *Map[string, int], value int) {
		// This copies every other leaf before it splits. The others are still shared when they split.
		for i := 0; i < size; i += 2 * maxEntries {
			tree.Set(sortedKey(i), value)
		}
		for i := range size {
			tree.Set(sortedKey(i)+"/new", value)
			tree.Set(sortedKey(i), value)
		}
		assert.Equal(t, 2, tree.height)
		for offset := range stride {
			for i := offset; i < size; i += stride {
				tree.Delete(sortedKey(i))
				if offset > 0 {
					tree.Delete(sortedKey(i) + "/new")
				}
			}
		}
		assert.Less(t, tree.height, 2)
	}
	read := func() {
		for i := range size {
			key, value := reader.Nth(i)
			if value != i || reader.Get(key) != i || reader.Index(key) != i {
				assert.Fail(t, "wrong entry", "position %d: got %q, %d", i, key, value)
				return
			}
		}
	}

	var workers sync.WaitGroup
	workers.Go(func() { write(original, -1) })
	workers.Go(func() { write(second, -2) })
	workers.Go(read)
	workers.Go(read)
	workers.Wait()

	for tree, value := range map[*Map[string, int]]int{original: -1, second: -2} {
		checkMap(t, tree)
		require.Equal(t, size/stride, tree.Len())
		for i := range tree.Len() {
			key, got := tree.Nth(i)
			assert.Equal(t, sortedKey(i*stride)+"/new", key)
			assert.Equal(t, value, got)
		}
	}
	for _, tree := range []*Map[string, int]{first, reader} {
		checkMap(t, tree)
		require.Equal(t, size, tree.Len())
		for i := range size {
			require.Equal(t, i, tree.Get(sortedKey(i)))
		}
	}
	checkBuffers(t, original, first, second, reader)
}

// TestConcurrentStructureChanges changes the structure around shared leaves in one goroutine while
// another one reads a clone. Under the race detector, it fails if the change writes to them.
func TestConcurrentStructureChanges(t *testing.T) {
	t.Run("merge of two shared leaves", func(t *testing.T) {
		tree := newSortedMap(3 * maxEntries)
		// One entry more than fits with the first leaf, until that leaf loses one.
		neighbor := maxMergedEntries - minEntries + 1
		for node, size := range []int{minEntries, neighbor} {
			for i := size; i < maxEntries; i++ {
				tree.Delete(sortedKey(node*maxEntries + i))
			}
		}
		require.Equal(t, []int{minEntries, neighbor, maxEntries}, rootChildSizes(tree))

		changeDuringReads(t, tree, func() { tree.Delete(sortedKey(0)) })
		assert.Equal(t, []int{maxMergedEntries, maxEntries}, rootChildSizes(tree))
	})

	t.Run("append split after a shared leaf", func(t *testing.T) {
		tree := newSortedMap(2 * maxEntries)
		changeDuringReads(t, tree, func() { tree.Set(sortedKey(2*maxEntries), 0) })
		assert.Equal(t, []int{maxEntries, maxEntries, 1}, rootChildSizes(tree))
	})
}

// changeDuringReads clones tree, then calls change while another goroutine reads the clone.
func changeDuringReads(t *testing.T, tree *Map[string, int], change func()) {
	t.Helper()
	clone := tree.Clone()
	size := clone.Len()

	var workers sync.WaitGroup
	workers.Go(change)
	workers.Go(func() {
		count := 0
		for key, value := range clone.All() {
			assert.Equal(t, value, clone.Get(key))
			count++
		}
		assert.Equal(t, size, count)
	})
	workers.Wait()
	checkMap(t, tree)
	checkMap(t, clone)
}
