package buzztree

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// These methods return before they read the map, so only an explicit check makes them panic.
func TestNilMapPanics(t *testing.T) {
	var missing *Map[string, int]
	calls := map[string]func(){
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

	cloneAnd := func(source *Map[string, int], change func(clone *Map[string, int])) float64 {
		var clone *Map[string, int]
		return testing.AllocsPerRun(runs, func() {
			clone = source.Clone()
			change(clone)
		})
	}
	unchanged := func(*Map[string, int]) {}
	setOnce := func(clone *Map[string, int]) { clone.Set(key, 1) }
	setTwice := func(clone *Map[string, int]) {
		setOnce(clone)
		setOnce(clone)
	}
	deleteAbsent := func(clone *Map[string, int]) { clone.Delete("missing") }

	cloneOnly := cloneAnd(large, unchanged)
	assert.Equal(t, cloneAnd(small, unchanged), cloneOnly, "Clone of a small and a large map")
	assert.Equal(t, cloneOnly, cloneAnd(large, deleteAbsent), "deleting a missing key")
	nodesPerPath := float64(large.height + 1)
	assert.Equal(t, cloneOnly+nodesPerPath, cloneAnd(large, setOnce), "first write after Clone")
	assert.Equal(t, cloneOnly+nodesPerPath, cloneAnd(large, setTwice), "second write after Clone")

	span := large.From(sortedKey(1)).Below(sortedKey(maxEntries * maxChildren))
	assert.Zero(t, testing.AllocsPerRun(runs, func() { span.Len() }), "counting without a walk")
}

// The race detector reports a write to a node that the maps share.
func TestConcurrentClones(t *testing.T) {
	const size, stride = maxEntries * maxChildren, maxEntries
	original := newSortedMap(size)
	first := original.Clone()
	second := first.Clone()
	reader := original.Clone()

	// The inserts split every leaf and the root. The deletes shrink all nodes evenly, so that leaves
	// and then inner nodes merge.
	write := func(tree *Map[string, int], value int) {
		// This copies every other leaf before it splits, and leaves the others shared.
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
		checkView(t, "an unchanged map", tree, sortedContents(size))
	}
	checkBuffers(t, original, first, second, reader)
}

// Under the race detector, this fails if a merge or an append split writes to a shared leaf.
func TestConcurrentStructureChanges(t *testing.T) {
	// The first two leaves merge when the first one loses an entry.
	const size, first, second = 3 * maxEntries, minEntries, maxMergedEntries - minEntries + 1
	tree := newSortedMap(size)
	for i := first; i < maxEntries; i++ {
		tree.Delete(sortedKey(i))
	}
	for i := second; i < maxEntries; i++ {
		tree.Delete(sortedKey(maxEntries + i))
	}
	clone := tree.Clone()

	var workers sync.WaitGroup
	workers.Go(func() {
		tree.Delete(sortedKey(0))
		tree.Set(sortedKey(size), size)
	})
	workers.Go(func() {
		for key, value := range clone.All() {
			assert.Equal(t, value, clone.Get(key))
		}
	})
	workers.Wait()
	checkMap(t, tree)
	checkMap(t, clone)
	assert.Equal(t, []int{maxMergedEntries, maxEntries, 1}, levelSizes(tree, 0))
	assert.Equal(t, []int{first, second, maxEntries}, levelSizes(clone, 0))
	merged := (*leaf[int])((*inner)(tree.root).children[0])
	assert.Same(t, tree.owner, merged.owner, "the next write must not copy")
}
