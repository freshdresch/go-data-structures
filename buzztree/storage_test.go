package buzztree

import (
	"math/rand/v2"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestAppendSplitOfSharedSmallLeaf appends to both maps that share a full small leaf. Each map then
// has its own copy of that leaf, and at most one copy can append to the shared buffer.
func TestAppendSplitOfSharedSmallLeaf(t *testing.T) {
	original := newModelClone[string, int]()
	set := func(target *modelClone[string, int], position int) {
		target.tree.Set(sortedKey(position), position)
		target.model.set(sortedKey(position), position)
	}
	// The odd positions stay free for later inserts.
	for i := range maxEntries {
		set(original, 2*i)
	}
	shared := (*leaf[int])(original.tree.root)
	require.True(t, shared.small)
	// Without room for one more key, neither map would append to the shared buffer.
	shared.rebuildBuffer(shared.liveBytes + len(sortedKey(0)))

	clones := []*modelClone[string, int]{original, original.clone()}
	for _, clone := range clones {
		set(clone, 2*maxEntries)
		converted := (*leaf[int])((*inner)(clone.tree.root).children[0])
		assert.Same(t, clone.tree.owner, converted.owner, "the map must own the converted leaf")
	}
	for i, clone := range clones {
		clone.tree.Delete(sortedKey(0))
		clone.model.remove(sortedKey(0))
		set(clone, 2*i+1)
	}

	checkBuffers(t, clones[0].tree, clones[1].tree)
	maker := &keyMaker{random: rand.New(rand.NewPCG(1, 1))}
	for _, clone := range clones {
		clone.check(t, maker)
	}
}

func TestSizeForGrowth(t *testing.T) {
	assert.Equal(t, maxBufferGrowthPercent, sizeForGrowth(100, 1, 64), "limit")
	assert.Equal(t, min(128, maxBufferGrowthPercent), sizeForGrowth(100, 50, 64), "full leaf")
	assert.Equal(t, 125, sizeForGrowth(100, 64, 64), "spare quarter")
}

func TestSteadyChurnKeepsBuffer(t *testing.T) {
	for _, size := range []int{maxEntries * 5 / 8, maxEntries + 1} {
		tree := newSortedMap(size)
		builds, node := 0, tree.findLeaf(sortedKey(0))
		for i := range 2 * maxEntries {
			before := unsafe.SliceData(node.buffer)
			key := sortedKey(i % len(node.heads))
			tree.Delete(key)
			tree.Set(key, i)
			if unsafe.SliceData(node.buffer) != before {
				builds++
			}
		}
		assert.Less(t, builds, maxEntries/4, "map of %d keys", size)
		assert.LessOrEqual(t, cap(node.buffer), node.liveBytes*5/4, "map of %d keys", size)
	}
}

func TestMiddleSplitGivesHalvesEqualRoom(t *testing.T) {
	tree := newSortedMap(maxEntries + 1)
	// The first insert can rebuild the buffer, but then the second leaves deleted bytes in it.
	for range 2 {
		tree.Delete(sortedKey(0))
		tree.Set(sortedKey(0), 0)
	}
	tree.Set(sortedKey(maxEntries/2)+"/new", 0)
	left, right := tree.findLeaf(sortedKey(0)), tree.findLeaf(sortedKey(maxEntries/2))
	require.NotSame(t, left, right)
	assert.Equal(t, cap(left.buffer), cap(right.buffer))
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

func TestStoredStringsHaveOwnMemory(t *testing.T) {
	t.Run("long key", func(t *testing.T) {
		var tree Map[string, int]
		key := longKey(0)
		tree.Set(key, 0)
		stored, _, _ := tree.Min()
		require.Equal(t, key, stored)
		assert.NotSame(t, unsafe.StringData(key), unsafe.StringData(stored))
	})

	// A separator is a prefix of the first key to its right, so shared memory would start at the same
	// address.
	t.Run("separator of an append split", func(t *testing.T) {
		tree := newSortedMap(maxEntries)
		key := sortedKey(maxEntries)
		tree.Set(key, 0)
		separator := (*inner)(tree.root).separators[0]
		stored, _ := tree.Nth(maxEntries)
		require.True(t, strings.HasPrefix(key, separator))
		assert.NotSame(t, unsafe.StringData(key), unsafe.StringData(separator))
		assert.NotSame(t, unsafe.StringData(stored), unsafe.StringData(separator))
	})

	t.Run("separator of a middle split", func(t *testing.T) {
		tree := newSortedMap(maxEntries)
		inOldLeaf, _ := tree.Nth(maxEntries / 2)
		tree.Set(sortedKey(0)+"/new", 0)
		separator := (*inner)(tree.root).separators[0]
		inNewLeaf := (*leaf[int])((*inner)(tree.root).children[1]).key(0)
		require.True(t, strings.HasPrefix(inOldLeaf, separator))
		require.Equal(t, inOldLeaf, inNewLeaf)
		assert.NotSame(t, unsafe.StringData(inOldLeaf), unsafe.StringData(separator))
		assert.NotSame(t, unsafe.StringData(inNewLeaf), unsafe.StringData(separator))
	})
}

// trackedValue holds a pointer and is larger than 16 bytes. Go packs smaller objects without
// pointers together and frees them together.
type trackedValue struct {
	id  int
	key string
}

// valueTracker stores values in a map and records which ones the garbage collector freed.
type valueTracker struct {
	tree  Map[string, *trackedValue]
	freed []*atomic.Bool // by the id of the value
}

func (v *valueTracker) set(key string) {
	value := &trackedValue{id: len(v.freed), key: key}
	freed := new(atomic.Bool)
	v.freed = append(v.freed, freed)
	runtime.AddCleanup(value, func(freed *atomic.Bool) { freed.Store(true) }, freed)
	v.tree.Set(key, value)
}

func (v *valueTracker) deleteRange(t *testing.T, from, to int) {
	t.Helper()
	for i := from; i < to; i++ {
		_, deleted := v.tree.Delete(sortedKey(i))
		require.True(t, deleted)
	}
}

func (v *valueTracker) leafCount() int {
	return (*inner)(v.tree.root).childCount
}

// check verifies that the values in the map are alive and that every other value is freed.
func (v *valueTracker) check(t *testing.T) {
	t.Helper()
	isLive := make([]bool, len(v.freed))
	for i := range v.tree.Len() {
		key, value := v.tree.Nth(i)
		require.Equal(t, key, value.key)
		isLive[value.id] = true
	}

	// Cleanups run on another goroutine some time after a collection.
	require.Eventually(t, func() bool {
		runtime.GC()
		for id, freed := range v.freed {
			if !isLive[id] && !freed.Load() {
				return false
			}
		}
		return true
	}, 10*time.Second, time.Millisecond, "a removed value is still reachable")
	for id, freed := range v.freed {
		require.False(t, isLive[id] && freed.Load(), "live value %d was freed", id)
	}
	runtime.KeepAlive(v)
}

func TestLiveIteratorDoesNotKeepRemovedValues(t *testing.T) {
	tracker := &valueTracker{}
	for i := range 2 * maxEntries {
		tracker.set(sortedKey(i))
	}
	require.Equal(t, 1, tracker.tree.height)

	steps := 0
	for range tracker.tree.All() {
		steps++
		switch steps {
		case 1:
			// The new tree is a single leaf, so it is lower than the old one.
			tracker.tree.Clear()
			for i := 1; i <= 3; i++ {
				tracker.set(sortedKey(i))
			}
		case 2:
			tracker.check(t)
		}
	}
	require.Equal(t, 4, steps)
}

func TestRemovedValuesAreFreed(t *testing.T) {
	tracker := &valueTracker{}
	for i := range 2 * maxEntries {
		tracker.set(sortedKey(i))
	}
	// Deleting the last entry of a leaf moves no other value into its slot.
	tracker.deleteRange(t, 2*maxEntries-2, 2*maxEntries)
	tracker.check(t)

	// The first leaf is full, and the map owns it, so the split cuts it in place.
	const half = maxEntries / 2
	tracker.set(sortedKey(half) + "/new")
	require.Equal(t, 3, tracker.leafCount(), "leaves after a middle split")
	tracker.deleteRange(t, half, half+2)
	tracker.check(t)

	// The first two leaves merge when the first one is small enough.
	next := 0
	for tracker.leafCount() == 3 {
		tracker.deleteRange(t, next, next+1)
		next++
	}
	require.Less(t, next, half, "the first leaf must merge before it is empty")
	tracker.deleteRange(t, next, next+2)
	tracker.deleteRange(t, half+2, half+4)
	tracker.check(t)

	tracker.tree.Clear()
	tracker.check(t)
}
