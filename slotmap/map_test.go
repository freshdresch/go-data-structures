package slotmap_test

import (
	"runtime"
	"sync"
	"testing"
	"weak"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/freshdresch/go-data-structures/slotmap"
)

func TestKeyOfLargerMapFindsNothing(t *testing.T) {
	t.Parallel()
	var small, large slotmap.Map[int]
	small.Insert(1)
	var last slotmap.Key[int]
	for range 100 {
		last = large.Insert(1)
	}
	_, found := small.Get(last)
	assert.False(t, found)
}

func TestLoopEndsWhileBodyInserts(t *testing.T) {
	t.Parallel()
	var entries slotmap.Map[int]
	entries.Insert(0)
	passes := 0
	for range entries.All() {
		// These need more than one page, so the loop never catches up with the last one.
		for range 100 {
			entries.Insert(0)
		}
		passes++
		require.LessOrEqual(t, passes, 1000)
	}
}

func TestIteratorReadsMapInEachLoop(t *testing.T) {
	t.Parallel()
	var entries slotmap.Map[int]
	all := entries.All()
	for want := range 3 {
		visited := 0
		for range all {
			visited++
		}
		assert.Equal(t, want, visited)
		entries.Insert(0)
	}
}

func TestDeletedValuesCanBeFreed(t *testing.T) {
	t.Parallel()
	var entries slotmap.Map[*[64]int]
	insert := func() (slotmap.Key[*[64]int], weak.Pointer[[64]int]) {
		value := new([64]int)
		return entries.Insert(value), weak.Make(value)
	}
	deletedKey, deleted := insert()
	_, cleared := insert()

	entries.Delete(deletedKey)
	runtime.GC()
	assert.Nil(t, deleted.Value())
	assert.NotNil(t, cleared.Value())

	entries.Clear()
	runtime.GC()
	assert.Nil(t, cleared.Value())
	runtime.KeepAlive(&entries)
}

func TestLookupsReuseAndLoopsDoNotAllocate(t *testing.T) {
	if testing.CoverMode() == "atomic" {
		t.Skip("atomic coverage together with -race keeps the iterators from being inlined")
	}

	var entries slotmap.Map[int]
	key := entries.Insert(1)
	for range 200 {
		entries.Insert(1)
	}
	sum := 0
	allocations := testing.AllocsPerRun(10, func() {
		value, _ := entries.Get(key)
		pointer, _ := entries.Pointer(key)
		sum += value + *pointer
		entries.Delete(key)
		key = entries.Insert(1)
		for _, value := range entries.All() {
			sum += *value
		}
	})
	assert.Zero(t, allocations)
	assert.NotZero(t, sum)
}

func TestConcurrentLookupsAndLoops(t *testing.T) {
	t.Parallel()
	const goroutines, rounds = 4, 100
	var entries slotmap.Map[int]
	shared := entries.Insert(7)
	owned := make([]slotmap.Key[int], 0, goroutines)
	for range goroutines {
		owned = append(owned, entries.Insert(0))
	}

	var users sync.WaitGroup
	for _, key := range owned {
		users.Go(func() {
			for range rounds {
				counter, _ := entries.Pointer(key)
				*counter++
				value, _ := entries.Get(shared)
				assert.Equal(t, 7, value)
				visited := 0
				for range entries.All() {
					visited++
				}
				assert.Equal(t, entries.Len(), visited)
			}
		})
	}
	users.Wait()
	for _, key := range owned {
		value, _ := entries.Get(key)
		assert.Equal(t, rounds, value)
	}
}

func TestPointersStayUsableWhileMapChanges(t *testing.T) {
	t.Parallel()
	const goroutines, rounds = 4, 100
	var entries slotmap.Map[int]
	counters := make([]*int, 0, goroutines)
	for range goroutines {
		counter, _ := entries.Pointer(entries.Insert(0))
		counters = append(counters, counter)
	}

	var users sync.WaitGroup
	for _, counter := range counters {
		users.Go(func() {
			for range rounds {
				*counter++
			}
		})
	}
	// The inserts need more than one page.
	for range rounds {
		entries.Delete(entries.Insert(0))
		entries.Insert(0)
	}
	users.Wait()
	for _, counter := range counters {
		assert.Equal(t, rounds, *counter)
	}
}
