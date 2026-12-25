package slotmap

import (
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/freshdresch/go-data-structures/slotmap"
)

// BenchmarkMemory drops the keys that insert returns, so it counts only the store's own memory.
func BenchmarkMemory(b *testing.B) {
	memorySizes := []int{100_000, 600_000, 800_000, 1_000_000}
	forEachStore(b, memorySizes, func(b *testing.B, impl implementation, size int) {
		var perEntry float64
		for b.Loop() {
			before := collectAndMeasureHeap()
			entries := impl.newStore()
			for i := range size {
				entries.insert(record{id: uint64(i)})
			}
			perEntry = float64(collectAndMeasureHeap()-before) / float64(size)
			runtime.KeepAlive(entries)
		}
		b.ReportMetric(perEntry, "B/entry")
	})
}

func collectAndMeasureHeap() int64 {
	runtime.GC()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return int64(stats.HeapAlloc)
}

const (
	collectedSize    = 1_000_000
	referencesToEach = 8
)

// linked has 64 bytes, like record, and one pointer.
type linked struct {
	target *uint64
	_      [7]uint64
}

func BenchmarkCollection(b *testing.B) {
	benchmarkCollection(b, "record", record{})
	benchmarkCollection(b, "linked", linked{target: new(uint64)})
}

// benchmarkCollection times a garbage collection while the entries of each implementation and the
// references to them are alive.
func benchmarkCollection[V any](b *testing.B, valueName string, value V) {
	builds := []struct {
		name  string
		build func(value V) (entries, references any)
	}{
		{name: "slotmap", build: referToSlots[V]},
		{name: "gomap", build: referToMapEntries[V]},
		{name: "gomappointers", build: referToPointerMapEntries[V]},
		{name: "pointers", build: referByPointer[V]},
	}
	for _, tc := range builds {
		b.Run(fmt.Sprintf("impl=%s/value=%s", tc.name, valueName), func(b *testing.B) {
			entries, references := tc.build(value)
			for b.Loop() {
				runtime.GC()
			}
			runtime.KeepAlive(entries)
			runtime.KeepAlive(references)
		})
	}
}

func referToSlots[V any](value V) (entries, references any) {
	table := new(slotmap.Map[V])
	keys := make([]slotmap.Key[V], 0, collectedSize*referencesToEach)
	for range collectedSize {
		key := table.Insert(value)
		for range referencesToEach {
			keys = append(keys, key)
		}
	}
	return table, keys
}

func referToMapEntries[V any](value V) (entries, references any) {
	table := make(map[uint64]V)
	keys := make([]uint64, 0, collectedSize*referencesToEach)
	for i := range uint64(collectedSize) {
		table[i] = value
		for range referencesToEach {
			keys = append(keys, i)
		}
	}
	return table, keys
}

func referToPointerMapEntries[V any](value V) (entries, references any) {
	table := make(map[uint64]*V)
	keys := make([]uint64, 0, collectedSize*referencesToEach)
	for i := range uint64(collectedSize) {
		table[i] = new(value)
		for range referencesToEach {
			keys = append(keys, i)
		}
	}
	return table, keys
}

// referByPointer has no table, because the pointers are all that keeps the values.
func referByPointer[V any](value V) (entries, references any) {
	pointers := make([]*V, 0, collectedSize*referencesToEach)
	for range collectedSize {
		stored := new(value)
		for range referencesToEach {
			pointers = append(pointers, stored)
		}
	}
	return nil, pointers
}

// BenchmarkSlowestInsert reports the mean over the fills of each fill's longest insert.
func BenchmarkSlowestInsert(b *testing.B) {
	forEachStore(b, []int{1_000_000}, func(b *testing.B, impl implementation, size int) {
		var total time.Duration
		for b.Loop() {
			entries := impl.newStore()
			var slowest time.Duration
			for i := range size {
				start := time.Now()
				entries.insert(record{id: uint64(i)})
				slowest = max(slowest, time.Since(start))
			}
			total += slowest
		}
		b.ReportMetric(float64(total.Nanoseconds())/float64(b.N), "slowest-ns")
	})
}
