package orderedmap

import (
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

const (
	largeValueKeys = "tenant"
	largeValueSize = 10_000
)

// footprint is what one measurement found. The heap sizes are for all maps together.
type footprint struct {
	full, afterDelete int64
	collection        time.Duration
}

func BenchmarkFootprint(b *testing.B) {
	sizesOf := func(set keySet) []int {
		if set.name != largeValueKeys {
			return defaultSizes
		}
		return []int{10, 1000, largeValueSize, largestSize}
	}
	forEachRow(b, sizesOf, func(b *testing.B, r row) {
		if r.size == largeValueSize && r.keys.name == largeValueKeys {
			b.Run("values=1KiB", func(b *testing.B) {
				measureFootprint(b, r, func(int) [1024]byte { return [1024]byte{} })
			})
			return
		}
		b.Run("values=int", func(b *testing.B) {
			measureFootprint(b, r, func(i int) int { return i })
		})
		b.Run("values=pointer", func(b *testing.B) {
			measureFootprint(b, r, func(i int) *int { return new(i) })
		})
	})
}

// mapsPerSize returns how many maps to build, so that small maps add up to a heap large enough to
// measure.
func mapsPerSize(size int) int {
	switch size {
	case 10:
		return 10_000
	case 1000:
		return 100
	default:
		return 1
	}
}

func measureFootprint[V any](b *testing.B, r row, value func(int) V) {
	dropSharedMap()
	dropKeys()
	impl := implementations[V]()[r.implIndex]
	maps := make([]orderedMap[V], mapsPerSize(r.size))

	var result footprint
	for b.Loop() {
		result = takeFootprint(impl, maps, r, value)
	}

	entries := len(maps) * r.size
	remaining := len(maps) * (r.size - deletedOf(r.size))
	b.ReportMetric(0, "ns/op")
	b.ReportMetric(float64(result.full)/float64(entries), "B/key")
	b.ReportMetric(float64(result.afterDelete)/float64(remaining), "B/key-after-delete")
	if r.size == largestSize {
		b.ReportMetric(float64(result.collection)/float64(time.Millisecond), "gc-ms")
	}
}

// deletedOf returns how many of size keys the footprint benchmark deletes.
func deletedOf(size int) int {
	return size * 9 / 10
}

// takeFootprint fills maps, measures the heap, deletes most keys, and measures again. It reports
// sizes less those of the heap with no maps.
func takeFootprint[V any](
	impl implementation[V],
	maps []orderedMap[V],
	r row,
	value func(int) V,
) footprint {
	clear(maps)
	emptyHeap := heapBytes()
	emptyCollection := collectionTime()

	fillMaps(impl, maps, r, value)
	var result footprint
	result.full = heapBytes() - emptyHeap
	result.collection = collectionTime() - emptyCollection

	deleteMostKeys(maps, r)
	result.afterDelete = heapBytes() - emptyHeap
	runtime.KeepAlive(maps)
	return result
}

// fillMaps gives every map copies of the keys of its own, so that each implementation pays for
// the key bytes it keeps alive. The source keys die when it returns.
func fillMaps[V any](
	impl implementation[V],
	maps []orderedMap[V],
	r row,
	value func(int) V,
) {
	keys := r.keys.newSource()(r.size)
	for i := range maps {
		m := impl.new()
		for j, key := range keys {
			m.set(strings.Clone(key), value(j))
		}
		maps[i] = m
	}
}

// deleteMostKeys makes the keys again for the deletes, and they die when it returns.
func deleteMostKeys[V any](maps []orderedMap[V], r row) {
	keys := slices.Clone(r.keys.newSource()(r.size))
	// The keys of some sets come in an order that would delete neighbors first.
	shuffle(newRandom(5), keys)
	for _, m := range maps {
		for _, key := range keys[:deletedOf(r.size)] {
			m.remove(key)
		}
	}
}

// heapBytes collects twice, because the first collection only queues some objects to be freed.
func heapBytes() int64 {
	runtime.GC()
	runtime.GC()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return int64(stats.HeapAlloc)
}

// collectionTime returns the median time of 5 collections.
func collectionTime() time.Duration {
	var times [5]time.Duration
	for i := range times {
		start := time.Now()
		runtime.GC()
		times[i] = time.Since(start)
	}
	slices.Sort(times[:])
	return times[len(times)/2]
}
