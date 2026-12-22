package orderedmap

import (
	"runtime"
	"runtime/metrics"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const (
	largeValueKeys = "tenant"
	largeValueSize = 10_000
)

// collectionCost is the cost of one garbage collection.
type collectionCost struct {
	wall time.Duration
	// cpu is the time that the collection used on all processors together.
	cpu time.Duration
}

// footprint is what one measurement found. The heap sizes are for all maps together.
type footprint struct {
	full, afterDelete int64
	collection        collectionCost
}

func BenchmarkFootprint(b *testing.B) {
	sizesOf := func(set keySet) []int {
		if set.name != largeValueKeys {
			return onEveryKeySet(set)
		}
		return []int{10, 1000, largeValueSize, largestSize}
	}
	forEachRow(b, sizesOf, func(b *testing.B, spec row) {
		if spec.size == largeValueSize && spec.keys.name == largeValueKeys {
			b.Run("values=1KiB", func(b *testing.B) {
				measureFootprint(b, spec, func(int) [1024]byte { return [1024]byte{} })
			})
			return
		}
		b.Run("values=int", func(b *testing.B) {
			measureFootprint(b, spec, func(index int) int { return index })
		})
		b.Run("values=pointer", func(b *testing.B) {
			measureFootprint(b, spec, func(index int) *int { return new(index) })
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

func measureFootprint[V any](b *testing.B, spec row, value func(int) V) {
	dropSharedMap()
	dropKeys()
	impl := implementations[V]()[spec.implIndex]
	maps := make([]orderedMap[V], mapsPerSize(spec.size))

	var result footprint
	for b.Loop() {
		result = takeFootprint(b, impl, maps, spec, value)
	}

	entries := len(maps) * spec.size
	remaining := len(maps) * (spec.size - deletedOf(spec.size))
	b.ReportMetric(0, "ns/op")
	b.ReportMetric(float64(result.full)/float64(entries), "B/key")
	b.ReportMetric(float64(result.afterDelete)/float64(remaining), "B/key-after-delete")
	if spec.size == spec.keys.limitedSize(largestSize) {
		b.ReportMetric(milliseconds(result.collection.wall), "gc-wall-ms")
		b.ReportMetric(milliseconds(result.collection.cpu), "gc-cpu-ms")
	}
}

func milliseconds(duration time.Duration) float64 {
	return float64(duration) / float64(time.Millisecond)
}

// deletedOf returns how many of size keys the footprint benchmark deletes.
func deletedOf(size int) int {
	return size * 9 / 10
}

// takeFootprint fills maps, measures the heap, deletes most keys, and measures again. It reports
// sizes and collection costs less those of the heap with no maps.
func takeFootprint[V any](
	b *testing.B,
	impl implementation[V],
	maps []orderedMap[V],
	spec row,
	value func(int) V,
) footprint {
	clear(maps)
	emptyHeap := heapBytes()
	emptyCollection := measureCollections(b)

	fillMaps(impl, maps, spec, value)
	var result footprint
	result.full = heapBytes() - emptyHeap
	collection := measureCollections(b)
	result.collection.wall = collection.wall - emptyCollection.wall
	result.collection.cpu = collection.cpu - emptyCollection.cpu

	deleteMostKeys(maps, spec)
	result.afterDelete = heapBytes() - emptyHeap
	runtime.KeepAlive(maps)
	return result
}

// fillMaps gives every map copies of the keys of its own, so that each implementation pays for
// the key bytes it keeps alive. The source keys die when it returns.
func fillMaps[V any](
	impl implementation[V],
	maps []orderedMap[V],
	spec row,
	value func(int) V,
) {
	keySets := rotation[[]string]{values: rebuildKeys(spec.keys, spec.size)}
	for i := range maps {
		filled := impl.new()
		for j, key := range keySets.take() {
			filled.set(strings.Clone(key), value(j))
		}
		maps[i] = filled
	}
}

// deleteMostKeys makes the keys again for the deletes, and they die when it returns.
func deleteMostKeys[V any](maps []orderedMap[V], spec row) {
	keySets := rotation[[]string]{values: rebuildKeys(spec.keys, spec.size)}
	// The keys of some sets come in an order that would delete neighbors first.
	random := newRandom(5)
	for _, keys := range keySets.values {
		shuffle(random, keys)
	}
	for _, filled := range maps {
		for _, key := range keySets.take()[:deletedOf(spec.size)] {
			filled.remove(key)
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

// measureCollections returns the median wall time and the median CPU time of 5 collections.
func measureCollections(b *testing.B) collectionCost {
	var walls, cpus [5]time.Duration
	for i := range walls {
		cpuBefore := collectionCPU(b)
		start := time.Now()
		runtime.GC()
		walls[i] = time.Since(start)
		cpus[i] = collectionCPU(b) - cpuBefore
	}
	slices.Sort(walls[:])
	slices.Sort(cpus[:])
	return collectionCost{wall: walls[len(walls)/2], cpu: cpus[len(cpus)/2]}
}

// collectionCPU returns the runtime's estimate of the CPU time of all collections so far.
func collectionCPU(b *testing.B) time.Duration {
	samples := []metrics.Sample{{Name: "/cpu/classes/gc/total:cpu-seconds"}}
	metrics.Read(samples)
	require.Equal(b, metrics.KindFloat64, samples[0].Value.Kind(), "metric %s", samples[0].Name)
	return time.Duration(samples[0].Value.Float64() * float64(time.Second))
}
