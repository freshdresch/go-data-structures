package concurrentmap

import (
	"fmt"
	"math/rand/v2"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
)

const mixedScanEntries = 100

var sizes = []int{1000, 200000, 1000000}

// mix holds percentages of the operations. The rest are gets.
type mix struct {
	sets, removes, scans int
}

func runMix(b *testing.B, loaded orderedMap, keys []string, shares mix) {
	b.Helper()
	runParallel(b, func(rng *rand.Rand) func() int {
		sum := 0
		visit := func(_ string, value int) {
			sum += value
		}
		return func() int {
			sum = 0
			choice := rng.IntN(100)
			index := rng.IntN(len(keys))
			key := keys[index]

			switch {
			case choice < shares.sets:
				loaded.set(key, index)
			case choice < shares.sets+shares.removes:
				loaded.remove(key)
			case choice < shares.sets+shares.removes+shares.scans:
				loaded.scan(key, mixedScanEntries, visit)
			default:
				value, found := loaded.get(key)
				if found {
					sum = value + 1
				}
			}
			return sum
		}
	})
}

func BenchmarkMixed(b *testing.B) {
	loads := []struct {
		name   string
		shares mix
	}{
		{name: "read100"},
		{name: "write10", shares: mix{sets: 5, removes: 5}},
		{name: "write50", shares: mix{sets: 25, removes: 25}},
		{name: "write100", shares: mix{sets: 50, removes: 50}},
	}
	cache := new(keyCache)
	for _, workload := range loads {
		for _, impl := range implementations() {
			for _, size := range sizes {
				name := fmt.Sprintf("load=%s/impl=%s/size=%d", workload.name, impl.name, size)
				b.Run(name, func(b *testing.B) {
					keys := cache.keys(b, size)
					runMix(b, load(impl.newMap(), keys), keys, workload.shares)
				})
			}
		}
	}
}

func BenchmarkMixedWithScans(b *testing.B) {
	cache := new(keyCache)
	for _, impl := range implementations() {
		if !impl.scans {
			continue
		}
		for _, size := range sizes {
			b.Run(fmt.Sprintf("impl=%s/size=%d", impl.name, size), func(b *testing.B) {
				keys := cache.keys(b, size)
				runMix(b, load(impl.newMap(), keys), keys, mix{sets: 25, removes: 25, scans: 5})
			})
		}
	}
}

type scanFunc func(from string, limit int, visit func(key string, value int))

type scanRow struct {
	name string
	// prepare loads a map and returns how to scan it, and how to release what that needs.
	prepare func(b *testing.B, keys []string) (scanFunc, func())
}

func scanRows() []scanRow {
	var rows []scanRow
	for _, impl := range implementations() {
		if !impl.scans {
			continue
		}
		rows = append(rows, scanRow{
			name: impl.name,
			prepare: func(_ *testing.B, keys []string) (scanFunc, func()) {
				return load(impl.newMap(), keys).scan, func() {}
			},
		})
	}

	return append(rows, scanRow{
		name: "snapmapshared",
		prepare: func(_ *testing.B, keys []string) (scanFunc, func()) {
			loaded := new(snapmapMap)
			load(loaded, keys)
			view := loaded.takeSnapshot()
			return view.scan, view.close
		},
	})
}

func BenchmarkScan(b *testing.B) {
	const size = 200000
	cache := new(keyCache)
	for _, limit := range []int{1, 10, 100, 10000} {
		for _, row := range scanRows() {
			name := fmt.Sprintf("load=scan%d/impl=%s/size=%d", limit, row.name, size)
			b.Run(name, func(b *testing.B) {
				keys := cache.keys(b, size)
				scan, release := row.prepare(b, keys)
				defer release()

				runParallel(b, func(rng *rand.Rand) func() int {
					sum := 0
					visit := func(_ string, value int) {
						sum += value
					}
					return func() int {
						sum = 0
						scan(keys[rng.IntN(len(keys))], limit, visit)
						return sum
					}
				})
			})
		}
	}
}

// BenchmarkInsertAscending inserts into one map that starts empty, so ns/op is per insert.
func BenchmarkInsertAscending(b *testing.B) {
	for _, impl := range implementations() {
		b.Run("impl="+impl.name, func(b *testing.B) {
			keys := make([]string, b.N)
			for i := range keys {
				keys[i] = orderKey(0, uint64(i))
			}
			filled := impl.newMap()
			var inserted atomic.Int64

			runParallel(b, func(*rand.Rand) func() int {
				return func() int {
					index := int(inserted.Add(1)) - 1
					filled.set(keys[index], index)
					return 0
				}
			})
		})
	}
}

func BenchmarkWriteWithOpenSnapshot(b *testing.B) {
	cache := new(keyCache)
	for _, impl := range implementations() {
		if !impl.scans {
			continue
		}
		for _, size := range sizes {
			b.Run(fmt.Sprintf("impl=%s/size=%d", impl.name, size), func(b *testing.B) {
				keys := cache.keys(b, size)
				loaded := load(impl.newMap(), keys)
				view := loaded.(snapshotter).takeSnapshot()
				defer view.close()

				runMix(b, loaded, keys, mix{sets: 50, removes: 50})
				// A copy of a B-tree has nothing to close, so this is what keeps it open.
				runtime.KeepAlive(view)
			})
		}
	}
}

func BenchmarkSnapshot(b *testing.B) {
	cache := new(keyCache)
	for _, impl := range implementations() {
		// The snapshot of lockedbtree is the same Copy as that of copiedbtree.
		if !impl.scans || impl.name == "lockedbtree" {
			continue
		}
		for _, size := range []int{1000, 1000000} {
			b.Run(fmt.Sprintf("impl=%s/size=%d", impl.name, size), func(b *testing.B) {
				loaded := load(impl.newMap(), cache.keys(b, size)).(snapshotter)

				runParallel(b, func(*rand.Rand) func() int {
					return func() int {
						loaded.takeSnapshot().close()
						return 0
					}
				})
			})
		}
	}
}

func BenchmarkMemory(b *testing.B) {
	cache := new(keyCache)
	for _, impl := range implementations() {
		for _, size := range sizes {
			b.Run(fmt.Sprintf("impl=%s/size=%d", impl.name, size), func(b *testing.B) {
				keys := cache.keys(b, size)[:size]
				var bytesPerEntry float64

				b.ReportAllocs()
				for b.Loop() {
					before := liveHeapBytes()
					filled := impl.newMap()
					for i, key := range keys {
						filled.set(strings.Clone(key), i)
					}
					bytesPerEntry = float64(liveHeapBytes()-before) / float64(size)
					runtime.KeepAlive(filled)
				}
				b.ReportMetric(bytesPerEntry, "B/entry")
			})
		}
	}
}

func liveHeapBytes() int64 {
	runtime.GC()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return int64(stats.HeapAlloc)
}
