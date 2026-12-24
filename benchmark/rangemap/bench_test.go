package rangemap

import (
	"fmt"
	"runtime"
	"testing"
)

const (
	manyValues = 1000
	fewValues  = 2

	// largeSize is the size from which a map is dropped when another one is asked for, so that its
	// memory does not change what the garbage collector costs the one that is timed.
	largeSize = 1_000_000

	// windowRanges is how many ranges of average width a window of BenchmarkOverlapping spans.
	windowRanges = 10

	// Up to sampledSize, the number of ranges of a map moves so much that BenchmarkOverwrite
	// samples it every sampleInterval writes.
	sampledSize    = 1000
	sampleInterval = 4096

	smallMaps = 10_000
)

var sizes = []int{4, 16, 64, 256, 1000, 10_000, 100_000, largeSize}

// BenchmarkOverwrite times one Set of a random range on a map in a steady state.
func BenchmarkOverwrite(b *testing.B) {
	loads := []struct {
		values int64
		sizes  []int
	}{
		{values: manyValues, sizes: sizes},
		{values: fewValues, sizes: []int{64, 1000, largeSize}},
	}

	for _, load := range loads {
		for _, size := range load.sizes {
			for _, impl := range implementations {
				name := fmt.Sprintf("n=%d/values=%d/impl=%s", size, load.values, impl.name)
				b.Run(name, func(b *testing.B) {
					benchmarkOverwrite(b, name, impl, size, load.values)
				})
			}
		}
	}
}

func benchmarkOverwrite(
	b *testing.B,
	name string,
	impl implementation,
	size int,
	values int64,
) {
	kept := keptMapFor("overwrite/"+name, impl, size, values)
	writes := make([]entry, bufferSize)
	kept.writes.fill(writes)
	next := 0
	interval := bufferSize
	if size <= sampledSize {
		interval = sampleInterval
	}
	stop := interval
	var lengths, samples int
	runtime.GC()
	b.ReportAllocs()

	for b.Loop() {
		if next == stop {
			b.StopTimer()
			if size <= sampledSize {
				lengths += kept.ranges.Len()
				samples++
			}
			if next == len(writes) {
				kept.writes.fill(writes)
				next = 0
			}
			stop = next + interval
			b.StartTimer()
		}
		write := &writes[next]
		next++
		kept.ranges.Set(write.low, write.high, write.value)
	}

	lengths += kept.ranges.Len()
	samples++
	b.ReportMetric(float64(lengths)/float64(samples), "ranges")
}

// BenchmarkFind times one lookup of a random key.
func BenchmarkFind(b *testing.B) {
	benchmarkReads(b, sizes, func(b *testing.B, ranges rangeMap, size int) {
		keys := randomKeys(size)
		next := 0
		runtime.GC()
		for b.Loop() {
			ranges.Find(keys[next&bufferMask])
			next++
		}
	})
}

// BenchmarkOverlapping times one loop over the ranges that share a key with a random window.
func BenchmarkOverlapping(b *testing.B) {
	// With the smallest size, a window would cover every key.
	benchmarkReads(b, sizes[1:], func(b *testing.B, ranges rangeMap, size int) {
		lows, width := randomWindows(size)
		visited := averageVisited(ranges, lows, width)
		next := 0
		runtime.GC()
		for b.Loop() {
			low := lows[next&bufferMask]
			ranges.Overlapping(low, low+width)
			next++
		}
		b.ReportMetric(visited, "visited")
	})
}

// averageVisited returns how many ranges a loop over one of the windows visits on average.
func averageVisited(
	ranges rangeMap,
	lows []int64,
	width int64,
) float64 {
	total := 0
	for _, low := range lows {
		count, _ := ranges.Overlapping(low, low+width)
		total += count
	}
	return float64(total) / float64(len(lows))
}

func benchmarkReads(
	b *testing.B,
	sizes []int,
	measure func(b *testing.B, ranges rangeMap, size int),
) {
	for _, size := range sizes {
		for _, impl := range implementations {
			name := fmt.Sprintf("n=%d/values=%d/impl=%s", size, manyValues, impl.name)
			b.Run(name, func(b *testing.B) {
				kept := keptMapFor("read/"+name, impl, size, manyValues)
				b.ReportAllocs()
				measure(b, kept.ranges, size)
				b.ReportMetric(float64(kept.ranges.Len()), "ranges")
			})
		}
	}
}

type keptMap struct {
	ranges rangeMap
	// writes goes on from run to run, so that no write is made twice on a map.
	writes *writeSource
}

// The benchmarks share their maps through these. Benchmarks do not run in parallel.
var (
	keptMaps     = map[string]*keptMap{}
	largeMapName string
)

func keptMapFor(
	name string,
	impl implementation,
	size int,
	values int64,
) *keptMap {
	if name != largeMapName {
		dropLargeMap()
	}
	if kept, ok := keptMaps[name]; ok {
		return kept
	}
	if size >= largeSize {
		largeMapName = name
	}

	kept := &keptMap{
		ranges: steadyMap(impl, size, values),
		writes: newWriteSource(measureSeed, size, values),
	}
	keptMaps[name] = kept
	return kept
}

func dropLargeMap() {
	delete(keptMaps, largeMapName)
	largeMapName = ""
}

// BenchmarkSegments times one arriving segment and the delete that it allows, which removes only
// whole ranges.
func BenchmarkSegments(b *testing.B) {
	loads := []struct {
		loss float64
		lag  int64
	}{
		{loss: 0.01, lag: 100},
		{loss: 0.01, lag: 1000},
		{loss: 0.05, lag: 1000},
		{loss: 0.05, lag: 20_000},
		{loss: 0.05, lag: 100_000},
	}

	for _, load := range loads {
		for _, impl := range segmentImplementations() {
			name := fmt.Sprintf("loss=%g%%/lag=%d/impl=%s", 100*load.loss, load.lag, impl.name)
			b.Run(name, func(b *testing.B) {
				benchmarkSegments(b, impl.newSet(), newArrivalSource(load.loss, load.lag))
			})
		}
	}
}

type segmentImplementation struct {
	name   string
	newSet func() segmentSet
}

func segmentImplementations() []segmentImplementation {
	var found []segmentImplementation
	for _, impl := range implementations {
		found = append(found, segmentImplementation{
			name:   impl.name,
			newSet: func() segmentSet { return impl.newMap() },
		})
	}
	return append(found, segmentImplementation{
		name:   "scan",
		newSet: func() segmentSet { return &scanSet{} },
	})
}

func benchmarkSegments(
	b *testing.B,
	set segmentSet,
	source *arrivalSource,
) {
	incoming := receiver{set: set}
	// Twice the lag brings the set to the state that it then stays in.
	for range 2 * source.lag {
		incoming.receive(source.arrive())
	}

	arrivals := make([]arrival, bufferSize)
	source.fill(arrivals)
	next := 0
	var lengths, samples int
	runtime.GC()
	b.ReportAllocs()

	for b.Loop() {
		if next == len(arrivals) {
			b.StopTimer()
			lengths += set.Len()
			samples++
			source.fill(arrivals)
			next = 0
			b.StartTimer()
		}
		incoming.receive(arrivals[next])
		next++
	}

	lengths += set.Len()
	samples++
	b.ReportMetric(float64(lengths)/float64(samples), "ranges")
}

// BenchmarkSetOverAll times one Set that covers a large map. Run it with -benchtime=3x.
func BenchmarkSetOverAll(b *testing.B) {
	for _, impl := range implementations {
		name := fmt.Sprintf("n=%d/values=%d/impl=%s", largeSize, manyValues, impl.name)
		b.Run(name, func(b *testing.B) {
			dropLargeMap()
			b.ReportAllocs()
			held := 0
			for b.Loop() {
				b.StopTimer()
				ranges := steadyMap(impl, largeSize, manyValues)
				held = ranges.Len()
				runtime.GC()
				b.StartTimer()

				ranges.Set(0, keySpace, 1)
			}
			b.ReportMetric(float64(held), "ranges")
		})
	}
}

// BenchmarkMemory reports the heap that a map holds. Run it with -benchtime=1x.
func BenchmarkMemory(b *testing.B) {
	benchmarkLargeMemory(b)
	benchmarkSmallMemory(b)
}

func benchmarkLargeMemory(b *testing.B) {
	orders := []struct {
		name string
		// prepare does the work that must not count and returns what fills a new map.
		prepare func() func(rangeMap)
	}{
		{name: "random", prepare: func() func(rangeMap) {
			source := newWriteSource(fillSeed, largeSize, manyValues)
			return func(ranges rangeMap) { applyWrites(ranges, source, 4*largeSize) }
		}},
		{name: "ascending", prepare: func() func(rangeMap) {
			sorted := steadyRanges(largeSize, manyValues)
			return func(ranges rangeMap) { setAll(ranges, sorted) }
		}},
	}

	for _, order := range orders {
		for _, impl := range implementations {
			// Random writes into a large sorted slice take quadratic time.
			if order.name == "random" && impl.fillsInKeyOrder {
				continue
			}
			name := fmt.Sprintf("n=%d/order=%s/impl=%s", largeSize, order.name, impl.name)
			b.Run(name, func(b *testing.B) {
				dropLargeMap()
				var held float64
				var count int
				for b.Loop() {
					b.StopTimer()
					// The source of the random writes starts anew for every map.
					fill := order.prepare()
					before := liveHeap()
					b.StartTimer()

					ranges := impl.newMap()
					fill(ranges)
					after := liveHeap()

					held = float64(after) - float64(before)
					count = ranges.Len()
					runtime.KeepAlive(fill)
				}
				b.ReportMetric(held/float64(count), "B/range")
				b.ReportMetric(float64(count), "ranges")
				b.ReportMetric(0, "ns/op")
			})
		}
	}
}

func benchmarkSmallMemory(b *testing.B) {
	for _, count := range []int{1, 10} {
		for _, impl := range implementations {
			name := fmt.Sprintf("n=%d/impl=%s", count, impl.name)
			b.Run(name, func(b *testing.B) {
				var held float64
				for b.Loop() {
					held = heldBySmallMaps(impl, count)
				}
				b.ReportMetric(held/smallMaps, "B/map")
				b.ReportMetric(0, "ns/op")
			})
		}
	}
}

// heldBySmallMaps builds many maps of count ranges and returns how much the live heap grew.
func heldBySmallMaps(impl implementation, count int) float64 {
	maps := make([]rangeMap, smallMaps)
	before := liveHeap()

	for i := range maps {
		maps[i] = impl.newMap()
		for rangeIndex := range int64(count) {
			maps[i].Set(10*rangeIndex, 10*rangeIndex+5, rangeIndex+1)
		}
	}
	after := liveHeap()

	runtime.KeepAlive(maps)
	return float64(after) - float64(before)
}

func liveHeap() uint64 {
	// The second collection frees what finalizers and pools kept through the first.
	runtime.GC()
	runtime.GC()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return stats.HeapAlloc
}
