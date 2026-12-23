package intervalmap

import (
	"cmp"
	"math/rand/v2"
	"runtime"
	"slices"
	"testing"
)

// BenchmarkContaining times one query for the ranges that contain a random point.
func BenchmarkContaining(b *testing.B) {
	benchmarkMaps(b, intWorkloads, intImplementations(), containing[int64])
	benchmarkMaps(b, stringWorkloads, stringImplementations(), containing[string])
}

// BenchmarkOverlapping times one query for the ranges that overlap a random range as wide as 10
// average gaps between lows.
func BenchmarkOverlapping(b *testing.B) {
	withWindows := slices.DeleteFunc(
		slices.Clone(intWorkloads),
		func(candidate workload[int64]) bool { return candidate.shape == shapeEqualLows },
	)
	benchmarkMaps(b, withWindows, intImplementations(), overlapping[int64])
	benchmarkMaps(b, stringWorkloads, stringImplementations(), overlapping[string])
}

// BenchmarkUpdate times 4 changes for each op: delete a range that is in the map, set one that
// is not, delete that one, and set the first one again.
func BenchmarkUpdate(b *testing.B) {
	benchmarkMaps(b, intWorkloads, intImplementations(), updating[int64])
	benchmarkMaps(b, stringWorkloads, stringImplementations(), updating[string])
}

func containing[K any](b *testing.B, ranges rangeMap[K], data *dataset[K]) {
	next := 0
	for b.Loop() {
		ranges.Containing(data.points[next&queryMask])
		next++
	}
}

func overlapping[K any](b *testing.B, ranges rangeMap[K], data *dataset[K]) {
	next := 0
	for b.Loop() {
		window := data.windows[next&queryMask]
		ranges.Overlapping(window.low, window.high)
		next++
	}
}

func updating[K any](b *testing.B, ranges rangeMap[K], data *dataset[K]) {
	next := 0
	for b.Loop() {
		change := &data.updates[next&queryMask]
		ranges.Delete(change.removed.low, change.removed.high)
		ranges.Set(change.added.low, change.added.high, change.added.value)
		ranges.Delete(change.added.low, change.added.high)
		ranges.Set(change.removed.low, change.removed.high, change.removed.value)
		next++
	}
}

func benchmarkMaps[K any](
	b *testing.B,
	workloads []workload[K],
	implementations []implementation[K],
	measure func(*testing.B, rangeMap[K], *dataset[K]),
) {
	for _, current := range workloads {
		for _, impl := range implementations {
			if current.shape == shapeEqualLows && impl.oneRangePerLow {
				continue
			}
			name := current.name() + "/impl=" + impl.name
			b.Run(name, func(b *testing.B) {
				data := current.data()
				ranges := builtMap(name, impl, data.ranges)
				runtime.GC()
				b.ReportAllocs()
				measure(b, ranges, data)
			})
		}
	}
}

// largeSize is the size from which only one map is kept, so that the memory of other
// implementations does not change what the garbage collector costs the one that is timed.
const largeSize = 1_000_000

// The benchmarks share their maps through these. Benchmarks do not run in parallel.
var (
	builtMaps    = map[string]any{}
	largeMapName string
)

func builtMap[K any](
	name string,
	impl implementation[K],
	entries []entry[K],
) rangeMap[K] {
	if built, ok := builtMaps[name].(rangeMap[K]); ok {
		return built
	}
	if len(entries) >= largeSize {
		delete(builtMaps, largeMapName)
		largeMapName = name
	}

	ranges := impl.newMap()
	fill(ranges, entries)
	builtMaps[name] = ranges
	return ranges
}

// BenchmarkMemory reports the heap that a map holds for each of its ranges. Run it with
// -benchtime=1x.
func BenchmarkMemory(b *testing.B) {
	current := intWorkload(shapeEven, largeSize)
	orders := []struct {
		name string
		// prepare returns the ranges in the order to set them, and those to delete afterward.
		prepare func(entries []entry[int64]) (inserted, deleted []entry[int64])
	}{
		{name: "random", prepare: randomOrder},
		{name: "ascending", prepare: ascendingOrder},
		{name: "deleted75", prepare: mostlyDeleted},
	}

	for _, order := range orders {
		for _, impl := range intImplementations() {
			name := current.name() + "/order=" + order.name + "/impl=" + impl.name
			b.Run(name, func(b *testing.B) {
				inserted, deleted := order.prepare(current.data().ranges)
				b.ReportAllocs()
				var held float64
				for b.Loop() {
					held = heldBytes(impl, inserted, deleted)
				}
				b.ReportMetric(held/float64(len(inserted)-len(deleted)), "B/range")
				b.ReportMetric(0, "ns/op")
			})
		}
	}
}

// The data is generated in random order.
func randomOrder(entries []entry[int64]) (inserted, deleted []entry[int64]) {
	return entries, nil
}

func ascendingOrder(entries []entry[int64]) (inserted, deleted []entry[int64]) {
	sorted := slices.SortedFunc(slices.Values(entries), func(a, b entry[int64]) int {
		return cmp.Compare(a.low, b.low)
	})
	return sorted, nil
}

func mostlyDeleted(entries []entry[int64]) (inserted, deleted []entry[int64]) {
	shuffled := slices.Clone(entries)
	random := rand.New(rand.NewPCG(2, uint64(len(entries))))
	random.Shuffle(len(shuffled), func(i, j int) {
		shuffled[i], shuffled[j] = shuffled[j], shuffled[i]
	})
	return entries, shuffled[:len(shuffled)*3/4]
}

// heldBytes builds a map and returns how much the live heap grew. The slices are allocated
// before the first reading and kept alive past the second, so they do not count.
func heldBytes(
	impl implementation[int64],
	inserted []entry[int64],
	deleted []entry[int64],
) float64 {
	before := liveHeap()

	ranges := impl.newMap()
	fill(ranges, inserted)
	for _, gone := range deleted {
		ranges.Delete(gone.low, gone.high)
	}
	after := liveHeap()

	runtime.KeepAlive(ranges)
	runtime.KeepAlive(inserted)
	runtime.KeepAlive(deleted)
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
