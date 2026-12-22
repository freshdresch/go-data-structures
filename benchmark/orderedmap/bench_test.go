package orderedmap

import (
	"fmt"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const (
	largestSize = 1_000_000

	// Above this size, the implementations whose clones copy everything skip the clone rows.
	largestCopiedClone = 10_000

	// minProbes is the shortest sequence of probes. The branch predictor learns the outcomes of a
	// short sequence that repeats, and lookups in small maps then look faster than they are.
	minProbes = 1 << 20

	// Sorted inserts of this many keys fill the last leaf and the last inner node of a buzztree
	// with 64 entries per node. The size means nothing special for the other implementations.
	edgeFullSize = 4096

	// writtenValue marks the entries that a benchmark writes to a map made by build, whose own
	// values are never negative.
	writtenValue = -1

	// checkedKeys is how many of the keys that BenchmarkChurn moved it looks up afterwards.
	checkedKeys = 1000
)

type row struct {
	impl      implementation[int]
	implIndex int
	keys      keySet
	size      int
}

// forEachRow runs one sub-benchmark for each implementation, key set, and size. sizesOf returns
// the sizes of a key set, or none to leave the set out.
func forEachRow(b *testing.B, sizesOf func(keySet) []int, run func(*testing.B, row)) {
	sets := keySets(b)
	for implIndex, impl := range implementations[int]() {
		b.Run("impl="+impl.name, func(b *testing.B) {
			for _, set := range sets {
				sizes := set.usableSizes(sizesOf(set))
				if len(sizes) == 0 {
					continue
				}

				b.Run("keys="+set.name, func(b *testing.B) {
					for _, size := range sizes {
						b.Run(fmt.Sprintf("size=%d", size), func(b *testing.B) {
							run(b, row{impl: impl, implIndex: implIndex, keys: set, size: size})
						})
					}
				})
			}
		})
	}
}

func onEveryKeySet(keySet) []int {
	return []int{10, 1000, largestSize}
}

func onMainKeySets(set keySet) []int {
	if !set.runsAll {
		return nil
	}
	return onEveryKeySet(set)
}

// onMainKeySetsAtLargestSize is for benchmarks that change a map in the same key order again and
// again. In a small map, the branch predictor would learn that order, and pausing the timer around
// a rebuild would take longer than the timed work.
func onMainKeySetsAtLargestSize(set keySet) []int {
	if !set.runsAll {
		return nil
	}
	return []int{largestSize}
}

// skipWithout skips the row if the implementation does not have the operations of C.
func skipWithout[C any](b *testing.B, impl implementation[int]) {
	if _, ok := impl.new().(C); !ok {
		b.Skipf("%s does not have this operation", impl.name)
	}
}

// build returns a map of the keys, in which the value of a key is its index in keys.
func build(impl implementation[int], keys []string) orderedMap[int] {
	built := impl.new()
	for i, key := range keys {
		built.set(key, i)
	}
	return built
}

// mapCache holds the map of the last read benchmark.
var mapCache struct {
	name   string
	cached orderedMap[int]
}

func sharedMap(spec row) orderedMap[int] {
	name := fmt.Sprintf("%s/%s/%d", spec.impl.name, spec.keys.name, spec.size)
	if mapCache.name != name {
		dropSharedMap()
		mapCache.name = name
		mapCache.cached = build(spec.impl, loadKeys(spec.keys, spec.size).present)
	}
	return mapCache.cached
}

func dropSharedMap() {
	mapCache.name, mapCache.cached = "", nil
}

// dropCaches empties the caches of the map and of the keys. Write benchmarks and
// BenchmarkFootprint call it before they make their own keys, so that no other map and no other
// keys are live while they run.
func dropCaches() {
	dropSharedMap()
	dropKeys()
}

// lastByte makes a benchmark read the contents of a key. The length alone is in the string header,
// so a scan that uses only the length never loads the memory of the key. No key is empty.
func lastByte(key string) int {
	return int(key[len(key)-1])
}

// sortedView is what a map built by build holds, in key order.
type sortedView struct {
	keys   []string
	values []int
	// sums[i] adds up the last key bytes and the values of the first i entries.
	sums []int
}

func newSortedView(keys []string) sortedView {
	view := sortedView{
		keys:   slices.Sorted(slices.Values(keys)),
		values: make([]int, len(keys)),
		sums:   make([]int, len(keys)+1),
	}
	for i, key := range keys {
		view.values[view.rank(key)] = i
	}
	for i, key := range view.keys {
		view.sums[i+1] = view.sums[i] + lastByte(key) + view.values[i]
	}
	return view
}

// rank returns the number of keys below key.
func (v sortedView) rank(key string) int {
	position, _ := slices.BinarySearch(v.keys, key)
	return position
}

// probeOrder returns at least minProbes positions below count, as one random permutation after
// another. Any 100 positions that start at a multiple of 100 are distinct if count is a multiple
// of 100, which the clone benchmarks need to insert only absent keys.
func probeOrder(count int) []int {
	random := newRandom(2)
	order := make([]int, 0, minProbes+count)
	for len(order) < minProbes {
		start := len(order)
		for position := range count {
			order = append(order, position)
		}
		shuffle(random, order[start:])
	}
	return order
}

// pick returns the value at each position of order.
func pick[T any](values []T, order []int) []T {
	picked := make([]T, len(order))
	for i, position := range order {
		picked[i] = values[position]
	}
	return picked
}

// measureReads times one read in each iteration, taking the probes in turn. It checks that the
// reads returned what want says, where want[i] belongs to probes[i].
func measureReads[P any](b *testing.B, probes []P, want []int, read func(P) int) {
	got, next := 0, 0
	b.ReportAllocs()
	for b.Loop() {
		got += read(probes[next])
		next++
		if next == len(probes) {
			next = 0
		}
	}

	wantSum, restSum := 0, 0
	for i, value := range want {
		wantSum += value
		if i < b.N%len(want) {
			restSum += value
		}
	}
	require.Equal(b, b.N/len(want)*wantSum+restSum, got)
}

// keyMeter reports the time and the allocations of a row for each key. The testing package reports
// allocations only for each iteration, so the meter counts them itself.
type keyMeter struct {
	b              *testing.B
	bytes, objects uint64
}

func startKeyMeter(b *testing.B) *keyMeter {
	meter := &keyMeter{b: b}
	meter.resume()
	return meter
}

func (m *keyMeter) resume() {
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	m.bytes -= stats.TotalAlloc
	m.objects -= stats.Mallocs
	m.b.StartTimer()
}

func (m *keyMeter) pause() {
	m.b.StopTimer()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	m.bytes += stats.TotalAlloc
	m.objects += stats.Mallocs
}

// report ends the measurement, which handled count keys in all iterations together.
func (m *keyMeter) report(count int) {
	m.pause()
	keys := float64(count)
	m.b.ReportMetric(0, "ns/op")
	m.b.ReportMetric(float64(m.b.Elapsed().Nanoseconds())/keys, "ns/key")
	m.b.ReportMetric(float64(m.bytes)/keys, "B/key")
	m.b.ReportMetric(float64(m.objects)/keys, "allocs/key")
}

// collectBeforeTiming goes between the setup of a benchmark and its timed loop. The setup leaves
// the heap at an arbitrary point before the next garbage collection, so without this, whether a
// collection fell into the timed part would depend on the setup.
func collectBeforeTiming() {
	runtime.GC()
}

func BenchmarkGet(b *testing.B) {
	forEachRow(b, onEveryKeySet, func(b *testing.B, spec row) {
		subject := sharedMap(spec)
		view := newSortedView(loadKeys(spec.keys, spec.size).present)
		order := probeOrder(spec.size)
		want := pick(view.values, order)
		for i := range want {
			// One more than the value, so that a missed key with the value 0 shows.
			want[i]++
		}

		measureReads(b, pick(copies(view.keys), order), want, func(probe string) int {
			value, found := subject.get(probe)
			if !found {
				return 0
			}
			return value + 1
		})
	})
}

func BenchmarkGetMissing(b *testing.B) {
	forEachRow(b, onMainKeySets, func(b *testing.B, spec row) {
		subject := sharedMap(spec)
		absent := loadKeys(spec.keys, spec.size).absent
		probes := pick(copies(absent), probeOrder(len(absent)))

		measureReads(b, probes, make([]int, len(probes)), func(probe string) int {
			if _, found := subject.get(probe); found {
				return 1
			}
			return 0
		})
	})
}

func BenchmarkNth(b *testing.B) {
	forEachRow(b, onMainKeySets, func(b *testing.B, spec row) {
		skipWithout[positioner[int]](b, spec.impl)
		subject := sharedMap(spec).(positioner[int])
		view := newSortedView(loadKeys(spec.keys, spec.size).present)
		order := probeOrder(spec.size)
		want := make([]int, len(order))
		for i, position := range order {
			want[i] = lastByte(view.keys[position]) + view.values[position]
		}

		measureReads(b, order, want, func(position int) int {
			key, value := subject.nth(position)
			return lastByte(key) + value
		})
	})
}

func BenchmarkIndex(b *testing.B) {
	forEachRow(b, onMainKeySets, func(b *testing.B, spec row) {
		skipWithout[indexer](b, spec.impl)
		subject := sharedMap(spec).(indexer)
		view := newSortedView(loadKeys(spec.keys, spec.size).present)
		order := probeOrder(spec.size)

		measureReads(b, pick(copies(view.keys), order), order, subject.index)
	})
}

func BenchmarkPrefixLen(b *testing.B) {
	forEachRow(b, onMainKeySets, func(b *testing.B, spec row) {
		skipWithout[prefixCounter](b, spec.impl)
		subject := sharedMap(spec).(prefixCounter)
		view := newSortedView(loadKeys(spec.keys, spec.size).present)
		prefixes := make([]string, len(view.keys))
		counts := make([]int, len(view.keys))
		for i, key := range view.keys {
			prefixes[i] = key[:spec.keys.prefixLength]
			counts[i] = view.rank(prefixEnd(prefixes[i])) - view.rank(prefixes[i])
		}
		order := probeOrder(spec.size)
		probes := copies(pick(prefixes, order))

		measureReads(b, probes, pick(counts, order), subject.prefixLen)
	})
}

type direction int

const (
	forward direction = iota
	backward
)

// measureSeek times a search for a present key followed by a read of up to limit entries.
func measureSeek(
	b *testing.B,
	view sortedView,
	limit int,
	toward direction,
	seek func(from string, visit func(string, int) bool),
) {
	order := probeOrder(len(view.keys))
	want := make([]int, len(order))
	for i, start := range order {
		end := min(start+limit, len(view.keys))
		if toward == backward {
			start, end = max(start+1-limit, 0), start+1
		}
		want[i] = view.sums[end] - view.sums[start]
	}

	sum, remaining := 0, 0
	visit := func(key string, value int) bool {
		sum += lastByte(key) + value
		remaining--
		return remaining > 0
	}
	measureReads(b, pick(copies(view.keys), order), want, func(probe string) int {
		sum, remaining = 0, limit
		seek(probe, visit)
		return sum
	})
}

func benchmarkSeek(b *testing.B, limit int) {
	forEachRow(b, onMainKeySets, func(b *testing.B, spec row) {
		skipWithout[scanner[int]](b, spec.impl)
		subject := sharedMap(spec).(scanner[int])
		view := newSortedView(loadKeys(spec.keys, spec.size).present)
		measureSeek(b, view, limit, forward, subject.seek)
	})
}

func BenchmarkSeek10(b *testing.B) {
	benchmarkSeek(b, 10)
}

func BenchmarkSeek100(b *testing.B) {
	benchmarkSeek(b, 100)
}

func BenchmarkSeekBackward10(b *testing.B) {
	forEachRow(b, onMainKeySets, func(b *testing.B, spec row) {
		skipWithout[backwardScanner[int]](b, spec.impl)
		subject := sharedMap(spec).(backwardScanner[int])
		view := newSortedView(loadKeys(spec.keys, spec.size).present)
		measureSeek(b, view, 10, backward, subject.seekBackward)
	})
}

// measureScan times reads of the last key byte and the value of every entry.
func measureScan(b *testing.B, spec row, scan func(visit func(string, int) bool)) {
	wantSum := 0
	for i, key := range loadKeys(spec.keys, spec.size).present {
		wantSum += lastByte(key) + i
	}

	sum := 0
	visit := func(key string, value int) bool {
		sum += lastByte(key) + value
		return true
	}
	meter := startKeyMeter(b)
	for b.Loop() {
		scan(visit)
	}
	meter.report(b.N * spec.size)

	require.Equal(b, b.N*wantSum, sum)
}

func BenchmarkScan(b *testing.B) {
	forEachRow(b, onEveryKeySet, func(b *testing.B, spec row) {
		skipWithout[scanner[int]](b, spec.impl)
		measureScan(b, spec, sharedMap(spec).(scanner[int]).scan)
	})
}

func BenchmarkScanBackward(b *testing.B) {
	forEachRow(b, onMainKeySets, func(b *testing.B, spec row) {
		skipWithout[backwardScanner[int]](b, spec.impl)
		measureScan(b, spec, sharedMap(spec).(backwardScanner[int]).scanBackward)
	})
}

// BenchmarkScanValues runs the scan of BenchmarkScan without a read of the key contents, so the
// difference between the two is the cost of those reads.
func BenchmarkScanValues(b *testing.B) {
	forEachRow(b, onMainKeySets, func(b *testing.B, spec row) {
		skipWithout[scanner[int]](b, spec.impl)
		subject := sharedMap(spec).(scanner[int])

		sum := 0
		visit := func(_ string, value int) bool {
			sum += value
			return true
		}
		meter := startKeyMeter(b)
		for b.Loop() {
			subject.scan(visit)
		}
		meter.report(b.N * spec.size)

		require.Equal(b, b.N*(spec.size*(spec.size-1)/2), sum)
	})
}

// rotation hands out its values in turn and starts over after the last one.
type rotation[T any] struct {
	values []T
	next   int
}

func (r *rotation[T]) take() T {
	value := r.values[r.next]
	r.next++
	if r.next == len(r.values) {
		r.next = 0
	}
	return value
}

// measureInsert times builds of a map from each of the key sets in turn.
func measureInsert(b *testing.B, batches [][]string, fill func([]string) orderedMap[int]) {
	sets := rotation[[]string]{values: batches}
	size := len(batches[0])

	var subject orderedMap[int]
	meter := startKeyMeter(b)
	for b.Loop() {
		subject = fill(sets.take())
	}
	meter.report(b.N * size)

	require.Equal(b, size, subject.length())
}

func BenchmarkInsert(b *testing.B) {
	forEachRow(b, onEveryKeySet, func(b *testing.B, spec row) {
		dropCaches()
		measureInsert(b, rebuildKeys(spec.keys, spec.size), func(keys []string) orderedMap[int] {
			return build(spec.impl, keys)
		})
	})
}

func sortedRebuildKeys(spec row) [][]string {
	batches := rebuildKeys(spec.keys, spec.size)
	for i, keys := range batches {
		slices.Sort(keys)
		// Keys cloned in sorted order have their bytes in memory in the order of their use.
		batches[i] = copies(keys)
	}
	return batches
}

func BenchmarkInsertSorted(b *testing.B) {
	forEachRow(b, onMainKeySets, func(b *testing.B, spec row) {
		dropCaches()
		measureInsert(b, sortedRebuildKeys(spec), func(keys []string) orderedMap[int] {
			return build(spec.impl, keys)
		})
	})
}

func BenchmarkLoadSorted(b *testing.B) {
	forEachRow(b, onMainKeySets, func(b *testing.B, spec row) {
		skipWithout[sortedLoader[int]](b, spec.impl)
		dropCaches()
		measureInsert(b, sortedRebuildKeys(spec), func(keys []string) orderedMap[int] {
			built := spec.impl.new()
			loader := built.(sortedLoader[int])
			for i, key := range keys {
				loader.load(key, i)
			}
			return built
		})
	})
}

func BenchmarkDelete(b *testing.B) {
	forEachRow(b, onMainKeySetsAtLargestSize, func(b *testing.B, spec row) {
		dropCaches()
		keys := loadKeys(spec.keys, spec.size).present
		targets := shuffledCopies(keys)[:len(keys)/2]

		var subject orderedMap[int]
		meter := startKeyMeter(b)
		for b.Loop() {
			meter.pause()
			subject = build(spec.impl, keys)
			meter.resume()

			for _, key := range targets {
				subject.remove(key)
			}
		}
		meter.report(b.N * len(targets))

		require.Equal(b, len(keys)-len(targets), subject.length())
	})
}

// churnKey is a key that moves in and out of a map. It is removed with a copy of the string that
// was inserted, for the reason that copies gives.
type churnKey struct {
	insert, remove string
}

func churnKeys(keys []string) []churnKey {
	result := make([]churnKey, len(keys))
	for i, key := range keys {
		result[i] = churnKey{insert: key, remove: strings.Clone(key)}
	}
	return result
}

func BenchmarkChurn(b *testing.B) {
	forEachRow(b, onMainKeySetsAtLargestSize, func(b *testing.B, spec row) {
		dropCaches()
		data := loadKeys(spec.keys, spec.size)
		subject := build(spec.impl, data.present)
		present := churnKeys(data.present)
		shuffle(newRandom(4), present)
		absent := churnKeys(data.absent[:len(present)])

		next := 0
		b.ReportAllocs()
		collectBeforeTiming()
		for b.Loop() {
			subject.remove(present[next].remove)
			subject.set(absent[next].insert, next)
			present[next], absent[next] = absent[next], present[next]
			next++
			if next == len(present) {
				next = 0
			}
		}

		require.Equal(b, len(present), subject.length())
		// The length stays the same if both the removes and the inserts did nothing, and after an
		// even number of laps so do the keys. The values still differ, because build gave each key
		// its index before the shuffle, and the loop writes the index after it.
		for i := range min(b.N, len(present), checkedKeys) {
			value, found := subject.get(present[i].remove)
			require.True(b, found, "inserted key %q", present[i].remove)
			require.Equal(b, i, value, "inserted key %q", present[i].remove)
			_, found = subject.get(absent[i].remove)
			require.False(b, found, "removed key %q", absent[i].remove)
		}
	})
}

func BenchmarkScanAndDelete(b *testing.B) {
	forEachRow(b, onMainKeySetsAtLargestSize, func(b *testing.B, spec row) {
		skipWithout[liveScanner](b, spec.impl)
		dropCaches()
		keys := loadKeys(spec.keys, spec.size).present

		var subject orderedMap[int]
		position, read := 0, 0
		visit := func(key string, _ int) bool {
			if position%10 == 9 {
				subject.remove(key)
			}
			position++
			return true
		}
		meter := startKeyMeter(b)
		for b.Loop() {
			meter.pause()
			subject = build(spec.impl, keys)
			ordered := subject.(scanner[int])
			meter.resume()

			position = 0
			ordered.scan(visit)
			read += position
		}
		meter.report(read)

		require.Equal(b, b.N*spec.size, read)
		require.Equal(b, spec.size-spec.size/10, subject.length())
	})
}

func BenchmarkScanAndInsert(b *testing.B) {
	forEachRow(b, onMainKeySetsAtLargestSize, func(b *testing.B, spec row) {
		skipWithout[liveScanner](b, spec.impl)
		dropCaches()
		data := loadKeys(spec.keys, spec.size)
		added := data.absent[:len(data.present)/10]

		var subject orderedMap[int]
		originals, next, read := 0, 0, 0
		visit := func(_ string, value int) bool {
			read++
			if value == writtenValue {
				return true
			}
			originals++
			if originals%10 == 0 {
				subject.set(added[next], writtenValue)
				next++
			}
			return true
		}
		meter := startKeyMeter(b)
		for b.Loop() {
			meter.pause()
			subject = build(spec.impl, data.present)
			ordered := subject.(scanner[int])
			meter.resume()

			originals, next = 0, 0
			ordered.scan(visit)
		}
		meter.report(read)

		require.Equal(b, spec.size, originals)
		require.Equal(b, spec.size+len(added), subject.length())
	})
}

// benchmarkCloneAndWrite times a clone followed by writes to it. keysOf returns the keys to
// write, and growth is the number of entries that each write adds.
func benchmarkCloneAndWrite(b *testing.B, keysOf func(keyData) []string, growth int) {
	forEachRow(b, onMainKeySets, func(b *testing.B, spec row) {
		for _, writes := range []int{1, 10, 100} {
			b.Run(fmt.Sprintf("writes=%d", writes), func(b *testing.B) {
				if spec.impl.cloneCopiesAll && spec.size > largestCopiedClone {
					b.Skipf("%s copies the whole map in a clone", spec.impl.name)
				}
				dropCaches()
				data := loadKeys(spec.keys, spec.size)
				base := build(spec.impl, data.present)
				candidates := keysOf(data)
				keys := pick(candidates, probeOrder(len(candidates)))

				var cloned clonedMap[int]
				lastWritten, next := "", 0
				b.ReportAllocs()
				collectBeforeTiming()
				for b.Loop() {
					cloned = base.clone()
					for range writes {
						lastWritten = keys[next]
						cloned.set(lastWritten, writtenValue)
						next++
						if next == len(keys) {
							next = 0
						}
					}
					cloned.finish()
				}

				require.Equal(b, spec.size+writes*growth, cloned.length())
				require.Equal(b, spec.size, base.length())
				value, _ := cloned.get(lastWritten)
				require.Equal(b, writtenValue, value, "key %q", lastWritten)
			})
		}
	})
}

func BenchmarkCloneAndReplace(b *testing.B) {
	benchmarkCloneAndWrite(b, func(data keyData) []string {
		return copies(data.present)
	}, 0)
}

func BenchmarkCloneAndInsert(b *testing.B) {
	benchmarkCloneAndWrite(b, func(data keyData) []string {
		return data.absent
	}, 1)
}

func BenchmarkEdgeChurn(b *testing.B) {
	sizesOf := func(set keySet) []int {
		if !set.runsAll {
			return nil
		}
		return []int{0, edgeFullSize}
	}
	forEachRow(b, sizesOf, func(b *testing.B, spec row) {
		edge := "full"
		if spec.size == 0 {
			edge = "empty"
		}
		b.Run("edge="+edge, func(b *testing.B) {
			dropCaches()
			keys := spec.keys.newSource()(edgeFullSize + 1)
			slices.Sort(keys)
			largest := churnKeys(keys[edgeFullSize:])[0]
			subject := build(spec.impl, keys[:spec.size])

			b.ReportAllocs()
			collectBeforeTiming()
			for b.Loop() {
				subject.set(largest.insert, 0)
				subject.remove(largest.remove)
			}

			require.Equal(b, spec.size, subject.length())
			// The length stays the same if the inserts did nothing.
			subject.set(largest.insert, 0)
			_, found := subject.get(largest.remove)
			require.True(b, found, "inserted key %q", largest.remove)
			subject.remove(largest.remove)
			_, found = subject.get(largest.remove)
			require.False(b, found, "removed key %q", largest.remove)
		})
	})
}
