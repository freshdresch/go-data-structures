package orderedmap

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const (
	largestSize = 1_000_000

	// Above this size, the implementations whose clones copy everything skip the clone rows.
	largestCopiedClone = 10_000

	edgeFullSize = 4096
	edgeRowSize  = 1000
)

var defaultSizes = []int{10, 1000, largestSize}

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
				sizes := slices.Clone(sizesOf(set))
				if len(sizes) == 0 {
					continue
				}
				if set.limit > 0 {
					for i := range sizes {
						sizes[i] = min(sizes[i], set.limit)
					}
					sizes = slices.Compact(sizes)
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
	return defaultSizes
}

func onMainKeySets(set keySet) []int {
	if !set.runsAll {
		return nil
	}
	return defaultSizes
}

// skipWithout skips the row if the implementation does not have the operations of C.
func skipWithout[C any](b *testing.B, impl implementation[int]) {
	if _, ok := impl.new().(C); !ok {
		b.Skipf("%s does not have this operation", impl.name)
	}
}

// build returns a map of the keys, in which the value of a key is its index in keys.
func build(impl implementation[int], keys []string) orderedMap[int] {
	m := impl.new()
	for i, key := range keys {
		m.set(key, i)
	}
	return m
}

// mapCache holds the map of the last read benchmark. Write benchmarks empty it, so that no other
// map is live while they run.
var mapCache struct {
	name string
	m    orderedMap[int]
}

func sharedMap(r row) orderedMap[int] {
	name := fmt.Sprintf("%s/%s/%d", r.impl.name, r.keys.name, r.size)
	if mapCache.name != name {
		dropSharedMap()
		mapCache.name = name
		mapCache.m = build(r.impl, loadKeys(r.keys, r.size).present)
	}
	return mapCache.m
}

func dropSharedMap() {
	mapCache.name, mapCache.m = "", nil
}

// sortedView is what a map built by build holds, in key order.
type sortedView struct {
	keys   []string
	values []int
	// sums[i] adds up the key lengths and values of the first i entries.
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
		view.sums[i+1] = view.sums[i] + len(key) + view.values[i]
	}
	return view
}

// rank returns the number of keys below key.
func (v sortedView) rank(key string) int {
	position, _ := slices.BinarySearch(v.keys, key)
	return position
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

// reportPerEntry replaces ns/op with the time for each of count entries or keys.
func reportPerEntry(b *testing.B, count int) {
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(count), "ns/op")
}

func BenchmarkGet(b *testing.B) {
	forEachRow(b, onEveryKeySet, func(b *testing.B, r row) {
		m := sharedMap(r)
		view := newSortedView(loadKeys(r.keys, r.size).present)
		probes := shuffledCopies(view.keys)
		want := make([]int, len(probes))
		for i, probe := range probes {
			// One more than the value, so that a missed key with the value 0 shows.
			want[i] = view.values[view.rank(probe)] + 1
		}

		measureReads(b, probes, want, func(probe string) int {
			value, found := m.get(probe)
			if !found {
				return 0
			}
			return value + 1
		})
	})
}

func BenchmarkGetMissing(b *testing.B) {
	forEachRow(b, onMainKeySets, func(b *testing.B, r row) {
		m := sharedMap(r)
		probes := shuffledCopies(loadKeys(r.keys, r.size).absent)

		measureReads(b, probes, make([]int, len(probes)), func(probe string) int {
			if _, found := m.get(probe); found {
				return 1
			}
			return 0
		})
	})
}

func BenchmarkNth(b *testing.B) {
	forEachRow(b, onMainKeySets, func(b *testing.B, r row) {
		skipWithout[positioner[int]](b, r.impl)
		m := sharedMap(r).(positioner[int])
		view := newSortedView(loadKeys(r.keys, r.size).present)
		probes := newRandom(3).Perm(len(view.keys))
		want := make([]int, len(probes))
		for i, position := range probes {
			want[i] = len(view.keys[position]) + view.values[position]
		}

		measureReads(b, probes, want, func(position int) int {
			key, value := m.nth(position)
			return len(key) + value
		})
	})
}

func BenchmarkIndex(b *testing.B) {
	forEachRow(b, onMainKeySets, func(b *testing.B, r row) {
		skipWithout[indexer](b, r.impl)
		m := sharedMap(r).(indexer)
		view := newSortedView(loadKeys(r.keys, r.size).present)
		probes := shuffledCopies(view.keys)
		want := make([]int, len(probes))
		for i, probe := range probes {
			want[i] = view.rank(probe)
		}

		measureReads(b, probes, want, m.index)
	})
}

func BenchmarkPrefixLen(b *testing.B) {
	forEachRow(b, onMainKeySets, func(b *testing.B, r row) {
		skipWithout[prefixCounter](b, r.impl)
		m := sharedMap(r).(prefixCounter)
		view := newSortedView(loadKeys(r.keys, r.size).present)
		probes := shuffledCopies(view.keys)
		want := make([]int, len(probes))
		for i, probe := range probes {
			probes[i] = strings.Clone(probe[:r.keys.prefixLength])
			want[i] = view.rank(prefixEnd(probes[i])) - view.rank(probes[i])
		}

		measureReads(b, probes, want, m.prefixLen)
	})
}

// measureSeek times a search for a present key followed by a read of up to limit entries.
func measureSeek(
	b *testing.B,
	view sortedView,
	limit int,
	backward bool,
	seek func(from string, visit func(string, int) bool),
) {
	probes := shuffledCopies(view.keys)
	want := make([]int, len(probes))
	for i, probe := range probes {
		start := view.rank(probe)
		end := min(start+limit, len(view.keys))
		if backward {
			start, end = max(start+1-limit, 0), start+1
		}
		want[i] = view.sums[end] - view.sums[start]
	}

	sum, remaining := 0, 0
	visit := func(key string, value int) bool {
		sum += len(key) + value
		remaining--
		return remaining > 0
	}
	measureReads(b, probes, want, func(probe string) int {
		sum, remaining = 0, limit
		seek(probe, visit)
		return sum
	})
}

func benchmarkSeek(b *testing.B, limit int) {
	forEachRow(b, onMainKeySets, func(b *testing.B, r row) {
		skipWithout[scanner[int]](b, r.impl)
		m := sharedMap(r).(scanner[int])
		view := newSortedView(loadKeys(r.keys, r.size).present)
		measureSeek(b, view, limit, false, m.seek)
	})
}

func BenchmarkSeek10(b *testing.B) {
	benchmarkSeek(b, 10)
}

func BenchmarkSeek100(b *testing.B) {
	benchmarkSeek(b, 100)
}

func BenchmarkSeekBackward10(b *testing.B) {
	forEachRow(b, onMainKeySets, func(b *testing.B, r row) {
		skipWithout[backwardScanner[int]](b, r.impl)
		m := sharedMap(r).(backwardScanner[int])
		view := newSortedView(loadKeys(r.keys, r.size).present)
		measureSeek(b, view, 10, true, m.seekBackward)
	})
}

// measureScan times reads of the whole map and reports the time for each entry.
func measureScan(b *testing.B, r row, scan func(visit func(string, int) bool)) {
	wantSum := 0
	for i, key := range loadKeys(r.keys, r.size).present {
		wantSum += len(key) + i
	}

	sum := 0
	visit := func(key string, value int) bool {
		sum += len(key) + value
		return true
	}
	b.ReportAllocs()
	for b.Loop() {
		scan(visit)
	}

	require.Equal(b, b.N*wantSum, sum)
	reportPerEntry(b, b.N*r.size)
}

func BenchmarkScan(b *testing.B) {
	forEachRow(b, onEveryKeySet, func(b *testing.B, r row) {
		skipWithout[scanner[int]](b, r.impl)
		measureScan(b, r, sharedMap(r).(scanner[int]).scan)
	})
}

func BenchmarkScanBackward(b *testing.B) {
	forEachRow(b, onMainKeySets, func(b *testing.B, r row) {
		skipWithout[backwardScanner[int]](b, r.impl)
		measureScan(b, r, sharedMap(r).(backwardScanner[int]).scanBackward)
	})
}

// measureInsert times builds of a map from keys and reports the time for each key.
func measureInsert(b *testing.B, impl implementation[int], keys []string) {
	var m orderedMap[int]
	b.ReportAllocs()
	for b.Loop() {
		m = build(impl, keys)
	}

	require.Equal(b, len(keys), m.length())
	reportPerEntry(b, b.N*len(keys))
}

func BenchmarkInsert(b *testing.B) {
	forEachRow(b, onEveryKeySet, func(b *testing.B, r row) {
		dropSharedMap()
		measureInsert(b, r.impl, loadKeys(r.keys, r.size).present)
	})
}

func BenchmarkInsertSorted(b *testing.B) {
	forEachRow(b, onMainKeySets, func(b *testing.B, r row) {
		dropSharedMap()
		keys := slices.Sorted(slices.Values(loadKeys(r.keys, r.size).present))
		measureInsert(b, r.impl, keys)
	})
}

func BenchmarkDelete(b *testing.B) {
	forEachRow(b, onMainKeySets, func(b *testing.B, r row) {
		dropSharedMap()
		keys := loadKeys(r.keys, r.size).present
		targets := shuffledCopies(keys)[:len(keys)/2]

		var m orderedMap[int]
		b.ReportAllocs()
		for b.Loop() {
			b.StopTimer()
			m = build(r.impl, keys)
			b.StartTimer()

			for _, key := range targets {
				m.remove(key)
			}
		}

		require.Equal(b, len(keys)-len(targets), m.length())
		reportPerEntry(b, b.N*len(targets))
	})
}

// churnKey is a key that moves in and out of a map. It is removed with a copy of the string that
// was inserted, for the reason that shuffledCopies gives.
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
	forEachRow(b, onMainKeySets, func(b *testing.B, r row) {
		dropSharedMap()
		data := loadKeys(r.keys, r.size)
		m := build(r.impl, data.present)
		present := churnKeys(data.present)
		shuffle(newRandom(4), present)
		absent := churnKeys(data.absent[:len(present)])

		next := 0
		b.ReportAllocs()
		for b.Loop() {
			m.remove(present[next].remove)
			m.set(absent[next].insert, next)
			present[next], absent[next] = absent[next], present[next]
			next++
			if next == len(present) {
				next = 0
			}
		}

		require.Equal(b, len(present), m.length())
	})
}

func BenchmarkScanAndDelete(b *testing.B) {
	forEachRow(b, onMainKeySets, func(b *testing.B, r row) {
		skipWithout[liveScanner](b, r.impl)
		dropSharedMap()
		keys := loadKeys(r.keys, r.size).present
		targets := slices.Sorted(slices.Values(keys))
		for i, key := range targets {
			targets[i] = strings.Clone(key)
		}

		var m orderedMap[int]
		position, read := 0, 0
		visit := func(string, int) bool {
			// The scan reads the keys in order, so targets[position] is the key just read.
			if position%10 == 9 {
				m.remove(targets[position])
			}
			position++
			return true
		}
		b.ReportAllocs()
		for b.Loop() {
			b.StopTimer()
			m = build(r.impl, keys)
			ordered := m.(scanner[int])
			b.StartTimer()

			position = 0
			ordered.scan(visit)
			read += position
		}

		require.Equal(b, b.N*len(keys), read)
		require.Equal(b, len(keys)-len(keys)/10, m.length())
		reportPerEntry(b, read)
	})
}

func BenchmarkScanAndInsert(b *testing.B) {
	forEachRow(b, onMainKeySets, func(b *testing.B, r row) {
		skipWithout[liveScanner](b, r.impl)
		dropSharedMap()
		data := loadKeys(r.keys, r.size)
		added := data.absent[:len(data.present)/10]

		var m orderedMap[int]
		originals, next, read := 0, 0, 0
		// The new keys have the value -1, so that the scan does not count them as original.
		visit := func(_ string, value int) bool {
			read++
			if value < 0 {
				return true
			}
			originals++
			if originals%10 == 0 {
				m.set(added[next], -1)
				next++
			}
			return true
		}
		b.ReportAllocs()
		for b.Loop() {
			b.StopTimer()
			m = build(r.impl, data.present)
			ordered := m.(scanner[int])
			b.StartTimer()

			originals, next = 0, 0
			ordered.scan(visit)
		}

		require.Equal(b, len(data.present), originals)
		require.Equal(b, len(data.present)+len(added), m.length())
		reportPerEntry(b, read)
	})
}

// benchmarkCloneAndWrite times a clone followed by writes to it. keysOf returns the keys to
// write, and growth is the number of entries that each write adds.
func benchmarkCloneAndWrite(b *testing.B, keysOf func(keyData) []string, growth int) {
	forEachRow(b, onMainKeySets, func(b *testing.B, r row) {
		for _, writes := range []int{1, 10, 100} {
			b.Run(fmt.Sprintf("writes=%d", writes), func(b *testing.B) {
				if r.impl.cloneCopiesAll && r.size > largestCopiedClone {
					b.Skipf("%s copies the whole map in a clone", r.impl.name)
				}
				dropSharedMap()
				data := loadKeys(r.keys, r.size)
				base := build(r.impl, data.present)
				keys := keysOf(data)

				var cloned clonedMap[int]
				next := 0
				b.ReportAllocs()
				for b.Loop() {
					cloned = base.clone()
					for range writes {
						cloned.set(keys[next], next)
						next++
						if next == len(keys) {
							next = 0
						}
					}
					cloned.finish()
				}

				require.Equal(b, r.size+writes*growth, cloned.length())
				require.Equal(b, r.size, base.length())
			})
		}
	})
}

func BenchmarkCloneAndReplace(b *testing.B) {
	benchmarkCloneAndWrite(b, func(data keyData) []string {
		return shuffledCopies(data.present)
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
		return []int{edgeRowSize}
	}
	forEachRow(b, sizesOf, func(b *testing.B, r row) {
		for _, edge := range []string{"empty", "full"} {
			b.Run("edge="+edge, func(b *testing.B) {
				dropSharedMap()
				keys := r.keys.newSource()(edgeFullSize + 1)
				slices.Sort(keys)
				largest := churnKeys(keys[edgeFullSize:])[0]
				var initial []string
				if edge == "full" {
					initial = keys[:edgeFullSize]
				}
				m := build(r.impl, initial)

				b.ReportAllocs()
				for b.Loop() {
					m.set(largest.insert, 0)
					m.remove(largest.remove)
				}

				require.Equal(b, len(initial), m.length())
			})
		}
	})
}
