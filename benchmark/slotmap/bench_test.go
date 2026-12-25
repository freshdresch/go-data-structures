package slotmap

import (
	"fmt"
	"testing"
)

var lookupSizes = []int{1_000, 100_000, 1_000_000}

// forEachStore passes no store to benchmark, so that every run makes its own.
func forEachStore(
	b *testing.B,
	sizes []int,
	benchmark func(b *testing.B, impl implementation, size int),
) {
	for _, impl := range implementations {
		for _, size := range sizes {
			b.Run(fmt.Sprintf("impl=%s/size=%d", impl.name, size), func(b *testing.B) {
				b.ReportAllocs()
				benchmark(b, impl, size)
			})
		}
	}
}

func following(index, size int) int {
	index++
	if index == size {
		return 0
	}
	return index
}

func reportPerEntry(b *testing.B, entries int) {
	b.Helper()
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*entries), "ns/entry")
}

// BenchmarkGet visits random entries, because the keys are in random order.
func BenchmarkGet(b *testing.B) {
	forEachStore(b, lookupSizes, func(b *testing.B, impl implementation, size int) {
		entries := impl.newStore()
		live := fill(entries, size)
		next := 0
		for b.Loop() {
			entries.read(live[next])
			next = following(next, size)
		}
	})
}

func BenchmarkPointer(b *testing.B) {
	forEachStore(b, lookupSizes, func(b *testing.B, impl implementation, size int) {
		entries := impl.newStore()
		live := fill(entries, size)
		next := 0
		for b.Loop() {
			entries.readID(live[next])
			next = following(next, size)
		}
	})
}

// follow is a variable so that the call is not inlined, like the calls to a store.
var follow = func(value *record) uint64 {
	return value.id
}

func BenchmarkFollowPointer(b *testing.B) {
	for _, size := range lookupSizes {
		b.Run(fmt.Sprintf("size=%d", size), func(b *testing.B) {
			b.ReportAllocs()
			live := allocateRecords(size)
			next := 0
			for b.Loop() {
				follow(live[next])
				next = following(next, size)
			}
		})
	}
}

// allocateRecords is fill for plain pointers.
func allocateRecords(size int) []*record {
	random := newRandom()
	live := make([]*record, size)
	for i := range live {
		live[i] = &record{id: uint64(i)}
	}
	for range size {
		i := random.IntN(size)
		live[i] = &record{id: uint64(i)}
	}
	random.Shuffle(size, func(i, j int) {
		live[i], live[j] = live[j], live[i]
	})
	return live
}

func BenchmarkReplace(b *testing.B) {
	forEachStore(b, lookupSizes, func(b *testing.B, impl implementation, size int) {
		entries := impl.newStore()
		live := fill(entries, size)
		next := 0
		for b.Loop() {
			entries.remove(live[next])
			live[next] = entries.insert(record{id: uint64(next)})
			next = following(next, size)
		}
	})
}

// BenchmarkReplaceInBursts deletes many entries before it inserts as many, as an expiry loop does.
func BenchmarkReplaceInBursts(b *testing.B) {
	const burst = 100_000
	forEachStore(b, []int{1_000_000}, func(b *testing.B, impl implementation, size int) {
		entries := impl.newStore()
		live := fill(entries, size)
		first := 0
		for b.Loop() {
			replaced := live[first : first+burst]
			for _, key := range replaced {
				entries.remove(key)
			}
			for i := range replaced {
				replaced[i] = entries.insert(record{id: uint64(i)})
			}
			first = (first + burst) % size
		}
		reportPerEntry(b, burst)
	})
}

func BenchmarkInsertAll(b *testing.B) {
	insertSizes := []int{10, 1_000, 100_000}
	forEachStore(b, insertSizes, func(b *testing.B, impl implementation, size int) {
		benchmarkInsertAll(b, impl.newStore, size)
	})
	for _, size := range insertSizes {
		newSizedStore := func() store {
			return &mapStore{entries: make(map[uint64]record, size)}
		}
		b.Run(fmt.Sprintf("impl=gomapsized/size=%d", size), func(b *testing.B) {
			b.ReportAllocs()
			benchmarkInsertAll(b, newSizedStore, size)
		})
	}
}

func benchmarkInsertAll(b *testing.B, newStore func() store, size int) {
	for b.Loop() {
		entries := newStore()
		for i := range size {
			entries.insert(record{id: uint64(i)})
		}
	}
	reportPerEntry(b, size)
}

func BenchmarkLoop(b *testing.B) {
	cases := []struct {
		size        int
		keptPercent int
	}{
		{size: 1_000, keptPercent: 100},
		{size: 100_000, keptPercent: 100},
		{size: 100_000, keptPercent: 50},
		{size: 100_000, keptPercent: 10},
		{size: 1_000_000, keptPercent: 100},
	}
	for _, impl := range implementations {
		for _, tc := range cases {
			name := fmt.Sprintf("impl=%s/size=%d/kept=%d%%", impl.name, tc.size, tc.keptPercent)
			b.Run(name, func(b *testing.B) {
				b.ReportAllocs()
				kept := tc.size * tc.keptPercent / 100
				entries := fillAndKeep(impl, tc.size, kept)
				for b.Loop() {
					entries.sum()
				}
				reportPerEntry(b, kept)
			})
		}
	}
}

func BenchmarkLoopOverFew(b *testing.B) {
	forEachStore(b, []int{1_000_000}, func(b *testing.B, impl implementation, size int) {
		entries := fillAndKeep(impl, size, 10)
		for b.Loop() {
			entries.sum()
		}
	})
}

// fillAndKeep returns a filled store from which all but kept random entries were deleted.
func fillAndKeep(impl implementation, size, kept int) store {
	entries := impl.newStore()
	for _, key := range fill(entries, size)[kept:] {
		entries.remove(key)
	}
	return entries
}
