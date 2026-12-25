package slotmap

import (
	"fmt"
	"testing"
)

var lookupSizes = []int{1_000, 100_000, 1_000_000}

// forEachStore runs a benchmark for each implementation and size. The benchmark gets no store,
// so that every run makes its own.
func forEachStore(
	b *testing.B,
	sizes []int,
	benchmark func(b *testing.B, impl implementation, size int),
) {
	for _, impl := range implementations {
		for _, size := range sizes {
			b.Run(fmt.Sprintf("impl=%s/size=%d", impl.name, size), func(b *testing.B) {
				benchmark(b, impl, size)
			})
		}
	}
}

// The handles are in random order, so going through them in turn visits random entries.
func BenchmarkGet(b *testing.B) {
	forEachStore(b, lookupSizes, func(b *testing.B, impl implementation, size int) {
		entries := impl.newStore()
		live := fill(entries, size)
		next := 0
		for b.Loop() {
			entries.read(live[next])
			next++
			if next == size {
				next = 0
			}
		}
	})
}

func BenchmarkPointer(b *testing.B) {
	forEachStore(b, lookupSizes, func(b *testing.B, impl implementation, size int) {
		entries := impl.newStore()
		live := fill(entries, size)
		next := 0
		for b.Loop() {
			entries.touch(live[next])
			next++
			if next == size {
				next = 0
			}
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
			live := allocateRecords(size)
			next := 0
			for b.Loop() {
				follow(live[next])
				next++
				if next == size {
					next = 0
				}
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
			next++
			if next == size {
				next = 0
			}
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
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*burst), "ns/entry")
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
			benchmarkInsertAll(b, newSizedStore, size)
		})
	}
}

func benchmarkInsertAll(b *testing.B, newStore func() store, size int) {
	b.ReportAllocs()
	for b.Loop() {
		entries := newStore()
		for i := range size {
			entries.insert(record{id: uint64(i)})
		}
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*size), "ns/entry")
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
				kept := tc.size * tc.keptPercent / 100
				entries := fillAndKeep(impl, tc.size, kept)
				for b.Loop() {
					entries.sum()
				}
				perLoop := float64(b.Elapsed().Nanoseconds()) / float64(b.N)
				b.ReportMetric(perLoop/float64(kept), "ns/entry")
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
