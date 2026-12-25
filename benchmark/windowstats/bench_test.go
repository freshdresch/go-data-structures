package windowstats

import (
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/freshdresch/go-data-structures/windowstats"
)

const (
	valuesInWindow  = 600_000
	sliceLength     = window / recordSlices
	valuesPerSlice  = valuesInWindow / recordSlices
	valueSeparation = window / valuesInWindow
)

// fillWindow records values that are spread evenly over one window from start, and returns the time
// of the last one.
func fillWindow(filled store, start time.Time) time.Time {
	var now time.Time
	for i := range valuesInWindow {
		now = start.Add(time.Duration(i) * valueSeparation)
		filled.record(now, latencyAt(i))
	}
	return now
}

// BenchmarkClock is what a caller without a time at hand needs in addition.
func BenchmarkClock(b *testing.B) {
	for b.Loop() {
		_ = time.Now()
	}
}

// BenchmarkRecord starts with a full window, so that no store still grows.
func BenchmarkRecord(b *testing.B) {
	for _, impl := range implementations {
		b.Run("impl="+impl.name, func(b *testing.B) {
			b.ReportAllocs()
			start := alignedNow()
			recorded := impl.newStore(b, start, recordSlices)
			now := fillWindow(recorded, start)
			next := valuesInWindow
			for b.Loop() {
				now = now.Add(valueSeparation)
				recorded.record(now, latencyAt(next))
				next++
			}
		})
	}
}

// BenchmarkRecordShared records from GOMAXPROCS goroutines into one store. A row reads the clock
// before any lock if its store takes the time.
func BenchmarkRecordShared(b *testing.B) {
	for _, impl := range implementations {
		b.Run("impl="+impl.name, func(b *testing.B) {
			b.ReportAllocs()
			shared := impl.newStore(b, alignedNow(), recordSlices)
			if !impl.locks {
				shared = &lockedStore{guarded: shared}
			}
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				next := rand.IntN(latencyCount)
				var now time.Time
				for pb.Next() {
					if impl.takesTime {
						now = time.Now()
					}
					shared.record(now, latencyAt(next))
					next++
				}
			})
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "values/s")
		})
	}
}

// BenchmarkQuantile reads the 99th percentile of one window of values.
func BenchmarkQuantile(b *testing.B) {
	for _, impl := range implementations {
		if !impl.sliced {
			b.Run("impl="+impl.name, func(b *testing.B) {
				benchmarkQuantile(b, impl, recordSlices)
			})
			continue
		}
		for _, sliceCount := range []int{10, 60} {
			b.Run(fmt.Sprintf("impl=%s/slices=%d", impl.name, sliceCount), func(b *testing.B) {
				benchmarkQuantile(b, impl, sliceCount)
			})
		}
	}
}

func benchmarkQuantile(b *testing.B, impl implementation, sliceCount int) {
	b.ReportAllocs()
	start := alignedNow()
	filled := impl.newStore(b, start, sliceCount)
	now := fillWindow(filled, start)
	for b.Loop() {
		filled.quantile(now, 0.99)
	}
}

func BenchmarkQuantileAfterPause(b *testing.B) {
	for _, expired := range []int{1, 30, 59} {
		b.Run(fmt.Sprintf("impl=windowstats/expired=%d", expired), func(b *testing.B) {
			b.ReportAllocs()
			start := alignedNow()
			filled := newWindowStore(b, start, recordSlices)
			now := fillWindow(filled, start).Add(time.Duration(expired) * sliceLength)
			for b.Loop() {
				filled.quantile(now, 0.99)
			}
		})
	}
}

// fillSlices records valuesPerSlice values in each of count slices, from the one that starts at
// sliceStart, except for the first skipped values of the first slice.
func fillSlices(filled store, sliceStart time.Time, count, skipped int) {
	for i := skipped; i < count*valuesPerSlice; i++ {
		filled.record(sliceStart.Add(time.Duration(i)*valueSeparation), latencyAt(i))
	}
}

// BenchmarkNextSlice reports the time of the one Record that moves the window, as ns/move. It
// times that call by hand, so the figure includes one reading of the clock.
func BenchmarkNextSlice(b *testing.B) {
	b.Run("impl=windowstats/moved=slice", func(b *testing.B) {
		b.ReportAllocs()
		sliceStart := alignedNow()
		filled := newWindowStore(b, sliceStart, recordSlices)
		fillSlices(filled, sliceStart, recordSlices, 0)
		sliceStart = sliceStart.Add((recordSlices - 1) * sliceLength)

		var moving time.Duration
		for b.Loop() {
			sliceStart = sliceStart.Add(sliceLength)
			before := time.Now()
			filled.record(sliceStart, latencyAt(0))
			moving += time.Since(before)
			fillSlices(filled, sliceStart, 1, 1)
		}
		reportMove(b, moving)
	})
	b.Run("impl=windowstats/moved=window", func(b *testing.B) {
		b.ReportAllocs()
		sliceStart := alignedNow()
		filled := newWindowStore(b, sliceStart, recordSlices)

		var moving time.Duration
		for b.Loop() {
			// The value that moved the window is the first one of its slice.
			fillSlices(filled, sliceStart, recordSlices, 1)
			// The last filled slice is recordSlices - 1 after sliceStart, so this is a window later.
			sliceStart = sliceStart.Add((2*recordSlices - 1) * sliceLength)
			before := time.Now()
			filled.record(sliceStart, latencyAt(0))
			moving += time.Since(before)
		}
		reportMove(b, moving)
	})
}

// reportMove replaces ns/op, which would include the time to fill the slices again.
func reportMove(b *testing.B, moving time.Duration) {
	b.Helper()
	b.ReportMetric(0, "ns/op")
	b.ReportMetric(float64(moving.Nanoseconds())/float64(b.N), "ns/move")
}

func BenchmarkCounter(b *testing.B) {
	b.Run("op=add", func(b *testing.B) {
		b.ReportAllocs()
		now := alignedNow()
		counter := windowstats.NewCounter[uint64](now, sliceLength, recordSlices)
		for b.Loop() {
			now = now.Add(valueSeparation)
			counter.Add(now, 1500)
		}
	})
	b.Run("op=rate", func(b *testing.B) {
		b.ReportAllocs()
		start := alignedNow()
		counter := windowstats.NewCounter[uint64](start, sliceLength, recordSlices)
		var now time.Time
		for i := range valuesInWindow {
			now = start.Add(time.Duration(i) * valueSeparation)
			counter.Add(now, 1500)
		}
		for b.Loop() {
			counter.Rate(now)
		}
	})
}
