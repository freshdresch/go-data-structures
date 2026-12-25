package windowstats_test

import (
	"math"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/freshdresch/go-data-structures/windowstats"
)

const maxDuration = time.Duration(math.MaxInt64)

func TestQuantileOfSmallSets(t *testing.T) {
	t.Parallel()
	upTo25 := make([]int64, 0, 25)
	for value := range int64(25) {
		upTo25 = append(upTo25, value+1)
	}
	tests := []struct {
		name     string
		values   []int64
		quantile float64
		want     int64
	}{
		{"median of an even count", []int64{4, 2, 1, 3}, 0.5, 2},
		{"median of an odd count", []int64{30, 10, 20}, 0.5, 20},
		{"exactly at a rank", []int64{1, 2, 3, 4}, 0.75, 3},
		{"just above a rank", []int64{1, 2, 3, 4}, 0.76, 4},
		{"just above the first rank", []int64{1, 2, 3, 4}, 0.26, 2},
		{"zero", []int64{1, 2, 3, 4}, 0, 1},
		{"one", []int64{1, 2, 3, 4}, 1, 4},
		{"single value", []int64{1_000_003}, 0.5, 1_000_003},
		{"repeated value", []int64{5, 9, 5, 5}, 0.75, 5},
		{"negative value", []int64{-7, 3, 4}, 0.1, 0},
		{"product rounds up", upTo25, 0.28, 8},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			histogram := windowstats.NewHistogram[int64](start, time.Second, 2)
			for _, value := range tc.values {
				histogram.Record(start, value)
			}
			got, ok := histogram.Quantile(start, tc.quantile)
			require.True(t, ok)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestValueLeavesWithItsSlice(t *testing.T) {
	t.Parallel()
	recorded := start.Add(1500 * time.Millisecond)
	leaves := start.Add(4 * time.Second)
	histogram := windowstats.NewHistogram[int64](start, time.Second, 3)
	counter := windowstats.NewCounter[int64](start, time.Second, 3)
	histogram.Record(recorded, 5)
	counter.Add(recorded, 5)

	assert.Equal(t, uint64(1), histogram.Count(leaves.Add(-1)))
	assert.Equal(t, int64(5), counter.Sum(leaves.Add(-1)))
	assert.Zero(t, histogram.Count(leaves))
	assert.Zero(t, counter.Sum(leaves))
	_, ok := histogram.Quantile(leaves, 0.5)
	assert.False(t, ok)
}

func TestTimesBeyondRangeOfDuration(t *testing.T) {
	t.Parallel()
	histogram := windowstats.NewHistogram[int64](start, time.Second, 3)
	counter := windowstats.NewCounter[int64](start, time.Second, 3)
	histogram.Record(start, 1)
	counter.Add(start, 1)

	for years := 300; years <= 900; years += 300 {
		now := start.AddDate(years, 0, 0)
		histogram.Record(now, 2)
		counter.Add(now, 2)
	}
	limit := start.Add(maxDuration)
	assert.Equal(t, uint64(3), histogram.Count(limit))
	assert.Equal(t, int64(6), counter.Sum(limit))
	assert.Equal(t, 2*time.Second+maxDuration%time.Second, histogram.Span(limit))
}

func TestRecordInFutureMovesWindow(t *testing.T) {
	t.Parallel()
	histogram := windowstats.NewHistogram[int64](start, time.Second, 3)
	histogram.Record(start, 1)
	future := start.Add(time.Hour)
	assert.Zero(t, histogram.Count(future))
	assert.Equal(t, uint64(1), histogram.Count(start), "a read must not move the window")

	histogram.Record(future, 2)
	histogram.Record(start.Add(time.Second), 3)
	assert.Equal(t, uint64(2), histogram.Count(start.Add(time.Second)))
	assert.Equal(t, uint64(2), histogram.Count(future.Add(2*time.Second)))
	assert.Zero(t, histogram.Count(future.Add(3*time.Second)))
}

func TestLateReadHasRateOfLatestTime(t *testing.T) {
	t.Parallel()
	histogram := windowstats.NewHistogram[int64](start, time.Second, 2)
	counter := windowstats.NewCounter[int64](start, time.Second, 2)
	for tenths := range time.Duration(21) {
		now := start.Add(tenths * 100 * time.Millisecond)
		histogram.Record(now, 1)
		counter.Add(now, 1)
	}

	late := start.Add(1999 * time.Millisecond)
	assert.Equal(t, time.Second, histogram.Span(late))
	assert.InDelta(t, 11, histogram.CountRate(late), 1e-9)
	assert.InDelta(t, 11, counter.Rate(late), 1e-9)
}

func TestSingleSlice(t *testing.T) {
	t.Parallel()
	histogram := windowstats.NewHistogram[int64](start, time.Second, 1)
	second := start.Add(time.Second)
	histogram.Record(start, 1)
	histogram.Record(second, 2)
	assert.Equal(t, uint64(1), histogram.Count(second))
	assert.Zero(t, histogram.Span(second))
	assert.Zero(t, histogram.CountRate(second))
	assert.InDelta(t, 2, histogram.CountRate(second.Add(time.Second/2)), 1e-9)
}

func TestLongestWindow(t *testing.T) {
	t.Parallel()
	histogram := windowstats.NewHistogram[int64](start, maxDuration/2, 2)
	histogram.Record(start, 1)
	histogram.Record(start.Add(maxDuration-2), 2)
	assert.Equal(t, uint64(2), histogram.Count(start))
	assert.Equal(t, maxDuration-2, histogram.Span(start))
	assert.Equal(t, uint64(1), histogram.Count(start.Add(maxDuration)))
}

func TestSumRecoversFromOverflow(t *testing.T) {
	t.Parallel()
	histogram := windowstats.NewHistogram[int64](start, time.Second, 2)
	counter := windowstats.NewCounter[int64](start, time.Second, 2)
	second := start.Add(time.Second)
	for _, now := range []time.Time{start, second} {
		histogram.Record(now, math.MaxInt64)
		counter.Add(now, math.MaxInt64)
	}
	assert.Equal(t, int64(-2), histogram.Sum(second))
	assert.Equal(t, int64(-2), counter.Sum(second))

	later := start.Add(2 * time.Second)
	assert.Equal(t, int64(math.MaxInt64), histogram.Sum(later))
	assert.Equal(t, int64(math.MaxInt64), counter.Sum(later))
	histogram.Record(later, 0)
	counter.Add(later, 0)
	assert.Equal(t, int64(math.MaxInt64), histogram.Sum(later))
	assert.Equal(t, int64(math.MaxInt64), counter.Sum(later))
}

func TestQuantileRejectsOtherNumbers(t *testing.T) {
	t.Parallel()
	histogram := windowstats.NewHistogram[int64](start, time.Second, 2)
	for _, quantile := range []float64{math.NaN(), -0.001, 1.001, math.Inf(1)} {
		assert.Panics(t, func() { histogram.Quantile(start, quantile) }, "%v", quantile)
	}
}

func TestConstructorsRejectWindow(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		start       time.Time
		sliceLength time.Duration
		sliceCount  int
		want        string
	}{
		{"zero start", time.Time{}, time.Second, 1, "start must be after the zero time"},
		{"earlier start", time.Time{}.Add(-1), time.Second, 1, "start must be after the zero time"},
		{"zero length", start, 0, 1, "slice length must be positive"},
		{"negative length", start, -1, 1, "slice length must be positive"},
		{"zero count", start, time.Second, 0, "slice count must be positive"},
		{"negative count", start, time.Second, -1, "slice count must be positive"},
		{"window too long", start, maxDuration/2 + 1, 2, "window is too long for a time.Duration"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.PanicsWithValue(t, "windowstats: "+tc.want, func() {
				windowstats.NewHistogram[int64](tc.start, tc.sliceLength, tc.sliceCount)
			})
			assert.PanicsWithValue(t, "windowstats: "+tc.want, func() {
				windowstats.NewCounter[int64](tc.start, tc.sliceLength, tc.sliceCount)
			})
		})
	}
}

func TestZeroValuesPanic(t *testing.T) {
	t.Parallel()
	var histogram windowstats.Histogram[int64]
	var counter windowstats.Counter[int64]
	calls := map[string]func(now time.Time){
		"Record":       func(now time.Time) { histogram.Record(now, 1) },
		"Quantile":     func(now time.Time) { histogram.Quantile(now, 0.5) },
		"Count":        func(now time.Time) { histogram.Count(now) },
		"CountRate":    func(now time.Time) { histogram.CountRate(now) },
		"Sum":          func(now time.Time) { histogram.Sum(now) },
		"Span":         func(now time.Time) { histogram.Span(now) },
		"Add":          func(now time.Time) { counter.Add(now, 1) },
		"Counter.Sum":  func(now time.Time) { counter.Sum(now) },
		"Rate":         func(now time.Time) { counter.Rate(now) },
		"Counter.Span": func(now time.Time) { counter.Span(now) },
	}
	for name, call := range calls {
		assert.Panics(t, func() { call(start) }, name)
		assert.Panics(t, func() { call(time.Time{}) }, name)
	}
}

func TestZeroTimePanics(t *testing.T) {
	t.Parallel()
	const want = "windowstats: now must not be the zero time"
	histogram := windowstats.NewHistogram[int64](start, time.Second, 2)
	counter := windowstats.NewCounter[int64](start, time.Second, 2)
	assert.PanicsWithValue(t, want, func() { histogram.Record(time.Time{}, 1) })
	assert.PanicsWithValue(t, want, func() { histogram.Count(time.Time{}) })
	assert.PanicsWithValue(t, want, func() { counter.Add(time.Time{}, 1) })
	assert.PanicsWithValue(t, want, func() { counter.Rate(time.Time{}) })
}

func TestSteadyLoadAndReadsDoNotAllocate(t *testing.T) {
	const sliceCount = 4
	histogram := windowstats.NewHistogram[int64](start, time.Second, sliceCount)
	counter := windowstats.NewCounter[int64](start, time.Second, sliceCount)
	now := start
	fillWindow := func() {
		for range sliceCount {
			now = now.Add(time.Second)
			for value := int64(1); value < 1<<40; value *= 2 {
				histogram.Record(now, value)
				counter.Add(now, value)
			}
		}
	}
	fillWindow()
	assert.Zero(t, testing.AllocsPerRun(10, fillWindow))

	allocations := testing.AllocsPerRun(10, func() {
		now = now.Add(time.Hour)
		fillWindow()
	})
	assert.Zero(t, allocations, "groups must be reused after all slices expired at once")

	allocations = testing.AllocsPerRun(10, func() {
		for expired := range time.Duration(sliceCount + 1) {
			later := now.Add(expired * time.Second)
			histogram.Quantile(later, 0.5)
			histogram.CountRate(later)
			histogram.Sum(later)
			counter.Rate(later)
		}
	})
	assert.Zero(t, allocations)
}

func TestConcurrentReads(t *testing.T) {
	t.Parallel()
	const sliceCount, valuesPerSlice = 4, 10
	histogram := windowstats.NewHistogram[int64](start, time.Second, sliceCount)
	counter := windowstats.NewCounter[int64](start, time.Second, sliceCount)
	for second := range time.Duration(sliceCount) {
		for range valuesPerSlice {
			histogram.Record(start.Add(second*time.Second), int64(second))
			counter.Add(start.Add(second*time.Second), 1)
		}
	}

	var readers sync.WaitGroup
	for range 4 {
		readers.Go(func() {
			for expired := range sliceCount {
				now := start.Add(time.Duration(sliceCount-1+expired) * time.Second)
				count := (sliceCount - expired) * valuesPerSlice
				assert.Equal(t, uint64(count), histogram.Count(now))
				assert.Equal(t, int64(count), counter.Sum(now))
				smallestQuarter, ok := histogram.Quantile(now, 0.2)
				assert.True(t, ok)
				assert.Equal(t, int64(expired), smallestQuarter)
			}
		})
	}
	readers.Wait()
}
