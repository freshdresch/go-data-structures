package rangemap

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	checkedKeys   = 1000
	checkedWrites = 5000
)

func TestAdaptersAgree(t *testing.T) {
	for _, impl := range implementations {
		for _, values := range []int64{3, manyValues} {
			t.Run(fmt.Sprintf("values=%d/impl=%s", values, impl.name), func(t *testing.T) {
				checkAgainstArray(t, impl.newMap(), values)
			})
		}
	}
	for _, impl := range segmentImplementations() {
		t.Run("segments/impl="+impl.name, func(t *testing.T) {
			checkSegments(t, impl.newSet())
		})
	}
}

func TestWindowsSpanAboutTenRanges(t *testing.T) {
	const size = 1000
	lows, width := randomWindows(size)
	ranges := steadyMap(ownImplementation, size, manyValues)
	visited := averageVisited(ranges, lows, width)
	assert.GreaterOrEqual(t, visited, 9.0)
	assert.LessOrEqual(t, visited, 13.0)
}

// checkAgainstArray compares a map with an array that holds the value of every key, or 0. Narrow
// writes, deletes, and a few wide ones change both.
func checkAgainstArray(
	t *testing.T,
	ranges rangeMap,
	values int64,
) {
	t.Helper()
	random := rand.New(rand.NewPCG(1, uint64(values)))
	var model [checkedKeys]int64

	for step := range checkedWrites {
		widest := int64(20)
		if random.IntN(100) == 0 {
			widest = checkedKeys
		}
		low := random.Int64N(checkedKeys)
		high := min(low+1+random.Int64N(widest), checkedKeys)

		value := int64(0)
		if random.IntN(4) == 0 {
			ranges.Delete(low, high)
		} else {
			value = 1 + random.Int64N(values)
			ranges.Set(low, high, value)
		}
		for key := low; key < high; key++ {
			model[key] = value
		}

		key := random.Int64N(checkedKeys)
		require.Equal(t, model[key], ranges.Find(key), "step %d, key %d", step, key)

		windowLow := random.Int64N(checkedKeys)
		windowHigh := windowLow + 1 + random.Int64N(100)
		wantCount, wantSum := countRanges(model[:], windowLow, min(windowHigh, checkedKeys))
		count, sum := ranges.Overlapping(windowLow, windowHigh)
		require.Equal(t, wantCount, count, "step %d, window %d %d", step, windowLow, windowHigh)
		require.Equal(t, wantSum, sum, "step %d, window %d %d", step, windowLow, windowHigh)

		wantLen, _ := countRanges(model[:], 0, checkedKeys)
		require.Equal(t, wantLen, ranges.Len(), "step %d", step)
	}
}

// countRanges counts the runs of equal values that have a key in the bounds, and adds them up.
func countRanges(
	model []int64,
	low, high int64,
) (count int, sum int64) {
	for key := low; key < high; key++ {
		startsRange := key == low || model[key] != model[key-1]
		if model[key] != 0 && startsRange {
			count++
			sum += model[key]
		}
	}
	return count, sum
}

// checkSegments compares a set with an array that says which segments are held.
func checkSegments(t *testing.T, set segmentSet) {
	t.Helper()
	const lag = 50
	source := newArrivalSource(0.05, lag)
	incoming := receiver{set: set}
	var held [checkedWrites + lag]bool

	for step := range checkedWrites {
		next := source.arrive()
		incoming.receive(next)
		held[next.segment] = true
		clear(held[:next.hole])

		var want []span
		for segment, isHeld := range held {
			if !isHeld {
				continue
			}
			low := int64(segment) * segmentBytes
			if len(want) > 0 && want[len(want)-1].high == low {
				want[len(want)-1].high += segmentBytes
				continue
			}
			want = append(want, span{low: low, high: low + segmentBytes})
		}

		require.Equal(t, len(want), set.Len(), "step %d", step)
		assertHolds(t, set, want)
		if t.Failed() {
			return
		}
	}
}

// assertHolds checks the ranges of a set whose count is already known to be right.
func assertHolds(
	t *testing.T,
	set segmentSet,
	want []span,
) {
	t.Helper()
	if scanned, ok := set.(*scanSet); ok {
		assert.True(t, slices.Equal(want, scanned.spans), "want %v, got %v", want, scanned.spans)
		return
	}

	ranges, ok := set.(rangeMap)
	require.True(t, ok)
	for _, wanted := range want {
		for _, key := range []int64{wanted.low, wanted.high - 1} {
			assert.Equal(t, int64(1), ranges.Find(key), "key %d", key)
		}
		assert.Zero(t, ranges.Find(wanted.high), "key %d", wanted.high)
	}
}
