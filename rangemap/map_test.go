package rangemap_test

import (
	"fmt"
	"iter"
	"math"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"unsafe"
	"weak"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/freshdresch/go-data-structures/rangemap"
)

const changedPanic = "rangemap: Set or Delete called during a loop"

// touching returns a map of the ranges [i, i+1) with the value i, for i below count.
func touching(count int) *rangemap.Map[int, int] {
	ranges := new(rangemap.Map[int, int])
	for i := range count {
		ranges.Set(i, i+1, i)
	}
	return ranges
}

func keysOf[V any](loop iter.Seq2[rangemap.Range[int], V]) []rangemap.Range[int] {
	var spans []rangemap.Range[int]
	for span := range loop {
		spans = append(spans, span)
	}
	return spans
}

func TestRangesWithoutKeys(t *testing.T) {
	nan := math.NaN()
	for _, bounds := range [][2]float64{{1, 1}, {2, 1}, {nan, 1}, {1, nan}, {nan, nan}} {
		t.Run(fmt.Sprint(bounds), func(t *testing.T) {
			low, high := bounds[0], bounds[1]
			var ranges rangemap.Map[float64, int]
			ranges.Set(0, 3, 1)
			set := func() { ranges.Set(low, high, 2) }
			if low == high {
				assert.NotPanics(t, set)
			} else {
				assert.PanicsWithValue(t, "rangemap: low is greater than high or NaN", set)
			}

			ranges.Delete(low, high)
			for span := range ranges.Overlapping(low, high) {
				assert.Fail(t, "overlapping range", "%v", span)
			}
			for span := range ranges.Gaps(low, high) {
				assert.Fail(t, "gap", "%v", span)
			}
			span, value, found := ranges.Find(1)
			assert.True(t, found)
			assert.Equal(t, rangemap.Range[float64]{Low: 0, High: 3}, span)
			assert.Equal(t, 1, value)
		})
	}
}

func TestEmptyMap(t *testing.T) {
	var ranges rangemap.Map[float64, int]
	ranges.Delete(1, 2)
	_, _, found := ranges.Find(1)
	assert.False(t, found)
	gaps := slices.Collect(ranges.Gaps(1, 2))
	assert.Equal(t, []rangemap.Range[float64]{{Low: 1, High: 2}}, gaps)

	ranges.Set(math.Inf(-1), math.Inf(1), 1)
	_, _, found = ranges.Find(math.NaN())
	assert.False(t, found)
}

func TestLastOfEqualValuesStays(t *testing.T) {
	negativeZero := math.Copysign(0, -1)
	var ranges rangemap.Map[float64, float64]
	ranges.Set(-1, negativeZero, 0)
	ranges.Set(0, 1, negativeZero)

	span, value, _ := ranges.Find(-1)
	assert.Equal(t, rangemap.Range[float64]{Low: -1, High: 1}, span)
	assert.True(t, math.Signbit(value))

	ranges.Set(-0.5, 0.5, 0)
	span, value, _ = ranges.Find(-1)
	assert.Equal(t, rangemap.Range[float64]{Low: -1, High: 1}, span)
	assert.False(t, math.Signbit(value))

	for i := 10; i < 400; i++ {
		ranges.Set(float64(i), float64(i+1), float64(i))
	}
	ranges.Set(400, 401, negativeZero)
	ranges.Set(10, 400, 0)
	span, value, _ = ranges.Find(10)
	assert.Equal(t, rangemap.Range[float64]{Low: 10, High: 401}, span)
	assert.False(t, math.Signbit(value))
}

func TestNaNValuesStayApart(t *testing.T) {
	const count = 200
	var ranges rangemap.Map[int, float64]
	var want []rangemap.Range[int]
	for i := range count {
		ranges.Set(4*i, 4*i+4, math.NaN())
		want = append(want, rangemap.Range[int]{Low: 4 * i, High: 4*i + 4})
	}
	require.Equal(t, want, keysOf(ranges.All()))

	ranges.Set(1, 2, math.NaN())
	ranges.Set(6, 4*count-2, math.NaN())
	want = []rangemap.Range[int]{
		{Low: 0, High: 1}, {Low: 1, High: 2}, {Low: 2, High: 4}, {Low: 4, High: 6},
		{Low: 6, High: 4*count - 2}, {Low: 4*count - 2, High: 4 * count},
	}
	assert.Equal(t, want, keysOf(ranges.All()))
}

func TestSetWithValuesThatCannotBeCompared(t *testing.T) {
	const count = 200
	var ranges rangemap.Map[int, any]
	for i := range count {
		ranges.Set(2*i, 2*i+2, i)
	}
	ranges.Set(101, 103, []int{1})
	before := keysOf(ranges.All())

	// The bounds touch the slice from the left and the right, in one leaf and across leaves.
	for _, bounds := range [][2]int{{103, 104}, {102, 110}, {103, 390}, {90, 101}, {0, 102}} {
		assert.Panics(t, func() { ranges.Set(bounds[0], bounds[1], []int{2}) }, "%v", bounds)
		assert.Equal(t, before, keysOf(ranges.All()), "%v", bounds)
	}

	ranges.Set(101, 103, []int{2})
	assert.Equal(t, before, keysOf(ranges.All()))
	// Without a neighbor in front, the replaced range is the first one that Set finds.
	ranges.Delete(100, 101)
	ranges.Set(101, 103, []int{2})
	// The slice behind a gap is not touched.
	ranges.Delete(98, 101)
	ranges.Set(98, 99, []int{2})
	ranges.Set(100, 104, []int{3})
	span, value, _ := ranges.Find(101)
	assert.Equal(t, rangemap.Range[int]{Low: 100, High: 104}, span)
	assert.Equal(t, []int{3}, value)

	ranges.Delete(102, 104)
	span, _, _ = ranges.Find(101)
	assert.Equal(t, rangemap.Range[int]{Low: 100, High: 102}, span)
	ranges.Delete(100, 102)
	assert.Equal(t, count-2, ranges.Len())
}

// loops returns every kind of loop. Each visits at least one range of touching(100).
func loops(ranges *rangemap.Map[int, int]) map[string]iter.Seq2[rangemap.Range[int], int] {
	return map[string]iter.Seq2[rangemap.Range[int], int]{
		"all":         ranges.All(),
		"backward":    ranges.Backward(),
		"overlapping": ranges.Overlapping(98, 200),
		"gaps": func(yield func(rangemap.Range[int], int) bool) {
			for gap := range ranges.Gaps(-10, 200) {
				if !yield(gap, 0) {
					return
				}
			}
		},
	}
}

func TestLoopPanicsAfterChange(t *testing.T) {
	changes := map[string]func(*rangemap.Map[int, int]){
		"set":                     func(ranges *rangemap.Map[int, int]) { ranges.Set(50, 60, 1) },
		"set nothing":             func(ranges *rangemap.Map[int, int]) { ranges.Set(5, 5, 1) },
		"delete":                  func(ranges *rangemap.Map[int, int]) { ranges.Delete(50, 60) },
		"delete nothing":          func(ranges *rangemap.Map[int, int]) { ranges.Delete(300, 400) },
		"delete an empty range":   func(ranges *rangemap.Map[int, int]) { ranges.Delete(5, 5) },
		"delete in an inner loop": deleteInLoop,
		"set that panics":         setReversed,
	}
	for changeName, change := range changes {
		for name := range loops(touching(0)) {
			t.Run(changeName+" in "+name, func(t *testing.T) {
				ranges := touching(100)
				visited := 0
				assert.PanicsWithValue(t, changedPanic, func() {
					for range loops(ranges)[name] {
						visited++
						change(ranges)
					}
				})
				assert.Equal(t, 1, visited)

				assert.NotPanics(t, func() {
					for range loops(ranges)[name] {
						change(ranges)
						break
					}
				})
			})
		}
	}
}

func deleteInLoop(ranges *rangemap.Map[int, int]) {
	for span := range ranges.All() {
		ranges.Delete(span.Low, span.High)
		break
	}
}

func setReversed(ranges *rangemap.Map[int, int]) {
	defer func() { _ = recover() }()
	ranges.Set(60, 50, 1)
}

func TestLoopPanicsAfterChangeInLastPass(t *testing.T) {
	for name := range loops(touching(0)) {
		ranges := touching(1)
		ranges.Set(98, 200, 1)
		passes := 0
		for range loops(ranges)[name] {
			passes++
		}
		assert.PanicsWithValue(t, changedPanic, func() {
			for range loops(ranges)[name] {
				passes--
				if passes == 0 {
					ranges.Delete(0, 200)
				}
			}
		}, name)
	}

	var empty rangemap.Map[int, int]
	assert.PanicsWithValue(t, changedPanic, func() {
		for gap := range empty.Gaps(0, 1) {
			empty.Set(gap.Low, gap.High, 1)
		}
	})
}

func TestPullAfterChange(t *testing.T) {
	ranges := touching(100)
	next, stop := iter.Pull2(ranges.All())
	defer stop()
	_, _, ok := next()
	require.True(t, ok)
	ranges.Delete(50, 53)
	assert.PanicsWithValue(t, changedPanic, func() { next() })

	next, stop = iter.Pull2(ranges.All())
	_, _, ok = next()
	require.True(t, ok)
	ranges.Delete(51, 54)
	assert.NotPanics(t, stop)
}

func TestIteratorReadsMapWhenItRuns(t *testing.T) {
	ranges := touching(0)
	iterators := loops(ranges)
	ranges.Set(0, 1, 1)
	ranges.Set(99, 100, 1)
	want := map[string]int{"all": 2, "backward": 2, "overlapping": 1, "gaps": 3}
	for name, loop := range iterators {
		for range 2 {
			assert.Len(t, keysOf(loop), want[name], name)
		}
	}
}

func TestConcurrentLoops(t *testing.T) {
	ranges := touching(2000)
	var readers sync.WaitGroup
	for range 4 {
		readers.Go(func() {
			count := len(keysOf(ranges.All())) + len(keysOf(ranges.Backward()))
			count += len(keysOf(ranges.Overlapping(500, 600)))
			for range ranges.Gaps(-1, 2001) {
				count++
			}
			_, _, found := ranges.Find(700)
			assert.True(t, found)
			assert.Equal(t, 2000+2000+100+2, count)
		})
	}
	readers.Wait()
}

func TestLoopsAndCommonChangesDoNotAllocate(t *testing.T) {
	if testing.CoverMode() == "atomic" {
		t.Skip("with -race, atomic coverage counters keep the compiler from inlining the iterators")
	}

	ranges := touching(2000)
	sum := 0
	allocations := testing.AllocsPerRun(10, func() {
		for span, value := range ranges.All() {
			sum += span.Low + value
		}
		for span, value := range ranges.Backward() {
			sum += span.Low + value
		}
		for span, value := range ranges.Overlapping(500, 600) {
			sum += span.Low + value
		}
		for gap := range ranges.Gaps(-10, 3000) {
			sum += gap.Low
		}
		_, value, _ := ranges.Find(700)
		sum += value
		ranges.Set(700, 703, -1)
		ranges.Delete(701, 702)
	})
	assert.Zero(t, allocations)
	assert.NotZero(t, sum)
}

func TestDeletedKeysAndValuesAreNotKeptAlive(t *testing.T) {
	for _, count := range []int{1, 3, 200} {
		t.Run(fmt.Sprintf("ranges=%d", count), func(t *testing.T) {
			longKey := func(position int) string {
				return strings.Repeat("k", 100) + fmt.Sprintf("%04d", position)
			}
			var ranges rangemap.Map[string, *[64]int]
			var values []weak.Pointer[[64]int]
			var keys []weak.Pointer[byte]
			for i := range count {
				low, high, value := longKey(2*i), longKey(2*i+1), new([64]int)
				values = append(values, weak.Make(value))
				keys = append(keys, weak.Make(unsafe.StringData(low)))
				keys = append(keys, weak.Make(unsafe.StringData(high)))
				ranges.Set(low, high, value)
			}

			// The first range stays, unless it is the only one.
			first := min(1, count-1)
			ranges.Delete(longKey(2*first), longKey(2*count))
			runtime.GC()
			for i := first; i < count; i++ {
				assert.Nil(t, values[i].Value(), "value %d", i)
				assert.Nil(t, keys[2*i].Value(), "low key %d", i)
				assert.Nil(t, keys[2*i+1].Value(), "high key %d", i)
			}
			runtime.KeepAlive(&ranges)
		})
	}
}
