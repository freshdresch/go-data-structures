package intervalmap_test

import (
	"fmt"
	"iter"
	"math"
	"math/rand/v2"
	"runtime"
	"strings"
	"sync"
	"testing"
	"unsafe"
	"weak"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/freshdresch/go-data-structures/intervalmap"
)

const changedPanic = "intervalmap: range added or deleted during a loop"

func TestInvalidRanges(t *testing.T) {
	nan := math.NaN()
	for _, bounds := range [][2]float64{{1, 1}, {2, 1}, {nan, 1}, {1, nan}, {nan, nan}} {
		t.Run(fmt.Sprint(bounds), func(t *testing.T) {
			var ranges intervalmap.Map[float64, int]
			ranges.Set(0, 3, 1)
			low, high := bounds[0], bounds[1]
			assert.PanicsWithValue(t, "intervalmap: low must be less than high", func() {
				ranges.Set(low, high, 2)
			})

			_, found := ranges.Get(low, high)
			assert.False(t, found)
			_, deleted := ranges.Delete(low, high)
			assert.False(t, deleted)
			for span := range ranges.Overlapping(low, high) {
				assert.Fail(t, "overlapping range", "%v", span)
			}
			assert.Equal(t, 1, ranges.Len())
		})
	}
}

func TestContainingNaNFindsNothing(t *testing.T) {
	var ranges intervalmap.Map[float64, int]
	ranges.Set(math.Inf(-1), math.Inf(1), 1)
	for span := range ranges.Containing(math.NaN()) {
		assert.Fail(t, "containing range", "%v", span)
	}
}

func TestZerosAreEqual(t *testing.T) {
	negativeZero := math.Copysign(0, -1)
	var ranges intervalmap.Map[float64, int]
	ranges.Set(negativeZero, 1, 1)

	previous, replaced := ranges.Set(0, 1, 2)
	assert.True(t, replaced)
	assert.Equal(t, 1, previous)
	for span, value := range ranges.Containing(0) {
		assert.True(t, math.Signbit(span.Low), "the old key was replaced")
		assert.Equal(t, 2, value)
	}
}

// ascending returns a map of the ranges [i, i+3) for i below count.
func ascending(count int) *intervalmap.Map[int, int] {
	ranges := new(intervalmap.Map[int, int])
	for i := range count {
		ranges.Set(i, i+3, i)
	}
	return ranges
}

func iterators(
	ranges *intervalmap.Map[int, int],
) map[string]iter.Seq2[intervalmap.Range[int], int] {
	return map[string]iter.Seq2[intervalmap.Range[int], int]{
		"all":         ranges.All(),
		"containing":  ranges.Containing(50),
		"overlapping": ranges.Overlapping(48, 60),
	}
}

func TestLoopPanicsAfterChange(t *testing.T) {
	changes := map[string]func(*intervalmap.Map[int, int]){
		"insert": func(ranges *intervalmap.Map[int, int]) {
			ranges.Set(1000, 1001, 0)
		},
		"delete": func(ranges *intervalmap.Map[int, int]) {
			ranges.Delete(0, 3)
		},
		"insert and delete": func(ranges *intervalmap.Map[int, int]) {
			ranges.Set(1000, 1001, 0)
			ranges.Delete(1000, 1001)
		},
		"inner loop": func(ranges *intervalmap.Map[int, int]) {
			for span := range ranges.All() {
				ranges.Delete(span.Low, span.High)
				break
			}
		},
	}
	for changeName, change := range changes {
		for name := range iterators(ascending(0)) {
			t.Run(changeName+" in "+name, func(t *testing.T) {
				ranges := ascending(100)
				assert.PanicsWithValue(t, changedPanic, func() {
					for range iterators(ranges)[name] {
						change(ranges)
					}
				})

				for range iterators(ranges)[name] {
					change(ranges)
					break
				}
			})
		}
	}
}

func TestLoopPanicsAfterChangeInLastResult(t *testing.T) {
	ranges := ascending(1)
	assert.PanicsWithValue(t, changedPanic, func() {
		for span := range ranges.All() {
			ranges.Delete(span.Low, span.High)
		}
	})
	assert.Zero(t, ranges.Len())
}

func TestLoopPanicsAfterMapWasEmpty(t *testing.T) {
	ranges := ascending(1)
	assert.PanicsWithValue(t, changedPanic, func() {
		for span, value := range ranges.All() {
			ranges.Delete(span.Low, span.High)
			ranges.Set(span.Low, span.High, value)
		}
	})
}

func TestZeroSizeValues(t *testing.T) {
	var ranges intervalmap.Map[int, struct{}]
	for i := range 100 {
		ranges.Set(i, i+2, struct{}{})
	}
	found := 0
	for range ranges.Containing(50) {
		found++
	}
	assert.Equal(t, 2, found)
}

func TestPullAfterChange(t *testing.T) {
	ranges := ascending(100)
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

func TestLoopReturnsReplacedValues(t *testing.T) {
	ranges := ascending(100)
	for span, value := range ranges.All() {
		if span.Low > 0 {
			assert.Equal(t, -span.Low, value)
		}
		next := span.Low + 1
		if next < 100 {
			ranges.Set(next, next+3, -next)
		}
	}
}

func TestIteratorReadsMapWhenItRuns(t *testing.T) {
	ranges := ascending(0)
	loops := iterators(ranges)
	for i := range 100 {
		ranges.Set(i, i+3, i)
	}
	want := map[string]int{"all": 100, "containing": 3, "overlapping": 14}
	for name, loop := range loops {
		for range 2 {
			count := 0
			for range loop {
				count++
			}
			assert.Equal(t, want[name], count, name)
		}
	}
}

func TestConcurrentLoops(t *testing.T) {
	ranges := ascending(2000)
	var readers sync.WaitGroup
	for range 4 {
		readers.Go(func() {
			count := 0
			for range ranges.All() {
				count++
			}
			for range ranges.Overlapping(500, 600) {
				count++
			}
			for range ranges.Containing(700) {
				count++
			}
			assert.Equal(t, 2000+102+3, count)
		})
	}
	readers.Wait()
}

func TestDeletedKeysAreNotKeptAlive(t *testing.T) {
	// Every call makes new bytes, so a weak pointer watches one bound of one range.
	longKey := func(position int) string {
		return fmt.Sprintf("%s%04d", strings.Repeat("k", 40), position)
	}
	random := rand.New(rand.NewPCG(1, 2))
	var ranges intervalmap.Map[string, int]
	stored := map[intervalmap.Range[int]][2]weak.Pointer[byte]{}
	var deleted []weak.Pointer[byte]

	toggle := func(span intervalmap.Range[int]) {
		low, high := longKey(span.Low), longKey(span.High)
		if watched, found := stored[span]; found {
			ranges.Delete(low, high)
			delete(stored, span)
			deleted = append(deleted, watched[:]...)
			return
		}
		ranges.Set(low, high, span.Low)
		stored[span] = [2]weak.Pointer[byte]{
			weak.Make(unsafe.StringData(low)),
			weak.Make(unsafe.StringData(high)),
		}
	}

	for step := range 6000 {
		// With only four ends, many ranges end at equal strings.
		toggle(intervalmap.Range[int]{Low: random.IntN(200), High: 200 + random.IntN(4)})
		if step%25 == 0 {
			runtime.GC()
			for _, key := range deleted {
				require.Nil(t, key.Value(), "a deleted key is kept alive")
			}
			deleted = deleted[:0]
		}
	}
	require.Equal(t, len(stored), ranges.Len())
}

func TestLoopsDoNotAllocate(t *testing.T) {
	if testing.CoverMode() == "atomic" {
		t.Skip("with -race, atomic coverage counters keep the compiler from inlining the iterators")
	}

	ranges := ascending(2000)
	sum := 0
	allocations := testing.AllocsPerRun(10, func() {
		for span, value := range ranges.All() {
			sum += span.Low + value
		}
		for span, value := range ranges.Containing(700) {
			sum += span.Low + value
		}
		for span, value := range ranges.Overlapping(500, 600) {
			sum += span.Low + value
		}
	})
	assert.Zero(t, allocations)
	assert.NotZero(t, sum)
}
