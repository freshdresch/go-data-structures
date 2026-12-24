package intervalmap_test

import (
	"cmp"
	"fmt"
	"iter"
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/freshdresch/go-data-structures/intervalmap"
)

// maxKey is above every bound that a run of ranges in checkAgainstModel can have.
const maxKey = 1100

type entry[K cmp.Ordered] struct {
	span  intervalmap.Range[K]
	value int
}

// model is a sorted slice of entries, which is searched from the start for each query.
type model[K cmp.Ordered] []entry[K]

func compareSpans[K cmp.Ordered](item entry[K], span intervalmap.Range[K]) int {
	return cmp.Or(cmp.Compare(item.span.Low, span.Low), cmp.Compare(item.span.High, span.High))
}

func (m model[K]) matching(matches func(intervalmap.Range[K]) bool) model[K] {
	var found model[K]
	for _, item := range m {
		if matches(item.span) {
			found = append(found, item)
		}
	}
	return found
}

// requireLoop runs a loop twice, up to its end and up to a stop after limit results.
func requireLoop[K cmp.Ordered](
	t *testing.T,
	want model[K],
	limit int,
	ranges iter.Seq2[intervalmap.Range[K], int],
) {
	t.Helper()
	got := make(model[K], 0, len(want))
	for span, value := range ranges {
		got = append(got, entry[K]{span: span, value: value})
	}
	require.True(t, slices.Equal(want, got), "want %v, got %v", want, got)

	visited := 0
	for range ranges {
		visited++
		if visited == limit {
			break
		}
	}
	require.Equal(t, min(limit, len(want)), visited)
}

// checkAgainstModel makes the changes that data describes to a map and to a model, compares them
// after each one, and empties the map at the end. Every change takes five bytes.
func checkAgainstModel[K cmp.Ordered](t *testing.T, data []byte, key func(int) K) {
	t.Helper()
	var ranges intervalmap.Map[K, int]
	var want model[K]

	set := func(low, high, value int) {
		span := intervalmap.Range[K]{Low: key(low), High: key(high)}
		index, exists := slices.BinarySearchFunc(want, span, compareSpans)
		previous := 0
		if exists {
			previous = want[index].value
			want[index].value = value
		} else {
			want = slices.Insert(want, index, entry[K]{span: span, value: value})
		}
		got, replaced := ranges.Set(span.Low, span.High, value)
		require.Equal(t, exists, replaced, "set %v", span)
		require.Equal(t, previous, got, "set %v", span)
	}
	remove := func(index int) {
		item := want[index]
		want = slices.Delete(want, index, index+1)
		got, deleted := ranges.Delete(item.span.Low, item.span.High)
		require.True(t, deleted, "delete %v", item.span)
		require.Equal(t, item.value, got, "delete %v", item.span)
	}

	for value := 1; len(data) >= 5; value++ {
		low, size := (int(data[1])<<8|int(data[2]))%768, int(data[3])
		start := low * len(want) / 768
		switch data[0] % 8 {
		case 0:
			set(low, low+1+size, value)
		case 1:
			set(0, maxKey, value)
		case 2:
			for i := range size {
				set(low+i, low+i+3, value)
			}
		case 3:
			for i := range size {
				set(low, low+size-i, value)
			}
		case 4:
			for i := range size {
				set(low+i, low+size, value)
			}
		case 5:
			for range min(size, len(want)-start) {
				remove(start)
			}
		case 6:
			for range min(size, len(want)) {
				remove(len(want) - 1)
			}
		case 7:
			if len(want) > 0 {
				remove(start)
			}
		}

		queryLow := key((low + size) % 1024)
		queryHigh := key((low+size)%1024 + 1 + int(data[4])/8)
		limit := 1 + int(data[4])%64
		span := intervalmap.Range[K]{Low: queryLow, High: queryHigh}
		index, exists := slices.BinarySearchFunc(want, span, compareSpans)
		got, found := ranges.Get(queryLow, queryHigh)
		require.Equal(t, exists, found, "get %v", span)
		if exists {
			require.Equal(t, want[index].value, got, "get %v", span)
		} else {
			_, deleted := ranges.Delete(queryLow, queryHigh)
			require.False(t, deleted, "delete %v", span)
		}

		require.Equal(t, len(want), ranges.Len())
		requireLoop(t, want, limit, ranges.All())
		requireLoop(t, want.matching(func(stored intervalmap.Range[K]) bool {
			return stored.Low <= queryLow && queryLow < stored.High
		}), limit, ranges.Containing(queryLow))
		requireLoop(t, want.matching(func(stored intervalmap.Range[K]) bool {
			return stored.Low < queryHigh && queryLow < stored.High
		}), limit, ranges.Overlapping(queryLow, queryHigh))
		data = data[5:]
	}

	for len(want) > 0 {
		remove(len(want) / 2)
	}
	require.Zero(t, ranges.Len())
	requireLoop(t, nil, 1, ranges.All())
}

func intKey(position int) int {
	return position
}

func stringKey(position int) string {
	return fmt.Sprintf("%05d", position)
}

// floatKey covers both infinities, negative numbers, and zero.
func floatKey(position int) float64 {
	switch position {
	case 0:
		return math.Inf(-1)
	case maxKey:
		return math.Inf(1)
	}
	return float64(position-400) / 2
}

func TestMapMatchesModel(t *testing.T) {
	for seed := range uint64(8) {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			t.Parallel()
			random := rand.New(rand.NewPCG(seed, 0))
			data := make([]byte, 500)
			for i := range data {
				data[i] = byte(random.Uint32())
			}
			checkAgainstModel(t, data, intKey)
			checkAgainstModel(t, data, stringKey)
			checkAgainstModel(t, data, floatKey)
		})
	}
}

func FuzzMap(f *testing.F) {
	f.Add([]byte{0, 0, 9, 4, 0, 1, 0, 0, 0, 0, 7, 0, 0, 0, 0})
	// Five ascending runs and one with equal lows make a tree of three levels.
	f.Add([]byte{
		2, 0, 0, 255, 0,
		2, 0, 255, 255, 0,
		2, 1, 254, 255, 0,
		2, 2, 253, 255, 0,
		3, 0, 100, 255, 0,
		4, 1, 100, 255, 0,
		5, 0, 100, 255, 0,
		6, 0, 0, 255, 0,
	})
	f.Fuzz(func(t *testing.T, data []byte) {
		data = data[:min(len(data), 500)]
		checkAgainstModel(t, data, intKey)
		checkAgainstModel(t, data, stringKey)
	})
}
