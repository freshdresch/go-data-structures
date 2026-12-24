package rangemap

import (
	"cmp"
	"fmt"
	"iter"
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

// maxPosition is the highest bound in the model. It leaves room for more than 5000 ranges.
const maxPosition = 6000

type item[K cmp.Ordered] struct {
	span  Range[K]
	value int
}

// modeled is a Map next to a plain array with one value for each key, where 0 means no value.
type modeled[K cmp.Ordered] struct {
	ranges Map[K, int]
	values [maxPosition]int

	// key returns new memory for a string each time.
	key  func(position int) K
	keys []K
}

func newModeled[K cmp.Ordered](key func(int) K) *modeled[K] {
	created := &modeled[K]{key: key}
	for position := range maxPosition + 1 {
		created.keys = append(created.keys, key(position))
	}
	return created
}

func (m *modeled[K]) set(low, high, value int) {
	high = min(high, maxPosition)
	m.ranges.Set(m.key(low), m.key(high), value)
	for position := low; position < high; position++ {
		m.values[position] = value
	}
}

func (m *modeled[K]) remove(low, high int) {
	high = min(high, maxPosition)
	m.ranges.Delete(m.key(low), m.key(high))
	for position := low; position < high; position++ {
		m.values[position] = 0
	}
}

// runs returns the runs of keys with equal values between two positions, also those of value 0.
func (m *modeled[K]) runs(low, high int) []item[K] {
	var found []item[K]
	for start := low; start < high; {
		end := start + 1
		for end < high && m.values[end] == m.values[start] {
			end++
		}
		span := Range[K]{Low: m.keys[start], High: m.keys[end]}
		found = append(found, item[K]{span: span, value: m.values[start]})
		start = end
	}
	return found
}

// requireLoop runs a loop to its end, and then again up to a stop after limit results.
func requireLoop[K cmp.Ordered](
	t *testing.T,
	want []item[K],
	limit int,
	loop iter.Seq2[Range[K], int],
) {
	t.Helper()
	var got []item[K]
	for span, value := range loop {
		got = append(got, item[K]{span: span, value: value})
	}
	require.True(t, slices.Equal(want, got), "want %v, got %v", want, got)

	visited := 0
	for range loop {
		visited++
		if visited == limit {
			break
		}
	}
	require.Equal(t, min(limit, len(want)), visited)
}

// check compares everything that the map returns with the array, and checks the tree. Find,
// Overlapping, and Gaps get bounds from low up to high.
func (m *modeled[K]) check(t *testing.T, low, high int) tree[K, int] {
	t.Helper()
	isGap := func(run item[K]) bool { return run.value == 0 }
	want := slices.DeleteFunc(m.runs(0, maxPosition), isGap)
	limit := 1 + low%100
	require.Equal(t, len(want), m.ranges.Len())
	requireLoop(t, want, limit, m.ranges.All())
	backward := slices.Clone(want)
	slices.Reverse(backward)
	requireLoop(t, backward, limit, m.ranges.Backward())

	from, to := m.keys[low], m.keys[high]
	overlapping := slices.DeleteFunc(slices.Clone(want), func(run item[K]) bool {
		return run.span.High <= from || run.span.Low >= to
	})
	requireLoop(t, overlapping, limit, m.ranges.Overlapping(from, to))
	gaps := slices.DeleteFunc(m.runs(low, high), func(run item[K]) bool { return !isGap(run) })
	requireLoop(t, gaps, limit, func(yield func(Range[K], int) bool) {
		for gap := range m.ranges.Gaps(from, to) {
			if !yield(gap, 0) {
				return
			}
		}
	})

	for _, position := range []int{low, (low + high) / 2, high - 1} {
		span, value, found := m.ranges.Find(m.keys[position])
		var wanted item[K]
		index := slices.IndexFunc(want, func(run item[K]) bool {
			return run.span.Low <= m.keys[position] && m.keys[position] < run.span.High
		})
		if index >= 0 {
			wanted = want[index]
		}
		require.Equal(t, index >= 0, found, "find %v", m.keys[position])
		require.Equal(t, wanted, item[K]{span: span, value: value})
	}
	return requireStructure(t, &m.ranges)
}

// The kinds of steps in the input of runSteps. The last three remove keys.
const (
	setShort = iota
	setLong
	setAscending
	setDescending
	setOverlapping
	setApart
	removeShort
	removeLong
	removeEveryOther
	stepKinds
)

const stepBytes = 5

// runSteps makes the changes that data describes, checks the map after every checkEvery steps, and
// removes all ranges at the end. It returns the height of the highest tree that it checked.
func runSteps[K cmp.Ordered](
	t *testing.T,
	data []byte,
	checkEvery int,
	key func(int) K,
) (height int) {
	t.Helper()
	pair := newModeled(key)
	for step := 1; len(data) >= stepBytes; step++ {
		low := (int(data[1])<<8 | int(data[2])) % maxPosition
		size, extra := int(data[3]), int(data[4])
		value := 1 + extra%4
		runLength := min(size, maxPosition-low)
		switch data[0] % stepKinds {
		case setShort:
			pair.set(low, low+1+size%8, value)
		case setLong:
			pair.set(low, low+1+16*size, value)
		case setAscending:
			for i := range runLength {
				pair.set(low+i, low+i+1, 1+(i+extra)%3)
			}
		case setDescending:
			for i := range runLength {
				pair.set(low+runLength-1-i, low+runLength-i, 1+(i+extra)%3)
			}
		case setOverlapping:
			for i := range runLength {
				pair.set(low+i, low+i+3, 1+(i+extra)%4)
			}
		case setApart:
			for i := 0; i < runLength; i += 2 {
				pair.set(low+i, low+i+1, value)
			}
		case removeShort:
			pair.remove(low, low+1+size)
		case removeLong:
			pair.remove(low, low+1+16*size)
		case removeEveryOther:
			for i := 0; i < runLength; i += 2 {
				pair.remove(low+i, low+i+1)
			}
		}
		if step%checkEvery == 0 {
			height = max(height, pair.check(t, low, min(low+1+4*extra, maxPosition)).height)
		}
		data = data[stepBytes:]
	}

	pair.remove(0, maxPosition)
	require.Zero(t, pair.ranges.Len())
	pair.check(t, 0, maxPosition)
	return height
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
	case maxPosition:
		return math.Inf(1)
	}
	return float64(position-maxPosition/2) / 2
}

func appendStep(data []byte, kind byte, low, size, extra int) []byte {
	return append(data, kind, byte(low>>8), byte(low), byte(size), byte(extra))
}

// phases describes a map that grows to every key and shrinks to few ranges, twice.
func phases(random *rand.Rand) []byte {
	var data []byte
	add := func(steps int, kinds ...byte) {
		for range steps {
			kind := kinds[random.IntN(len(kinds))]
			data = appendStep(data, kind, random.IntN(maxPosition), random.IntN(256), random.IntN(256))
		}
	}
	for range 2 {
		add(40, setShort, setLong, setAscending, setDescending, setOverlapping, setApart)
		for low := 0; low < maxPosition; low += 200 {
			data = appendStep(data, setAscending, low, 210, random.IntN(256))
		}
		add(30, setShort, setApart, removeShort, setDescending)
		add(70, removeShort, removeEveryOther, setShort)
		add(5, removeLong)
	}
	return data
}

func TestMapMatchesArray(t *testing.T) {
	t.Parallel()
	for seed := range uint64(2) {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			t.Parallel()
			data := phases(rand.New(rand.NewPCG(seed, 0)))
			require.GreaterOrEqual(t, runSteps(t, data, 1, intKey), 2, "fewer than three levels")
			// These differ only in the keys, so fewer checks of the whole map are enough.
			runSteps(t, data, 10, stringKey)
			runSteps(t, data, 10, floatKey)
		})
	}
}

func FuzzMap(f *testing.F) {
	f.Add(appendStep(appendStep(nil, setLong, 0, 7, 0), setShort, 40, 5, 1))
	var threeLevels []byte
	for low := 0; low < maxPosition; low += 250 {
		threeLevels = appendStep(threeLevels, setAscending, low, 250, low)
	}
	threeLevels = appendStep(threeLevels, removeEveryOther, 3000, 255, 9)
	f.Add(appendStep(threeLevels, removeLong, 500, 200, 9))
	f.Fuzz(func(t *testing.T, data []byte) {
		data = data[:min(len(data), 40*stepBytes)]
		runSteps(t, data, 1, intKey)
		runSteps(t, data, 1, stringKey)
	})
}

// newFull returns touching ranges of four keys each, which fill every leaf but the last one.
func newFull(count int) *modeled[int] {
	created := newModeled(intKey)
	for i := range count {
		created.set(4*i, 4*i+4, 1+i%3)
	}
	return created
}

func TestChangesAtEdgesOfNodes(t *testing.T) {
	t.Parallel()
	const count = 1450
	build := func() *modeled[int] { return newFull(count) }
	edges := map[string]int{"first key": 0, "leaf": 4 * 10 * maxEntries, "last key": 4 * count}
	for name, edge := range edges {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			checkChangesAround(t, edge, build)
		})
	}

	// An inner node splits into halves, so the first one has this many keys.
	t.Run("inner node", func(t *testing.T) {
		t.Parallel()
		const edge = maxEntries / 2 * maxEntries
		checkChangesAround(t, edge, func() *modeled[int] {
			created := newModeled(intKey)
			for i := range maxEntries*maxEntries + 1 {
				created.set(i, i+1, 1+i%3)
			}
			require.False(t, created.ranges.root.children[0].isLeaf())
			require.Equal(t, edge, created.ranges.root.ends[0])
			return created
		})
	})
}

// checkChangesAround tries bounds at, inside, and just past the ranges next to an edge, and far
// away from it. The values are equal to those of the left neighbor, the right one, and neither.
func checkChangesAround(t *testing.T, edge int, build func() *modeled[int]) {
	t.Helper()
	var bounds []int
	for _, offset := range []int{-600, -4, -2, 0, 2, 4, 600} {
		if edge+offset >= 0 && edge+offset <= maxPosition {
			bounds = append(bounds, edge+offset)
		}
	}
	for i, low := range bounds {
		for _, high := range bounds[i+1:] {
			for value := range 4 {
				pair := build()
				if value == 0 {
					pair.remove(low, high)
				} else {
					pair.set(low, high, value)
				}
				pair.check(t, low, high)
			}
		}
	}
}

func TestChangesInFullLeaves(t *testing.T) {
	t.Parallel()
	const leafKeys = 4 * maxEntries
	for _, leaves := range []int{1, 3} {
		for place := range leaves*maxEntries - 1 {
			setPair, removePair := newFull(leaves*maxEntries), newFull(leaves*maxEntries)
			setPair.set(4*place+2, 4*place+6, 4)
			removePair.remove(4*place+1, 4*place+2)

			for _, pair := range []*modeled[int]{setPair, removePair} {
				pair.check(t, 4*place, 4*place+8)
				children := pair.ranges.root.children
				require.Len(t, children, leaves+1)
				last := children[leaves]
				isSplit := place >= (leaves-1)*maxEntries
				if isSplit {
					require.Len(t, last.ranges, maxEntries/2+1, "place %d", place)
				}
			}
		}
	}

	for leaf := range 3 {
		pair := newFull(3 * maxEntries)
		pair.remove(leaf*leafKeys, (leaf+1)*leafKeys)
		pair.check(t, 0, 3*leafKeys)
		require.Len(t, pair.ranges.root.children, 2)
	}

	for kept := range 21 {
		pair := newFull(10 * maxEntries)
		pair.set(leafKeys+4*kept, 9*leafKeys+4*kept+1, 4)
		pair.check(t, leafKeys, 10*leafKeys)
	}
}
