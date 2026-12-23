package intervalmap

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
)

const (
	keySpace = int64(1) << 40
	// equalLow is above the integers that Go boxes without allocating.
	equalLow = int64(1) << 20
	// valueLimit makes nearly every value one that Go has to allocate to box.
	valueLimit = int64(1) << 20
	// queryCount is a power of two, so that a mask cycles through the queries.
	queryCount = 1 << 16
	queryMask  = queryCount - 1

	shapeEven      = "even"
	shapeMixed     = "mixed"
	shapeEqualLows = "equallows"
)

type span[K any] struct {
	low, high K
}

type entry[K any] struct {
	span[K]
	value int64
}

// update names a range to take out of the map and one that is not in it to put in.
type update[K any] struct {
	removed, added entry[K]
}

type dataset[K any] struct {
	ranges  []entry[K]
	points  []K
	windows []span[K]
	updates []update[K]
}

// newDataset returns the same data for the same shape and size.
func newDataset(shape string, size int) *dataset[int64] {
	random := rand.New(rand.NewPCG(1, uint64(size)))
	if shape == shapeEqualLows {
		return newEqualLowsDataset(random, size)
	}

	gap := keySpace / int64(size)
	entries := distinctLows(random, shape, gap, 2*size)
	data := &dataset[int64]{
		ranges:  entries[:size],
		points:  make([]int64, queryCount),
		windows: make([]span[int64], queryCount),
		updates: randomUpdates(random, entries[:size], entries[size:]),
	}
	for i := range queryCount {
		data.points[i] = random.Int64N(keySpace)
		low := random.Int64N(keySpace)
		data.windows[i] = span[int64]{low: low, high: low + 10*gap}
	}
	return data
}

func distinctLows(
	random *rand.Rand,
	shape string,
	gap int64,
	count int,
) []entry[int64] {
	seen := make(map[int64]struct{}, count)
	entries := make([]entry[int64], 0, count)
	for len(entries) < count {
		low := random.Int64N(keySpace)
		if _, ok := seen[low]; ok {
			continue
		}
		seen[low] = struct{}{}

		entries = append(entries, entry[int64]{
			span:  span[int64]{low: low, high: low + length(random, shape, gap)},
			value: random.Int64N(valueLimit),
		})
	}
	return entries
}

func length(random *rand.Rand, shape string, gap int64) int64 {
	if shape == shapeEven {
		return 1 + random.Int64N(4*gap)
	}

	isLong := random.IntN(100) == 0
	if isLong {
		return 1 + random.Int64N(1700*gap)
	}
	return 1 + random.Int64N(3*gap)
}

// newEqualLowsDataset puts the highs of the map at odd distances from the low and the highs of
// the other ranges at even ones, so that updates land all over the map. Each point is just below
// the 2 to 10 largest highs, because a point below more highs is in more ranges.
func newEqualLowsDataset(random *rand.Rand, size int) *dataset[int64] {
	withHighs := func(first int64) []entry[int64] {
		entries := make([]entry[int64], size)
		for i, step := range random.Perm(size) {
			entries[i] = entry[int64]{
				span:  span[int64]{low: equalLow, high: equalLow + first + 2*int64(step)},
				value: random.Int64N(valueLimit),
			}
		}
		return entries
	}
	ranges := withHighs(1)

	data := &dataset[int64]{
		ranges:  ranges,
		points:  make([]int64, queryCount),
		windows: make([]span[int64], queryCount),
		updates: randomUpdates(random, ranges, withHighs(2)),
	}
	for i := range queryCount {
		containing := 2 + random.Int64N(9)
		point := equalLow + 2*int64(size) - 2*containing
		data.points[i] = point
		data.windows[i] = span[int64]{low: point, high: point + 4}
	}
	return data
}

func randomUpdates(random *rand.Rand, present, absent []entry[int64]) []update[int64] {
	updates := make([]update[int64], queryCount)
	for i := range updates {
		updates[i] = update[int64]{
			removed: present[random.IntN(len(present))],
			added:   absent[random.IntN(len(absent))],
		}
	}
	return updates
}

// stringKey keeps the order of the numbers, behind 27 bytes that every key shares.
func stringKey(number int64) string {
	return fmt.Sprintf("%s%013d", strings.Repeat("k", 27), number)
}

// stringDataset makes new strings for every use of a number, so that a query or an update never
// passes a library the very bytes that it stored.
func stringDataset(numbers *dataset[int64]) *dataset[string] {
	toSpan := func(source span[int64]) span[string] {
		return span[string]{low: stringKey(source.low), high: stringKey(source.high)}
	}
	toEntry := func(source entry[int64]) entry[string] {
		return entry[string]{span: toSpan(source.span), value: source.value}
	}

	data := &dataset[string]{
		ranges:  make([]entry[string], len(numbers.ranges)),
		points:  make([]string, len(numbers.points)),
		windows: make([]span[string], len(numbers.windows)),
		updates: make([]update[string], len(numbers.updates)),
	}
	for i, source := range numbers.ranges {
		data.ranges[i] = toEntry(source)
	}
	for i, source := range numbers.points {
		data.points[i] = stringKey(source)
	}
	for i, source := range numbers.windows {
		data.windows[i] = toSpan(source)
	}
	for i, source := range numbers.updates {
		data.updates[i] = update[string]{
			removed: toEntry(source.removed),
			added:   toEntry(source.added),
		}
	}
	return data
}

type workload[K any] struct {
	keys  string
	shape string
	size  int
	data  func() *dataset[K]
}

func (w workload[K]) name() string {
	return fmt.Sprintf("keys=%s/shape=%s/n=%d", w.keys, w.shape, w.size)
}

func intWorkload(shape string, size int) workload[int64] {
	return workload[int64]{
		keys:  "int",
		shape: shape,
		size:  size,
		data:  sync.OnceValue(func() *dataset[int64] { return newDataset(shape, size) }),
	}
}

func stringWorkload(shape string, size int) workload[string] {
	return workload[string]{
		keys:  "string",
		shape: shape,
		size:  size,
		data: sync.OnceValue(func() *dataset[string] {
			return stringDataset(newDataset(shape, size))
		}),
	}
}

var intWorkloads = []workload[int64]{
	intWorkload(shapeEven, 1000),
	intWorkload(shapeEven, 100_000),
	intWorkload(shapeEven, 1_000_000),
	intWorkload(shapeMixed, 1000),
	intWorkload(shapeMixed, 100_000),
	intWorkload(shapeMixed, 1_000_000),
	intWorkload(shapeEqualLows, 1000),
	intWorkload(shapeEqualLows, 100_000),
}

var stringWorkloads = []workload[string]{
	stringWorkload(shapeEven, 1000),
	stringWorkload(shapeEven, 1_000_000),
}

func fill[K any](ranges rangeMap[K], entries []entry[K]) {
	for _, stored := range entries {
		ranges.Set(stored.low, stored.high, stored.value)
	}
}
