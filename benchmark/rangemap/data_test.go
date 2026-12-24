package rangemap

import (
	"math/rand/v2"

	"github.com/freshdresch/go-data-structures/rangemap"
)

const (
	keySpace = int64(1) << 40
	// bufferSize is a power of two, so that a mask cycles through the queries.
	bufferSize = 1 << 16
	bufferMask = bufferSize - 1

	fillSeed    = 1
	measureSeed = 2
	querySeed   = 3
	lossSeed    = 4

	segmentBytes = 1460

	// largeFill is the size from which a map that fills in key order does so.
	largeFill = 100_000
)

// writeSource makes random writes without end. They keep a map at about size ranges, fewer if
// there are so few values that neighbors often merge.
type writeSource struct {
	random *rand.Rand
	widest int64
	values int64
}

func newWriteSource(seed uint64, size int, values int64) *writeSource {
	return &writeSource{
		random: rand.New(rand.NewPCG(seed, uint64(size))),
		widest: 4 * keySpace / int64(size),
		values: values,
	}
}

// next can place a write over either end of the key space before it clips it, so that the ends
// are written as often as the middle.
func (s *writeSource) next() entry {
	width := 1 + s.random.Int64N(s.widest)
	low := s.random.Int64N(keySpace+width-1) - (width - 1)
	return entry{
		low:   max(low, 0),
		high:  min(low+width, keySpace),
		value: 1 + s.random.Int64N(s.values),
	}
}

func (s *writeSource) fill(writes []entry) {
	for i := range writes {
		writes[i] = s.next()
	}
}

func applyWrites(ranges rangeMap, source *writeSource, count int) {
	for range count {
		write := source.next()
		ranges.Set(write.low, write.high, write.value)
	}
}

// steadyRanges returns, in key order, the ranges that a map holds after the writes that fill it.
func steadyRanges(size int, values int64) []entry {
	var ranges rangemap.Map[int64, int64]
	source := newWriteSource(fillSeed, size, values)
	for range 4 * size {
		write := source.next()
		ranges.Set(write.low, write.high, write.value)
	}

	sorted := make([]entry, 0, ranges.Len())
	for bounds, value := range ranges.All() {
		sorted = append(sorted, entry{low: bounds.Low, high: bounds.High, value: value})
	}
	return sorted
}

func setAll(ranges rangeMap, entries []entry) {
	for _, stored := range entries {
		ranges.Set(stored.low, stored.high, stored.value)
	}
}

func steadyMap(impl implementation, size int, values int64) rangeMap {
	ranges := impl.newMap()
	if impl.fillsInKeyOrder && size >= largeFill {
		setAll(ranges, steadyRanges(size, values))
		return ranges
	}
	applyWrites(ranges, newWriteSource(fillSeed, size, values), 4*size)
	return ranges
}

type arrival struct {
	segment int64
	// hole is the first segment that has not arrived, after this one has.
	hole int64
}

// arrivalSource sends segments in order without end, except that a lost one arrives lag segments
// later.
type arrivalSource struct {
	random *rand.Rand
	loss   float64
	lag    int64
	next   int64
	lost   []int64
}

func newArrivalSource(loss float64, lag int64) *arrivalSource {
	return &arrivalSource{
		random: rand.New(rand.NewPCG(lossSeed, uint64(lag))),
		loss:   loss,
		lag:    lag,
	}
}

func (s *arrivalSource) arrive() arrival {
	segment := s.send()
	hole := s.next
	if len(s.lost) > 0 {
		hole = s.lost[0]
	}
	return arrival{segment: segment, hole: hole}
}

func (s *arrivalSource) send() int64 {
	for {
		if len(s.lost) > 0 && s.lost[0]+s.lag <= s.next {
			late := s.lost[0]
			s.lost = s.lost[1:]
			return late
		}

		segment := s.next
		s.next++
		if s.random.Float64() >= s.loss {
			return segment
		}
		s.lost = append(s.lost, segment)
	}
}

func (s *arrivalSource) fill(arrivals []arrival) {
	for i := range arrivals {
		arrivals[i] = s.arrive()
	}
}

// receiver takes segments into a set and deletes what is before the first hole.
type receiver struct {
	set  segmentSet
	hole int64
}

func (r *receiver) receive(next arrival) {
	low := next.segment * segmentBytes
	r.set.Set(low, low+segmentBytes, 1)
	if next.hole > r.hole {
		r.hole = next.hole
		r.set.Delete(0, next.hole*segmentBytes)
	}
}

func randomKeys(size int) []int64 {
	random := rand.New(rand.NewPCG(querySeed, uint64(size)))
	keys := make([]int64, bufferSize)
	for i := range keys {
		keys[i] = random.Int64N(keySpace)
	}
	return keys
}

// randomWindows returns the starts and the width of windows that are inside the key space.
func randomWindows(size int) (lows []int64, width int64) {
	width = windowRanges * (keySpace / int64(size))
	random := rand.New(rand.NewPCG(querySeed, uint64(size)))
	lows = make([]int64, bufferSize)
	for i := range lows {
		lows[i] = random.Int64N(keySpace - width + 1)
	}
	return lows, width
}
