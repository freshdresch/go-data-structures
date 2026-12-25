package windowstats

import (
	"math"
	"math/bits"
	"time"
)

const (
	cellBits      = 5
	cellsPerGroup = 1 << cellBits
	groupCount    = 64 - cellBits + 1
)

// group holds the counts of the values below 32, or of those from one power of two to the next.
type group [cellsPerGroup]uint64

type histogramSlice struct {
	groups [groupCount]*group // a group stays here after its slice expired, with counts of 0
	used   uint64             // has a bit for each group that holds counts

	count, sum        uint64
	smallest, largest uint64 // MaxUint64 and 0 if there are no values, which min and max ignore
}

// Histogram keeps the distribution of the values in a window of time. Create it with
// [NewHistogram], and do not copy it. Every method panics if now is the zero time or if the
// Histogram is a zero value.
//
// Several goroutines can call Quantile, Count, CountRate, Sum, and Span at once. Record needs
// exclusive access.
type Histogram[V ~int64 | ~uint64] struct {
	_ noCopy

	window window
	slices []histogramSlice

	// These cover all slices, also those that expired since the last Record.
	totals     [groupCount]group
	count, sum uint64
}

// NewHistogram returns a histogram whose window is sliceCount × sliceLength long, such as a minute
// for 60 slices of a second. The slices are counted from start, the time when recording begins.
//
// It panics if start is the zero time or earlier, if sliceLength or sliceCount is not positive, or
// if the length of the window does not fit into a [time.Duration].
func NewHistogram[V ~int64 | ~uint64](
	start time.Time,
	sliceLength time.Duration,
	sliceCount int,
) *Histogram[V] {
	histogram := &Histogram[V]{
		window: newWindow(start, sliceLength, sliceCount),
		slices: make([]histogramSlice, sliceCount),
	}
	for position := range histogram.slices {
		histogram.slices[position].smallest = math.MaxUint64
	}
	return histogram
}

// Record adds a value at the time now. A negative value counts as 0. A time in the future moves the
// window there for good.
func (h *Histogram[V]) Record(now time.Time, value V) {
	elapsed := h.window.elapsedAt(now)
	if !h.window.isInNewestSlice(elapsed) {
		h.moveTo(elapsed)
	}
	h.window.latest = elapsed

	recorded := uint64(max(value, 0))
	groupIndex, cell := cellOf(recorded)
	current := &h.slices[h.window.position]
	if !current.uses(groupIndex) {
		current.startGroup(groupIndex)
	}
	current.groups[groupIndex][cell]++
	current.count++
	current.sum += recorded
	current.smallest = min(current.smallest, recorded)
	current.largest = max(current.largest, recorded)

	h.totals[groupIndex][cell]++
	h.count++
	h.sum += recorded
}

// Quantile returns the value at rank ceil(quantile × count) in sorted order, or false if the window
// has no values. It panics if quantile is NaN or not between 0 and 1.
//
// Quantiles 0 and 1 give the exact smallest and largest value. Other results differ from the value
// at the rank by at most 1/64 of it, and are exact below 64. The product is a float64, so the rank
// can be one off from a calculation by hand, such as 8 for 0.28 of 25 values.
func (h *Histogram[V]) Quantile(now time.Time, quantile float64) (value V, ok bool) {
	isFraction := quantile >= 0 && quantile <= 1
	if !isFraction {
		panic("windowstats: quantile must be between 0 and 1")
	}
	expired := h.expiredAt(now)
	count := h.countWithout(expired)
	if count == 0 {
		return 0, false
	}

	smallest, largest := h.extremesWithout(expired)
	rank := rankOf(quantile, count)
	switch rank {
	case 1:
		return V(smallest), true
	case count:
		return V(largest), true
	}

	var groupIndex, cell int
	if expired == 0 {
		groupIndex, cell = findRank(&h.totals, rank)
	} else {
		groupIndex, cell = h.findRankWithout(expired, rank)
	}
	middle := cellMiddle(groupIndex, cell)
	return V(min(max(middle, smallest), largest)), true
}

// Count returns the number of values in the window.
func (h *Histogram[V]) Count(now time.Time) uint64 {
	return h.countWithout(h.expiredAt(now))
}

// CountRate returns the number of values for each second of [Histogram.Span], or 0 if the span is
// 0. It rests on little time while the span is short.
func (h *Histogram[V]) CountRate(now time.Time) float64 {
	return h.window.rateAt(now, float64(h.Count(now)))
}

// Sum returns the sum of the values in the window. It wraps around if it does not fit into V, and
// is right again once the values that made it too large have left the window.
func (h *Histogram[V]) Sum(now time.Time) V {
	return V(withoutExpired(&h.window, h.expiredAt(now), h.sum, func(position int) uint64 {
		return h.slices[position].sum
	}))
}

// Span returns the length of time that the window covers at now. It is up to a slice shorter than
// the whole window, or the time since start if that is less.
func (h *Histogram[V]) Span(now time.Time) time.Duration {
	return h.window.spanAt(now)
}

func (h *Histogram[V]) moveTo(elapsed time.Duration) {
	expired := h.window.expiredBy(elapsed)
	allExpired := expired == len(h.slices)
	if allExpired {
		clear(h.totals[:])
		h.count = 0
		h.sum = 0
	}
	for index := range expired {
		slice := h.sliceFromOldest(index)
		if !allExpired {
			slice.subtractFrom(&h.totals)
			h.count -= slice.count
			h.sum -= slice.sum
		}
		slice.reset()
	}
	h.window.moveTo(elapsed)
}

func (h *Histogram[V]) sliceFromOldest(index int) *histogramSlice {
	return &h.slices[h.window.positionFromOldest(index)]
}

func (h *Histogram[V]) expiredAt(now time.Time) int {
	return h.window.expiredBy(h.window.elapsedAt(now))
}

func (h *Histogram[V]) countWithout(expired int) uint64 {
	return withoutExpired(&h.window, expired, h.count, func(position int) uint64 {
		return h.slices[position].count
	})
}

func (h *Histogram[V]) extremesWithout(expired int) (smallest, largest uint64) {
	smallest = math.MaxUint64
	for index := expired; index < len(h.slices); index++ {
		slice := h.sliceFromOldest(index)
		smallest = min(smallest, slice.smallest)
		largest = max(largest, slice.largest)
	}
	return smallest, largest
}

// findRankWithout does for the counts of all cells what withoutExpired does for one number, and
// finds the rank in the result.
//
//go:noinline // Quantile would otherwise need 15 KB of stack for every call.
func (h *Histogram[V]) findRankWithout(expired int, rank uint64) (groupIndex, cell int) {
	var totals [groupCount]group
	if h.window.expiredAreFewer(expired) {
		totals = h.totals
		for index := range expired {
			h.sliceFromOldest(index).subtractFrom(&totals)
		}
		return findRank(&totals, rank)
	}

	for index := expired; index < len(h.slices); index++ {
		h.sliceFromOldest(index).addTo(&totals)
	}
	return findRank(&totals, rank)
}

// findRank returns the cell of the value at rank, which must not be larger than the sum of totals.
func findRank(totals *[groupCount]group, rank uint64) (groupIndex, cell int) {
	for groupIndex := range totals {
		for cell, count := range &totals[groupIndex] {
			if rank <= count {
				return groupIndex, cell
			}
			rank -= count
		}
	}
	panic("windowstats: rank is larger than the count")
}

func (s *histogramSlice) uses(groupIndex int) bool {
	return s.used&(1<<groupIndex) != 0
}

func (s *histogramSlice) startGroup(groupIndex int) {
	if s.groups[groupIndex] == nil {
		s.groups[groupIndex] = new(group)
	}
	s.used |= 1 << groupIndex
}

func (s *histogramSlice) addTo(totals *[groupCount]group) {
	for unvisited := s.used; unvisited != 0; unvisited &= unvisited - 1 {
		groupIndex := bits.TrailingZeros64(unvisited)
		for cell, count := range s.groups[groupIndex] {
			totals[groupIndex][cell] += count
		}
	}
}

func (s *histogramSlice) subtractFrom(totals *[groupCount]group) {
	for unvisited := s.used; unvisited != 0; unvisited &= unvisited - 1 {
		groupIndex := bits.TrailingZeros64(unvisited)
		for cell, count := range s.groups[groupIndex] {
			totals[groupIndex][cell] -= count
		}
	}
}

func (s *histogramSlice) reset() {
	for unvisited := s.used; unvisited != 0; unvisited &= unvisited - 1 {
		clear(s.groups[bits.TrailingZeros64(unvisited)][:])
	}
	s.used = 0
	s.count = 0
	s.sum = 0
	s.smallest = math.MaxUint64
	s.largest = 0
}

func rankOf(quantile float64, count uint64) uint64 {
	rank := uint64(math.Ceil(quantile * float64(count)))
	return min(max(rank, 1), count)
}

func cellOf(value uint64) (groupIndex, cell int) {
	// The first bit and the 5 after it choose the cell. Values below 64 have no other bits.
	droppedBits := max(bits.Len64(value)-cellBits-1, 0)
	leading := int(value >> droppedBits)
	return droppedBits + leading/cellsPerGroup, leading % cellsPerGroup
}

func cellMiddle(groupIndex, cell int) uint64 {
	if groupIndex == 0 {
		return uint64(cell)
	}
	droppedBits := groupIndex - 1
	lowest := uint64(cellsPerGroup+cell) << droppedBits
	width := uint64(1) << droppedBits
	return lowest + (width-1)/2
}
