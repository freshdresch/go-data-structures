package rangemap

import (
	"cmp"
	"slices"

	"github.com/RaduBerinde/axisds/v3/regiontree"

	"github.com/freshdresch/go-data-structures/rangemap"
)

// segmentSet is what arriving segments need: ranges to set, to delete, and to count.
type segmentSet interface {
	Set(low, high, value int64)
	Delete(low, high int64)
	Len() int
}

// rangeMap is what the other benchmarks need. Ranges are half-open and values start at 1.
type rangeMap interface {
	segmentSet
	// Find returns 0 if no range holds the key.
	Find(key int64) int64
	// Overlapping counts the ranges that share a key with the bounds and adds up their values.
	Overlapping(low, high int64) (count int, sum int64)
}

type implementation struct {
	name   string
	newMap func() rangeMap
	// fillsInKeyOrder marks a map that is too slow to fill in random order when it is large.
	fillsInKeyOrder bool
}

var (
	ownImplementation    = implementation{name: "rangemap", newMap: newOwnMap}
	regionImplementation = implementation{name: "regiontree", newMap: newRegionMap}
	sliceImplementation  = implementation{
		name:            "slice",
		newMap:          newSliceMap,
		fillsInKeyOrder: true,
	}

	implementations = []implementation{
		ownImplementation,
		regionImplementation,
		sliceImplementation,
	}
)

type ownMap struct {
	ranges rangemap.Map[int64, int64]
}

func newOwnMap() rangeMap {
	return &ownMap{}
}

func (m *ownMap) Set(low, high, value int64) {
	m.ranges.Set(low, high, value)
}

func (m *ownMap) Delete(low, high int64) {
	m.ranges.Delete(low, high)
}

func (m *ownMap) Find(key int64) int64 {
	_, value, _ := m.ranges.Find(key)
	return value
}

func (m *ownMap) Overlapping(low, high int64) (count int, sum int64) {
	for _, value := range m.ranges.Overlapping(low, high) {
		count++
		sum += value
	}
	return count, sum
}

func (m *ownMap) Len() int {
	return m.ranges.Len()
}

// regionMap uses the value 0 for keys without a range, as regiontree does.
type regionMap struct {
	tree regiontree.T[int64, int64]
}

func newRegionMap() rangeMap {
	equal := func(a, b int64) bool { return a == b }
	return &regionMap{tree: regiontree.Make(cmp.Compare[int64], equal)}
}

func (m *regionMap) Set(low, high, value int64) {
	m.tree.Update(low, high, func(int64) int64 { return value })
}

func (m *regionMap) Delete(low, high int64) {
	m.tree.Update(low, high, noValue)
}

func noValue(int64) int64 {
	return 0
}

func (m *regionMap) Find(key int64) int64 {
	var value int64
	m.tree.Any(regiontree.GE(key), regiontree.LT(key+1), func(found int64) bool {
		value = found
		return true
	})
	return value
}

func (m *regionMap) Overlapping(low, high int64) (count int, sum int64) {
	for _, value := range m.tree.Enumerate(regiontree.GE(low), regiontree.LT(high)) {
		count++
		sum += value
	}
	return count, sum
}

// Len visits every range, because regiontree keeps no count of them.
func (m *regionMap) Len() int {
	count := 0
	for range m.tree.All() {
		count++
	}
	return count
}

type entry struct {
	low, high, value int64
}

// sliceMap keeps its ranges in ascending order. Keys are never negative.
type sliceMap struct {
	entries []entry
}

func newSliceMap() rangeMap {
	return &sliceMap{}
}

// firstEndingAfter returns the index of the first range that ends after key.
func (m *sliceMap) firstEndingAfter(key int64) int {
	first, last := 0, len(m.entries)
	for first < last {
		middle := int(uint(first+last) >> 1)
		if m.entries[middle].high <= key {
			first = middle + 1
		} else {
			last = middle
		}
	}
	return first
}

func (m *sliceMap) Set(low, high, value int64) {
	// The ranges from start up to stop share a key with the new one or touch it.
	start := m.firstEndingAfter(low - 1)
	stop := start
	for stop < len(m.entries) && m.entries[stop].low <= high {
		stop++
	}

	var pieces [3]entry
	var tail entry
	count := 0
	if start < stop {
		first, last := m.entries[start], m.entries[stop-1]
		if first.low < low {
			if first.value == value {
				low = first.low
			} else {
				pieces[count] = entry{low: first.low, high: min(first.high, low), value: first.value}
				count++
			}
		}
		if last.high > high {
			if last.value == value {
				high = last.high
			} else {
				tail = entry{low: max(last.low, high), high: last.high, value: last.value}
			}
		}
	}
	pieces[count] = entry{low: low, high: high, value: value}
	count++
	if tail.value != 0 {
		pieces[count] = tail
		count++
	}

	m.replace(start, stop, pieces[:count])
}

func (m *sliceMap) Delete(low, high int64) {
	start := m.firstEndingAfter(low)
	stop := start
	for stop < len(m.entries) && m.entries[stop].low < high {
		stop++
	}
	if start == stop {
		return
	}

	var pieces [2]entry
	count := 0
	first, last := m.entries[start], m.entries[stop-1]
	if first.low < low {
		pieces[count] = entry{low: first.low, high: low, value: first.value}
		count++
	}
	if last.high > high {
		pieces[count] = entry{low: high, high: last.high, value: last.value}
		count++
	}

	m.replace(start, stop, pieces[:count])
}

func (m *sliceMap) replace(start, stop int, pieces []entry) {
	if len(pieces) == stop-start {
		copy(m.entries[start:stop], pieces)
		return
	}
	m.entries = slices.Replace(m.entries, start, stop, pieces...)
}

func (m *sliceMap) Find(key int64) int64 {
	i := m.firstEndingAfter(key)
	if i < len(m.entries) && m.entries[i].low <= key {
		return m.entries[i].value
	}
	return 0
}

func (m *sliceMap) Overlapping(low, high int64) (count int, sum int64) {
	for i := m.firstEndingAfter(low); i < len(m.entries) && m.entries[i].low < high; i++ {
		count++
		sum += m.entries[i].value
	}
	return count, sum
}

func (m *sliceMap) Len() int {
	return len(m.entries)
}

type span struct {
	low, high int64
}

// scanSet is a set of keys in ascending ranges that is searched from the start.
type scanSet struct {
	spans []span
}

func (s *scanSet) add(low, high int64) {
	for i := range s.spans {
		current := &s.spans[i]
		if current.low > high {
			s.spans = slices.Insert(s.spans, i, span{low: low, high: high})
			return
		}
		if low > current.high {
			continue
		}

		current.low = min(current.low, low)
		if high <= current.high {
			return
		}
		current.high = high
		next := i + 1
		for next < len(s.spans) && s.spans[next].low <= current.high {
			current.high = max(current.high, s.spans[next].high)
			next++
		}
		s.spans = slices.Delete(s.spans, i+1, next)
		return
	}
	s.spans = append(s.spans, span{low: low, high: high})
}

func (s *scanSet) deleteBelow(bound int64) {
	gone := 0
	for gone < len(s.spans) && s.spans[gone].high <= bound {
		gone++
	}
	s.spans = slices.Delete(s.spans, 0, gone)
}

func (s *scanSet) Set(low, high, _ int64) {
	s.add(low, high)
}

// Delete only removes whole ranges at the front, which is all that arriving segments need.
func (s *scanSet) Delete(_, high int64) {
	s.deleteBelow(high)
}

func (s *scanSet) Len() int {
	return len(s.spans)
}
