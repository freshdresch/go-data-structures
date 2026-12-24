package rangemap

import (
	"cmp"
	"iter"
)

// Range holds the keys from Low up to, but not including, High.
type Range[K cmp.Ordered] struct {
	Low, High K
}

// noCopy makes go vet report a copy of a struct that has it as a field.
type noCopy struct{}

func (*noCopy) Lock()   {}
func (*noCopy) Unlock() {}

// Map is a map from ranges to values. The zero value is an empty map. It must not be copied after
// first use.
//
// Several goroutines can read a Map at once. If any goroutine calls Set or Delete, the callers
// must synchronize every access.
//
// A Map keeps up to two removed nodes of its tree for later, and an emptied Map also keeps its last
// leaf. Together they take less than 5 KB with 8-byte keys and values, and more with larger ones,
// because each leaf has room for 64 ranges with their values.
//
// To empty a Map, assign Map[K, V]{} to it, but not while a loop over it runs.
type Map[K cmp.Ordered, V comparable] struct {
	_ noCopy

	root  *node[K, V]
	size  int
	spare spareNodes[K, V]

	// changes counts the calls to Set and Delete, so that a loop notices each of them.
	changes uint64
}

// hasKeys is false if a bound is NaN, so a NaN never gets into the map.
func hasKeys[K cmp.Ordered](low, high K) bool {
	return low < high
}

// Set gives every key from low up to high the value. Ranges that reach out of these bounds keep
// the part outside. If the new range touches a neighbor with an equal value, they become one.
//
// Set does nothing if low == high, and otherwise panics unless low < high. It also panics if
// value cannot be compared with that of a range that it cuts or touches. The ranges are then
// unchanged.
func (m *Map[K, V]) Set(low, high K, value V) {
	m.changes++
	if low == high {
		return
	}
	if !hasKeys(low, high) {
		panic("rangemap: low is greater than high or NaN")
	}
	if m.root == nil {
		m.root = new(node[K, V])
	}

	var way path[K, V]
	way.descend(m.root, low, endsAtOrAfter)
	ranges := way.leaf.ranges
	start := searchRanges(ranges, low, endsAtOrAfter)
	if start < len(ranges) {
		first := &ranges[start]
		if first.low < low && first.value == value {
			low = first.low
		}
	}

	// If the next leaf starts at high, its first range can become one with the new range.
	oneLeafIsEnough := way.isLast ||
		ranges[len(ranges)-1].high > high ||
		way.nextLeafLow() > high
	if !oneLeafIsEnough {
		m.setAcrossLeaves(&way, low, high, value)
		return
	}

	stop := skipEnded(ranges, start, high)
	if stop < len(ranges) && ranges[stop].continues(high, value) {
		high = ranges[stop].high
		stop++
	}
	m.replace(&way, start, stop, low, high, &value)
}

// setAcrossLeaves expects that low is already the final one.
func (m *Map[K, V]) setAcrossLeaves(way *path[K, V], low, high K, value V) {
	// This comparison can panic, so it comes before the first change.
	behind := m.firstEndingAfter(high)
	if behind != nil && behind.continues(high, value) {
		high = behind.high
	}

	start, stop := m.clearToLastLeaf(way, low, high)
	m.replace(way, start, stop, low, high, &value)
}

// Delete removes every key from low up to high. Ranges that reach out of these bounds keep the
// part outside. Delete does nothing unless low < high.
func (m *Map[K, V]) Delete(low, high K) {
	m.changes++
	if !hasKeys(low, high) {
		return
	}
	if m.root == nil {
		return
	}

	var way path[K, V]
	start, stop := m.clearToLastLeaf(&way, low, high)
	m.replace(&way, start, stop, low, high, nil)
}

// clearToLastLeaf removes keys from low up to high, one leaf at a time, until all others of them
// are in one leaf. It sets way to that leaf, and returns where their ranges start and stop in it.
func (m *Map[K, V]) clearToLastLeaf(way *path[K, V], low, high K) (start, stop int) {
	for {
		way.descend(m.root, low, endsAfter)
		leaf := way.leaf
		start = searchRanges(leaf.ranges, low, endsAfter)
		isLastToClear := way.isLast ||
			leaf.ranges[len(leaf.ranges)-1].high >= high ||
			way.nextLeafLow() >= high
		if isLastToClear {
			return start, skipEnded(leaf.ranges, start, high)
		}

		countBefore := len(leaf.ranges)
		if leaf.ranges[start].low < low {
			leaf.ranges[start].high = low
			start++
		}
		clear(leaf.ranges[start:])
		leaf.ranges = leaf.ranges[:start]
		m.size -= countBefore - start
		m.repair(way, countBefore, false)
	}
}

// replace puts up to three ranges in place of those from start up to stop in the leaf of way: the
// part before low, the new range if value is not nil, and the part from high on.
func (m *Map[K, V]) replace(way *path[K, V], start, stop int, low, high K, value *V) {
	leaf := way.leaf
	countBefore := len(leaf.ranges)
	fillLeft := way.isLast && stop == countBefore

	var parts [3]entry[K, V]
	count := 0
	if start < countBefore && leaf.ranges[start].low < low {
		parts[count] = leaf.ranges[start]
		parts[count].high = low
		count++
	}
	if value != nil {
		parts[count] = entry[K, V]{value: *value, low: low, high: high}
		count++
	}
	if stop < countBefore && leaf.ranges[stop].low < high {
		parts[count] = leaf.ranges[stop]
		parts[count].low = high
		count++
		stop++
	}

	// A leaf that keeps its number of ranges needs no repair, as when data arrives in order.
	if count == stop-start {
		copy(leaf.ranges[start:], parts[:count])
		way.storeEnds()
		return
	}
	leaf.replaceRanges(start, stop, parts[:count])
	m.size += len(leaf.ranges) - countBefore
	m.repair(way, countBefore, fillLeft)
}

// repair splits and combines nodes on the way from a changed leaf to the root, and stores the ends
// of their children again. fillLeft makes a leaf that splits leave its left half full.
func (m *Map[K, V]) repair(way *path[K, V], countBefore int, fillLeft bool) {
	// A new last leaf is small but lost nothing, and then no inner node is small either.
	canCombine := way.leaf.count() < countBefore
	for level := way.depth - 1; level >= 0; level-- {
		current := way.steps[level]
		current.parent.repairChild(current.index, canCombine, fillLeft, &m.spare)
		fillLeft = false
	}

	if m.root.count() > maxEntries {
		root := m.spare.takeInner()
		root.insertChild(0, m.root)
		root.splitChild(0, fillLeft, &m.spare)
		m.root = root
	}
	if !m.root.isLeaf() && m.root.count() == 1 {
		removed := m.root
		m.root = removed.children[0]
		removed.removeChild(0)
		m.spare.keep(removed)
	}
}

// firstEndingAfter returns the first range that ends after key, or nil if there is none.
func (m *Map[K, V]) firstEndingAfter(key K) *entry[K, V] {
	if m.root == nil {
		return nil
	}

	current := m.root
	for !current.isLeaf() {
		index := searchEnds(current.ends, key, endsAfter)
		if index == len(current.children) {
			return nil
		}
		current = current.children[index]
	}
	index := searchRanges(current.ranges, key, endsAfter)
	if index == len(current.ranges) {
		return nil
	}
	return &current.ranges[index]
}

// Find returns the whole range that contains key and its value, or false if there is none.
func (m *Map[K, V]) Find(key K) (span Range[K], value V, found bool) {
	first := m.firstEndingAfter(key)
	if first == nil || first.low > key {
		return span, value, false
	}
	return Range[K]{Low: first.low, High: first.high}, first.value, true
}

// Len returns the number of ranges in the map.
func (m *Map[K, V]) Len() int {
	return m.size
}

// All returns an iterator over all ranges and their values in ascending order. The loop panics if
// it goes on after its body called Set or Delete.
func (m *Map[K, V]) All() iter.Seq2[Range[K], V] {
	return func(yield func(Range[K], V) bool) {
		if m.root == nil {
			return
		}
		current := loop[K, V]{source: m, changes: m.changes, yield: yield}
		current.all(m.root)
	}
}

// Backward returns an iterator over all ranges and their values in descending order. The loop
// panics if it goes on after its body called Set or Delete.
func (m *Map[K, V]) Backward() iter.Seq2[Range[K], V] {
	return func(yield func(Range[K], V) bool) {
		if m.root == nil {
			return
		}
		current := loop[K, V]{source: m, changes: m.changes, yield: yield}
		current.backward(m.root)
	}
}

// Overlapping returns an iterator over the ranges that share a key with the range from low up to
// high, and their values, in ascending order. The ranges are whole, so they can reach out of these
// bounds. There are none unless low < high. The loop panics if it goes on after its body called
// Set or Delete.
func (m *Map[K, V]) Overlapping(low, high K) iter.Seq2[Range[K], V] {
	return func(yield func(Range[K], V) bool) {
		if !hasKeys(low, high) {
			return
		}
		if m.root == nil {
			return
		}
		current := loop[K, V]{source: m, changes: m.changes, yield: yield}
		current.overlapping(m.root, low, high)
	}
}

// Gaps returns an iterator over the parts of the range from low up to high that have no value, in
// ascending order. There are none unless low < high. The loop panics if it goes on after its body
// called Set or Delete.
func (m *Map[K, V]) Gaps(low, high K) iter.Seq[Range[K]] {
	return func(yield func(Range[K]) bool) {
		if !hasKeys(low, high) {
			return
		}
		m.eachGap(low, high, yield)
	}
}
