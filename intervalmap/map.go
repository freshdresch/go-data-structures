package intervalmap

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
// Several goroutines can read a Map at once. If any goroutine changes it, which includes
// replacing a value, the callers must synchronize every access.
//
// To empty a Map, assign Map[K, V]{} to it, but not while a loop over it runs.
type Map[K cmp.Ordered, V any] struct {
	_ noCopy

	root *node[K, V]
	size int

	// changes only grows, so a loop also notices an insertion followed by a deletion.
	changes uint64
}

// isRange is false if a bound is NaN, so a NaN never reaches a search.
func isRange[K cmp.Ordered](low, high K) bool {
	return low < high
}

// Set stores value for exactly the range from low up to high. If the range is already there, Set
// replaces its value, keeps the old keys, and returns the old value and true.
//
// Set panics unless low < high. An empty range panics too, because no query could return it, so
// its value would be lost without a sign.
func (m *Map[K, V]) Set(low, high K, value V) (previous V, replaced bool) {
	if !isRange(low, high) {
		panic("intervalmap: low must be less than high")
	}
	if m.root == nil {
		m.root = newLeaf[K, V]()
	}

	place, found, right := m.root.insert(low, high, true)
	if found {
		previous = *place
		*place = value
		return previous, true
	}
	*place = value
	m.size++
	m.changes++

	if right != nil {
		root := newInner[K, V]()
		root.insertChild(0, m.root)
		root.insertChild(1, right)
		m.root = root
	}
	return previous, false
}

// Get returns the value of exactly the range from low up to high, or false if it is not in the
// map.
func (m *Map[K, V]) Get(low, high K) (value V, found bool) {
	if !isRange(low, high) {
		return value, false
	}
	if m.root == nil {
		return value, false
	}

	leaf := m.root
	for !leaf.isLeaf() {
		leaf = leaf.inner.children[leaf.childFor(low, high)]
	}
	index, found := leaf.search(low, high)
	if !found {
		return value, false
	}
	return leaf.values[index], true
}

// Delete removes exactly the range from low up to high. It returns the value of the range, or
// false if the range is not in the map.
func (m *Map[K, V]) Delete(low, high K) (previous V, deleted bool) {
	if !isRange(low, high) {
		return previous, false
	}
	if m.root == nil {
		return previous, false
	}

	previous, deleted = m.root.remove(low, high)
	if !deleted {
		return previous, false
	}
	m.size--
	m.changes++

	if m.size == 0 {
		m.root = nil
		return previous, true
	}
	if !m.root.isLeaf() && m.root.count == 1 {
		m.root = m.root.inner.children[0]
	}
	return previous, true
}

// Len returns the number of ranges in the map.
func (m *Map[K, V]) Len() int {
	return m.size
}

// All returns an iterator over all ranges and their values, ordered by Low and then by High. The
// loop panics if it goes on after an insertion or deletion. See "Changes during a loop" in the
// package comment.
func (m *Map[K, V]) All() iter.Seq2[Range[K], V] {
	return func(yield func(Range[K], V) bool) {
		if m.root == nil {
			return
		}
		current := loop[K, V]{ranges: m, changes: m.changes, yield: yield}
		current.all(m.root)
	}
}

// Containing returns an iterator over the ranges that contain key and their values, ordered by
// Low and then by High. There are none for a NaN. The loop panics if it goes on after an insertion
// or deletion. See "Changes during a loop" in the package comment.
func (m *Map[K, V]) Containing(key K) iter.Seq2[Range[K], V] {
	return func(yield func(Range[K], V) bool) {
		if m.root == nil {
			return
		}
		current := loop[K, V]{ranges: m, changes: m.changes, yield: yield}
		current.containing(m.root, key)
	}
}

// Overlapping returns an iterator over the ranges that share a key with the range from low up to
// high, and their values, ordered by Low and then by High. There are none unless low < high. The
// loop panics if it goes on after an insertion or deletion. See "Changes during a loop" in the
// package comment.
func (m *Map[K, V]) Overlapping(low, high K) iter.Seq2[Range[K], V] {
	return func(yield func(Range[K], V) bool) {
		if !isRange(low, high) {
			return
		}
		if m.root == nil {
			return
		}
		current := loop[K, V]{ranges: m, changes: m.changes, yield: yield}
		current.overlapping(m.root, low, high)
	}
}
