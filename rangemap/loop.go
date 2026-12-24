package rangemap

import "cmp"

// loop is one run of an iterator. Its methods return false when the loop is over.
type loop[K cmp.Ordered, V comparable] struct {
	source  *Map[K, V]
	changes uint64
	yield   func(Range[K], V) bool
}

func (m *Map[K, V]) newLoop(yield func(Range[K], V) bool) loop[K, V] {
	return loop[K, V]{source: m, changes: m.changes, yield: yield}
}

// visit panics if the map changed and the loop goes on.
func (l *loop[K, V]) visit(item *entry[K, V]) bool {
	if !l.yield(Range[K]{Low: item.low, High: item.high}, item.value) {
		return false
	}
	l.source.requireUnchanged(l.changes)
	return true
}

func (m *Map[K, V]) requireUnchanged(changes uint64) {
	if m.changes != changes {
		panic("rangemap: Set or Delete called during a loop")
	}
}

func (l *loop[K, V]) all(current *node[K, V]) bool {
	for i := range current.ranges {
		if !l.visit(&current.ranges[i]) {
			return false
		}
	}
	for _, child := range current.children {
		if !l.all(child) {
			return false
		}
	}
	return true
}

func (l *loop[K, V]) backward(current *node[K, V]) bool {
	for i := len(current.ranges) - 1; i >= 0; i-- {
		if !l.visit(&current.ranges[i]) {
			return false
		}
	}
	for i := len(current.children) - 1; i >= 0; i-- {
		if !l.backward(current.children[i]) {
			return false
		}
	}
	return true
}

func (l *loop[K, V]) overlapping(current *node[K, V], low, high K) bool {
	if current.isLeaf() {
		for i := searchRanges(current.ranges, low, endsAfter); i < len(current.ranges); i++ {
			if current.ranges[i].low >= high {
				return false
			}
			if !l.visit(&current.ranges[i]) {
				return false
			}
		}
		return true
	}

	for i := searchEnds(current.ends, low, endsAfter); i < len(current.children); i++ {
		if !l.overlapping(current.children[i], low, high) {
			return false
		}
	}
	return true
}

func (m *Map[K, V]) eachGap(low, high K, yield func(Range[K]) bool) {
	changes := m.changes
	start := low
	for span := range m.Overlapping(low, high) {
		if start < span.Low {
			if !yield(Range[K]{Low: start, High: span.Low}) {
				return
			}
		}
		start = span.High
	}

	if start >= high {
		return
	}
	if !yield(Range[K]{Low: start, High: high}) {
		return
	}
	m.requireUnchanged(changes)
}
