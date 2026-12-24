package rangemap

import "cmp"

// loop is one run of an iterator. Its methods return false when the loop is over.
type loop[K cmp.Ordered, V comparable] struct {
	ranges  *Map[K, V]
	changes uint64
	yield   func(Range[K], V) bool
}

// visit calls the loop body with one range.
func (l *loop[K, V]) visit(item *entry[K, V]) bool {
	if !l.yield(Range[K]{Low: item.low, High: item.high}, item.value) {
		return false
	}
	l.ranges.requireUnchanged(l.changes)
	return true
}

func (m *Map[K, V]) requireUnchanged(changes uint64) {
	if m.changes != changes {
		panic("rangemap: Set or Delete called during a loop")
	}
}

func (l *loop[K, V]) all(n *node[K, V]) bool {
	for i := range n.ranges {
		if !l.visit(&n.ranges[i]) {
			return false
		}
	}
	for _, child := range n.children {
		if !l.all(child) {
			return false
		}
	}
	return true
}

func (l *loop[K, V]) backward(n *node[K, V]) bool {
	for i := len(n.ranges) - 1; i >= 0; i-- {
		if !l.visit(&n.ranges[i]) {
			return false
		}
	}
	for i := len(n.children) - 1; i >= 0; i-- {
		if !l.backward(n.children[i]) {
			return false
		}
	}
	return true
}

func (l *loop[K, V]) overlapping(n *node[K, V], low, high K) bool {
	if n.isLeaf() {
		for i := searchRanges(n.ranges, low, endsAfter); i < len(n.ranges); i++ {
			if n.ranges[i].low >= high {
				return false
			}
			if !l.visit(&n.ranges[i]) {
				return false
			}
		}
		return true
	}

	for i := searchEnds(n.ends, low, endsAfter); i < len(n.children); i++ {
		if !l.overlapping(n.children[i], low, high) {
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
