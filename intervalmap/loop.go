package intervalmap

import "cmp"

// loop is one run of an iterator. Its methods return false when the loop body ended the loop.
type loop[K cmp.Ordered, V any] struct {
	ranges  *Map[K, V]
	changes uint64
	yield   func(Range[K], V) bool
}

func (l *loop[K, V]) requireUnchanged() {
	if l.ranges.changes != l.changes {
		panic("intervalmap: range added or deleted during a loop")
	}
}

func (l *loop[K, V]) all(n *node[K, V]) bool {
	for i := range n.count {
		if n.isLeaf() {
			if !l.yield(Range[K]{Low: n.lows[i], High: n.highs[i]}, n.values[i]) {
				return false
			}
			l.requireUnchanged()
			continue
		}
		if !l.all(n.inner.children[i]) {
			return false
		}
	}
	return true
}

func (l *loop[K, V]) containing(n *node[K, V], key K) bool {
	// Both comparisons are false for a NaN key. Reversed ones would let it match every range.
	for i := 0; i < n.count && n.lows[i] <= key; i++ {
		endsAfter := n.highs[i] > key
		if !endsAfter {
			continue
		}
		if n.isLeaf() {
			if !l.yield(Range[K]{Low: n.lows[i], High: n.highs[i]}, n.values[i]) {
				return false
			}
			l.requireUnchanged()
			continue
		}
		if !l.containing(n.inner.children[i], key) {
			return false
		}
	}
	return true
}

func (l *loop[K, V]) overlapping(n *node[K, V], low, high K) bool {
	for i := 0; i < n.count && n.lows[i] < high; i++ {
		if n.highs[i] <= low {
			continue
		}
		if n.isLeaf() {
			if !l.yield(Range[K]{Low: n.lows[i], High: n.highs[i]}, n.values[i]) {
				return false
			}
			l.requireUnchanged()
			continue
		}
		if !l.overlapping(n.inner.children[i], low, high) {
			return false
		}
	}
	return true
}
