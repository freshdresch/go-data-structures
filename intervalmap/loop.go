package intervalmap

import "cmp"

// loop is one run of an iterator. Its methods return false when the loop body ended the loop.
// Each repeats the code that yields a result, because a shared method made loops 5 to 15% slower.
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

func (l *loop[K, V]) all(current *node[K, V]) bool {
	for i := range current.count {
		if current.isLeaf() {
			if !l.yield(Range[K]{Low: current.lows[i], High: current.highs[i]}, current.values[i]) {
				return false
			}
			l.requireUnchanged()
			continue
		}
		if !l.all(current.inner.children[i]) {
			return false
		}
	}
	return true
}

func (l *loop[K, V]) containing(current *node[K, V], key K) bool {
	// Both comparisons are false for a NaN key. Reversed ones would let it match every range.
	for i := 0; i < current.count && current.lows[i] <= key; i++ {
		endsAfter := current.highs[i] > key
		if !endsAfter {
			continue
		}
		if current.isLeaf() {
			if !l.yield(Range[K]{Low: current.lows[i], High: current.highs[i]}, current.values[i]) {
				return false
			}
			l.requireUnchanged()
			continue
		}
		if !l.containing(current.inner.children[i], key) {
			return false
		}
	}
	return true
}

func (l *loop[K, V]) overlapping(current *node[K, V], low, high K) bool {
	for i := 0; i < current.count && current.lows[i] < high; i++ {
		if current.highs[i] <= low {
			continue
		}
		if current.isLeaf() {
			if !l.yield(Range[K]{Low: current.lows[i], High: current.highs[i]}, current.values[i]) {
				return false
			}
			l.requireUnchanged()
			continue
		}
		if !l.overlapping(current.inner.children[i], low, high) {
			return false
		}
	}
	return true
}
