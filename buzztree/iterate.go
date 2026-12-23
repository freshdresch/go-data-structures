package buzztree

import (
	"iter"
	"unsafe"
)

// cursor walks over the entries of a span in one direction. Shared leaves cannot have links to
// their neighbors, so it keeps the path from the root and finds the next leaf through it.
type cursor[K ~string, V any] struct {
	source    *Map[K, V] // nil for the zero span
	low, high bound
	backward  bool

	path []step
	leaf *leaf[V] // nil if the map was empty at the last search

	// The entries in [from, to) of the leaf are inside the bounds and not yielded yet. The range is
	// empty when from is not less than to, and from can be greater when the bounds cross.
	from, to int

	// The path, the leaf, and the range are valid while the map still has this root and change count.
	root    unsafe.Pointer
	changes uint64
}

// newCursor returns a cursor at the first leaf in its direction that can hold entries of the span.
func newCursor[K ~string, V any](span MapSpan[K, V], backward bool) cursor[K, V] {
	result := cursor[K, V]{
		source:   span.source,
		low:      span.low,
		high:     span.high,
		backward: backward,
	}
	if span.source != nil {
		result.path = make([]step, 0, span.source.height)
		result.seek()
	}
	return result
}

// seek searches the map from the root for the bound where the cursor starts.
func (c *cursor[K, V]) seek() {
	c.root = c.source.root
	c.changes = c.source.changes
	// A lower tree fills fewer steps, and the old ones beyond them would keep removed nodes and
	// their values alive.
	clear(c.path)
	c.path = c.path[:0]
	if c.root == nil {
		c.leaf = nil
		c.from, c.to = 0, 0
		return
	}

	start := c.low
	if c.backward {
		start = c.high
	}
	if start.kind == unbounded {
		c.descendToEdge(c.root)
	} else {
		path, node := c.source.descend(c.path, start.key)
		c.path = path
		c.leaf = (*leaf[V])(node)
	}
	c.findRange()
}

// descendToEdge extends the path from node, which is below its last step, to the leaf below node
// that comes first in the cursor's direction.
func (c *cursor[K, V]) descendToEdge(node unsafe.Pointer) {
	for len(c.path) < c.source.height {
		parent := (*inner)(node)
		index := 0
		if c.backward {
			index = parent.childCount - 1
		}
		c.path = append(c.path, step{node: parent, index: index})
		node = parent.children[index]
	}
	c.leaf = (*leaf[V])(node)
}

// findRange finds the entries of the leaf that are inside the bounds. A leaf that is wholly inside
// a bound needs no search.
func (c *cursor[K, V]) findRange() {
	size := len(c.leaf.heads)
	c.from, c.to = 0, size
	if !c.low.allowsAbove(c.leaf.key(0)) {
		c.from = c.leaf.countBelow(c.low.key, c.low.isEqualBeforeLow())
	}
	if !c.high.allowsBelow(c.leaf.key(size - 1)) {
		c.to = c.leaf.countBelow(c.high.key, c.high.isEqualWithinHigh())
	}
}

// nextLeaf moves to the next leaf in the cursor's direction. It reports false if the span ends in
// this leaf or if there is no other leaf.
func (c *cursor[K, V]) nextLeaf() bool {
	if c.leaf == nil {
		return false
	}
	endsInLeaf := c.to < len(c.leaf.heads)
	if c.backward {
		endsInLeaf = c.from > 0
	}
	if endsInLeaf || !c.moveToNeighbor() {
		return false
	}
	c.findRange()
	return true
}

// moveToNeighbor moves to the leaf next to this one and reports whether there is one.
func (c *cursor[K, V]) moveToNeighbor() bool {
	for level := len(c.path) - 1; level >= 0; level-- {
		current := &c.path[level]
		neighbor := current.index + 1
		if c.backward {
			neighbor = current.index - 1
		}
		if neighbor < 0 || neighbor >= current.node.childCount {
			continue
		}

		current.index = neighbor
		c.path = c.path[:level+1]
		c.descendToEdge(current.node.children[neighbor])
		return true
	}
	return false
}

// index returns the index in the leaf of the entry to yield. The range must not be empty.
func (c *cursor[K, V]) index() int {
	if c.backward {
		return c.to - 1
	}
	return c.from
}

func (c *cursor[K, V]) isStale() bool {
	return c.source.root != c.root || c.source.changes != c.changes
}

func (c *cursor[K, V]) seekPast(last string) {
	passed := bound{key: last, kind: exclusive}
	if c.backward {
		c.high = passed
	} else {
		c.low = passed
	}
	c.seek()
}

// firstEntry returns the entry that comes first in the given direction.
func (s MapSpan[K, V]) firstEntry(backward bool) (K, V, bool) {
	current := newCursor(s, backward)
	for current.from >= current.to {
		if !current.nextLeaf() {
			var key K
			var value V
			return key, value, false
		}
	}
	index := current.index()
	return K(current.leaf.key(index)), current.leaf.values[index], true
}

func (s MapSpan[K, V]) entries(backward bool) iter.Seq2[K, V] {
	return func(yield func(K, V) bool) {
		current := newCursor(s, backward)
		for {
			for current.from < current.to {
				index := current.index()
				key := current.leaf.key(index)
				if !yield(K(key), current.leaf.values[index]) {
					return
				}

				switch {
				case current.isStale():
					current.seekPast(key)
				case backward:
					current.to--
				default:
					current.from++
				}
			}
			if !current.nextLeaf() {
				return
			}
		}
	}
}

// All returns an iterator over the entries in key order. Each use of the iterator starts from the
// smallest key.
//
// The map may change during iteration. Each step yields the entry with the smallest key that is
// greater than the last one. A loop that keeps inserting keys ahead of the iterator does not end.
//
// A key can keep up to 20 KiB of key storage alive. To keep a key for a long time, copy it with
// strings.Clone.
func (m *Map[K, V]) All() iter.Seq2[K, V] {
	return m.span().All()
}

// Backward returns an iterator over the entries in reverse key order. Each use of the iterator
// starts from the largest key.
//
// The map may change during iteration. Each step yields the entry with the largest key that is
// less than the last one. A loop that keeps inserting keys ahead of the iterator does not end.
//
// A key can keep up to 20 KiB of key storage alive. To keep a key for a long time, copy it with
// strings.Clone.
func (m *Map[K, V]) Backward() iter.Seq2[K, V] {
	return m.span().Backward()
}

// Keys returns an iterator over the keys in order. The map may change during iteration, as
// described for All.
//
// A key can keep up to 20 KiB of key storage alive. To keep a key for a long time, copy it with
// strings.Clone.
func (m *Map[K, V]) Keys() iter.Seq[K] {
	return m.span().Keys()
}

// Values returns an iterator over the values in key order. The map may change during iteration, as
// described for All.
func (m *Map[K, V]) Values() iter.Seq[V] {
	return m.span().Values()
}

// All returns an iterator over the entries of the span in key order. Each use of the iterator
// starts from the smallest key in the span.
//
// The map may change during iteration, as described for [Map.All].
//
// A key can keep up to 20 KiB of key storage alive. To keep a key for a long time, copy it with
// strings.Clone.
func (s MapSpan[K, V]) All() iter.Seq2[K, V] {
	return s.entries(false)
}

// Backward returns an iterator over the entries of the span in reverse key order. Each use of the
// iterator starts from the largest key in the span.
//
// The map may change during iteration, as described for [Map.Backward].
//
// A key can keep up to 20 KiB of key storage alive. To keep a key for a long time, copy it with
// strings.Clone.
func (s MapSpan[K, V]) Backward() iter.Seq2[K, V] {
	return s.entries(true)
}

// Keys and Values have loops of their own. Building them on entries would add a call for each
// entry, and Keys would read every value without yielding it. Each loop writes out the step after
// yield, because a shared method for it is too large for the compiler to inline.

// Keys returns an iterator over the keys of the span in order. The map may change during
// iteration, as described for [Map.All].
//
// A key can keep up to 20 KiB of key storage alive. To keep a key for a long time, copy it with
// strings.Clone.
func (s MapSpan[K, V]) Keys() iter.Seq[K] {
	return func(yield func(K) bool) {
		current := newCursor(s, false)
		for {
			for current.from < current.to {
				key := current.leaf.key(current.index())
				if !yield(K(key)) {
					return
				}

				if current.isStale() {
					current.seekPast(key)
				} else {
					current.from++
				}
			}
			if !current.nextLeaf() {
				return
			}
		}
	}
}

// Values returns an iterator over the values of the span in key order. The map may change during
// iteration, as described for [Map.All].
func (s MapSpan[K, V]) Values() iter.Seq[V] {
	return func(yield func(V) bool) {
		current := newCursor(s, false)
		for {
			for current.from < current.to {
				index := current.index()
				// A change during yield can move or remove this entry, so its key is read first.
				key := current.leaf.key(index)
				if !yield(current.leaf.values[index]) {
					return
				}

				if current.isStale() {
					current.seekPast(key)
				} else {
					current.from++
				}
			}
			if !current.nextLeaf() {
				return
			}
		}
	}
}
