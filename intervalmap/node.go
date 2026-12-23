package intervalmap

import (
	"cmp"
	"slices"
)

const (
	maxEntries = 32

	// A node with fewer entries is combined with a neighbor. This is far below half of maxEntries,
	// so that inserts and deletes around a boundary do not split and combine nodes in turn.
	minEntries = 8

	// Two neighbors with more entries than this are divided evenly instead of combined.
	maxCombined = 24
)

// node is a leaf or an inner node of a B+ tree. A leaf has values, and an inner node has inner.
// Entries are ordered by low and then by high, and places from count on hold zero values.
type node[K cmp.Ordered, V any] struct {
	count int

	// In an inner node, these are the low of each child's first range and the largest high of all
	// ranges in the child.
	lows  [maxEntries]K
	highs [maxEntries]K

	values *[maxEntries]V
	inner  *innerEntries[K, V]
}

// innerEntries is separate, because a query that skips an entry does not read it.
type innerEntries[K cmp.Ordered, V any] struct {
	children [maxEntries]*node[K, V]

	// firstHighs holds the high of each child's first range, which orders children with equal lows.
	firstHighs [maxEntries]K
}

func newLeaf[K cmp.Ordered, V any]() *node[K, V] {
	return &node[K, V]{values: new([maxEntries]V)}
}

func newInner[K cmp.Ordered, V any]() *node[K, V] {
	return &node[K, V]{inner: new(innerEntries[K, V])}
}

func (n *node[K, V]) isLeaf() bool {
	return n.inner == nil
}

// orderHighs returns the highs that order the entries of n among equal lows.
func (n *node[K, V]) orderHighs() *[maxEntries]K {
	if n.isLeaf() {
		return &n.highs
	}
	return &n.inner.firstHighs
}

// search returns the first place whose range is not before the wanted one, and whether that is
// the wanted range. In an inner node, it compares the first ranges of the children.
func (n *node[K, V]) search(low, high K) (index int, found bool) {
	orderHighs := n.orderHighs()
	start, end := 0, n.count
	for start < end {
		middle := (start + end) / 2
		middleLow := n.lows[middle]
		if middleLow < low || (middleLow == low && orderHighs[middle] < high) {
			start = middle + 1
		} else {
			end = middle
		}
	}

	found = start < n.count && n.lows[start] == low && orderHighs[start] == high
	return start, found
}

// childFor returns the last child whose first range is not after the wanted one, or the first
// child if there is none.
func (n *node[K, V]) childFor(low, high K) int {
	index, found := n.search(low, high)
	if found {
		return index
	}
	return max(index-1, 0)
}

// refresh stores the first range and the largest high of a child again. It does not skip equal
// values, because an equal string can have other bytes, which n would keep alive.
func (n *node[K, V]) refresh(index int) {
	n.refreshFirst(index)
	n.refreshLargest(index)
}

func (n *node[K, V]) refreshFirst(index int) {
	child := n.inner.children[index]
	n.lows[index] = child.lows[0]
	n.inner.firstHighs[index] = child.orderHighs()[0]
}

func (n *node[K, V]) refreshLargest(index int) {
	child := n.inner.children[index]
	n.highs[index] = slices.Max(child.highs[:child.count])
}

// insert returns the place for the value of a range, and whether the range was there already. If
// n had to split, insert also returns the new node to the right of n. isLast says that no other
// node at this level is to the right of n.
func (n *node[K, V]) insert(low, high K, isLast bool) (place *V, found bool, right *node[K, V]) {
	if n.isLeaf() {
		return n.insertInLeaf(low, high, isLast)
	}

	index := n.childFor(low, high)
	child := n.inner.children[index]
	place, found, newChild := child.insert(low, high, isLast && index == n.count-1)
	if found {
		return place, true, nil
	}
	if newChild != nil {
		n.refresh(index)
		return place, false, n.insertChild(index+1, newChild)
	}

	n.refreshFirst(index)
	if high > n.highs[index] {
		n.highs[index] = high
	}
	return place, false, nil
}

func (n *node[K, V]) insertInLeaf(
	low, high K,
	isLast bool,
) (place *V, found bool, right *node[K, V]) {
	index, found := n.search(low, high)
	if found {
		return &n.values[index], true, nil
	}

	// Ranges that arrive in ascending order fill the leaves instead of leaving them half empty.
	keep := maxEntries / 2
	if isLast && index == maxEntries {
		keep = maxEntries
	}
	target, index, right := n.makeRoom(index, keep)

	insertAt(target.lows[:target.count+1], index, low)
	insertAt(target.highs[:target.count+1], index, high)
	var zero V
	insertAt(target.values[:target.count+1], index, zero)
	target.count++
	return &target.values[index], false, right
}

// insertChild returns the new node to the right of n if n had to split, and nil otherwise.
func (n *node[K, V]) insertChild(index int, child *node[K, V]) (right *node[K, V]) {
	target, index, right := n.makeRoom(index, maxEntries/2)

	var zero K
	insertAt(target.lows[:target.count+1], index, zero)
	insertAt(target.highs[:target.count+1], index, zero)
	insertAt(target.inner.children[:target.count+1], index, child)
	insertAt(target.inner.firstHighs[:target.count+1], index, zero)
	target.count++
	target.refresh(index)
	return right
}

// makeRoom splits n after its first keep entries if it is full. It returns the node and the index
// in it for a new entry, and the new node to the right of n, or nil if there was room.
func (n *node[K, V]) makeRoom(
	index, keep int,
) (target *node[K, V], targetIndex int, right *node[K, V]) {
	if n.count < maxEntries {
		return n, index, nil
	}

	if n.isLeaf() {
		right = newLeaf[K, V]()
	} else {
		right = newInner[K, V]()
	}
	right.take(0, n, keep, n.count-keep)
	if index < keep {
		return n, index, right
	}
	return right, index - keep, right
}

// remove deletes a range and returns its value, or false if the range is not there.
func (n *node[K, V]) remove(low, high K) (previous V, deleted bool) {
	if n.isLeaf() {
		index, found := n.search(low, high)
		if !found {
			return previous, false
		}
		previous = n.values[index]
		n.removeEntry(index)
		return previous, true
	}

	index := n.childFor(low, high)
	child := n.inner.children[index]
	previous, deleted = child.remove(low, high)
	if !deleted {
		return previous, false
	}
	if child.count < minEntries {
		n.combine(max(index-1, 0))
		return previous, true
	}

	n.refreshFirst(index)
	// A smaller high leaves the largest one alone. An equal one can be the string that n stores.
	if high >= n.highs[index] {
		n.refreshLargest(index)
	}
	return previous, true
}

// combine moves the entries of the child at index and the next one into one node, or divides them
// evenly if they are too many.
func (n *node[K, V]) combine(index int) {
	left, right := n.inner.children[index], n.inner.children[index+1]
	total := left.count + right.count
	if total <= maxCombined {
		left.take(left.count, right, 0, right.count)
		n.removeEntry(index + 1)
		n.refresh(index)
		return
	}

	half := total / 2
	if left.count < half {
		left.take(left.count, right, 0, half-left.count)
	} else {
		right.take(0, left, half, left.count-half)
	}
	n.refresh(index)
	n.refresh(index + 1)
}

func (n *node[K, V]) removeEntry(index int) {
	removeAt(n.lows[:n.count], index)
	removeAt(n.highs[:n.count], index)
	if n.isLeaf() {
		removeAt(n.values[:n.count], index)
	} else {
		removeAt(n.inner.children[:n.count], index)
		removeAt(n.inner.firstHighs[:n.count], index)
	}
	n.count--
}

// take moves size entries of source, from the place start on, into n at index.
func (n *node[K, V]) take(index int, source *node[K, V], start, size int) {
	newCount, sourceCount := n.count+size, source.count
	move(n.lows[:newCount], index, source.lows[:sourceCount], start, size)
	move(n.highs[:newCount], index, source.highs[:sourceCount], start, size)
	if n.isLeaf() {
		move(n.values[:newCount], index, source.values[:sourceCount], start, size)
	} else {
		into, from := n.inner, source.inner
		move(into.children[:newCount], index, from.children[:sourceCount], start, size)
		move(into.firstHighs[:newCount], index, from.firstHighs[:sourceCount], start, size)
	}
	n.count += size
	source.count -= size
}

// insertAt drops the last entry of entries, which must be unused.
func insertAt[E any](entries []E, index int, entry E) {
	copy(entries[index+1:], entries[index:])
	entries[index] = entry
}

// removeAt clears the place that it leaves, so that the map does not keep the entry alive.
func removeAt[E any](entries []E, index int) {
	copy(entries[index:], entries[index+1:])
	clear(entries[len(entries)-1:])
}

// move moves size entries of source into a gap that it opens in target. The last size entries of
// target must be unused. It clears the places that it leaves in source.
func move[E any](target []E, index int, source []E, start, size int) {
	copy(target[index+size:], target[index:])
	copy(target[index:index+size], source[start:])
	copy(source[start:], source[start+size:])
	clear(source[len(source)-size:])
}
