package rangemap

import (
	"cmp"
	"slices"
)

const (
	maxEntries = 62

	// Set and Delete add at most two ranges to a leaf, and a split adds one child to an inner
	// node. With this room, a change always fits, and a node is split afterward.
	nodeCapacity = maxEntries + 2

	// The root starts smaller while it is a leaf, and doubles.
	firstCapacity = 4

	// A node with fewer entries that lost some is combined with a neighbor. This is far below half
	// of maxEntries, so that changes around a boundary do not split and combine nodes in turn.
	minEntries = 16

	// Two neighbors with more entries than this are divided evenly instead of combined.
	maxCombined = 48

	// Every inner node below the root has at least minEntries children, so a deeper tree would need
	// more than 10^13 ranges.
	maxInnerDepth = 10
)

// entry has the value first, because Go pads a struct whose last field has no size.
type entry[K cmp.Ordered, V comparable] struct {
	value     V
	low, high K
}

// continues reports whether e has an equal value and extends a range that ends at high, if e is
// the first range that ends after high.
func (e *entry[K, V]) continues(high K, value V) bool {
	return e.low <= high && e.value == value
}

// node is a leaf or an inner node of a B+ tree. A leaf has only ranges, and an inner node has only
// children and ends. Entries are in ascending order, and unused places hold zero values.
type node[K cmp.Ordered, V comparable] struct {
	ranges []entry[K, V]

	children []*node[K, V]
	// ends holds the end of each child's last range. Because ranges never overlap, their starts
	// and their ends have the same order.
	ends []K
}

func newLeaf[K cmp.Ordered, V comparable]() *node[K, V] {
	return &node[K, V]{ranges: make([]entry[K, V], 0, nodeCapacity)}
}

func newInner[K cmp.Ordered, V comparable]() *node[K, V] {
	return &node[K, V]{
		children: make([]*node[K, V], 0, nodeCapacity),
		ends:     make([]K, 0, nodeCapacity),
	}
}

// spareNodes holds up to one leaf and one inner node that left the tree, so that a split does not
// have to allocate. A map whose ranges move forward removes and needs leaves in turn.
type spareNodes[K cmp.Ordered, V comparable] struct {
	leaf, inner *node[K, V]
}

func (s *spareNodes[K, V]) takeLeaf() *node[K, V] {
	leaf := s.leaf
	if leaf == nil {
		return newLeaf[K, V]()
	}
	s.leaf = nil
	return leaf
}

func (s *spareNodes[K, V]) takeInner() *node[K, V] {
	inner := s.inner
	if inner == nil {
		return newInner[K, V]()
	}
	s.inner = nil
	return inner
}

// keep expects an empty node of full capacity that is no longer in the tree. It replaces an earlier
// one of its kind.
func (s *spareNodes[K, V]) keep(removed *node[K, V]) {
	if removed.isLeaf() {
		s.leaf = removed
		return
	}
	s.inner = removed
}

func (n *node[K, V]) isLeaf() bool {
	return n.children == nil
}

func (n *node[K, V]) count() int {
	if n.isLeaf() {
		return len(n.ranges)
	}
	return len(n.children)
}

// target says how a search treats a range that ends exactly at the key.
type target bool

const (
	endsAfter     target = false
	endsAtOrAfter target = true
)

// searchRanges returns the index of the first range that ends where wanted says, or len(ranges).
func searchRanges[K cmp.Ordered, V comparable](ranges []entry[K, V], key K, wanted target) int {
	start, stop := 0, len(ranges)
	for start < stop {
		middle := int(uint(start+stop) / 2)
		if isWanted(ranges[middle].high, key, wanted) {
			stop = middle
		} else {
			start = middle + 1
		}
	}
	return start
}

// searchEnds is searchRanges for the children of an inner node.
func searchEnds[K cmp.Ordered](ends []K, key K, wanted target) int {
	start, stop := 0, len(ends)
	for start < stop {
		middle := int(uint(start+stop) / 2)
		if isWanted(ends[middle], key, wanted) {
			stop = middle
		} else {
			start = middle + 1
		}
	}
	return start
}

func isWanted[K cmp.Ordered](end, key K, wanted target) bool {
	if wanted == endsAtOrAfter {
		return end >= key
	}
	return end > key
}

// skipEnded returns the index of the first range from start on that ends after key. It does not
// search, because Set and Delete remove the ranges that it skips.
func skipEnded[K cmp.Ordered, V comparable](ranges []entry[K, V], start int, key K) int {
	for start < len(ranges) && ranges[start].high <= key {
		start++
	}
	return start
}

// path leads from the root to a leaf.
type path[K cmp.Ordered, V comparable] struct {
	steps [maxInnerDepth]step[K, V]
	depth int
	leaf  *node[K, V]

	// isLast says that leaf is the last leaf of the tree.
	isLast bool
}

type step[K cmp.Ordered, V comparable] struct {
	parent *node[K, V]
	index  int
}

// descend sets p to the leaf with the first range that ends where wanted says, or to the last leaf
// if there is none.
func (p *path[K, V]) descend(root *node[K, V], key K, wanted target) {
	p.depth = 0
	p.isLast = true
	current := root
	for !current.isLeaf() {
		last := len(current.children) - 1
		index := min(searchEnds(current.ends, key, wanted), last)
		if index < last {
			p.isLast = false
		}
		p.steps[p.depth] = step[K, V]{parent: current, index: index}
		p.depth++
		current = current.children[index]
	}
	p.leaf = current
}

// nextLeafLow returns where the first range of the next leaf starts. p must not lead to the last
// leaf.
func (p *path[K, V]) nextLeafLow() K {
	level := p.depth - 1
	for p.steps[level].index == len(p.steps[level].parent.children)-1 {
		level--
	}
	next := p.steps[level].parent.children[p.steps[level].index+1]
	for !next.isLeaf() {
		next = next.children[0]
	}
	return next.ranges[0].low
}

// storeEnds stores the end of each node of p in its parent again.
func (p *path[K, V]) storeEnds() {
	for level := p.depth - 1; level >= 0; level-- {
		p.steps[level].parent.storeEnd(p.steps[level].index)
	}
}

// replaceRanges puts parts in place of the ranges from start up to stop. Only the root can be out
// of room.
func (n *node[K, V]) replaceRanges(start, stop int, parts []entry[K, V]) {
	count := len(n.ranges) - (stop - start) + len(parts)
	if count > cap(n.ranges) {
		capacity := firstCapacity
		for capacity < count {
			capacity *= 2
		}
		grown := make([]entry[K, V], len(n.ranges), capacity)
		copy(grown, n.ranges)
		n.ranges = grown
	}
	n.ranges = slices.Replace(n.ranges, start, stop, parts...)
}

// repairChild restores the number of entries of a child after a change, and stores its end again.
func (n *node[K, V]) repairChild(index int, canCombine, fillLeft bool, spare *spareNodes[K, V]) {
	child := n.children[index]
	count := child.count()
	switch {
	case count == 0:
		n.removeChild(index)
		spare.keep(child)
	case count > maxEntries:
		n.splitChild(index, fillLeft, spare)
	case canCombine && count < minEntries:
		n.combineChildren(max(index-1, 0), spare)
	default:
		n.storeEnd(index)
	}
}

// storeEnd does not skip an equal end, because an equal string can have its bytes somewhere else,
// and n would keep those of a deleted key alive.
func (n *node[K, V]) storeEnd(index int) {
	child := n.children[index]
	if child.isLeaf() {
		n.ends[index] = child.ranges[len(child.ranges)-1].high
		return
	}
	n.ends[index] = child.ends[len(child.ends)-1]
}

func (n *node[K, V]) insertChild(index int, child *node[K, V]) {
	var end K
	n.children = slices.Insert(n.children, index, child)
	n.ends = slices.Insert(n.ends, index, end)
	n.storeEnd(index)
}

func (n *node[K, V]) removeChild(index int) {
	n.children = slices.Delete(n.children, index, index+1)
	n.ends = slices.Delete(n.ends, index, index+1)
}

// splitChild divides a child into halves, or leaves its left part full if fillLeft is true.
func (n *node[K, V]) splitChild(index int, fillLeft bool, spare *spareNodes[K, V]) {
	left := n.children[index]
	var right *node[K, V]
	if left.isLeaf() {
		right = spare.takeLeaf()
	} else {
		right = spare.takeInner()
	}

	leftCount := left.count() / 2
	if fillLeft {
		leftCount = maxEntries
	}

	divide(left, right, leftCount)
	n.storeEnd(index)
	n.insertChild(index+1, right)
}

// combineChildren makes one node of the child at index and the next one, or divides their entries
// evenly if they are too many.
func (n *node[K, V]) combineChildren(index int, spare *spareNodes[K, V]) {
	left, right := n.children[index], n.children[index+1]
	total := left.count() + right.count()
	if total > maxCombined {
		divide(left, right, total/2)
		n.storeEnd(index)
		n.storeEnd(index + 1)
		return
	}

	divide(left, right, total)
	n.storeEnd(index)
	n.removeChild(index + 1)
	spare.keep(right)
}

// divide moves entries between two neighbors, so that left has leftCount of them.
func divide[K cmp.Ordered, V comparable](left, right *node[K, V], leftCount int) {
	if left.isLeaf() {
		left.ranges, right.ranges = divideSlices(left.ranges, right.ranges, leftCount)
		return
	}
	left.children, right.children = divideSlices(left.children, right.children, leftCount)
	left.ends, right.ends = divideSlices(left.ends, right.ends, leftCount)
}

// divideSlices works in place, and clears the places that it leaves.
func divideSlices[E any](left, right []E, leftCount int) (newLeft, newRight []E) {
	if leftCount > len(left) {
		moved := leftCount - len(left)
		return append(left, right[:moved]...), slices.Delete(right, 0, moved)
	}
	right = slices.Insert(right, 0, left[leftCount:]...)
	clear(left[leftCount:])
	return left[:leftCount], right
}
