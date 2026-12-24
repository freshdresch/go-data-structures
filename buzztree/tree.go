package buzztree

import "unsafe"

// pathCapacity is how many levels Set and Delete keep on the stack. A taller path uses the heap.
const pathCapacity = 8

type step struct {
	node  *inner
	index int
}

// findLeaf returns the leaf whose range holds key, or nil if the map is empty.
func (m *Map[K, V]) findLeaf(key string) *leaf[V] {
	node := m.root
	for range m.height {
		parent := (*inner)(node)
		node = parent.children[parent.childIndex(key)]
	}
	return (*leaf[V])(node)
}

func (m *Map[K, V]) descend(path []step, key string) ([]step, unsafe.Pointer) {
	node := m.root
	for range m.height {
		parent := (*inner)(node)
		index := parent.childIndex(key)
		path = append(path, step{node: parent, index: index})
		node = parent.children[index]
	}
	return path, node
}

func (m *Map[K, V]) replaceNode(path []step, node unsafe.Pointer) {
	if len(path) == 0 {
		m.root = node
		return
	}
	last := path[len(path)-1]
	last.node.children[last.index] = node
}

// ownPath copies each inner node on path that the map does not own, and updates path to match.
func (m *Map[K, V]) ownPath(path []step) {
	for level := range path {
		node := path[level].node
		if node.owner == m.owner {
			continue
		}
		owned := copyInner(node, m.owner)
		m.changes++
		m.replaceNode(path[:level], unsafe.Pointer(owned))
		path[level].node = owned
	}
}

// ownLeaf requires that the map owns every node on path.
func (m *Map[K, V]) ownLeaf(path []step, target *leaf[V]) *leaf[V] {
	if target.owner == m.owner {
		return target
	}
	owned := copyLeaf(target, m.owner)
	m.changes++
	m.replaceNode(path, unsafe.Pointer(owned))
	return owned
}

func addToCounts(path []step, change int) {
	for _, current := range path {
		current.node.counts[current.index] += change
	}
}

func takesLastChildren(path []step) bool {
	for _, current := range path {
		if current.index != current.node.childCount-1 {
			return false
		}
	}
	return true
}

// splitAndInsert requires a full leaf and a map that owns every node on path.
func (m *Map[K, V]) splitAndInsert(path []step, full *leaf[V], index int, key string, value V) {
	var left, right *leaf[V]
	var separator string
	if index == maxEntries && takesLastChildren(path) {
		left, separator, right = m.splitForAppend(full, key, value)
	} else {
		left, separator, right = m.splitMiddle(full, index, key, value)
	}
	m.replaceAndAdd(
		path,
		unsafe.Pointer(left),
		len(left.heads),
		separator,
		unsafe.Pointer(right),
		len(right.heads),
	)
}

// splitForAppend requires a key that follows every key in the map. It leaves a fixed-size full leaf
// as it is, so it does not copy one that the map does not own.
func (m *Map[K, V]) splitForAppend(
	full *leaf[V],
	key string,
	value V,
) (left *leaf[V], separator string, right *leaf[V]) {
	left = full
	if full.small {
		left = convertToFixed(full, m.owner)
	}
	separator = shortestSeparator(left.key(maxEntries-1), key)

	// The next keys are likely to follow this one and to have a similar size.
	room := left.liveBytes + left.liveBytes/8
	if isInline(key) {
		room = max(room, len(key))
	}
	right = newFixedLeaf[V](m.owner)
	right.buffer = emptyBuffer(room)
	right.insertAt(0, key, value)
	return left, separator, right
}

func (m *Map[K, V]) splitMiddle(
	full *leaf[V],
	index int,
	key string,
	value V,
) (left *leaf[V], separator string, right *leaf[V]) {
	const half = maxEntries / 2
	separator = shortestSeparator(full.key(half-1), full.key(half))

	right = newLeafFromRange(full, half, maxEntries, m.owner)
	canCutInPlace := full.owner == m.owner && !full.small
	if canCutInPlace {
		left = full
		left.truncate(half)
	} else {
		left = newLeafFromRange(full, 0, half, m.owner)
	}

	if key < separator {
		left.insertAt(index, key, value)
	} else {
		right.insertAt(index-half, key, value)
	}
	return left, separator, right
}

// replaceAndAdd requires that the map owns every node on path, and that left and right together
// hold one entry more than the node they replace.
func (m *Map[K, V]) replaceAndAdd(
	path []step,
	left unsafe.Pointer,
	leftCount int,
	separator string,
	right unsafe.Pointer,
	rightCount int,
) {
	for level := len(path) - 1; level >= 0; level-- {
		parent, index := path[level].node, path[level].index
		parent.children[index] = left
		parent.counts[index] = leftCount
		if parent.childCount < maxChildren {
			parent.insertChild(index+1, separator, right, rightCount)
			addToCounts(path[:level], 1)
			return
		}

		var sibling *inner
		if takesLastChildren(path[:level+1]) {
			sibling = newInner(m.owner, right, rightCount)
		} else {
			separator, sibling = splitAndAddChild(parent, index+1, separator, right, rightCount)
		}
		left, leftCount = unsafe.Pointer(parent), parent.total()
		right, rightCount = unsafe.Pointer(sibling), sibling.total()
	}

	root := newInner(m.owner, left, leftCount)
	root.insertChild(1, separator, right, rightCount)
	m.root = unsafe.Pointer(root)
	m.height++
}

// splitAndAddChild requires an index of at least 1. The child goes into the half that holds the
// child before it.
func splitAndAddChild(
	full *inner,
	index int,
	separator string,
	child unsafe.Pointer,
	count int,
) (middle string, right *inner) {
	middle, right = full.splitMiddle()
	if index <= full.childCount {
		full.insertChild(index, separator, child, count)
	} else {
		right.insertChild(index-full.childCount, separator, child, count)
	}
	return middle, right
}

// repairAfterDelete requires that the map owns every node on path. size is what the leaf has left.
func (m *Map[K, V]) repairAfterDelete(path []step, size int) {
	for level := len(path) - 1; level >= 0; level-- {
		parent, index := path[level].node, path[level].index
		isLeaf := level == len(path)-1
		if size == 0 {
			parent.removeChild(index)
		} else if !m.mergeChild(parent, index, isLeaf) {
			return
		}
		size = parent.childCount
	}

	if size == 0 {
		m.root = nil
		return
	}
	m.dropSingleChildRoots()
}

func (m *Map[K, V]) dropSingleChildRoots() {
	for m.height > 0 {
		root := (*inner)(m.root)
		if root.childCount > 1 {
			return
		}
		m.root = root.children[0]
		m.height--
	}
}

// mergeChild reports whether it merged the child at index with a neighbor.
func (m *Map[K, V]) mergeChild(parent *inner, index int, isLeaf bool) bool {
	sizeOf, minSize, maxMergedSize := innerSize, minChildren, maxMergedChildren
	if isLeaf {
		sizeOf, minSize, maxMergedSize = leafSize[V], minEntries, maxMergedEntries
	}
	if sizeOf(parent.children[index]) >= minSize {
		return false
	}

	for left := max(index-1, 0); left <= index && left+1 < parent.childCount; left++ {
		first, second := parent.children[left], parent.children[left+1]
		if sizeOf(first)+sizeOf(second) > maxMergedSize {
			continue
		}

		if isLeaf {
			merged := mergeLeaves((*leaf[V])(first), (*leaf[V])(second), m.owner)
			parent.children[left] = unsafe.Pointer(merged)
		} else {
			separator := parent.separators[left]
			merged := mergeInners((*inner)(first), separator, (*inner)(second), m.owner)
			parent.children[left] = unsafe.Pointer(merged)
		}
		parent.counts[left] += parent.counts[left+1]
		parent.removeChild(left + 1)
		return true
	}
	return false
}

func leafSize[V any](node unsafe.Pointer) int {
	return len((*leaf[V])(node).heads)
}

func innerSize(node unsafe.Pointer) int {
	return (*inner)(node).childCount
}
