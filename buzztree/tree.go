package buzztree

import "unsafe"

// pathCapacity is the number of levels for which callers of descend make room on the stack. A path
// grows onto the heap if the tree is taller.
const pathCapacity = 8

// step is one level of a path: an inner node and the index of the child the path takes.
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

// descend appends to path one step per level on the way to key, and returns the leaf it reaches.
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

// replaceNode stores node in the place that path leads to, which is the root for an empty path.
func (m *Map[K, V]) replaceNode(path []step, node unsafe.Pointer) {
	if len(path) == 0 {
		m.root = node
		return
	}
	last := path[len(path)-1]
	last.node.children[last.index] = node
}

// ownPath replaces each inner node on path that the map does not own with a copy. It updates the
// steps of path to the copies.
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

// ownLeaf returns target if the map owns it. Otherwise, it replaces target with a copy and returns
// that. The map must own every node on path.
func (m *Map[K, V]) ownLeaf(path []step, target *leaf[V]) *leaf[V] {
	if target.owner == m.owner {
		return target
	}
	owned := copyLeaf(target, m.owner)
	m.changes++
	m.replaceNode(path, unsafe.Pointer(owned))
	return owned
}

// addToCounts adds change to the entry count at each step of path.
func addToCounts(path []step, change int) {
	for _, current := range path {
		current.node.counts[current.index] += change
	}
}

// takesLastChildren reports whether path leads to the last node on its level.
func takesLastChildren(path []step) bool {
	for _, current := range path {
		if current.index != current.node.childCount-1 {
			return false
		}
	}
	return true
}

// splitAndInsert adds an entry that belongs at index in a full leaf. The map must own every node
// on path.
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

// splitForAppend puts an entry that follows the last one in the map into a new leaf. It does not
// copy a fixed-size full leaf, even if the map does not own it, because the leaf stays as it is.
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
	right.buffer = make([]byte, 0, room)
	right.insertAt(0, key, value)
	return left, separator, right
}

// splitMiddle divides a full leaf in half and inserts an entry that belongs at index into the half
// whose range holds it.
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

// replaceAndAdd stores left in the place that path leads to and adds right after it. It splits
// full nodes on the way up. Together, left and right hold one entry more than the node they
// replace. The map must own every node on path.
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

// splitAndAddChild divides a full node in half and adds a child that belongs at index, which must
// be at least 1. The child goes into the half that holds the child before it. The results are the
// new right half and the separator between the halves.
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

// repairAfterDelete removes or merges nodes that became too small. The size is the number of
// entries left in the leaf that path leads to. The map must own every node on path.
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

// dropSingleChildRoots makes the only child of the root the new root, as long as there is one.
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

// mergeChild merges the child at index with a neighbor if it is too small and the result is not
// too large. It reports whether it did.
func (m *Map[K, V]) mergeChild(parent *inner, index int, isLeaf bool) bool {
	sizeOf, minSize, maxMergedSize := innerSize, minChildren, maxMergedChildren
	if isLeaf {
		sizeOf, minSize, maxMergedSize = leafSize[V], minEntries, maxMergedEntries
	}
	if sizeOf(parent.children[index]) >= minSize {
		return false
	}

	// The left neighbor comes first.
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
