package snapmap

import (
	"cmp"
	"slices"
)

const maxChildren = 64

// node is an immutable node of a B+ tree that maps low keys to leaves.
type node[K cmp.Ordered, V any] struct {
	// lows holds the lowest low key under each child. The one of the first leaf means nothing,
	// so no search looks at lows[0].
	lows []K
	// A node has either children or leaves.
	children []*node[K, V]
	leaves   []*leaf[K, V]
}

func newIndex[K cmp.Ordered, V any](first *leaf[K, V]) *node[K, V] {
	return &node[K, V]{lows: []K{first.low}, leaves: []*leaf[K, V]{first}}
}

func (n *node[K, V]) firstLeaf() *leaf[K, V] {
	for n.children != nil {
		n = n.children[0]
	}
	return n.leaves[0]
}

// leafFor returns the last leaf whose low key is not above key.
func (n *node[K, V]) leafFor(key K) *leaf[K, V] {
	for n.children != nil {
		n = n.children[n.positionFor(key)]
	}
	return n.leaves[n.positionFor(key)]
}

// leafBelow returns the last leaf whose low key is below key.
func (n *node[K, V]) leafBelow(key K) *leaf[K, V] {
	for n.children != nil {
		n = n.children[n.positionBelow(key)]
	}
	return n.leaves[n.positionBelow(key)]
}

// redirect returns the leaf where a search for key goes on from visited, whose revision is
// current, or nil if visited covers key.
func (n *node[K, V]) redirect(
	visited *leaf[K, V],
	current *revision[K, V],
	key K,
) *leaf[K, V] {
	if current.mergedAway {
		return n.leafBelow(visited.low)
	}
	if current.next != nil && !cmp.Less(key, current.next.low) {
		return current.next
	}
	return nil
}

func (n *node[K, V]) positionFor(key K) int {
	position, found := slices.BinarySearch(n.lows[1:], key)
	if found {
		return position + 1
	}
	return position
}

func (n *node[K, V]) positionBelow(key K) int {
	position, _ := slices.BinarySearch(n.lows[1:], key)
	return position
}

func (m *Map[K, V]) addToIndex(added *leaf[K, V]) {
	m.indexMu.Lock()
	defer m.indexMu.Unlock()

	left, right := m.index.Load().with(added, true)
	if right == nil {
		m.index.Store(left)
		return
	}
	m.index.Store(&node[K, V]{
		lows:     []K{left.lows[0], right.lows[0]},
		children: []*node[K, V]{left, right},
	})
}

func (m *Map[K, V]) removeFromIndex(removed *leaf[K, V]) {
	m.indexMu.Lock()
	defer m.indexMu.Unlock()

	// The first leaf is never removed, so the root is never empty.
	root := m.index.Load().without(removed)
	for len(root.children) == 1 {
		root = root.children[0]
	}
	m.index.Store(root)
}

// with returns a copy of n that has added. If that is too large, it returns two nodes, and
// otherwise the second is nil. isLast says that no node of the same level is right of n.
func (n *node[K, V]) with(added *leaf[K, V], isLast bool) (*node[K, V], *node[K, V]) {
	position := n.positionFor(added.low)
	if n.children == nil {
		grown := &node[K, V]{
			lows:   insertedAt(n.lows, position+1, added.low),
			leaves: insertedAt(n.leaves, position+1, added),
		}
		return grown.split(isLast && position+1 == len(n.leaves))
	}

	isLastChild := isLast && position+1 == len(n.children)
	left, right := n.children[position].with(added, isLastChild)
	copied := n.withChild(position, left)
	if right == nil {
		return copied, nil
	}

	grown := &node[K, V]{
		lows:     insertedAt(copied.lows, position+1, right.lows[0]),
		children: insertedAt(copied.children, position+1, right),
	}
	return grown.split(isLastChild)
}

// split returns n alone if it is not too large. appended says that the last child of n is new
// and the last of its level.
func (n *node[K, V]) split(appended bool) (*node[K, V], *node[K, V]) {
	if len(n.lows) <= maxChildren {
		return n, nil
	}

	middle := len(n.lows) / 2
	if appended {
		// Low keys that arrive in ascending order then leave full nodes behind.
		middle = len(n.lows) - 1
	}
	return n.slice(0, middle), n.slice(middle, len(n.lows))
}

func (n *node[K, V]) slice(begin, end int) *node[K, V] {
	part := &node[K, V]{lows: slices.Clone(n.lows[begin:end])}
	if n.children == nil {
		part.leaves = slices.Clone(n.leaves[begin:end])
		return part
	}
	part.children = slices.Clone(n.children[begin:end])
	return part
}

func (n *node[K, V]) withChild(position int, child *node[K, V]) *node[K, V] {
	copied := &node[K, V]{lows: slices.Clone(n.lows), children: slices.Clone(n.children)}
	copied.lows[position] = child.lows[0]
	copied.children[position] = child
	return copied
}

// without returns a copy of n that does not have removed, or nil if n has nothing else.
func (n *node[K, V]) without(removed *leaf[K, V]) *node[K, V] {
	position := n.positionFor(removed.low)
	if n.children != nil {
		child := n.children[position].without(removed)
		if child != nil {
			return n.withChild(position, child)
		}
	}
	if len(n.lows) == 1 {
		return nil
	}

	lows := removedAt(n.lows, position)
	if n.children == nil {
		return &node[K, V]{lows: lows, leaves: removedAt(n.leaves, position)}
	}
	return &node[K, V]{lows: lows, children: removedAt(n.children, position)}
}
