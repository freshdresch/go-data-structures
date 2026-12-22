package buzztree

import (
	"strings"
	"unsafe"
)

const (
	maxChildren = 64 // children of an inner node

	// A smaller inner node merges with a neighbor if the result has at most maxMergedChildren.
	minChildren       = maxChildren / 4
	maxMergedChildren = maxChildren * 3 / 4
)

// inner guides searches to the leaves. The separator at index i is greater than every key below
// child i and at most every key below child i+1. Every slot past the last child or separator is
// zero.
type inner struct {
	owner        *owner
	separators   [maxChildren - 1]string
	children     [maxChildren]unsafe.Pointer // *leaf[V] on the lowest level, *inner above it
	childCount   int
	prefixLength int // common prefix of the first and last separators
	heads        [maxChildren - 1]uint64
	counts       [maxChildren]int // entries below each child
}

// newInner returns an inner node with one child.
func newInner(owner *owner, child unsafe.Pointer, count int) *inner {
	result := &inner{owner: owner, childCount: 1}
	result.children[0] = child
	result.counts[0] = count
	return result
}

// copyInner returns a copy of source that shares its children.
func copyInner(source *inner, owner *owner) *inner {
	result := new(inner)
	*result = *source
	result.owner = owner
	return result
}

// mergeInners returns a node with the children of left followed by those of right, with separator
// between them. It only reads the two nodes.
func mergeInners(left *inner, separator string, right *inner, owner *owner) *inner {
	result := &inner{owner: owner, childCount: left.childCount + right.childCount}
	copy(result.children[:], left.children[:left.childCount])
	copy(result.children[left.childCount:], right.children[:right.childCount])
	copy(result.counts[:], left.counts[:left.childCount])
	copy(result.counts[left.childCount:], right.counts[:right.childCount])

	copy(result.separators[:], left.separators[:left.childCount-1])
	result.separators[left.childCount-1] = separator
	copy(result.separators[left.childCount:], right.separators[:right.childCount-1])
	result.resetPrefix()
	return result
}

// childIndex returns the index of the child whose range holds key. That is the number of
// separators that are less than or equal to key.
func (n *inner) childIndex(key string) int {
	separatorCount := n.childCount - 1
	if separatorCount == 0 {
		return 0
	}

	prefix := n.separators[0][:n.prefixLength]
	if !strings.HasPrefix(key, prefix) {
		if key < prefix {
			return 0
		}
		return separatorCount
	}

	low, high := equalRun(n.heads[:separatorCount], head(key[n.prefixLength:]))
	for low < high {
		middle := int(uint(low+high) >> 1)
		if n.separators[middle] <= key {
			low = middle + 1
		} else {
			high = middle
		}
	}
	return low
}

// insertChild adds a child at index, which must be at least 1, with separator to its left. The
// node must have fewer than maxChildren children.
func (n *inner) insertChild(index int, separator string, child unsafe.Pointer, count int) {
	openSlot(n.children[:n.childCount], index)[index] = child
	openSlot(n.counts[:n.childCount], index)[index] = count

	separatorCount := n.childCount - 1
	position := index - 1
	openSlot(n.separators[:separatorCount], position)[position] = separator
	openSlot(n.heads[:separatorCount], position)
	n.childCount++

	isEdge := position == 0 || position == separatorCount
	if isEdge && n.updatePrefix() {
		return
	}
	n.heads[position] = head(separator[n.prefixLength:])
}

// removeChild removes the child at index and the separator to its left, or to its right if the
// index is 0.
func (n *inner) removeChild(index int) {
	closeSlot(n.children[:n.childCount], index)
	closeSlot(n.counts[:n.childCount], index)

	separatorCount := n.childCount - 1
	n.childCount--
	if separatorCount == 0 {
		return
	}

	position := max(index-1, 0)
	closeSlot(n.separators[:separatorCount], position)
	closeSlot(n.heads[:separatorCount], position)
	isEdge := position == 0 || position == separatorCount-1
	if isEdge {
		n.updatePrefix()
	}
}

// splitMiddle moves the upper half of the children of a full node to a new node. It returns the
// separator between the two halves, which stays in neither of them.
func (n *inner) splitMiddle() (separator string, right *inner) {
	const half = maxChildren / 2
	separator = n.separators[half-1]

	right = &inner{owner: n.owner, childCount: maxChildren - half}
	copy(right.children[:], n.children[half:])
	copy(right.counts[:], n.counts[half:])
	copy(right.separators[:], n.separators[half:])
	right.resetPrefix()

	clear(n.children[half:])
	clear(n.counts[half:])
	clear(n.separators[half-1:])
	clear(n.heads[half-1:])
	n.childCount = half
	n.resetPrefix()
	return separator, right
}

// total returns the number of entries below the node.
func (n *inner) total() int {
	sum := 0
	for _, count := range n.counts[:n.childCount] {
		sum += count
	}
	return sum
}

// updatePrefix recomputes the prefix after the first or last separator changed. If its length
// changed, updatePrefix recomputes every head and returns true.
func (n *inner) updatePrefix() bool {
	length := n.separatorPrefixLength()
	if length == n.prefixLength {
		return false
	}
	n.setPrefixLength(length)
	return true
}

// resetPrefix recomputes the prefix and every head.
func (n *inner) resetPrefix() {
	n.setPrefixLength(n.separatorPrefixLength())
}

func (n *inner) separatorPrefixLength() int {
	separatorCount := n.childCount - 1
	if separatorCount == 0 {
		return 0
	}
	return commonPrefixLength(n.separators[0], n.separators[separatorCount-1])
}

func (n *inner) setPrefixLength(length int) {
	n.prefixLength = length
	for i, separator := range n.separators[:n.childCount-1] {
		n.heads[i] = head(separator[length:])
	}
}
