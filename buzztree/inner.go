package buzztree

import (
	"strings"
	"unsafe"
)

const (
	maxChildren = 32 // children of an inner node

	// A smaller inner node merges with a neighbor if the result has at most maxMergedChildren.
	minChildren       = maxChildren / 4
	maxMergedChildren = maxChildren * 3 / 4
)

// inner keeps separator i greater than every key below child i and at most every key below child
// i+1. Every slot past the last child or separator is zero.
type inner struct {
	owner        *owner
	separators   [maxChildren - 1]string
	children     [maxChildren]unsafe.Pointer // *leaf[V] on the lowest level, *inner above it
	childCount   int
	prefixLength int // common prefix of the first and last separators
	heads        [maxChildren - 1]uint64
	counts       [maxChildren]int // entries below each child
}

func newInner(owner *owner, child unsafe.Pointer, count int) *inner {
	result := &inner{owner: owner, childCount: 1}
	result.children[0] = child
	result.counts[0] = count
	return result
}

func copyInner(source *inner, owner *owner) *inner {
	result := new(inner)
	*result = *source
	result.owner = owner
	return result
}

// mergeInners only reads left and right, which other maps can share.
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

// childIndex returns the number of separators that are less than or equal to key.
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

// insertChild puts separator to the left of child. It requires index >= 1 and room for a child.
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

// removeChild also removes the separator to the child's left, or to its right if index is 0.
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

// splitMiddle requires a full node. The separator it returns stays in neither half.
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

func (n *inner) total() int {
	sum := 0
	for _, count := range n.counts[:n.childCount] {
		sum += count
	}
	return sum
}

// updatePrefix recomputes every head, and returns true, only if the prefix length changed.
func (n *inner) updatePrefix() bool {
	length := n.separatorPrefixLength()
	if length == n.prefixLength {
		return false
	}
	n.setPrefixLength(length)
	return true
}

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
