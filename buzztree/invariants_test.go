package buzztree

import (
	"cmp"
	"slices"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/require"
)

// naiveHead and naivePrefixLength compute what head and commonPrefixLength should, one byte at a
// time, so that the checker does not rely on the code it checks.
func naiveHead(suffix string) uint64 {
	var result uint64
	for i := range 8 {
		result <<= 8
		if i < len(suffix) {
			result |= uint64(suffix[i])
		}
	}
	return result
}

func naivePrefixLength(first, last string) int {
	length := 0
	for length < min(len(first), len(last)) && first[length] == last[length] {
		length++
	}
	return length
}

// keyRange is the range of keys that the separators above a node allow. A nil end has no bound.
type keyRange struct {
	low  *string // inclusive
	high *string // exclusive
}

// checker walks a tree in key order.
type checker[K ~string, V comparable] struct {
	t       *testing.T
	tree    *Map[K, V]
	seen    int
	lastKey string
}

func (c *checker[K, V]) failf(format string, args ...any) {
	c.t.Helper()
	require.Failf(c.t, "broken invariant", format, args...)
}

// checkMap verifies every structural rule of the tree.
func checkMap[K ~string, V comparable](t *testing.T, tree *Map[K, V]) {
	t.Helper()
	if tree.root == nil {
		require.Zero(t, tree.height, "height of an empty map")
		require.Zero(t, tree.length, "length of an empty map")
		return
	}

	if tree.height > 0 {
		require.GreaterOrEqual(t, (*inner)(tree.root).childCount, 2, "children of the root")
	}
	walk := &checker[K, V]{t: t, tree: tree}
	count := walk.checkNode(tree.root, tree.height, true, keyRange{})
	require.Equal(t, tree.length, count, "length of the map")
}

// checkNode returns the number of entries below node.
func (c *checker[K, V]) checkNode(
	node unsafe.Pointer,
	height int,
	parentOwned bool,
	allowed keyRange,
) int {
	c.t.Helper()
	if height == 0 {
		return c.checkLeaf((*leaf[V])(node), parentOwned, allowed)
	}
	return c.checkInner((*inner)(node), height, parentOwned, allowed)
}

func (c *checker[K, V]) checkInner(
	node *inner,
	height int,
	parentOwned bool,
	allowed keyRange,
) int {
	c.t.Helper()
	owned := node.owner == c.tree.owner
	if owned && !parentOwned {
		c.failf("an owned inner node is below one that is not owned")
	}
	if node.childCount < 1 || node.childCount > maxChildren {
		c.failf("inner node has %d children", node.childCount)
	}

	separators := node.separators[:node.childCount-1]
	c.checkSeparators(node, separators)
	c.checkUnusedInnerSlots(node)

	total := 0
	for i := range node.childCount {
		below := allowed
		if i > 0 {
			below.low = &separators[i-1]
		}
		if i < len(separators) {
			below.high = &separators[i]
		}
		count := c.checkNode(node.children[i], height-1, owned, below)
		if count != node.counts[i] {
			c.failf("child %d has %d entries, but its count is %d", i, count, node.counts[i])
		}
		total += count
	}
	return total
}

func (c *checker[K, V]) checkSeparators(node *inner, separators []string) {
	c.t.Helper()
	prefixLength := 0
	if len(separators) > 0 {
		prefixLength = naivePrefixLength(separators[0], separators[len(separators)-1])
	}
	if node.prefixLength != prefixLength {
		c.failf("prefix length of inner node is %d, want %d", node.prefixLength, prefixLength)
	}
	for i, separator := range separators {
		if want := naiveHead(separator[prefixLength:]); node.heads[i] != want {
			c.failf("head of separator %q is %x, want %x", separator, node.heads[i], want)
		}
	}
}

func (c *checker[K, V]) checkUnusedInnerSlots(node *inner) {
	c.t.Helper()
	for i := node.childCount; i < maxChildren; i++ {
		if node.children[i] != nil || node.counts[i] != 0 {
			c.failf("unused child slot %d is not zero", i)
		}
	}
	for i := node.childCount - 1; i < maxChildren-1; i++ {
		if node.separators[i] != "" || node.heads[i] != 0 {
			c.failf("unused separator slot %d is not zero", i)
		}
	}
}

func (c *checker[K, V]) checkLeaf(node *leaf[V], parentOwned bool, allowed keyRange) int {
	c.t.Helper()
	size := len(node.heads)
	if node.owner == c.tree.owner && !parentOwned {
		c.failf("an owned leaf is below an inner node that is not owned")
	}
	if size < 1 || size > maxEntries {
		c.failf("leaf has %d entries", size)
	}
	if len(node.refs) != size || len(node.values) != size {
		c.failf("leaf has %d heads, %d refs, %d values", size, len(node.refs), len(node.values))
	}

	c.checkLeafForm(node)
	c.checkUnusedLeafSlots(node)
	c.checkKeyStorage(node)
	c.checkKeys(node, allowed)
	c.seen += size
	return size
}

// checkLeafForm compares addresses and does not convert the leaf to a fixedLeaf, because that
// conversion is not valid for a small leaf.
func (c *checker[K, V]) checkLeafForm(node *leaf[V]) {
	c.t.Helper()
	var layout fixedLeaf[V]
	start := uintptr(unsafe.Pointer(node))
	ownHeads := start + unsafe.Offsetof(layout.headArray)
	ownRefs := start + unsafe.Offsetof(layout.refArray)
	ownValues := start + unsafe.Offsetof(layout.valueArray)
	arrays := []bool{
		uintptr(unsafe.Pointer(unsafe.SliceData(node.heads))) == ownHeads,
		uintptr(unsafe.Pointer(unsafe.SliceData(node.refs))) == ownRefs,
		uintptr(unsafe.Pointer(unsafe.SliceData(node.values))) == ownValues,
	}
	if slices.Contains(arrays, node.small) {
		c.failf("leaf with small=%t has slices in its own arrays: %v", node.small, arrays)
	}

	capacity := cap(node.heads)
	if cap(node.refs) != capacity || cap(node.values) != capacity {
		c.failf("capacities differ: %d, %d, %d", capacity, cap(node.refs), cap(node.values))
	}
	if node.small && c.tree.height > 0 {
		c.failf("a small leaf is not the root")
	}
	if capacity > maxEntries || (!node.small && capacity != maxEntries) {
		c.failf("leaf with small=%t has a capacity of %d", node.small, capacity)
	}
}

func (c *checker[K, V]) checkUnusedLeafSlots(node *leaf[V]) {
	c.t.Helper()
	var zero V
	for i := len(node.heads); i < cap(node.heads); i++ {
		head := node.heads[:cap(node.heads)][i]
		ref := node.refs[:cap(node.refs)][i]
		value := node.values[:cap(node.values)][i]
		if head != 0 || ref != (keyRef{}) || value != zero {
			c.failf("unused entry slot %d is not zero", i)
		}
	}
}

func (c *checker[K, V]) checkKeyStorage(node *leaf[V]) {
	c.t.Helper()
	var inline []keyRef
	liveBytes := 0
	usedPlaces := make(map[uint32]bool)
	for _, ref := range node.refs {
		if ref.length != longKeyMarker {
			inline = append(inline, ref)
			liveBytes += int(ref.length)
			continue
		}
		if usedPlaces[ref.offset] {
			c.failf("two refs share the long key at %d", ref.offset)
		}
		usedPlaces[ref.offset] = true
	}

	for place, key := range node.longKeys {
		if usedPlaces[uint32(place)] != (len(key) > maxInlineKeySize) {
			c.failf("place %d for a long key holds %d bytes", place, len(key))
		}
	}
	if len(node.longKeys) > maxEntries {
		c.failf("leaf has %d places for long keys", len(node.longKeys))
	}

	slices.SortFunc(inline, func(a, b keyRef) int {
		return cmp.Or(cmp.Compare(a.offset, b.offset), cmp.Compare(a.length, b.length))
	})
	end := 0
	for _, ref := range inline {
		if int(ref.offset) < end {
			c.failf("two refs overlap at offset %d", ref.offset)
		}
		end = int(ref.offset) + int(ref.length)
	}
	if end > len(node.buffer) {
		c.failf("a ref ends at %d in a buffer of %d bytes", end, len(node.buffer))
	}

	if node.liveBytes != liveBytes {
		c.failf("live bytes are %d, want %d", node.liveBytes, liveBytes)
	}
	if 2*(len(node.buffer)-liveBytes) > len(node.buffer) {
		c.failf("%d of %d bytes in the buffer are live", liveBytes, len(node.buffer))
	}
	if cap(node.buffer) > maxEntries*maxInlineKeySize*5/4 {
		c.failf("the buffer has a capacity of %d", cap(node.buffer))
	}
}

func (c *checker[K, V]) checkKeys(node *leaf[V], allowed keyRange) {
	c.t.Helper()
	size := len(node.heads)
	prefixLength := naivePrefixLength(node.key(0), node.key(size-1))
	if node.prefixLength != prefixLength {
		c.failf("prefix length of leaf is %d, want %d", node.prefixLength, prefixLength)
	}

	for i := range size {
		key := node.key(i)
		isFirst := c.seen == 0 && i == 0
		if !isFirst && key <= c.lastKey {
			c.failf("key %q follows %q", key, c.lastKey)
		}
		c.lastKey = key

		if allowed.low != nil && key < *allowed.low {
			c.failf("key %q is less than the separator %q to its left", key, *allowed.low)
		}
		if allowed.high != nil && key >= *allowed.high {
			c.failf("key %q is not less than the separator %q to its right", key, *allowed.high)
		}
		if want := naiveHead(key[prefixLength:]); node.heads[i] != want {
			c.failf("head of key %q is %x, want %x", key, node.heads[i], want)
		}
	}
}

// eachLeaf calls visit for every leaf below node, in key order.
func eachLeaf[V any](node unsafe.Pointer, height int, visit func(*leaf[V])) {
	if node == nil {
		return
	}
	if height == 0 {
		visit((*leaf[V])(node))
		return
	}
	parent := (*inner)(node)
	for _, child := range parent.children[:parent.childCount] {
		eachLeaf(child, height-1, visit)
	}
}

// checkBuffers verifies that across all the maps, at most one leaf can append to any one buffer.
func checkBuffers[K ~string, V any](t *testing.T, trees ...*Map[K, V]) {
	t.Helper()
	appenders := make(map[*byte]*leaf[V])
	for _, tree := range trees {
		eachLeaf(tree.root, tree.height, func(node *leaf[V]) {
			if cap(node.buffer) == len(node.buffer) {
				return
			}
			start := unsafe.SliceData(node.buffer)
			other, found := appenders[start]
			if found && other != node {
				require.Fail(t, "two leaves can append to one buffer")
			}
			appenders[start] = node
		})
	}
}
