package buzztree

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

// This file predicts from the rules in the design what an insert or a delete does to the nodes on
// its path. From the implementation, it uses the node types, their limits, leafSize, innerSize, and
// leaf.key, but none of the code that searches or changes a tree.

type eventKind int

const (
	noEvent eventKind = iota
	leafMiddleSplit
	leafAppendSplit
	leafRunSplit    // at an insertion point between two entries
	leafRunEndSplit // at an insertion point after the last entry
	leafMerge
	leafRemoval
	innerMiddleSplit
	innerAppendSplit
	innerMerge
	innerRemoval
	rootRemoval // an inner root whose only child replaces it
	eventKindCount
)

func (k eventKind) String() string {
	return [...]string{
		"none",
		"middle split of a leaf",
		"append split of a leaf",
		"run split inside a leaf",
		"run split at the end of a leaf",
		"merge of leaves",
		"removal of a leaf",
		"middle split of an inner node",
		"append split of an inner node",
		"merge of inner nodes",
		"removal of an inner node",
		"removal of a root",
	}[k]
}

// event is one structural change. For a merge, owned describes the node that shrank.
type event struct {
	kind  eventKind
	owned bool
}

// pathNode describes a node on the path to a key. A neighbor that does not exist has size 0.
type pathNode struct {
	size      int
	slot      int // index in the parent, 0 for the root
	leftSize  int
	rightSize int
	owned     bool
}

// snapshot describes the path to a key, with the root first.
type snapshot struct {
	nodes []pathNode
	entry int      // index in the leaf where the key is or belongs
	keys  []string // of the leaf

	// followsLastInsert is set if the key belongs right after the last one inserted into the leaf.
	// The tree does not tell, so the owner of the model sets it.
	followsLastInsert bool
}

func takeSnapshot[K ~string, V any](tree *Map[K, V], key K) snapshot {
	var result snapshot
	if tree.root == nil {
		return result
	}

	current := pathNode{}
	node := tree.root
	for level := tree.height; level > 0; level-- {
		parent := (*inner)(node)
		current.size = parent.childCount
		current.owned = parent.owner == tree.owner
		result.nodes = append(result.nodes, current)

		slot := 0
		for slot < parent.childCount-1 && parent.separators[slot] <= string(key) {
			slot++
		}
		sizeOf := innerSize
		if level == 1 {
			sizeOf = leafSize[V]
		}
		current = pathNode{slot: slot}
		if slot > 0 {
			current.leftSize = sizeOf(parent.children[slot-1])
		}
		if slot < parent.childCount-1 {
			current.rightSize = sizeOf(parent.children[slot+1])
		}
		node = parent.children[slot]
	}

	bottom := (*leaf[V])(node)
	current.size = len(bottom.heads)
	current.owned = bottom.owner == tree.owner
	result.nodes = append(result.nodes, current)
	for i := range current.size {
		result.keys = append(result.keys, bottom.key(i))
	}
	for result.entry < current.size && result.keys[result.entry] < string(key) {
		result.entry++
	}
	return result
}

// isAppendSplit reports whether an insert of the key starts a new last leaf.
func (s snapshot) isAppendSplit() bool {
	return len(s.nodes) > 0 && s.entry == maxEntries && s.isLastOnLevel(len(s.nodes)-1)
}

// isOwned reports whether the map owns every node on the path.
func (s snapshot) isOwned() bool {
	return !slices.ContainsFunc(s.nodes, func(node pathNode) bool {
		return !node.owned
	})
}

// isLastOnLevel reports whether the path node at depth is the last node on its level.
func (s snapshot) isLastOnLevel(depth int) bool {
	for _, node := range s.nodes[1 : depth+1] {
		if node.rightSize > 0 {
			return false
		}
	}
	return true
}

// unknownSize is the size of a neighbor that was not a neighbor before the operation.
const unknownSize = -1

// position is what a path node must look like after an operation. The size of a neighbor counts
// only if the slot leaves room for that neighbor.
type position struct {
	size      int
	slot      int
	leftSize  int
	rightSize int

	// mayBeShared is set for a neighbor that takes the place of a removed node. The operation does
	// not change it, so the map does not have to own it.
	mayBeShared bool
}

type prediction struct {
	events []event // from the leaf up
	height int

	// path is the path to the key after the operation, with the root first. It ends early where a
	// removed node leaves the key to a neighbor whose children the snapshot does not describe.
	path    []position
	isEmpty bool
}

func (p *prediction) add(kind eventKind, owned bool) {
	p.events = append(p.events, event{kind: kind, owned: owned})
}

// highestEvent returns the kind of the event closest to the root.
func (p *prediction) highestEvent() eventKind {
	if len(p.events) == 0 {
		return noEvent
	}
	return p.events[len(p.events)-1].kind
}

func (p *prediction) has(kind eventKind) bool {
	return slices.ContainsFunc(p.events, func(candidate event) bool {
		return candidate.kind == kind
	})
}

func newPrediction(before snapshot) prediction {
	result := prediction{height: len(before.nodes) - 1}
	for _, node := range before.nodes {
		result.path = append(result.path, position{
			size:      node.size,
			slot:      node.slot,
			leftSize:  node.leftSize,
			rightSize: node.rightSize,
		})
	}
	return result
}

// addSibling records that a split put a node next to the one at depth. The path continues in the
// right one of the two if goesRight is set.
func (p *prediction) addSibling(depth, size int, goesRight bool) {
	if goesRight {
		p.path[depth].slot++
		p.path[depth].leftSize = size
		return
	}
	p.path[depth].rightSize = size
}

func predictInsert(before snapshot, key string) prediction {
	if len(before.nodes) == 0 {
		return prediction{path: []position{{size: 1}}}
	}

	result := newPrediction(before)
	leafDepth := len(before.nodes) - 1
	bottom := before.nodes[leafDepth]
	if bottom.size < maxEntries {
		result.path[leafDepth].size++
		return result
	}

	// goesRight tells whether the path to the key continues in the right one of the two nodes that
	// replace a full one. The size of the other one is siblingSize.
	var goesRight bool
	var siblingSize int
	switch {
	case before.isAppendSplit():
		result.add(leafAppendSplit, bottom.owned)
		result.path[leafDepth].size = 1
		siblingSize = maxEntries
		goesRight = true
	case before.followsLastInsert:
		kind := leafRunSplit
		if before.entry == maxEntries {
			kind = leafRunEndSplit
		}
		result.add(kind, bottom.owned)
		result.path[leafDepth].size = maxEntries - before.entry + 1
		siblingSize = before.entry
		goesRight = true
	default:
		result.add(leafMiddleSplit, bottom.owned)
		lastLeft, firstRight := before.keys[maxEntries/2-1], before.keys[maxEntries/2]
		shared := naivePrefixLength(lastLeft, firstRight)
		goesRight = key >= firstRight[:shared+1]
		result.path[leafDepth].size = maxEntries/2 + 1
		siblingSize = maxEntries - maxEntries/2
		if goesRight {
			result.path[leafDepth].size = maxEntries - maxEntries/2 + 1
			siblingSize = maxEntries / 2
		}
	}
	result.addSibling(leafDepth, siblingSize, goesRight)

	for depth := leafDepth - 1; depth >= 0; depth-- {
		node := before.nodes[depth]
		if node.size < maxChildren {
			result.path[depth].size++
			return result
		}

		if before.isLastOnLevel(depth + 1) {
			result.add(innerAppendSplit, node.owned)
			siblingSize = 1
			if goesRight {
				result.path[depth].size = 1
				result.path[depth+1].slot = 0
				siblingSize = maxChildren
			}
		} else {
			result.add(innerMiddleSplit, node.owned)
			goesRight = before.nodes[depth+1].slot >= maxChildren/2
			result.path[depth].size = maxChildren/2 + 1
			siblingSize = maxChildren - maxChildren/2
			if goesRight {
				result.path[depth].size = maxChildren - maxChildren/2 + 1
				result.path[depth+1].slot -= maxChildren / 2
				siblingSize = maxChildren / 2
			}
		}
		result.addSibling(depth, siblingSize, goesRight)
	}

	result.path = slices.Insert(result.path, 0, position{size: 2})
	result.height++
	return result
}

func predictDelete(before snapshot, _ string) prediction {
	result := newPrediction(before)
	leafDepth := len(before.nodes) - 1
	size := before.nodes[leafDepth].size - 1
	result.path[leafDepth].size = size
	known := len(result.path)

	for depth := leafDepth; depth > 0; depth-- {
		node := before.nodes[depth]
		removal, merge, minSize, maxMerged := innerRemoval, innerMerge, minChildren, maxMergedChildren
		if depth == leafDepth {
			removal, merge, minSize, maxMerged = leafRemoval, leafMerge, minEntries, maxMergedEntries
		}

		fitsLeft := node.leftSize > 0 && node.leftSize+size <= maxMerged
		fitsRight := node.rightSize > 0 && node.rightSize+size <= maxMerged
		switch {
		case size == 0:
			result.add(removal, node.owned)
			known = depth + 1
			if node.leftSize > 0 {
				result.path[depth] = position{
					size:        node.leftSize,
					slot:        node.slot - 1,
					leftSize:    unknownSize,
					rightSize:   node.rightSize,
					mayBeShared: true,
				}
			} else if node.rightSize > 0 {
				result.path[depth] = position{
					size:        node.rightSize,
					rightSize:   unknownSize,
					mayBeShared: true,
				}
			} else {
				known = depth
			}
		case size < minSize && fitsLeft:
			result.add(merge, node.owned)
			result.path[depth] = position{
				size:      node.leftSize + size,
				slot:      node.slot - 1,
				leftSize:  unknownSize,
				rightSize: node.rightSize,
			}
			if depth < leafDepth {
				child := &result.path[depth+1]
				if child.slot == 0 {
					child.leftSize = unknownSize
				}
				child.slot += node.leftSize
			}
		case size < minSize && fitsRight:
			result.add(merge, node.owned)
			result.path[depth].size = size + node.rightSize
			result.path[depth].rightSize = unknownSize
			if depth < leafDepth && result.path[depth+1].slot == size-1 {
				result.path[depth+1].rightSize = unknownSize
			}
		default:
			result.path = result.path[:known]
			return result
		}

		size = before.nodes[depth-1].size - 1
		result.path[depth-1].size = size
	}
	result.path = result.path[:known]

	if size == 0 {
		return prediction{isEmpty: true}
	}
	for result.height > 0 && result.path[0].size == 1 {
		result.add(rootRemoval, before.nodes[0].owned)
		result.path = result.path[1:]
		result.path[0].slot = 0
		result.height--
	}
	return result
}

// matches reports whether the path node at depth is as predicted.
func (p *prediction) matches(depth int, node pathNode) bool {
	want := p.path[depth]
	if want.slot == 0 {
		want.leftSize = 0
	}
	isLastChild := depth == 0 || want.slot == p.path[depth-1].size-1
	if isLastChild {
		want.rightSize = 0
	}

	leftMatches := want.leftSize == unknownSize || node.leftSize == want.leftSize
	rightMatches := want.rightSize == unknownSize || node.rightSize == want.rightSize
	return node.size == want.size &&
		node.slot == want.slot &&
		leftMatches &&
		rightMatches &&
		(node.owned || want.mayBeShared)
}

// checkPrediction compares the path to key in the tree with the prediction.
func checkPrediction[K ~string, V any](
	t *testing.T,
	tree *Map[K, V],
	key K,
	before snapshot,
	expected prediction,
) {
	t.Helper()
	if expected.isEmpty {
		require.Nil(t, tree.root, "the map must be empty")
		return
	}

	after := takeSnapshot(tree, key)
	matches := tree.height == expected.height && len(after.nodes) == expected.height+1
	for depth := range expected.path {
		matches = matches && expected.matches(depth, after.nodes[depth])
	}
	if !matches {
		require.Failf(
			t,
			"unexpected structure",
			"key %q\nbefore: %+v\npredicted: %+v\nafter: %+v",
			key, before.nodes, expected, after.nodes,
		)
	}
}
