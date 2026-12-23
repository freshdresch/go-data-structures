package snapmap

import (
	"cmp"
	"slices"
	"sync"
	"sync/atomic"
)

const (
	maxEntries = 32
	// minEntries is the size below which a leaf looks for a neighbor to merge with.
	minEntries = 8
	// maxMergedEntries leaves room, so that a merged leaf does not split again soon.
	maxMergedEntries = 24
)

// leaf covers the keys from low up to the low key of the next leaf. The first leaf also covers
// everything below, and its low key means nothing.
type leaf[K cmp.Ordered, V any] struct {
	low    K
	mu     sync.Mutex // held to replace newest
	newest atomic.Pointer[revision[K, V]]
}

// revision is one state of a leaf. Only stamp and replaced change after it is published.
type revision[K cmp.Ordered, V any] struct {
	keys   []K
	values []V
	next   *leaf[K, V]
	// forward is the leaf that took over the entries, if this one was merged away.
	forward *leaf[K, V]

	// stamp is the time from which the revision counts, or 0 if no one has needed it yet.
	// The revisions that a split or a merge publishes share one, so they count together.
	stamp *atomic.Uint64
	// replaced is the previous revision, until the snapshots that need it have it.
	replaced atomic.Pointer[revision[K, V]]
}

// redirect returns the leaf to go to for key, or nil if this one covers it.
func (r *revision[K, V]) redirect(key K) *leaf[K, V] {
	if r.forward != nil {
		return r.forward
	}
	if r.next != nil && !cmp.Less(key, r.next.low) {
		return r.next
	}
	return nil
}

func (r *revision[K, V]) get(key K) (V, bool) {
	position, present := slices.BinarySearch(r.keys, key)
	if !present {
		var zero V
		return zero, false
	}
	return r.values[position], true
}

func (r *revision[K, V]) withValue(position int, value V) *revision[K, V] {
	values := slices.Clone(r.values)
	values[position] = value
	return &revision[K, V]{
		keys:   r.keys,
		values: values,
		next:   r.next,
		stamp:  new(atomic.Uint64),
	}
}

func (r *revision[K, V]) with(position int, key K, value V) *revision[K, V] {
	return &revision[K, V]{
		keys:   insertedAt(r.keys, position, key),
		values: insertedAt(r.values, position, value),
		next:   r.next,
		stamp:  new(atomic.Uint64),
	}
}

func (r *revision[K, V]) without(position int) *revision[K, V] {
	return &revision[K, V]{
		keys:   removedAt(r.keys, position),
		values: removedAt(r.values, position),
		next:   r.next,
		stamp:  new(atomic.Uint64),
	}
}

// stamp returns the stamp of published, which it sets first if no one has.
func (m *Map[K, V]) stamp(published *revision[K, V]) uint64 {
	if stamp := published.stamp.Load(); stamp != 0 {
		return stamp
	}

	published.stamp.CompareAndSwap(0, m.clock.Load())
	return published.stamp.Load()
}

// publish makes replacement the newest revision of target, which must be locked. The caller
// must then stamp it and call handOver.
func (m *Map[K, V]) publish(target *leaf[K, V], replacement *revision[K, V]) {
	replacement.replaced.Store(target.newest.Load())
	target.newest.Store(replacement)
}

// handOver gives the revision that the newest one of target replaced to every snapshot that
// needs it. target must be locked, and its newest revision stamped.
func (m *Map[K, V]) handOver(target *leaf[K, V]) {
	newest := target.newest.Load()
	replaced := newest.replaced.Load()
	begin, end := replaced.stamp.Load(), newest.stamp.Load()

	for _, state := range *m.snapshots.Load() {
		if begin <= state.time && state.time < end {
			state.keep(target, replaced)
		}
	}

	// Snapshots look here before they look at what they keep, so this comes last.
	newest.replaced.Store(nil)
}

func (m *Map[K, V]) replace(target *leaf[K, V], replacement *revision[K, V]) {
	m.publish(target, replacement)
	m.stamp(replacement)
	m.handOver(target)
}

// insert adds a new key at position in target, which must be locked.
func (m *Map[K, V]) insert(target *leaf[K, V], position int, key K, value V) {
	current := target.newest.Load()
	grown := current.with(position, key, value)
	if len(grown.keys) <= maxEntries {
		m.replace(target, grown)
		return
	}

	middle := len(grown.keys) / 2
	isLargestKey := current.next == nil && position == len(current.keys)
	if isLargestKey {
		// Inserts in ascending order then leave full leaves behind.
		middle = position
	}
	m.split(target, grown, middle)
}

// split replaces the entries of left, which must be locked, with those of grown before middle.
// The others go to a new leaf.
func (m *Map[K, V]) split(left *leaf[K, V], grown *revision[K, V], middle int) {
	right := &leaf[K, V]{low: grown.keys[middle]}
	right.newest.Store(&revision[K, V]{
		keys:   slices.Clone(grown.keys[middle:]),
		values: slices.Clone(grown.values[middle:]),
		next:   grown.next,
		stamp:  grown.stamp,
	})
	lower := &revision[K, V]{
		keys:   slices.Clone(grown.keys[:middle]),
		values: slices.Clone(grown.values[:middle]),
		next:   right,
		stamp:  grown.stamp,
	}

	right.mu.Lock()
	defer right.mu.Unlock()
	m.publish(left, lower)
	m.stamp(lower)

	// A snapshot relies on every leaf in the index having a stamped revision.
	m.addToIndex(right)
	m.handOver(left)
}

// mergeWithNeighbor merges small with its left or its right neighbor, if one of them fits.
// Another writer can make it give up, and small then stays as it is.
func (m *Map[K, V]) mergeWithNeighbor(small *leaf[K, V]) {
	left := m.leftNeighbor(small)
	if left != nil && canMerge(left.newest.Load(), small.newest.Load()) {
		m.merge(left, small)
		return
	}

	right := small.newest.Load().next
	if right != nil && canMerge(small.newest.Load(), right.newest.Load()) {
		m.merge(small, right)
	}
}

// leftNeighbor returns nil if target is the first leaf or was merged away.
func (m *Map[K, V]) leftNeighbor(target *leaf[K, V]) *leaf[K, V] {
	root := m.index.Load()
	if target == root.firstLeaf() {
		return nil
	}

	candidate := root.leafBelow(target.low)
	for {
		current := candidate.newest.Load()
		if current.forward != nil {
			candidate = current.forward
			continue
		}
		if current.next == target {
			return candidate
		}
		if current.next == nil || !cmp.Less(current.next.low, target.low) {
			return nil
		}
		candidate = current.next
	}
}

func canMerge[K cmp.Ordered, V any](left, right *revision[K, V]) bool {
	// Otherwise, adding and removing a largest key could split and merge each time.
	isEmptyLast := len(right.keys) == 0 && right.next == nil
	if isEmptyLast {
		return false
	}
	if len(left.keys) == 0 || len(right.keys) == 0 {
		return true
	}
	return len(left.keys)+len(right.keys) <= maxMergedEntries
}

// merge moves the entries of right to left, unless another writer changed them too much.
func (m *Map[K, V]) merge(left, right *leaf[K, V]) {
	left.mu.Lock()
	defer left.mu.Unlock()
	right.mu.Lock()
	defer right.mu.Unlock()

	// A leaf that was merged away has no next leaf, and no next pointer leads to it.
	lower, upper := left.newest.Load(), right.newest.Load()
	if lower.next != right || !canMerge(lower, upper) {
		return
	}

	merged := &revision[K, V]{
		keys:   slices.Concat(lower.keys, upper.keys),
		values: slices.Concat(lower.values, upper.values),
		next:   upper.next,
		stamp:  new(atomic.Uint64),
	}
	forwarding := &revision[K, V]{forward: left, stamp: merged.stamp}

	// Until right forwards, both leaves have its entries, so a read is correct in either.
	m.publish(left, merged)
	m.stamp(merged)
	m.publish(right, forwarding)

	m.removeFromIndex(right)
	m.handOver(left)
	m.handOver(right)
}

func insertedAt[T any](items []T, position int, item T) []T {
	grown := make([]T, len(items)+1)
	copy(grown, items[:position])
	grown[position] = item
	copy(grown[position+1:], items[position:])
	return grown
}

func removedAt[T any](items []T, position int) []T {
	return slices.Concat(items[:position], items[position+1:])
}
