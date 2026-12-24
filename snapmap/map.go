// Package snapmap provides an ordered map for many concurrent readers and writers, with
// consistent scans and snapshots whose cost does not depend on the size of the map.
//
// Keys are ordered as by [cmp.Compare], so all NaN keys are one key, and so are -0 and +0.
// The map can keep a key after it is deleted, so clone a string key that is part of a large
// buffer. Values are copied by assignment, and what they point to is shared with snapshots.
//
// A write copies up to 32 keys and values, so store large values as pointers. Each loop over a
// [Map] takes a snapshot, so share one [Snapshot] between many short loops. Every open Snapshot
// slows down writes, [Map.Snapshot], and [Snapshot.Close] a little.
package snapmap

import (
	"cmp"
	"fmt"
	"iter"
	"slices"
	"sync"
	"sync/atomic"
)

// Action says what [Map.Update] does with the entry.
type Action int

const (
	// Keep leaves the entry as it is, present or absent.
	Keep Action = iota
	// Store stores the returned value.
	Store
	// Remove removes the entry.
	Remove
)

// String returns the name of the action, or Action(n) for an unknown action n.
func (a Action) String() string {
	switch a {
	case Keep:
		return "Keep"
	case Store:
		return "Store"
	case Remove:
		return "Remove"
	default:
		return fmt.Sprintf("Action(%d)", int(a))
	}
}

// Map is an ordered map that is safe for concurrent use. The zero value is an empty map.
// A Map must not be copied after first use.
//
// Get, Set, Delete, Update, and Snapshot each take effect at one instant. A [Snapshot] therefore
// has every write that was finished, or seen by a read, before it was taken.
//
// A write that changes an entry checks each open Snapshot, so keep at most some hundreds open.
type Map[K cmp.Ordered, V any] struct {
	once  sync.Once
	clock atomic.Uint64

	index   atomic.Pointer[node[K, V]]
	indexMu sync.Mutex // held to replace index

	snapshots   atomic.Pointer[[]*snapshotState[K, V]]
	snapshotsMu sync.Mutex // held to replace snapshots and to advance clock
}

// Get returns the value of key and whether it is present. It never waits for a writer.
func (m *Map[K, V]) Get(key K) (V, bool) {
	root := m.index.Load()
	if root == nil {
		var zero V
		return zero, false
	}

	target := root.leafFor(key)
	for {
		current := target.newest.Load()
		other := root.redirect(target, current, key)
		if other == nil {
			// Without a stamp, a snapshot taken after this read could miss what it returns.
			m.stamp(current)
			return current.get(key)
		}
		target = other
	}
}

// Set stores value under key. If key is present, the map keeps its existing key.
func (m *Map[K, V]) Set(key K, value V) {
	m.Update(key, func(V, bool) (V, Action) {
		return value, Store
	})
}

// Delete removes key and returns the value it had and whether it was present.
func (m *Map[K, V]) Delete(key K) (V, bool) {
	var removed V
	var found bool
	m.Update(key, func(old V, present bool) (V, Action) {
		removed, found = old, present
		return old, Remove
	})
	return removed, found
}

// Update atomically reads and changes the entry of key. The value that change returns counts
// only with [Store]. Update panics if change returns an unknown [Action].
//
// Update calls change once, while writers of nearby keys wait. change may read the map, loop
// over it, and take or close snapshots, none of which have its change yet. It can deadlock if
// it writes to the map or waits for a goroutine that does. If change panics or ends the
// goroutine, the map does not change.
func (m *Map[K, V]) Update(key K, change func(old V, present bool) (V, Action)) {
	m.once.Do(m.initialize)

	if small := m.updateLeaf(key, change); small != nil {
		m.mergeWithNeighbor(small)
	}
}

// All loops over the entries in ascending order, as they were when the loop started.
//
// With [iter.Pull2], the loop starts at the first call of next, and it keeps the entries of
// that time alive until the sequence ends or stop is called.
func (m *Map[K, V]) All() iter.Seq2[K, V] {
	return func(yield func(K, V) bool) {
		snapshot := m.Snapshot()
		defer snapshot.Close()
		snapshot.All()(yield)
	}
}

// From is like [Map.All], but starts at the first key that is not below low.
func (m *Map[K, V]) From(low K) iter.Seq2[K, V] {
	return func(yield func(K, V) bool) {
		snapshot := m.Snapshot()
		defer snapshot.Close()
		snapshot.From(low)(yield)
	}
}

// Range is like [Map.From], but ends before the first key that is not below high.
func (m *Map[K, V]) Range(low, high K) iter.Seq2[K, V] {
	return func(yield func(K, V) bool) {
		snapshot := m.Snapshot()
		defer snapshot.Close()
		snapshot.Range(low, high)(yield)
	}
}

func (m *Map[K, V]) initialize() {
	first := &revision[K, V]{stamp: new(atomic.Uint64)}
	first.stamp.Store(1)
	firstLeaf := new(leaf[K, V])
	firstLeaf.newest.Store(first)

	m.clock.Store(1)
	m.snapshots.Store(new([]*snapshotState[K, V]))
	// Get reads the map once it finds an index, so the index comes last.
	m.index.Store(newIndex(firstLeaf))
}

// updateLeaf returns the leaf of key if a removal left it small enough to merge.
func (m *Map[K, V]) updateLeaf(
	key K,
	change func(old V, present bool) (V, Action),
) *leaf[K, V] {
	target := m.lockLeaf(key)
	defer target.mu.Unlock()

	current := target.newest.Load()
	position, present := slices.BinarySearch(current.keys, key)
	var old V
	if present {
		old = current.values[position]
	}

	value, action := change(old, present)
	switch action {
	case Keep:
		return nil
	case Store:
		if present {
			m.replace(target, current.withValue(position, value))
			return nil
		}
		m.insert(target, position, key, value)
		return nil
	case Remove:
		if !present {
			return nil
		}
		smaller := current.without(position)
		m.replace(target, smaller)
		if len(smaller.keys) < minEntries {
			return target
		}
		return nil
	default:
		panic(fmt.Sprintf("snapmap: Update got unknown %v", action))
	}
}

// lockLeaf locks and returns the leaf that covers key.
func (m *Map[K, V]) lockLeaf(key K) *leaf[K, V] {
	root := m.index.Load()
	target := root.leafFor(key)
	for {
		target.mu.Lock()
		other := root.redirect(target, target.newest.Load(), key)
		if other == nil {
			return target
		}
		target.mu.Unlock()
		target = other
	}
}
