package snapmap

import (
	"cmp"
	"iter"
	"slices"
	"sync"
	"sync/atomic"
)

const closedMessage = "snapmap: use of closed Snapshot"

// Snapshot is a [Map] as it was at one instant. It is safe for concurrent use.
//
// After [Snapshot.Close], every other method panics, and so does the start of a loop. A method
// or a loop that is running during Close either gives the right result or panics.
//
// Unlike [Map.Get], a read can wait for a short time while a writer hands over old entries.
type Snapshot[K cmp.Ordered, V any] struct {
	state atomic.Pointer[snapshotState[K, V]] // nil after Close
}

// snapshotState is apart from Snapshot so that a closed Snapshot keeps nothing alive.
type snapshotState[K cmp.Ordered, V any] struct {
	owner *Map[K, V]
	time  uint64
	index *node[K, V]

	mu   sync.Mutex
	kept map[*leaf[K, V]]*revision[K, V]
}

// Snapshot returns the map as it is now, at a cost that does not depend on its size. Call
// [Snapshot.Close] when done, because an open snapshot keeps the entries of its time alive.
func (m *Map[K, V]) Snapshot() *Snapshot[K, V] {
	m.once.Do(m.initialize)
	m.snapshotsMu.Lock()
	defer m.snapshotsMu.Unlock()

	// The index is loaded before the clock advances, so that each of its leaves has a stamp of
	// at most now.
	index := m.index.Load()
	now := m.clock.Load()
	state := &snapshotState[K, V]{owner: m, time: now, index: index}

	// The list comes before the clock. A writer that gets a later stamp then finds the snapshot.
	active := *m.snapshots.Load()
	extended := insertedAt(active, len(active), state)
	m.snapshots.Store(&extended)
	m.clock.Store(now + 1)

	snapshot := new(Snapshot[K, V])
	snapshot.state.Store(state)
	return snapshot
}

// Close releases the entries that only s keeps alive. It never waits for a writer of the map,
// and a second Close does nothing.
func (s *Snapshot[K, V]) Close() {
	// This comes first, so that a read that misses a revision finds the snapshot closed.
	state := s.state.Swap(nil)
	if state == nil {
		return
	}

	owner := state.owner
	owner.snapshotsMu.Lock()
	defer owner.snapshotsMu.Unlock()
	active := *owner.snapshots.Load()
	remaining := removedAt(active, slices.Index(active, state))
	owner.snapshots.Store(&remaining)
}

// Get returns the value of key and whether it is present.
func (s *Snapshot[K, V]) Get(key K) (V, bool) {
	return s.revisionFor(s.openState(), key).get(key)
}

// All loops over the entries in ascending order.
func (s *Snapshot[K, V]) All() iter.Seq2[K, V] {
	s.openState()
	return func(yield func(K, V) bool) {
		state := s.openState()
		s.scan(state, s.revisionOf(state, state.index.firstLeaf()), 0, yield)
	}
}

// From is like [Snapshot.All], but starts at the first key that is not below low.
func (s *Snapshot[K, V]) From(low K) iter.Seq2[K, V] {
	s.openState()
	return func(yield func(K, V) bool) {
		state := s.openState()
		start := s.revisionFor(state, low)
		position, _ := slices.BinarySearch(start.keys, low)
		s.scan(state, start, position, yield)
	}
}

// Range is like [Snapshot.From], but ends before the first key that is not below high.
func (s *Snapshot[K, V]) Range(low, high K) iter.Seq2[K, V] {
	from := s.From(low)
	return func(yield func(K, V) bool) {
		for key, value := range from {
			if !cmp.Less(key, high) {
				return
			}
			if !yield(key, value) {
				return
			}
		}
	}
}

// Len returns the number of entries. It visits every leaf, so its time grows with the map.
func (s *Snapshot[K, V]) Len() int {
	state := s.openState()
	current := s.revisionOf(state, state.index.firstLeaf())
	count := len(current.keys)
	for current.next != nil {
		current = s.revisionOf(state, current.next)
		count += len(current.keys)
	}
	return count
}

func (s *Snapshot[K, V]) openState() *snapshotState[K, V] {
	state := s.state.Load()
	if state == nil {
		panic(closedMessage)
	}
	return state
}

func (s *Snapshot[K, V]) scan(
	state *snapshotState[K, V],
	current *revision[K, V],
	position int,
	yield func(K, V) bool,
) {
	for {
		for i := position; i < len(current.keys); i++ {
			if !yield(current.keys[i], current.values[i]) {
				return
			}
		}

		if current.next == nil {
			return
		}
		current = s.revisionOf(state, current.next)
		position = 0
	}
}

// revisionFor returns the revision that covers key at the time of the snapshot.
func (s *Snapshot[K, V]) revisionFor(state *snapshotState[K, V], key K) *revision[K, V] {
	target := state.index.leafFor(key)
	for {
		current := s.revisionOf(state, target)
		other := state.index.redirect(target, current, key)
		if other == nil {
			return current
		}
		target = other
	}
}

// revisionOf returns the revision that target had at the time of the snapshot.
func (s *Snapshot[K, V]) revisionOf(
	state *snapshotState[K, V],
	target *leaf[K, V],
) *revision[K, V] {
	newest := target.newest.Load()
	if state.owner.stamp(newest) <= state.time {
		return newest
	}

	// A writer clears replaced only after it gave the revision to the snapshot.
	replaced := newest.replaced.Load()
	if replaced != nil && replaced.stamp.Load() <= state.time {
		return replaced
	}
	if kept := state.keptFor(target); kept != nil {
		return kept
	}

	s.openState()
	panic("snapmap: bug: an open Snapshot has no revision of its time")
}

func (s *snapshotState[K, V]) keep(target *leaf[K, V], replaced *revision[K, V]) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.kept == nil {
		s.kept = make(map[*leaf[K, V]]*revision[K, V])
	}
	s.kept[target] = replaced
}

func (s *snapshotState[K, V]) keptFor(target *leaf[K, V]) *revision[K, V] {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.kept[target]
}
