package orderedmap

import (
	"maps"
	"slices"
	"strings"
	"testing"
	"unsafe"

	"github.com/cilium/statedb/part"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/btree"
	"golang.org/x/exp/collection/sorted"

	"github.com/freshdresch/go-data-structures/buzztree"
)

// orderedMap is what every implementation offers. The other interfaces are for the operations
// that only some have, and an adapter that lacks an operation lacks its methods.
type orderedMap[V any] interface {
	set(key string, value V)
	get(key string) (V, bool)
	remove(key string)
	length() int
	clone() clonedMap[V]
}

type clonedMap[V any] interface {
	set(key string, value V)
	get(key string) (V, bool)
	length() int
	// finish ends the writes to a clone. Only part has work to do in it.
	finish()
}

// The visit function of a scan returns false to stop the scan.
type scanner[V any] interface {
	scan(visit func(string, V) bool)
	// seek visits the entries from the first key that is at least from.
	seek(from string, visit func(string, V) bool)
}

type backwardScanner[V any] interface {
	scanBackward(visit func(string, V) bool)
	// seekBackward visits the entries from the last key that is at most from.
	seekBackward(from string, visit func(string, V) bool)
}

type positioner[V any] interface {
	nth(position int) (string, V)
}

type indexer interface {
	index(key string) int
}

type prefixCounter interface {
	prefixLen(prefix string) int
}

// sortedLoader is for an implementation with an operation of its own for sorted input.
type sortedLoader[V any] interface {
	load(key string, value V)
}

// liveScanner marks an implementation that allows the map to change during a scan.
type liveScanner interface {
	changesDuringScan()
}

type implementation[V any] struct {
	name string
	// cloneCopiesAll is set if a clone copies the whole map.
	cloneCopiesAll bool
	new            func() orderedMap[V]
}

// implementations returns the implementations in the same order for every V.
func implementations[V any]() []implementation[V] {
	return []implementation[V]{
		{name: "buzztree", new: newBuzztreeMap[V]},
		{name: "tidwall", new: newTidwallMap[V]},
		{name: "part", new: newPartMap[V]},
		{name: "sorted", cloneCopiesAll: true, new: newSortedMap[V]},
		{name: "gomap", cloneCopiesAll: true, new: newGoMap[V]},
	}
}

type buzztreeMap[V any] struct {
	tree *buzztree.Map[string, V]
}

func newBuzztreeMap[V any]() orderedMap[V] {
	return buzztreeMap[V]{tree: new(buzztree.Map[string, V])}
}

func (m buzztreeMap[V]) set(key string, value V)  { m.tree.Set(key, value) }
func (m buzztreeMap[V]) get(key string) (V, bool) { return m.tree.Lookup(key) }
func (m buzztreeMap[V]) remove(key string)        { m.tree.Delete(key) }
func (m buzztreeMap[V]) length() int              { return m.tree.Len() }
func (m buzztreeMap[V]) finish()                  {}
func (m buzztreeMap[V]) index(key string) int     { return m.tree.Index(key) }
func (m buzztreeMap[V]) changesDuringScan()       {}

func (m buzztreeMap[V]) nth(position int) (string, V) {
	return m.tree.Nth(position)
}

func (m buzztreeMap[V]) clone() clonedMap[V] {
	return buzztreeMap[V]{tree: m.tree.Clone()}
}

func (m buzztreeMap[V]) prefixLen(prefix string) int {
	return m.tree.Prefix(prefix).Len()
}

func (m buzztreeMap[V]) scan(visit func(string, V) bool) {
	m.tree.All()(visit)
}

func (m buzztreeMap[V]) seek(from string, visit func(string, V) bool) {
	m.tree.From(from).All()(visit)
}

func (m buzztreeMap[V]) scanBackward(visit func(string, V) bool) {
	m.tree.Backward()(visit)
}

func (m buzztreeMap[V]) seekBackward(from string, visit func(string, V) bool) {
	m.tree.To(from).Backward()(visit)
}

// tidwallMap has no index and prefixLen methods, and tidwall/btree does not allow changes during
// a scan.
type tidwallMap[V any] struct {
	tree *btree.Map[string, V]
}

func newTidwallMap[V any]() orderedMap[V] {
	return tidwallMap[V]{tree: new(btree.Map[string, V])}
}

func (m tidwallMap[V]) set(key string, value V)  { m.tree.Set(key, value) }
func (m tidwallMap[V]) get(key string) (V, bool) { return m.tree.Get(key) }
func (m tidwallMap[V]) remove(key string)        { m.tree.Delete(key) }
func (m tidwallMap[V]) length() int              { return m.tree.Len() }
func (m tidwallMap[V]) finish()                  {}
func (m tidwallMap[V]) load(key string, value V) { m.tree.Load(key, value) }

func (m tidwallMap[V]) clone() clonedMap[V] {
	return tidwallMap[V]{tree: m.tree.Copy()}
}

func (m tidwallMap[V]) nth(position int) (string, V) {
	key, value, _ := m.tree.GetAt(position)
	return key, value
}

func (m tidwallMap[V]) scan(visit func(string, V) bool) {
	m.tree.Scan(visit)
}

func (m tidwallMap[V]) seek(from string, visit func(string, V) bool) {
	m.tree.Ascend(from, visit)
}

func (m tidwallMap[V]) scanBackward(visit func(string, V) bool) {
	m.tree.Reverse(visit)
}

func (m tidwallMap[V]) seekBackward(from string, visit func(string, V) bool) {
	m.tree.Descend(from, visit)
}

// partTxn holds all reads and writes of a map in one transaction. part has no positions, no
// backward iteration, and no changes during a scan.
type partTxn[V any] struct {
	txn *part.Txn[V]
}

type partMap[V any] struct {
	partTxn[V]
	// base is the committed tree that clones start from, or nil before the first clone. It is a
	// pointer to keep the adapter small in the footprint of small maps.
	base *part.Tree[V]
}

func newPartMap[V any]() orderedMap[V] {
	tree := part.New[V](part.RootOnlyWatch)
	return &partMap[V]{partTxn: partTxn[V]{txn: tree.Txn()}}
}

// bytesOf gives part, whose keys are byte slices, the bytes of a string without a copy. part
// does not change its keys.
func bytesOf(key string) []byte {
	return unsafe.Slice(unsafe.StringData(key), len(key))
}

func (m partTxn[V]) set(key string, value V)  { m.txn.Insert(bytesOf(key), value) }
func (m partTxn[V]) get(key string) (V, bool) { return m.txn.Get(bytesOf(key)) }
func (m partTxn[V]) remove(key string)        { m.txn.Delete(bytesOf(key)) }
func (m partTxn[V]) length() int              { return m.txn.Len() }
func (m partTxn[V]) finish()                  { m.txn.Commit() }

// clone commits the map before its first clone. A map that was written to after a clone would
// need another commit, which no benchmark does.
//
// Two clones made here are not independent. The commit in finish leaves the transaction of a clone
// for reuse, and the next clone takes it over, so the first clone then holds what the second does.
// No benchmark needs two clones at once, because each is done with a clone before it makes the
// next one.
func (m *partMap[V]) clone() clonedMap[V] {
	if m.base == nil {
		m.base = new(m.txn.Commit())
		// Commit leaves the transaction for the next caller of Txn. The map takes it back, so
		// that the clones do not share it.
		m.txn = m.base.Txn()
	}
	return partTxn[V]{txn: m.base.Txn()}
}

// visitBytes adapts visit to the byte keys of part, which no other implementation needs.
func visitBytes[V any](visit func(string, V) bool) func([]byte, V) bool {
	return func(key []byte, value V) bool {
		return visit(unsafe.String(unsafe.SliceData(key), len(key)), value)
	}
}

func (m partTxn[V]) scan(visit func(string, V) bool) {
	m.txn.All(visitBytes(visit))
}

func (m partTxn[V]) seek(from string, visit func(string, V) bool) {
	m.txn.LowerBound(bytesOf(from)).All(visitBytes(visit))
}

type sortedMap[V any] struct {
	tree *sorted.Map[string, V]
}

func newSortedMap[V any]() orderedMap[V] {
	return sortedMap[V]{tree: sorted.NewMap[string, V](strings.Compare)}
}

func (m sortedMap[V]) set(key string, value V)  { m.tree.Set(key, value) }
func (m sortedMap[V]) get(key string) (V, bool) { return m.tree.Lookup(key) }
func (m sortedMap[V]) remove(key string)        { m.tree.Delete(key) }
func (m sortedMap[V]) length() int              { return m.tree.Len() }
func (m sortedMap[V]) finish()                  {}
func (m sortedMap[V]) index(key string) int     { return m.tree.Index(key) }
func (m sortedMap[V]) changesDuringScan()       {}

func (m sortedMap[V]) nth(position int) (string, V) {
	return m.tree.Nth(position)
}

func (m sortedMap[V]) clone() clonedMap[V] {
	return sortedMap[V]{tree: m.tree.Clone()}
}

// prefixLen computes the end of the prefix itself, because sorted.Map has no prefix method.
func (m sortedMap[V]) prefixLen(prefix string) int {
	return m.tree.From(prefix).Below(prefixEnd(prefix)).Len()
}

func (m sortedMap[V]) scan(visit func(string, V) bool) {
	m.tree.All()(visit)
}

func (m sortedMap[V]) seek(from string, visit func(string, V) bool) {
	m.tree.From(from).All()(visit)
}

func (m sortedMap[V]) scanBackward(visit func(string, V) bool) {
	m.tree.Backward()(visit)
}

func (m sortedMap[V]) seekBackward(from string, visit func(string, V) bool) {
	m.tree.To(from).Backward()(visit)
}

// goMap has no scans in key order and no positions.
type goMap[V any] map[string]V

func newGoMap[V any]() orderedMap[V] {
	return goMap[V]{}
}

func (m goMap[V]) set(key string, value V) { m[key] = value }
func (m goMap[V]) remove(key string)       { delete(m, key) }
func (m goMap[V]) length() int             { return len(m) }
func (m goMap[V]) clone() clonedMap[V]     { return maps.Clone(m) }
func (m goMap[V]) finish()                 {}

func (m goMap[V]) get(key string) (V, bool) {
	value, found := m[key]
	return value, found
}

type entry struct {
	key   string
	value int
}

// collect returns the first limit entries that walk visits.
func collect(limit int, walk func(visit func(string, int) bool)) []entry {
	var entries []entry
	walk(func(key string, value int) bool {
		entries = append(entries, entry{key: key, value: value})
		return len(entries) < limit
	})
	return entries
}

func TestAdaptersAgreeWithSortedSlice(t *testing.T) {
	keys := tenantKeys()(1000)
	absent := shortKeys()(10)
	want := make([]entry, len(keys))
	for i, key := range keys {
		want[i] = entry{key: key, value: i}
	}
	slices.SortFunc(want, func(left, right entry) int {
		return strings.Compare(left.key, right.key)
	})
	reversed := slices.Clone(want)
	slices.Reverse(reversed)

	for _, impl := range implementations[int]() {
		t.Run(impl.name, func(t *testing.T) {
			subject := impl.new()
			for i, key := range keys {
				subject.set(key, i)
			}
			require.Equal(t, len(keys), subject.length())

			for i, key := range shuffledCopies(keys) {
				_, found := subject.get(key)
				require.True(t, found, "probe %d", i)
			}
			for _, key := range absent {
				_, found := subject.get(key)
				assert.False(t, found, "key %q", key)
			}
			assertOrderedReads(t, subject, want, reversed)

			cloned := subject.clone()
			cloned.set(absent[0], -1)
			cloned.set(keys[0], -2)
			cloned.finish()
			assert.Equal(t, len(keys)+1, cloned.length())
			assert.Equal(t, len(keys), subject.length())
			value, _ := cloned.get(keys[0])
			assert.Equal(t, -2, value)
			value, _ = subject.get(keys[0])
			assert.Equal(t, 0, value)

			for _, key := range keys[:len(keys)/2] {
				subject.remove(strings.Clone(key))
			}
			require.Equal(t, len(keys)-len(keys)/2, subject.length())
			for i, key := range keys {
				value, found := subject.get(key)
				require.Equal(t, i >= len(keys)/2, found, "key %q", key)
				if found {
					require.Equal(t, i, value, "key %q", key)
				}
			}
		})
	}
}

// assertOrderedReads checks the operations in key order that subject has.
func assertOrderedReads(t *testing.T, subject orderedMap[int], want, reversed []entry) {
	t.Helper()
	const limit = 10
	middle := len(want) / 2

	if ordered, ok := subject.(scanner[int]); ok {
		assert.Equal(t, want, collect(len(want), ordered.scan))
		assert.Equal(t, want[middle:middle+limit], collect(limit, func(visit func(string, int) bool) {
			ordered.seek(strings.Clone(want[middle].key), visit)
		}))
	}
	if ordered, ok := subject.(backwardScanner[int]); ok {
		assert.Equal(t, reversed, collect(len(want), ordered.scanBackward))
		start := len(want) - 1 - middle
		assert.Equal(t, reversed[start:start+limit], collect(limit, func(visit func(string, int) bool) {
			ordered.seekBackward(strings.Clone(want[middle].key), visit)
		}))
	}

	for i, wanted := range want {
		if ordered, ok := subject.(positioner[int]); ok {
			key, value := ordered.nth(i)
			require.Equal(t, wanted, entry{key: key, value: value}, "position %d", i)
		}
		if ordered, ok := subject.(indexer); ok {
			require.Equal(t, i, ordered.index(strings.Clone(wanted.key)), "key %q", wanted.key)
		}
	}
	if ordered, ok := subject.(prefixCounter); ok {
		prefix := want[middle].key[:len("tenant-0000")]
		count := 0
		for _, wanted := range want {
			if strings.HasPrefix(wanted.key, prefix) {
				count++
			}
		}
		assert.Equal(t, count, ordered.prefixLen(prefix), "prefix %q", prefix)
	}
}
