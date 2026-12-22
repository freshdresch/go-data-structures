// Package buzztree provides an ordered map for string keys, built on a B+ tree.
//
// A [Map] finds a key in logarithmic time and keeps its keys in byte order, the order of < on Go
// strings. It is built for keys that share long prefixes, such as "tenant-0001/orders/42".
//
// # Large values
//
// The map stores values directly in its nodes. Inserts move them, and the first write to a node
// after [Map.Clone] copies all values in that node. If your values are large, store pointers to
// them.
//
// # Memory kept alive by returned keys
//
// The map returns keys without copying them. A returned key stays valid after any later change to
// the map, but it can keep the key storage of a whole node alive, up to 20 KiB. A key of more than
// 256 bytes keeps only itself alive. If you keep a few keys for a long time, copy them with
// [strings.Clone].
package buzztree

import (
	"fmt"
	"unsafe"
)

// Map is an ordered map with string keys. The zero value is an empty map that is ready to use.
// A Map must not be copied after first use. Use Clone instead.
//
// The rules for concurrent use are those of a Go map. Concurrent reads are safe, and a write needs
// exclusive access. Clone counts as a write.
//
// Every method panics if it is called on a nil *Map.
type Map[K ~string, V any] struct {
	_       noCopy
	root    unsafe.Pointer // *leaf[V] when height is 0, *inner otherwise, nil when empty
	height  int            // inner nodes on the path from the root to a leaf
	length  int
	owner   *owner
	changes uint64 // goes up when an iterator must search again from its last key
}

// noCopy makes go vet report code that copies a Map. A copy would share its owner with the
// original, and both would write to the same nodes.
type noCopy struct{}

// Lock does nothing. The copylocks check of go vet looks for it.
func (*noCopy) Lock() {}

// Unlock does nothing. The copylocks check of go vet looks for it.
func (*noCopy) Unlock() {}

// Set stores value under key. If the key was present, Set returns the value it replaced and true.
// Set copies a new key. A key that is already present keeps its old copy.
func (m *Map[K, V]) Set(key K, value V) (previous V, replaced bool) {
	if m.root == nil {
		first := newSmallLeaf[V](m.owner, smallLeafCapacity)
		first.insertAt(0, string(key), value)
		m.root = unsafe.Pointer(first)
		m.length = 1
		m.changes++
		return previous, false
	}

	var steps [pathCapacity]step
	path, node := m.descend(steps[:0], string(key))
	target := (*leaf[V])(node)
	index, found := target.find(string(key))
	m.ownPath(path)
	if found {
		target = m.ownLeaf(path, target)
		previous = target.values[index]
		target.values[index] = value
		return previous, true
	}

	if len(target.heads) < maxEntries {
		target = m.ownLeaf(path, target)
		target.insertAt(index, string(key), value)
		addToCounts(path, 1)
	} else {
		m.splitAndInsert(path, target, index, string(key), value)
	}
	m.length++
	m.changes++
	return previous, false
}

// Get returns the value stored under key, or the zero value if the key is absent.
func (m *Map[K, V]) Get(key K) V {
	value, _ := m.Lookup(key)
	return value
}

// Lookup returns the value stored under key and reports whether the key is present.
func (m *Map[K, V]) Lookup(key K) (V, bool) {
	var zero V
	target := m.findLeaf(string(key))
	if target == nil {
		return zero, false
	}
	index, found := target.find(string(key))
	if !found {
		return zero, false
	}
	return target.values[index], true
}

// Contains reports whether key is present.
func (m *Map[K, V]) Contains(key K) bool {
	target := m.findLeaf(string(key))
	if target == nil {
		return false
	}
	_, found := target.find(string(key))
	return found
}

// Delete removes key. If the key was present, Delete returns the value it removed and true.
// Otherwise, it changes nothing.
func (m *Map[K, V]) Delete(key K) (previous V, deleted bool) {
	if m.root == nil {
		return previous, false
	}

	var steps [pathCapacity]step
	path, node := m.descend(steps[:0], string(key))
	target := (*leaf[V])(node)
	index, found := target.find(string(key))
	if !found {
		return previous, false
	}

	m.ownPath(path)
	target = m.ownLeaf(path, target)
	previous = target.removeAt(index)
	addToCounts(path, -1)
	m.length--
	m.repairAfterDelete(path, len(target.heads))
	m.changes++
	return previous, true
}

// Len returns the number of entries.
func (m *Map[K, V]) Len() int {
	return m.length
}

// Clear removes every entry.
func (m *Map[K, V]) Clear() {
	m.root = nil
	m.height = 0
	m.length = 0
	m.changes++
}

// Clone returns a map with the same entries. It takes constant time, because the two maps share
// their nodes. The first write to a shared node copies that node and the path above it.
//
// Clone counts as a write to m. After it returns, the two maps are independent, so different
// goroutines can use them at the same time, including to write. Values are copied by assignment.
func (m *Map[K, V]) Clone() *Map[K, V] {
	// A new owner for each map leaves the shared nodes without one, so neither writes to them.
	m.owner = new(owner)
	return &Map[K, V]{
		root:   m.root,
		height: m.height,
		length: m.length,
		owner:  new(owner),
	}
}

// Min returns the entry with the smallest key. It reports false if the map is empty.
//
// The key can keep up to 20 KiB of key storage alive. To keep a key for a long time, copy it with
// strings.Clone.
func (m *Map[K, V]) Min() (K, V, bool) {
	if m.root == nil {
		var key K
		var value V
		return key, value, false
	}

	node := m.root
	for range m.height {
		node = (*inner)(node).children[0]
	}
	first := (*leaf[V])(node)
	return K(first.key(0)), first.values[0], true
}

// Max returns the entry with the largest key. It reports false if the map is empty.
//
// The key can keep up to 20 KiB of key storage alive. To keep a key for a long time, copy it with
// strings.Clone.
func (m *Map[K, V]) Max() (K, V, bool) {
	if m.root == nil {
		var key K
		var value V
		return key, value, false
	}

	node := m.root
	for range m.height {
		parent := (*inner)(node)
		node = parent.children[parent.childCount-1]
	}
	last := (*leaf[V])(node)
	index := len(last.heads) - 1
	return K(last.key(index)), last.values[index], true
}

// Nth returns the entry at position i in key order, counted from 0. It panics if i is negative or
// not less than Len.
//
// The key can keep up to 20 KiB of key storage alive. To keep a key for a long time, copy it with
// strings.Clone.
func (m *Map[K, V]) Nth(i int) (K, V) {
	if i < 0 || i >= m.length {
		panic(outOfRange(i, m.length))
	}
	return m.entryAt(i)
}

// outOfRange returns the panic message for an index that Nth does not accept.
func outOfRange(index, length int) string {
	return fmt.Sprintf("buzztree: index %d is out of range for length %d", index, length)
}

// entryAt returns the entry at position, which must be in range.
func (m *Map[K, V]) entryAt(position int) (K, V) {
	node := m.root
	for range m.height {
		parent := (*inner)(node)
		index := 0
		for position >= parent.counts[index] {
			position -= parent.counts[index]
			index++
		}
		node = parent.children[index]
	}
	target := (*leaf[V])(node)
	return K(target.key(position)), target.values[position]
}

// Index returns the position of key in key order, counted from 0, or -1 if the key is absent.
func (m *Map[K, V]) Index(key K) int {
	position, found := m.position(string(key))
	if !found {
		return -1
	}
	return position
}

// position returns the number of keys that are less than key and reports whether key is present.
func (m *Map[K, V]) position(key string) (position int, found bool) {
	if m.root == nil {
		return 0, false
	}

	node := m.root
	for range m.height {
		parent := (*inner)(node)
		index := parent.childIndex(key)
		for _, count := range parent.counts[:index] {
			position += count
		}
		node = parent.children[index]
	}

	index, found := (*leaf[V])(node).find(key)
	return position + index, found
}

// countBelow returns the number of keys that are less than key, or at most key if orEqual is set.
func (m *Map[K, V]) countBelow(key string, orEqual bool) int {
	count, found := m.position(key)
	if found && orEqual {
		count++
	}
	return count
}
