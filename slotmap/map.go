package slotmap

import (
	"iter"
	"math/bits"
)

const (
	pageSize = 64

	// maxSlots is a whole number of pages, and keeps a position plus 1 within 32 bits.
	maxSlots = 1<<32 - pageSize
)

// Key identifies an entry of a [Map] with values of type V. The zero Key identifies none. Keys can
// be compared with == and used as keys of a Go map. encoding/json writes a Key as {} without an
// error, so do not store keys as JSON.
type Key[V any] struct {
	_          [0]*V // keeps a Key[A] from being converted to a Key[B]
	position   uint32
	generation uint32
}

type slot[V any] struct {
	value      V
	generation uint32 // goes up with each insert and delete, so it is odd while there is an entry
	nextFree   uint32 // the next free slot's position plus 1, or 0 at the end
}

type page[V any] struct {
	slots *[pageSize]slot[V] // never moves, so pointers to values stay valid
	live  uint64             // has a bit for each slot that holds an entry
}

// noCopy makes go vet report a copy of a struct that has it as a field.
type noCopy struct{}

func (*noCopy) Lock()   {}
func (*noCopy) Unlock() {}

// Map holds values and finds them by [Key]. The zero value is an empty map. Do not copy it after
// first use.
//
// Several goroutines can call Get, Pointer, Len, and All at once. Insert, Delete, and Clear need
// exclusive access to the Map, also against a loop over All until it ends. The package comment
// has the rules for pointers to values.
type Map[V any] struct {
	_ noCopy

	pages       []page[V]
	firstUnused uint32 // slots from this position on were never used
	firstFree   uint32 // position plus 1 of the slot that was freed last, or 0 if there is none
	length      int
}

func holdsEntry(generation uint32) bool {
	return generation%2 == 1
}

func liveBit(position uint32) uint64 {
	return 1 << (position % pageSize)
}

func (m *Map[V]) slotAt(position uint32) *slot[V] {
	return &m.pages[position/pageSize].slots[position%pageSize]
}

// find returns the slot that holds the entry of key, or nil if there is none.
func (m *Map[V]) find(key Key[V]) *slot[V] {
	// The zero Key has the generation of slots that are retired or were never used.
	if !holdsEntry(key.generation) {
		return nil
	}
	pageIndex := int(key.position / pageSize)
	if pageIndex >= len(m.pages) {
		return nil
	}

	// With slotAt, Get and Pointer would be too large for the compiler to inline.
	entrySlot := &m.pages[pageIndex].slots[key.position%pageSize]
	if entrySlot.generation != key.generation {
		return nil
	}
	return entrySlot
}

// Insert adds an entry with the value and returns its key. It panics if the map needs more than
// 2³² − 64 slots.
func (m *Map[V]) Insert(value V) Key[V] {
	position := m.takeSlot()
	entrySlot := m.slotAt(position)
	entrySlot.value = value
	entrySlot.generation++
	m.pages[position/pageSize].live |= liveBit(position)
	m.length++
	return Key[V]{position: position, generation: entrySlot.generation}
}

// takeSlot returns the position of the slot that was freed last, which is likely still in the
// processor's cache, or of one that was never used.
func (m *Map[V]) takeSlot() uint32 {
	if m.firstFree != 0 {
		position := m.firstFree - 1
		m.firstFree = m.slotAt(position).nextFree
		return position
	}
	if m.firstUnused == maxSlots {
		panic("slotmap: too many slots")
	}

	position := m.firstUnused
	if position%pageSize == 0 {
		m.pages = append(m.pages, page[V]{slots: new([pageSize]slot[V])})
	}
	m.firstUnused++
	return position
}

// Get returns the value of key, or false if the map has no entry for it.
func (m *Map[V]) Get(key Key[V]) (value V, found bool) {
	entrySlot := m.find(key)
	if entrySlot == nil {
		return value, false
	}
	return entrySlot.value, true
}

// Pointer returns a pointer to the value of key, or false if the map has no entry for it. Do not
// use the pointer after the entry is deleted.
func (m *Map[V]) Pointer(key Key[V]) (value *V, found bool) {
	entrySlot := m.find(key)
	if entrySlot == nil {
		return nil, false
	}
	return &entrySlot.value, true
}

// Delete removes the entry of key and returns its value, or false if the map has no entry for it.
func (m *Map[V]) Delete(key Key[V]) (previous V, deleted bool) {
	entrySlot := m.find(key)
	if entrySlot == nil {
		return previous, false
	}

	var zero V
	previous, entrySlot.value = entrySlot.value, zero
	entrySlot.generation++
	m.pages[key.position/pageSize].live &^= liveBit(key.position)
	m.length--

	// A slot whose generation wrapped is retired, because another entry would repeat its first key.
	isRetired := entrySlot.generation == 0
	if !isRetired {
		entrySlot.nextFree = m.firstFree
		m.firstFree = key.position + 1
	}
	return previous, true
}

// Clear deletes every entry. The keys of these entries stay invalid, and the map keeps its memory.
func (m *Map[V]) Clear() {
	for key := range m.All() {
		m.Delete(key)
	}
}

// Len returns the number of entries in the map.
func (m *Map[V]) Len() int {
	return m.length
}

// All returns an iterator over the keys of all entries and pointers to their values, in no
// particular order. The body of the loop can call every method of the map.
func (m *Map[V]) All() iter.Seq2[Key[V], *V] {
	return func(yield func(Key[V], *V) bool) {
		// Pages that the body adds are not visited, so the loop ends.
		for pageIndex := range len(m.pages) {
			entryPage := m.pages[pageIndex]
			for unvisited := entryPage.live; unvisited != 0; unvisited &= unvisited - 1 {
				index := bits.TrailingZeros64(unvisited)
				entrySlot := &entryPage.slots[index]
				// The body can delete an entry after the loop read the bits of its page.
				if !holdsEntry(entrySlot.generation) {
					continue
				}

				position := uint32(pageIndex)*pageSize + uint32(index)
				key := Key[V]{position: position, generation: entrySlot.generation}
				if !yield(key, &entrySlot.value) {
					return
				}
			}
		}
	}
}
