package slotmap

import (
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/freshdresch/go-data-structures/slotmap"
)

// record has 64 bytes and no pointers.
type record struct {
	id uint64
	_  [7]uint64
}

// handle holds the key of any store, so no store has to allocate or convert to return one.
type handle struct {
	slot   slotmap.Key[record]
	number uint64
}

type store interface {
	insert(value record) handle
	// read copies the whole value of a live entry and returns its id.
	read(key handle) uint64
	// touch returns the id of a live entry without a copy of the value.
	touch(key handle) uint64
	remove(key handle)
	// sum adds up the ids of all entries.
	sum() uint64
}

// idOf takes a whole record and is not inlined, so that every read copies the value. Without it,
// the compiler loads only the id from a Go map.
//
//go:noinline
func idOf(value record) uint64 {
	return value.id
}

type implementation struct {
	name     string
	newStore func() store
}

var implementations = []implementation{
	{name: "slotmap", newStore: newSlotStore},
	{name: "gomap", newStore: newMapStore},
	{name: "gomappointers", newStore: newPointerMapStore},
}

type slotStore struct {
	entries slotmap.Map[record]
}

func newSlotStore() store {
	return &slotStore{}
}

func (s *slotStore) insert(value record) handle {
	return handle{slot: s.entries.Insert(value)}
}

func (s *slotStore) read(key handle) uint64 {
	value, _ := s.entries.Get(key.slot)
	return idOf(value)
}

func (s *slotStore) touch(key handle) uint64 {
	value, _ := s.entries.Pointer(key.slot)
	return value.id
}

func (s *slotStore) remove(key handle) {
	s.entries.Delete(key.slot)
}

func (s *slotStore) sum() uint64 {
	var total uint64
	for _, value := range s.entries.All() {
		total += value.id
	}
	return total
}

type mapStore struct {
	entries map[uint64]record
	last    uint64
}

func newMapStore() store {
	return &mapStore{entries: make(map[uint64]record)}
}

func (s *mapStore) insert(value record) handle {
	s.last++
	s.entries[s.last] = value
	return handle{number: s.last}
}

func (s *mapStore) read(key handle) uint64 {
	return idOf(s.entries[key.number])
}

func (s *mapStore) touch(key handle) uint64 {
	return s.entries[key.number].id
}

func (s *mapStore) remove(key handle) {
	delete(s.entries, key.number)
}

func (s *mapStore) sum() uint64 {
	var total uint64
	for _, value := range s.entries {
		total += value.id
	}
	return total
}

type pointerMapStore struct {
	entries map[uint64]*record
	last    uint64
}

func newPointerMapStore() store {
	return &pointerMapStore{entries: make(map[uint64]*record)}
}

func (s *pointerMapStore) insert(value record) handle {
	s.last++
	s.entries[s.last] = &value
	return handle{number: s.last}
}

func (s *pointerMapStore) read(key handle) uint64 {
	return idOf(*s.entries[key.number])
}

func (s *pointerMapStore) touch(key handle) uint64 {
	return s.entries[key.number].id
}

func (s *pointerMapStore) remove(key handle) {
	delete(s.entries, key.number)
}

func (s *pointerMapStore) sum() uint64 {
	var total uint64
	for _, value := range s.entries {
		total += value.id
	}
	return total
}

func newRandom() *rand.Rand {
	return rand.New(rand.NewPCG(1, 2))
}

// fill inserts size entries, replaces random ones size times, and returns the handles of the live
// entries in random order.
func fill(entries store, size int) []handle {
	random := newRandom()
	live := make([]handle, size)
	for i := range live {
		live[i] = entries.insert(record{id: uint64(i)})
	}
	for range size {
		i := random.IntN(size)
		entries.remove(live[i])
		live[i] = entries.insert(record{id: uint64(i)})
	}
	random.Shuffle(size, func(i, j int) {
		live[i], live[j] = live[j], live[i]
	})
	return live
}

func TestStoresAgree(t *testing.T) {
	const maxSize = 999
	random := newRandom()
	stores := make([]store, len(implementations))
	for i, impl := range implementations {
		stores[i] = impl.newStore()
	}

	var live [][]handle // one handle for each store
	for step := range 5000 {
		shouldInsert := len(live) == 0 || len(live) < maxSize && random.IntN(3) > 0
		if shouldInsert {
			keys := make([]handle, len(stores))
			for i, entries := range stores {
				keys[i] = entries.insert(record{id: uint64(step)})
			}
			live = append(live, keys)
		} else {
			victim := random.IntN(len(live))
			for i, entries := range stores {
				entries.remove(live[victim][i])
			}
			live[victim] = live[len(live)-1]
			live = live[:len(live)-1]
		}

		if len(live) == 0 {
			continue
		}
		picked := live[random.IntN(len(live))]
		for i, entries := range stores[1:] {
			name := implementations[i+1].name
			require.Equal(t, stores[0].read(picked[0]), entries.read(picked[i+1]), name)
			require.Equal(t, stores[0].touch(picked[0]), entries.touch(picked[i+1]), name)
			require.Equal(t, stores[0].sum(), entries.sum(), name)
		}
	}
}
