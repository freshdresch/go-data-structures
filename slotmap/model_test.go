package slotmap

import (
	"fmt"
	"maps"
	"math/bits"
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type entry struct {
	value   int
	pointer *int
}

// modeled is a Map next to a Go map of its live entries and a list of all keys that it gave out.
type modeled struct {
	entries  Map[int]
	live     map[Key[int]]entry
	issued   []Key[int]
	isIssued map[Key[int]]struct{}

	// steps holds what is left of the input. The bodies of loops take steps from it too.
	steps []byte
}

func (m *modeled) insert(t *testing.T) {
	t.Helper()
	value := len(m.issued) + 1
	key := m.entries.Insert(value)
	_, wasIssued := m.isIssued[key]
	require.False(t, wasIssued, "%v was given out twice", key)
	m.isIssued[key] = struct{}{}
	m.issued = append(m.issued, key)

	pointer, _ := m.entries.Pointer(key)
	m.live[key] = entry{value: value, pointer: pointer}
	m.requireMatch(t, key)
}

func (m *modeled) remove(t *testing.T, key Key[int]) {
	t.Helper()
	want, isLive := m.live[key]
	previous, deleted := m.entries.Delete(key)
	require.Equal(t, isLive, deleted, "%v", key)
	require.Equal(t, want.value, previous, "%v", key)
	delete(m.live, key)
}

// requireMatch compares pointers with ==, because require.Equal compares what they point to.
func (m *modeled) requireMatch(t *testing.T, key Key[int]) {
	t.Helper()
	want, isLive := m.live[key]
	value, found := m.entries.Get(key)
	pointer, pointerFound := m.entries.Pointer(key)
	got := entry{value: value, pointer: pointer}
	sameFound := found == isLive && pointerFound == isLive
	if !sameFound || got != want {
		require.Failf(
			t,
			"lookup differs from the model",
			"%v: got %+v (Get %v, Pointer %v), want %+v (live %v)",
			key, got, found, pointerFound, want, isLive,
		)
	}
}

// loop takes a step in every pass, and stops after limit passes.
func (m *modeled) loop(t *testing.T, limit, depth int) {
	t.Helper()
	liveAtStart := maps.Clone(m.live)
	visited := make(map[Key[int]]struct{})
	for key, pointer := range m.entries.All() {
		require.Same(t, m.live[key].pointer, pointer, "%v is not live", key)
		_, wasVisited := visited[key]
		require.False(t, wasVisited, "%v came twice", key)
		m.requireMatch(t, key)
		visited[key] = struct{}{}
		if len(visited) == limit {
			return
		}
		m.step(t, depth+1)
	}

	for key := range liveAtStart {
		_, isLive := m.live[key]
		_, wasVisited := visited[key]
		require.True(t, wasVisited || !isLive, "%v was not visited", key)
	}
}

const (
	insertSome = iota
	deleteSome
	clearAll
	loopAll
	loopPart
	stepKinds
)

const (
	stepBytes = 4
	maxDepth  = 2
	noLimit   = -1
)

// step takes a step from the input, unless it is used up or the loops around it are maxDepth deep.
func (m *modeled) step(t *testing.T, depth int) {
	t.Helper()
	canStep := len(m.steps) >= stepBytes && depth <= maxDepth
	if !canStep {
		return
	}
	kind, count := m.steps[0]%stepKinds, int(m.steps[1])
	first := (int(m.steps[2])<<8 | int(m.steps[3])) % (len(m.issued) + 1)
	keys := m.issued[first:min(first+count, len(m.issued))]
	m.steps = m.steps[stepBytes:]

	switch kind {
	case insertSome:
		for range count % 32 {
			m.insert(t)
		}
	case deleteSome:
		for _, key := range keys {
			m.remove(t, key)
		}
	case clearAll:
		m.entries.Clear()
		clear(m.live)
	case loopAll:
		m.loop(t, noLimit, depth)
	case loopPart:
		m.loop(t, 1+count%8, depth)
	}

	require.Equal(t, len(m.live), m.entries.Len())
	m.requireMatch(t, Key[int]{})
	for _, key := range keys {
		m.requireMatch(t, key)
	}
}

type startState int

const (
	empty   startState = iota
	nearEnd            // the first slots are free and can hold one to three more entries each
)

func runSteps(t *testing.T, data []byte, start startState) *modeled {
	t.Helper()
	model := &modeled{live: make(map[Key[int]]entry), isIssued: make(map[Key[int]]struct{})}
	if start == nearEnd {
		for range 2 * pageSize {
			model.insert(t)
		}
		model.entries.Clear()
		clear(model.live)
		for i := range uint32(2 * pageSize) {
			entriesLeft := 1 + i%3
			// Each entry takes two generations, and the slot retires when they wrap to 0.
			model.entries.slotAt(i).generation = -(2 * entriesLeft)
		}
	}

	model.steps = data
	for len(model.steps) >= stepBytes {
		model.step(t, 0)
	}
	model.loop(t, noLimit, 0)
	for _, key := range model.issued {
		model.requireMatch(t, key)
	}

	liveBits := 0
	for _, current := range model.entries.pages {
		liveBits += bits.OnesCount64(current.live)
	}
	require.Equal(t, len(model.live), liveBits, "bits of deleted entries make loops slow")
	return model
}

func randomSteps(seed uint64) []byte {
	random := rand.New(rand.NewPCG(seed, 0))
	const steps = 1000
	data := make([]byte, 0, steps*stepBytes)
	for i := range steps {
		kind := random.IntN(stepKinds)
		// Clearing the map more often would keep it small.
		if kind == clearAll && i%8 != 0 {
			kind = insertSome
		}
		operands := random.Uint32()
		data = append(data, byte(kind), byte(operands), byte(operands>>8), byte(operands>>16))
	}
	return data
}

func TestMapMatchesModel(t *testing.T) {
	for seed := range uint64(3) {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			t.Parallel()
			data := randomSteps(seed)
			runSteps(t, data, empty)
			aged := runSteps(t, data, nearEnd)
			firstSlot := aged.entries.slotAt(0)
			require.Zero(t, firstSlot.generation, "the steps no longer use up a slot")
		})
	}
}

func FuzzMap(f *testing.F) {
	f.Add([]byte{insertSome, 20, 0, 0, loopAll, 0, 0, 0, deleteSome, 9, 0, 5, insertSome, 3, 0, 0})
	f.Add(randomSteps(0)[:100*stepBytes])
	f.Fuzz(func(t *testing.T, data []byte) {
		data = data[:min(len(data), 200*stepBytes)]
		runSteps(t, data, empty)
		runSteps(t, data, nearEnd)
	})
}

func TestInsertPanicsAtLimit(t *testing.T) {
	t.Parallel()
	var entries Map[int]
	first, second := entries.Insert(1), entries.Insert(2)
	entries.firstUnused = maxSlots
	assert.PanicsWithValue(t, "slotmap: too many slots", func() { entries.Insert(3) })
	assert.Equal(t, 2, entries.Len())

	entries.Delete(first)
	entries.Delete(second)
	assert.NotPanics(t, func() {
		entries.Insert(3)
		entries.Insert(4)
	})
}
