package buzztree

import (
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

const (
	maxClones       = 6
	maxRetainedKeys = 200
	checkedKeys     = 100
	checkedSpans    = 10
	maxLoopSteps    = 200
	keysPerGroup    = 64
)

// keyMaker makes keys that reach the special cases of the key format.
type keyMaker struct {
	random    *rand.Rand
	groupKeys int
}

func (k *keyMaker) randomBytes(count int) string {
	text := make([]byte, count)
	for i := range text {
		text[i] = byte(k.random.Uint32())
	}
	return string(text)
}

func (k *keyMaker) next() string {
	switch k.random.IntN(5) {
	case 0:
		tenant, order := k.random.IntN(50), k.random.Uint32()
		return fmt.Sprintf("tenant-%04d/orders/%08x", tenant, order)
	case 1:
		return strings.Repeat("\x00", k.random.IntN(20)) + k.randomBytes(k.random.IntN(4))
	case 2:
		return strings.Repeat("\xff", k.random.IntN(20)) + k.randomBytes(k.random.IntN(4))
	case 3:
		return k.keyOfSpecialLength()
	default:
		return k.groupKey()
	}
}

func (k *keyMaker) keyOfSpecialLength() string {
	lengths := []int{0, 1, maxInlineKeySize - 1, maxInlineKeySize, maxInlineKeySize + 1, 300}
	length := lengths[k.random.IntN(len(lengths))]
	varying := k.randomBytes(min(length, 4))
	constant := strings.Repeat("k", length-len(varying))
	if k.random.IntN(2) == 0 {
		return varying + constant
	}
	return constant + varying
}

// groupKey fills one group of keys after the other. In a leaf with keys of two groups, the prefix
// ends in the varying bytes of the group, so the heads within a group are equal.
func (k *keyMaker) groupKey() string {
	// Multiplying by an odd number spreads the groups and members without collisions.
	const spread = 0x9e3779b1
	group, member := uint32(k.groupKeys/keysPerGroup), uint32(k.groupKeys%keysPerGroup)
	k.groupKeys++
	key := binary.BigEndian.AppendUint32(nil, group*spread)
	key = append(key, "constant-key"...)
	return string(binary.BigEndian.AppendUint32(key, member*spread))
}

func (k *keyMaker) keys(count int) []string {
	keys := make([]string, count)
	for i := range keys {
		keys[i] = k.next()
	}
	return keys
}

// contents holds the entries that a map or a span should have, in key order.
type contents[V any] struct {
	keys   []string
	values []V
}

func (c *contents[V]) clone() contents[V] {
	return contents[V]{keys: slices.Clone(c.keys), values: slices.Clone(c.values)}
}

func (c *contents[V]) lookup(key string) (value V, found bool) {
	position, found := slices.BinarySearch(c.keys, key)
	if !found {
		return value, false
	}
	return c.values[position], true
}

func (c *contents[V]) set(key string, value V) {
	position, found := slices.BinarySearch(c.keys, key)
	if found {
		c.values[position] = value
		return
	}
	c.keys = slices.Insert(c.keys, position, key)
	c.values = slices.Insert(c.values, position, value)
}

func (c *contents[V]) remove(key string) {
	if position, found := slices.BinarySearch(c.keys, key); found {
		c.keys = slices.Delete(c.keys, position, position+1)
		c.values = slices.Delete(c.values, position, position+1)
	}
}

// modelClone is a map and what it should hold.
type modelClone[K ~string, V comparable] struct {
	tree  *Map[K, V]
	model contents[V]
}

func newModelClone[K ~string, V comparable]() *modelClone[K, V] {
	return &modelClone[K, V]{tree: &Map[K, V]{}}
}

func (c *modelClone[K, V]) clone() *modelClone[K, V] {
	return &modelClone[K, V]{tree: c.tree.Clone(), model: c.model.clone()}
}

func (c *modelClone[K, V]) presentKey(maker *keyMaker) string {
	if len(c.model.keys) == 0 {
		return maker.next()
	}
	return c.model.keys[maker.random.IntN(len(c.model.keys))]
}

func (c *modelClone[K, V]) absentKey(maker *keyMaker) string {
	for {
		key := maker.next()
		switch maker.random.IntN(3) {
		case 0:
			key = c.presentKey(maker) + "\x00"
		case 1:
			key = c.presentKey(maker)
			key = key[:max(0, len(key)-1)]
		}
		if _, found := c.model.lookup(key); !found {
			return key
		}
	}
}

func (c *modelClone[K, V]) check(t *testing.T, maker *keyMaker) {
	t.Helper()
	checkMap(t, c.tree)
	checkView(t, "map", c.tree, c.model)
	for i, key := range c.model.keys {
		value, found := c.tree.Lookup(K(key))
		if !found || value != c.model.values[i] || !c.tree.Contains(K(key)) {
			require.Failf(t, "wrong entry", "%q: got %v, %t", key, value, found)
		}
	}

	var zero V
	for range checkedKeys {
		key := K(c.absentKey(maker))
		value, found := c.tree.Lookup(key)
		if found || value != zero || c.tree.Contains(key) || c.tree.Index(key) != -1 {
			require.Failf(t, "found an absent key", "%q", key)
		}
	}
	for range checkedSpans {
		narrowings := c.randomNarrowings(maker)
		span := narrowSpan(c.tree.span(), narrowings)
		checkView(t, narrowings.String(), span, c.model.within(narrowings))
	}
}

func (c *modelClone[K, V]) randomNarrowings(maker *keyMaker) narrowings {
	result := make(narrowings, 1+maker.random.IntN(3))
	for i := range result {
		key := c.absentKey(maker)
		if maker.random.IntN(2) == 0 {
			key = c.presentKey(maker)
		}
		kind := narrowingKind(maker.random.IntN(int(narrowingKindCount)))
		if kind == narrowToPrefix {
			key = key[:maker.random.IntN(len(key)+1)]
		}
		result[i] = narrowing{kind: kind, key: key}
	}
	return result
}

// retainedKey is a key that a map returned, and a copy in other memory.
type retainedKey struct{ returned, copied string }

type harness[K ~string, V comparable] struct {
	t        *testing.T
	random   *rand.Rand
	maker    *keyMaker
	newValue func(number int) V // returns a different value for every number
	clones   []*modelClone[K, V]

	checkEvery int // operations between full checks of every clone
	operations int
	retained   [maxRetainedKeys]retainedKey
}

func newHarness[K ~string, V comparable](
	t *testing.T,
	seed uint64,
	start *modelClone[K, V],
	checkEvery int,
	newValue func(number int) V,
) *harness[K, V] {
	random := rand.New(rand.NewPCG(seed, 1))
	return &harness[K, V]{
		t:          t,
		random:     random,
		maker:      &keyMaker{random: random},
		newValue:   newValue,
		clones:     []*modelClone[K, V]{start},
		checkEvery: checkEvery,
	}
}

func (h *harness[K, V]) addClone(target *modelClone[K, V]) *modelClone[K, V] {
	added := target.clone()
	if len(h.clones) < maxClones {
		h.clones = append(h.clones, added)
		return added
	}
	replaced := h.random.IntN(maxClones)
	if h.clones[replaced] == target {
		replaced = (replaced + 1) % maxClones
	}
	h.clones[replaced] = added
	return added
}

// shareBeforeSplitOrMerge sometimes clones the map when a write to key can change the structure, so
// that splits and merges happen on shared nodes too.
func (h *harness[K, V]) shareBeforeSplitOrMerge(target *modelClone[K, V], key string) {
	node := target.tree.findLeaf(key)
	if node == nil {
		return
	}
	canChange := len(node.heads) == maxEntries || len(node.heads) <= minEntries
	if canChange && h.random.IntN(4) == 0 {
		h.addClone(target)
	}
}

func (h *harness[K, V]) set(target *modelClone[K, V], key string) {
	h.t.Helper()
	h.shareBeforeSplitOrMerge(target, key)
	value := h.newValue(h.operations)
	want, present := target.model.lookup(key)
	previous, replaced := target.tree.Set(K(key), value)
	if replaced != present || previous != want {
		require.Failf(h.t, "wrong result of Set", "%q: got %v, %t", key, previous, replaced)
	}
	target.model.set(key, value)
	h.finishOperation(target)
}

func (h *harness[K, V]) remove(target *modelClone[K, V], key string) {
	h.t.Helper()
	h.shareBeforeSplitOrMerge(target, key)
	want, present := target.model.lookup(key)
	previous, deleted := target.tree.Delete(K(key))
	if deleted != present || previous != want {
		require.Failf(h.t, "wrong result of Delete", "%q: got %v, %t", key, previous, deleted)
	}
	target.model.remove(key)
	h.finishOperation(target)
}

func (h *harness[K, V]) finishOperation(target *modelClone[K, V]) {
	h.t.Helper()
	h.operations++
	if size := target.tree.Len(); size > 0 && h.random.IntN(8) == 0 {
		key, _ := target.tree.Nth(h.random.IntN(size))
		kept := retainedKey{returned: string(key), copied: strings.Clone(string(key))}
		h.retained[h.random.IntN(maxRetainedKeys)] = kept
	}
	if h.operations%h.checkEvery == 0 {
		h.checkAll()
	}
}

func (h *harness[K, V]) checkAll() {
	h.t.Helper()
	trees := make([]*Map[K, V], 0, len(h.clones))
	for _, clone := range h.clones {
		clone.check(h.t, h.maker)
		trees = append(trees, clone.tree)
	}
	checkBuffers(h.t, trees...)
	for _, kept := range h.retained {
		require.Equal(h.t, kept.copied, kept.returned, "a returned key changed")
	}
}

type operation int

const (
	insert operation = iota
	replace
	deletePresent
	deleteMissing
	cloneMap
	clearMap
	loop
	operationCount
)

type weights [operationCount]int

func (w weights) pick(random *rand.Rand) operation {
	total := 0
	for _, weight := range w {
		total += weight
	}
	choice := random.IntN(total)
	for picked, weight := range w {
		choice -= weight
		if choice < 0 {
			return operation(picked)
		}
	}
	panic("unreachable")
}

// mix counts the operations inside loops too, so only its last loop can exceed count.
func (h *harness[K, V]) mix(count int, frequency weights) {
	h.t.Helper()
	for end := h.operations + count; h.operations < end; {
		target := h.clones[h.random.IntN(len(h.clones))]
		switch frequency.pick(h.random) {
		case insert:
			h.set(target, h.maker.next())
		case replace:
			h.set(target, target.presentKey(h.maker))
		case deletePresent:
			h.remove(target, target.presentKey(h.maker))
		case deleteMissing:
			h.remove(target, target.absentKey(h.maker))
		case cloneMap:
			h.addClone(target)
			h.finishOperation(target)
		case clearMap:
			target.tree.Clear()
			target.model = contents[V]{}
			h.finishOperation(target)
		case loop:
			h.loop(target)
			h.finishOperation(target)
		}
	}
	h.checkAll()
}

// appendKeys deletes and appends the only key of a new leaf again, because that reliably empties a
// leaf or an inner node. Elsewhere, nodes merge before they are empty.
func (h *harness[K, V]) appendKeys(target *modelClone[K, V], count int) {
	h.t.Helper()
	// Random keys never start with this many 0xff bytes.
	prefix := strings.Repeat("\xff", 40)
	for i := range count {
		key := fmt.Sprintf("%s%08d", prefix, i)
		h.set(target, key)
		if len(target.tree.findLeaf(key).heads) > 1 {
			continue
		}
		for range 4 {
			h.remove(target, key)
			h.set(target, key)
		}
	}
}

func sameNumber(number int) int { return number }

func runSmallModel[K ~string, V comparable](
	t *testing.T,
	seed int,
	newValue func(number int) V,
) {
	t.Helper()
	model := newHarness(t, uint64(seed), newModelClone[K, V](), 100, newValue)
	model.mix(4_000, weights{
		insert:        120,
		replace:       20,
		deletePresent: 40,
		deleteMissing: 10,
		cloneMap:      4,
		clearMap:      1,
		loop:          1,
	})
}

func TestModelSmall(t *testing.T) {
	seeds := 100
	if testing.Short() {
		seeds = 20
	}
	for seed := range seeds {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			t.Parallel()
			runSmallModel[string](t, seed, sameNumber)
		})
	}
	t.Run("pointers", func(t *testing.T) {
		t.Parallel()
		type namedKey string
		runSmallModel[namedKey](t, seeds, func(number int) *int { return &number })
	})
}

func TestModelLarge(t *testing.T) {
	t.Parallel()
	size, height := 5*maxEntries*maxChildren, 2
	if !testing.Short() {
		size, height = 4*size, 3
	}

	main := newModelClone[string, int]()
	model := newHarness(t, 1, main, size, sameNumber)
	for _, key := range slices.Sorted(slices.Values(model.maker.keys(size))) {
		model.set(main, key)
	}
	for _, key := range model.maker.keys(size) {
		model.set(main, key)
	}
	require.Equal(t, height, main.tree.height)
	model.checkAll()

	// A loop can clear its map, so each one runs on a clone, and main keeps its size.
	for range 10 {
		model.loop(model.addClone(main))
	}
	model.appendKeys(main, 4*maxEntries*maxChildren)
	model.checkAll()

	for main.tree.Len() > 0 {
		model.remove(main, main.presentKey(model.maker))
	}
	model.mix(5_000, weights{insert: 50, replace: 10, deletePresent: 50, cloneMap: 1, loop: 1})
}

func newFuzzStart(arrange func(keys []string)) func() *modelClone[string, int] {
	return sync.OnceValue(func() *modelClone[string, int] {
		maker := &keyMaker{random: rand.New(rand.NewPCG(1, 1))}
		keys := maker.keys(5_000)
		arrange(keys)
		start := newModelClone[string, int]()
		for i, key := range keys {
			start.tree.Set(key, -i)
			start.model.set(key, -i)
		}
		return start
	})
}

func FuzzModel(f *testing.F) {
	starts := []func() *modelClone[string, int]{
		newModelClone[string, int],
		newFuzzStart(func([]string) {}),
		newFuzzStart(slices.Sort[[]string]),
	}

	f.Add(uint64(1), byte(60), byte(10), byte(25), byte(5), byte(2), byte(1), byte(2), byte(0))
	f.Add(uint64(2), byte(20), byte(5), byte(80), byte(5), byte(1), byte(0), byte(2), byte(1))
	f.Add(uint64(3), byte(80), byte(5), byte(20), byte(5), byte(1), byte(0), byte(2), byte(2))
	f.Fuzz(func(
		t *testing.T,
		seed uint64,
		inserts, replaces, deletes, misses, clones, clears, loops, start byte,
	) {
		frequency := weights{
			insert:        int(inserts),
			replace:       int(replaces),
			deletePresent: int(deletes),
			deleteMissing: int(misses),
			cloneMap:      int(clones),
			clearMap:      int(clears),
			loop:          int(loops),
		}
		if frequency == (weights{}) {
			t.Skip("no operations")
		}
		first := starts[int(start)%len(starts)]().clone()
		newHarness(t, seed, first, 500, sameNumber).mix(1_000, frequency)
	})
}
