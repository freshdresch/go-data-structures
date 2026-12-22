package buzztree

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

const (
	maxClones          = 6
	maxRetainedStrings = 200
	checkedPositions   = 100
	checkedSpans       = 10
	maxLoopSteps       = 200
	keysPerGroup       = 64
	minEqualHeads      = 16
	largeMapSize       = 5 * maxEntries * maxChildren
)

// keyMaker makes keys that reach the special cases of the key format.
type keyMaker struct {
	random       *rand.Rand
	nextGroupKey int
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

// keyOfSpecialLength returns a key at an edge of the length rules. It differs from others near its
// start or near its end.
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
	group := uint64(k.nextGroupKey / keysPerGroup)
	member := uint32(k.nextGroupKey % keysPerGroup)
	k.nextGroupKey++

	// Multiplying by an odd number spreads the groups and members without collisions.
	groupBytes := (group*0x9e3779b97f4a7c15 + 1) & (1<<40 - 1)
	memberBytes := member * 0x9e3779b1
	text := make([]byte, 0, 21)
	for shift := 32; shift >= 0; shift -= 8 {
		text = append(text, byte(groupBytes>>shift))
	}
	text = append(text, "constant-key"...)
	for shift := 24; shift >= 0; shift -= 8 {
		text = append(text, byte(memberBytes>>shift))
	}
	return string(text)
}

// distinct returns count different keys in random order.
func (k *keyMaker) distinct(count int) []string {
	seen := make(map[string]bool, count)
	keys := make([]string, 0, count)
	for len(keys) < count {
		key := k.next()
		if !seen[key] {
			seen[key] = true
			keys = append(keys, key)
		}
	}
	k.random.Shuffle(count, func(i, j int) {
		keys[i], keys[j] = keys[j], keys[i]
	})
	return keys
}

// reference is the model of one map. The slice of keys is unordered and serves to pick random ones.
type reference[V any] struct {
	entries map[string]referenceEntry[V]
	keys    []string

	// lastInserts holds the key of the last insert into each leaf. A leaf can have none, or several
	// after a merge, but a full leaf has at most one.
	lastInserts map[string]bool
}

type referenceEntry[V any] struct {
	value    V
	position int // in keys
}

func newReference[V any]() *reference[V] {
	return &reference[V]{
		entries:     make(map[string]referenceEntry[V]),
		lastInserts: make(map[string]bool),
	}
}

func (r *reference[V]) clone() *reference[V] {
	return &reference[V]{
		entries:     maps.Clone(r.entries),
		keys:        slices.Clone(r.keys),
		lastInserts: maps.Clone(r.lastInserts),
	}
}

// recordInsert updates lastInserts for an insert of key.
func (r *reference[V]) recordInsert(before snapshot, key string) {
	// An append split changes nothing in a leaf that the map does not own.
	keepsLeaf := before.isAppendSplit() && !before.nodes[len(before.nodes)-1].owned
	if !keepsLeaf {
		for _, neighbor := range before.keys {
			delete(r.lastInserts, neighbor)
		}
	}
	r.lastInserts[key] = true
}

func (r *reference[V]) set(key string, value V) {
	entry, found := r.entries[key]
	if !found {
		entry.position = len(r.keys)
		r.keys = append(r.keys, key)
	}
	entry.value = value
	r.entries[key] = entry
}

func (r *reference[V]) remove(key string) {
	position := r.entries[key].position
	last := r.keys[len(r.keys)-1]
	r.keys[position] = last
	moved := r.entries[last]
	moved.position = position
	r.entries[last] = moved

	r.keys = r.keys[:len(r.keys)-1]
	delete(r.entries, key)
	delete(r.lastInserts, key)
}

func (r *reference[V]) randomKey(random *rand.Rand) string {
	return r.keys[random.IntN(len(r.keys))]
}

// absentKey returns a key that is not in the model, and often almost equal to one that is.
func (r *reference[V]) absentKey(maker *keyMaker) string {
	for {
		key := maker.next()
		if len(r.keys) > 0 && maker.random.IntN(3) > 0 {
			key = r.randomKey(maker.random)
			if len(key) > 0 && maker.random.IntN(2) == 0 {
				key = key[:len(key)-1]
			} else {
				key += "\x00"
			}
		}
		if _, found := r.entries[key]; !found {
			return key
		}
	}
}

// modelClone is a map under test and its model.
type modelClone[K ~string, V comparable] struct {
	tree  *Map[K, V]
	model *reference[V]
}

func (c *modelClone[K, V]) clone() *modelClone[K, V] {
	return &modelClone[K, V]{tree: c.tree.Clone(), model: c.model.clone()}
}

// snapshot describes the path to key, including what only the model knows.
func (c *modelClone[K, V]) snapshot(key string) snapshot {
	result := takeSnapshot(c.tree, K(key))
	if result.entry > 0 {
		result.followsLastInsert = c.model.lastInserts[result.keys[result.entry-1]]
	}
	return result
}

// check fully compares the map with its model.
func (c *modelClone[K, V]) check(t *testing.T, maker *keyMaker) {
	t.Helper()
	checkMap(t, c.tree)
	sorted := slices.Sorted(slices.Values(c.model.keys))
	if c.tree.Len() != len(sorted) {
		require.Failf(t, "wrong length", "got %d, want %d", c.tree.Len(), len(sorted))
	}

	for _, key := range sorted {
		value, found := c.tree.Lookup(K(key))
		if want := c.model.entries[key].value; !found || value != want {
			require.Failf(t, "wrong entry", "%q: got %v, %t, want %v", key, value, found, want)
		}
	}
	var zero V
	for range checkedPositions {
		key := K(c.model.absentKey(maker))
		value, found := c.tree.Lookup(key)
		if found || value != zero || c.tree.Contains(key) || c.tree.Index(key) != -1 {
			require.Failf(t, "found an absent key", "%q", key)
		}
	}

	smallest, smallestValue, hasSmallest := c.tree.Min()
	largest, largestValue, hasLargest := c.tree.Max()
	c.checkRanges(t, maker, sorted)
	if len(sorted) == 0 {
		require.False(t, hasSmallest, "Min of an empty map")
		require.False(t, hasLargest, "Max of an empty map")
		return
	}
	require.True(t, hasSmallest, "Min")
	require.True(t, hasLargest, "Max")
	c.checkEntry(t, "Min", sorted[0], smallest, smallestValue)
	c.checkEntry(t, "Max", sorted[len(sorted)-1], largest, largestValue)
	for range checkedPositions {
		position := maker.random.IntN(len(sorted))
		key, value := c.tree.Nth(position)
		c.checkEntry(t, "Nth", sorted[position], key, value)
		if index := c.tree.Index(key); index != position {
			require.Failf(t, "wrong index", "%q: got %d, want %d", key, index, position)
		}
	}
}

// checkRanges compares the iterators of the map, and random spans, with the model.
func (c *modelClone[K, V]) checkRanges(t *testing.T, maker *keyMaker, sorted []string) {
	t.Helper()
	values := make([]V, 0, len(sorted))
	for _, key := range sorted {
		values = append(values, c.model.entries[key].value)
	}
	whole := contents[V]{keys: sorted, values: values}
	checkIterators(t, "map", c.tree, whole)

	for range checkedSpans {
		random := c.randomSpan(maker)
		checkSpan(t, random.name, random.span, whole.within(random.narrowings))
	}
}

// randomSpan is a span and the chain of narrowings that built it.
type randomSpan[K ~string, V any] struct {
	name       string
	span       MapSpan[K, V]
	narrowings []narrowing
}

func (c *modelClone[K, V]) randomSpan(maker *keyMaker) randomSpan[K, V] {
	result := randomSpan[K, V]{span: c.tree.From("")}
	for range 1 + maker.random.IntN(3) {
		next := narrowing{
			kind: narrowingKind(maker.random.IntN(int(narrowingKindCount))),
			key:  c.model.absentKey(maker),
		}
		if len(c.model.keys) > 0 && maker.random.IntN(2) == 0 {
			next.key = c.model.randomKey(maker.random)
		}
		if next.kind == narrowToPrefix {
			next.key = next.key[:maker.random.IntN(len(next.key)+1)]
		}
		result.name += fmt.Sprintf(".%s(%q)", next.kind, next.key)
		result.span = narrowSpan(result.span, next)
		result.narrowings = append(result.narrowings, next)
	}
	return result
}

func (c *modelClone[K, V]) checkEntry(t *testing.T, method, wantKey string, key K, value V) {
	t.Helper()
	if wantValue := c.model.entries[wantKey].value; string(key) != wantKey || value != wantValue {
		require.Failf(
			t,
			"wrong entry",
			"%s: got %q, %v, want %q, %v",
			method, key, value, wantKey, wantValue,
		)
	}
}

// longestEqualRun returns the largest number of equal heads in one leaf.
func longestEqualRun[K ~string, V any](tree *Map[K, V]) int {
	longest := 0
	eachLeaf(tree.root, tree.height, func(node *leaf[V]) {
		run := 0
		for i, head := range node.heads {
			if i > 0 && head != node.heads[i-1] {
				run = 0
			}
			run++
			longest = max(longest, run)
		}
	})
	return longest
}

// retainedString is a string that a map returned, and a copy in other memory.
type retainedString struct{ returned, copied string }

// harness applies operations to live clones and to their models.
type harness[K ~string, V comparable] struct {
	t        *testing.T
	random   *rand.Rand
	maker    *keyMaker
	newValue func(number int) V // returns a different value for every number
	clones   []*modelClone[K, V]

	checkWrittenEvery int // operations between full checks of the clone that was written to
	checkAllEvery     int // operations between full checks of every clone

	operations int
	valuesUsed int
	retained   []retainedString
	equalHeads int // longest run in a leaf at any check

	highestCount [eventKindCount]int
	ownedCount   [eventKindCount]int
	sharedCount  [eventKindCount]int
}

func newHarness[K ~string, V comparable](
	t *testing.T,
	seed uint64,
	start *modelClone[K, V],
	newValue func(number int) V,
) *harness[K, V] {
	random := rand.New(rand.NewPCG(seed, 1))
	return &harness[K, V]{
		t:                 t,
		random:            random,
		maker:             &keyMaker{random: random},
		newValue:          newValue,
		clones:            []*modelClone[K, V]{start},
		checkWrittenEvery: 2_000,
		checkAllEvery:     10_000,
	}
}

func newModelClone[K ~string, V comparable]() *modelClone[K, V] {
	return &modelClone[K, V]{tree: &Map[K, V]{}, model: newReference[V]()}
}

// addClone clones target. If there are too many clones, the new one replaces another.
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

// changeStructure runs an insert or a delete and compares its effect with the prediction. Before
// every second operation with the same highest event, it clones the map, so that the event happens
// on shared nodes too.
func (h *harness[K, V]) changeStructure(
	target *modelClone[K, V],
	key string,
	predict func(before snapshot, key string) prediction,
	change func(before snapshot),
) prediction {
	h.t.Helper()
	before := target.snapshot(key)
	expected := predict(before, key)
	if highest := expected.highestEvent(); highest != noEvent {
		h.highestCount[highest]++
		if h.highestCount[highest]%2 == 0 {
			h.addClone(target)
			before = target.snapshot(key)
			expected = predict(before, key)
		}
	}
	for _, predicted := range expected.events {
		if predicted.owned {
			h.ownedCount[predicted.kind]++
		} else {
			h.sharedCount[predicted.kind]++
		}
	}

	change(before)
	checkPrediction(h.t, target.tree, K(key), before, expected)
	return expected
}

// set inserts key or replaces its value. It returns the prediction for an insert.
func (h *harness[K, V]) set(target *modelClone[K, V], key string) prediction {
	h.t.Helper()
	h.valuesUsed++
	value := h.newValue(h.valuesUsed)
	old, present := target.model.entries[key]
	apply := func() {
		wantRaise := !present || !takeSnapshot(target.tree, K(key)).isOwned()
		changes := target.tree.changes
		previous, replaced := target.tree.Set(K(key), value)
		if replaced != present || previous != old.value {
			require.Failf(h.t, "wrong result of Set", "%q: got %v, %t", key, previous, replaced)
		}
		h.checkChanges("Set", changes, target.tree.changes, wantRaise)
		target.model.set(key, value)
	}

	var predicted prediction
	if present {
		apply()
	} else {
		predicted = h.changeStructure(target, key, predictInsert, func(before snapshot) {
			apply()
			target.model.recordInsert(before, key)
		})
	}
	h.finishOperation(target)
	return predicted
}

// checkChanges verifies whether an operation raised the change count of its map.
func (h *harness[K, V]) checkChanges(operation string, before, after uint64, wantRaise bool) {
	h.t.Helper()
	isRight := after == before
	if wantRaise {
		isRight = after > before
	}
	if !isRight {
		require.Failf(
			h.t,
			"wrong change count",
			"%s: got %d, was %d, want a raise: %t",
			operation, after, before, wantRaise,
		)
	}
}

func (h *harness[K, V]) deletePresent(target *modelClone[K, V], key string) {
	h.t.Helper()
	want := target.model.entries[key].value
	h.changeStructure(target, key, predictDelete, func(snapshot) {
		changes := target.tree.changes
		previous, deleted := target.tree.Delete(K(key))
		if !deleted || previous != want {
			require.Failf(h.t, "wrong result of Delete", "%q: got %v, %t", key, previous, deleted)
		}
		h.checkChanges("Delete", changes, target.tree.changes, true)
		target.model.remove(key)
	})
	h.finishOperation(target)
}

func (h *harness[K, V]) deleteMissing(target *modelClone[K, V]) {
	h.t.Helper()
	key := target.model.absentKey(h.maker)
	root, changes := target.tree.root, target.tree.changes
	previous, deleted := target.tree.Delete(K(key))
	var zero V
	if deleted || previous != zero || target.tree.root != root || target.tree.changes != changes {
		require.Failf(h.t, "a delete of a missing key had an effect", "%q", key)
	}
	h.finishOperation(target)
}

func (h *harness[K, V]) finishOperation(target *modelClone[K, V]) {
	h.t.Helper()
	h.operations++
	if h.random.IntN(8) == 0 {
		h.retainKey(target)
	}

	if h.operations%h.checkAllEvery == 0 {
		h.checkAll()
		return
	}
	if h.operations%h.checkWrittenEvery == 0 {
		h.checkClone(target)
		h.checkRetained()
	}
}

// retainKey keeps a string that the map returned. It must never change afterward.
func (h *harness[K, V]) retainKey(target *modelClone[K, V]) {
	if target.tree.Len() == 0 {
		return
	}
	key, _ := target.tree.Nth(h.random.IntN(target.tree.Len()))
	kept := retainedString{returned: string(key), copied: strings.Clone(string(key))}
	if len(h.retained) < maxRetainedStrings {
		h.retained = append(h.retained, kept)
		return
	}
	h.retained[h.random.IntN(maxRetainedStrings)] = kept
}

func (h *harness[K, V]) checkRetained() {
	h.t.Helper()
	for _, kept := range h.retained {
		if kept.returned != kept.copied {
			require.Failf(h.t, "a returned key changed", "%q, was %q", kept.returned, kept.copied)
		}
	}
}

func (h *harness[K, V]) checkClone(target *modelClone[K, V]) {
	h.t.Helper()
	target.check(h.t, h.maker)
	h.equalHeads = max(h.equalHeads, longestEqualRun(target.tree))
}

func (h *harness[K, V]) checkAll() {
	h.t.Helper()
	trees := make([]*Map[K, V], 0, len(h.clones))
	for _, clone := range h.clones {
		h.checkClone(clone)
		trees = append(trees, clone.tree)
	}
	checkBuffers(h.t, trees...)
	h.checkRetained()
}

// weights are the relative frequencies of the operations in a random mix.
type weights struct {
	insert, replace, deletePresent, deleteMissing, clone, clear, loop int
}

func (w weights) total() int {
	changes := w.insert + w.replace + w.deletePresent + w.deleteMissing + w.clone + w.clear
	return changes + w.loop
}

// mix runs random operations on random clones.
func (h *harness[K, V]) mix(count int, frequency weights) {
	h.t.Helper()
	for range count {
		target := h.clones[h.random.IntN(len(h.clones))]
		isEmpty := target.tree.Len() == 0
		choice := h.random.IntN(frequency.total())

		if choice -= frequency.insert; choice < 0 {
			h.set(target, h.maker.next())
			continue
		}
		if choice -= frequency.replace; choice < 0 {
			if !isEmpty {
				h.set(target, target.model.randomKey(h.random))
			}
			continue
		}
		if choice -= frequency.deletePresent; choice < 0 {
			if !isEmpty {
				h.deletePresent(target, target.model.randomKey(h.random))
			}
			continue
		}
		if choice -= frequency.deleteMissing; choice < 0 {
			h.deleteMissing(target)
			continue
		}
		if choice -= frequency.clone; choice < 0 {
			h.addClone(target)
			h.finishOperation(target)
			continue
		}
		if choice -= frequency.clear; choice < 0 {
			h.clear(target)
			continue
		}
		h.loop(target)
	}
}

func (h *harness[K, V]) clear(target *modelClone[K, V]) {
	h.t.Helper()
	changes := target.tree.changes
	target.tree.Clear()
	h.checkChanges("Clear", changes, target.tree.changes, true)
	target.model = newReference[V]()
	h.finishOperation(target)
}

func (h *harness[K, V]) deleteAll(target *modelClone[K, V]) {
	h.t.Helper()
	for target.tree.Len() > 0 {
		h.deletePresent(target, target.model.randomKey(h.random))
	}
}

// appendKeys inserts keys that are greater than every other key. After an append split, it deletes
// and appends the new key again four times, because that is the reliable way to empty a leaf or an
// inner node. Elsewhere, nodes merge before they are empty.
func (h *harness[K, V]) appendKeys(target *modelClone[K, V], count int) {
	h.t.Helper()
	// Random keys never start with this many 0xff bytes.
	prefix := strings.Repeat("\xff", 40)
	for i := range count {
		key := fmt.Sprintf("%s%08d", prefix, i)
		predicted := h.set(target, key)
		if !predicted.has(leafAppendSplit) {
			continue
		}
		for range 4 {
			h.deletePresent(target, key)
			h.set(target, key)
		}
	}
}

// insertRuns inserts keys that ascend from a present key. Every second run starts at the end of a
// leaf, so that the leaf becomes full with the run at its end.
func (h *harness[K, V]) insertRuns(target *modelClone[K, V], count int) {
	h.t.Helper()
	for run := range count {
		start := target.model.randomKey(h.random)
		if run%2 == 0 {
			start = slices.Max(target.snapshot(start).keys)
		}
		for i := range 2 * maxEntries {
			key := fmt.Sprintf("%s\x00%03d", start, i)
			if _, present := target.model.entries[key]; present {
				continue
			}
			h.set(target, key)
			if i%16 == 0 {
				// Replacing a value in a shared leaf copies it, and the run must go on in the copy.
				h.addClone(target)
				h.set(target, key)
			}
		}
	}
}

func (h *harness[K, V]) requireEveryEvent() {
	h.t.Helper()
	for kind := noEvent + 1; kind < eventKindCount; kind++ {
		h.t.Logf("%s: %d owned, %d shared", kind, h.ownedCount[kind], h.sharedCount[kind])
		require.Positive(h.t, h.ownedCount[kind], "%s on an owned node", kind)
		require.Positive(h.t, h.sharedCount[kind], "%s on a shared node", kind)
	}
}

func sameNumber(number int) int { return number }

func runSmallModel[K ~string, V comparable](
	t *testing.T,
	seed uint64,
	newValue func(number int) V,
) {
	t.Helper()
	model := newHarness(t, seed, newModelClone[K, V](), newValue)
	model.checkAllEvery = 50
	model.mix(2_000, weights{
		insert: 60, replace: 10, deletePresent: 25, deleteMissing: 5, clone: 2, clear: 1, loop: 2,
	})
	model.checkAll()
}

func TestModelSmall(t *testing.T) {
	const pointerSeeds = 3
	seeds := 60
	if testing.Short() {
		seeds = 10
	}
	for seed := range seeds {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			t.Parallel()
			runSmallModel[string](t, uint64(seed), sameNumber)
		})
	}

	type namedKey string
	for seed := range pointerSeeds {
		t.Run(fmt.Sprintf("pointers/seed=%d", seed), func(t *testing.T) {
			t.Parallel()
			runSmallModel[namedKey](t, uint64(seed), func(number int) *int { return &number })
		})
	}
}

func TestModelLarge(t *testing.T) {
	for _, start := range []string{"random", "sorted"} {
		if testing.Short() && start == "random" {
			continue
		}
		t.Run("start="+start, func(t *testing.T) {
			t.Parallel()
			main := newModelClone[string, int]()
			model := newHarness(t, 1, main, sameNumber)
			keys := model.maker.distinct(largeMapSize)
			if start == "sorted" {
				slices.Sort(keys)
			}
			for _, key := range keys {
				model.set(main, key)
			}
			model.checkAll()

			for _, key := range model.maker.distinct(largeMapSize) {
				model.set(main, key)
			}
			model.checkAll()

			// A loop can clear its map, so each one runs on a clone, and main keeps its size.
			for seed := range uint64(10) {
				loops := newHarness(t, seed, main.clone(), sameNumber)
				loops.loop(loops.clones[0])
				loops.checkAll()
			}
			model.checkAll()

			model.insertRuns(main, 40)
			model.checkAll()

			model.appendKeys(main, 4*maxEntries*maxChildren)
			model.checkAll()

			model.deleteAll(main)
			model.checkAll()

			// A second round of deletes to an empty map removes a root again.
			for _, key := range model.maker.distinct(8 * maxEntries) {
				model.set(main, key)
			}
			model.deleteAll(main)
			model.checkAll()

			model.mix(10_000, weights{
				insert: 50, replace: 10, deletePresent: 50, deleteMissing: 5, clone: 1, loop: 1,
			})
			model.checkAll()

			model.requireEveryEvent()
			require.GreaterOrEqual(t, model.equalHeads, minEqualHeads, "equal heads in one leaf")
		})
	}
}

// TestModelTall covers a tree with three levels of inner nodes.
func TestModelTall(t *testing.T) {
	if testing.Short() {
		t.Skip("builds a map of 300,000 keys")
	}
	t.Parallel()
	const size, remaining, checks = 300_000, 100, 3

	random := rand.New(rand.NewPCG(1, 1))
	maker := &keyMaker{random: random}
	original := newModelClone[string, int]()
	for value, key := range maker.distinct(size) {
		original.tree.Set(key, value)
		original.model.set(key, value)
	}
	require.Equal(t, 3, original.tree.height)
	clone := original.clone()

	for check := range checks {
		target := size - (size-remaining)*(check+1)/checks
		for original.tree.Len() > target {
			key := original.model.randomKey(random)
			_, deleted := original.tree.Delete(key)
			require.True(t, deleted)
			original.model.remove(key)
		}
		original.check(t, maker)
		clone.check(t, maker)
		checkBuffers(t, original.tree, clone.tree)
	}
}

func newFuzzStart(arrange func(keys []string)) func() *modelClone[string, int] {
	return sync.OnceValue(func() *modelClone[string, int] {
		maker := &keyMaker{random: rand.New(rand.NewPCG(1, 1))}
		keys := maker.distinct(5_000)
		arrange(keys)
		start := newModelClone[string, int]()
		for value, key := range keys {
			start.model.recordInsert(start.snapshot(key), key)
			start.tree.Set(key, value)
			start.model.set(key, value)
		}
		return start
	})
}

func FuzzModel(f *testing.F) {
	randomStart := newFuzzStart(func([]string) {})
	sortedStart := newFuzzStart(slices.Sort[[]string])

	f.Add(uint64(1), byte(60), byte(10), byte(25), byte(5), byte(2), byte(1), byte(2), byte(0))
	f.Add(uint64(2), byte(20), byte(5), byte(80), byte(5), byte(1), byte(0), byte(2), byte(1))
	f.Add(uint64(3), byte(80), byte(5), byte(20), byte(5), byte(1), byte(0), byte(2), byte(2))
	f.Fuzz(func(
		t *testing.T,
		seed uint64,
		insert, replace, deletePresent, deleteMissing, clone, clearAll, loop, start byte,
	) {
		frequency := weights{
			insert:        int(insert),
			replace:       int(replace),
			deletePresent: int(deletePresent),
			deleteMissing: int(deleteMissing),
			clone:         int(clone),
			clear:         int(clearAll),
			loop:          int(loop),
		}
		if frequency.total() == 0 {
			t.Skip("no operations")
		}

		var first *modelClone[string, int]
		switch start % 3 {
		case 0:
			first = newModelClone[string, int]()
		case 1:
			first = randomStart().clone()
		default:
			first = sortedStart().clone()
		}
		model := newHarness(t, seed, first, sameNumber)
		model.checkWrittenEvery = 500
		model.checkAllEvery = 1_000
		model.mix(2_000, frequency)
		model.checkAll()
	})
}
