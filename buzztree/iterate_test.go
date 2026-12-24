package buzztree

import (
	"fmt"
	"iter"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// view holds the methods that Map and MapSpan share.
type view[K ~string, V any] interface {
	All() iter.Seq2[K, V]
	Backward() iter.Seq2[K, V]
	Keys() iter.Seq[K]
	Values() iter.Seq[V]
	Len() int
	Min() (K, V, bool)
	Max() (K, V, bool)
	Nth(i int) (K, V)
	Index(key K) int
}

func checkView[K ~string, V comparable](
	t *testing.T,
	name string,
	target view[K, V],
	want contents[V],
) {
	t.Helper()
	size := len(want.keys)
	require.Equal(t, size, target.Len(), "Len of %s", name)
	checkIterators(t, name, target, want)

	smallest, smallestValue, hasSmallest := target.Min()
	largest, largestValue, hasLargest := target.Max()
	require.Equal(t, size > 0, hasSmallest, "Min of %s", name)
	require.Equal(t, size > 0, hasLargest, "Max of %s", name)
	if size == 0 {
		return
	}
	require.Equal(t, want.keys[0], string(smallest), "Min of %s", name)
	require.Equal(t, want.values[0], smallestValue, "Min of %s", name)
	require.Equal(t, want.keys[size-1], string(largest), "Max of %s", name)
	require.Equal(t, want.values[size-1], largestValue, "Max of %s", name)

	for position := 0; position < size; position += 1 + size/20 {
		key, value := target.Nth(position)
		require.Equal(t, want.keys[position], string(key), "Nth(%d) of %s", position, name)
		require.Equal(t, want.values[position], value, "Nth(%d) of %s", position, name)
		require.Equal(t, position, target.Index(key), "Index(%q) of %s", key, name)
	}
}

func checkIterators[K ~string, V comparable](
	t *testing.T,
	name string,
	target view[K, V],
	want contents[V],
) {
	t.Helper()
	// An iterator that does not end stops after one entry too many.
	limit := len(want.keys) + 1
	collect := func(entries iter.Seq2[K, V]) (got contents[V]) {
		for key, value := range entries {
			got.keys = append(got.keys, string(key))
			got.values = append(got.values, value)
			if len(got.keys) == limit {
				break
			}
		}
		return got
	}

	forward := collect(target.All())
	requireSame(t, "All of "+name, want.keys, forward.keys)
	requireSame(t, "All of "+name, want.values, forward.values)

	backward := collect(target.Backward())
	slices.Reverse(backward.keys)
	slices.Reverse(backward.values)
	requireSame(t, "Backward of "+name, want.keys, backward.keys)
	requireSame(t, "Backward of "+name, want.values, backward.values)

	var keys []string
	for key := range target.Keys() {
		keys = append(keys, string(key))
		if len(keys) == limit {
			break
		}
	}
	requireSame(t, "Keys of "+name, want.keys, keys)

	var values []V
	for value := range target.Values() {
		values = append(values, value)
		if len(values) == limit {
			break
		}
	}
	requireSame(t, "Values of "+name, want.values, values)
}

// requireSame reports only the first difference, because the slices can be long.
func requireSame[T comparable](t *testing.T, name string, want, got []T) {
	t.Helper()
	require.Equal(t, len(want), len(got), "number of steps: %s", name)
	for i := range want {
		if got[i] != want[i] {
			require.Failf(t, "wrong step", "%s: got %v at %d, want %v", name, got[i], i, want[i])
		}
	}
}

// loop changes the map at random while it iterates over the map or a random span. Each step must
// yield the next key in the model after the last one.
func (h *harness[K, V]) loop(target *modelClone[K, V]) {
	h.t.Helper()
	body := &loopBody[K, V]{harness: h, target: target}
	var looped view[K, V] = target.tree
	if h.random.IntN(2) == 0 {
		body.bounds = target.randomNarrowings(h.maker)
		looped = narrowSpan(target.tree.span(), body.bounds)
	}

	entries := looped.All()
	switch h.random.IntN(4) {
	case 0, 1:
		entries = looped.Backward()
		body.backward = true
	case 2:
		entries = body.entriesOf(looped)
	}
	for key, value := range entries {
		body.checkStep(string(key), value)
		if body.steps == maxLoopSteps || h.random.IntN(maxLoopSteps) == 0 {
			return
		}
		body.change()
	}
	if missing, _, found := body.next(); found {
		require.Failf(h.t, "a loop with changes ended too early", "%v: want %q", body, missing)
	}
}

type loopBody[K ~string, V comparable] struct {
	harness  *harness[K, V]
	target   *modelClone[K, V]
	bounds   narrowings
	backward bool

	steps int
	last  string // the key of the last step, if steps is positive
}

func (l *loopBody[K, V]) String() string {
	return fmt.Sprintf("map%s, backward %t, after %q", l.bounds, l.backward, l.last)
}

// entriesOf uses Keys or Values, and takes the other half of each entry from the model.
func (l *loopBody[K, V]) entriesOf(looped view[K, V]) iter.Seq2[K, V] {
	if l.harness.random.IntN(2) == 0 {
		return func(yield func(K, V) bool) {
			for key := range looped.Keys() {
				value, _ := l.target.model.lookup(string(key))
				if !yield(key, value) {
					return
				}
			}
		}
	}
	return func(yield func(K, V) bool) {
		for value := range looped.Values() {
			key, _, _ := l.next()
			if !yield(K(key), value) {
				return
			}
		}
	}
}

func (l *loopBody[K, V]) next() (key string, value V, found bool) {
	model := l.target.model
	position, step := 0, 1
	if l.backward {
		position, step = len(model.keys)-1, -1
	}
	if l.steps > 0 {
		last, isPresent := slices.BinarySearch(model.keys, l.last)
		position = last
		if l.backward {
			position--
		} else if isPresent {
			position++
		}
	}

	for ; position >= 0 && position < len(model.keys); position += step {
		if l.bounds.allow(model.keys[position]) {
			return model.keys[position], model.values[position], true
		}
	}
	return "", value, false
}

func (l *loopBody[K, V]) checkStep(key string, value V) {
	l.harness.t.Helper()
	want, wantValue, found := l.next()
	if !found || key != want || value != wantValue {
		require.Failf(
			l.harness.t,
			"wrong step in a loop with changes",
			"%v: got %q, %v, want %q, %v, %t",
			l, key, value, want, wantValue, found,
		)
	}
	l.steps++
	l.last = key
}

// change stays mostly close to the last key, because that decides what the next step yields.
func (l *loopBody[K, V]) change() {
	l.harness.t.Helper()
	switch choice := l.harness.random.IntN(1_000); {
	case choice < 400:
		return
	case choice < 600:
		l.harness.set(l.target, l.nearbyKey())
	case choice < 750:
		l.harness.remove(l.target, l.last)
	case choice < 850:
		if next, _, found := l.next(); found {
			l.harness.remove(l.target, next)
		}
	case choice < 930:
		if next, _, found := l.next(); found {
			l.harness.set(l.target, next)
		}
	case choice < 990:
		clone := l.harness.addClone(l.target)
		if choice%2 == 0 {
			l.harness.set(clone, l.nearbyKey())
		}
	case choice < 995:
		l.target.tree.Clear()
		l.target.model = contents[V]{}
	default:
		*l.target.tree = Map[K, V]{}
		l.target.model = contents[V]{}
	}
}

func (l *loopBody[K, V]) nearbyKey() string {
	switch l.harness.random.IntN(3) {
	case 0:
		return l.last + "\x00"
	case 1:
		return l.last[:max(0, len(l.last)-1)]
	default:
		return l.harness.maker.next()
	}
}

// The new map has the same change count here, so only its root shows the change.
func TestAssignNewMapDuringIteration(t *testing.T) {
	tree := &Map[string, int]{}
	for _, key := range []string{"a", "b", "c"} {
		tree.Set(key, 0)
	}
	changes := tree.changes
	var keys []string
	for key := range tree.All() {
		keys = append(keys, key)
		if key == "a" {
			*tree = Map[string, int]{}
			for _, added := range []string{"A", "x", "y"} {
				tree.Set(added, 0)
			}
			require.Equal(t, changes, tree.changes)
		}
	}
	assert.Equal(t, []string{"a", "x", "y"}, keys)
}

func TestReplaceInSharedLeafDuringIteration(t *testing.T) {
	const size = 2 * maxEntries
	tree := newSortedMap(size)
	tree.Clone()
	// This copies the root and the last leaf, so the write in the loop copies only the first leaf.
	tree.Set(sortedKey(size-1), 0)
	for key, value := range tree.All() {
		if key == sortedKey(0) {
			tree.Set(sortedKey(1), -1)
		}
		if key == sortedKey(1) {
			assert.Equal(t, -1, value)
		}
	}
}

func TestIteratorSearchesOnlyAfterStructureChange(t *testing.T) {
	tree := newSortedMap(3)
	var keys []string
	for key := range tree.All() {
		keys = append(keys, key)
		if len(keys) == 1 {
			tree.Set(key, -1)
			// A search slices a key with this length and panics. A step does not read it.
			(*leaf[int])(tree.root).prefixLength = -1
		}
	}
	assert.Equal(t, sortedContents(3).keys, keys)
}

func TestShortSpanReadsOnlyItsLeaf(t *testing.T) {
	tree := newSortedMap(4 * maxEntries)
	span := tree.From(sortedKey(maxEntries + 1)).Below(sortedKey(maxEntries + 9))
	for _, backward := range []bool{false, true} {
		var current cursor[string, int]
		current.start(span, backward)
		assert.False(t, current.nextLeaf(), "backward %t", backward)
	}
}

func TestScanAllocationsDoNotGrow(t *testing.T) {
	const size = 10_000
	tree := newSortedMap(size)
	scan := func(count int) float64 {
		span := tree.Below(sortedKey(count))
		return testing.AllocsPerRun(10, func() {
			steps := 0
			for range span.All() {
				steps++
			}
			for range span.Backward() {
				steps++
			}
			for range span.Keys() {
				steps++
			}
			for range span.Values() {
				steps++
			}
			assert.Equal(t, 4*count, steps)
		})
	}
	assert.Equal(t, scan(100), scan(size))
}
