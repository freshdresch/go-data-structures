package buzztree

import (
	"fmt"
	"iter"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// iterable has the iterators that Map and MapSpan share.
type iterable[K ~string, V any] interface {
	All() iter.Seq2[K, V]
	Backward() iter.Seq2[K, V]
	Keys() iter.Seq[K]
	Values() iter.Seq[V]
}

// checkIterators compares every iterator of target with the entries it should yield.
func checkIterators[K ~string, V comparable](
	t *testing.T,
	name string,
	target iterable[K, V],
	want contents[V],
) {
	t.Helper()
	size := len(want.keys)
	checkEnd := func(method string, count int) {
		t.Helper()
		if count != size {
			require.Failf(t, "wrong number of steps", "%s, %s: %d of %d", name, method, count, size)
		}
	}
	// This runs for every entry, so it calls t.Helper only when it fails.
	checkStep := func(method string, position int, isRight func() bool) {
		if position < 0 || position >= size || !isRight() {
			t.Helper()
			require.Failf(t, "wrong step", "%s, %s: position %d", name, method, position)
		}
	}

	count := 0
	for key, value := range target.All() {
		checkStep("All", count, func() bool {
			return string(key) == want.keys[count] && value == want.values[count]
		})
		count++
	}
	checkEnd("All", count)

	count = 0
	for key, value := range target.Backward() {
		position := size - 1 - count
		checkStep("Backward", position, func() bool {
			return string(key) == want.keys[position] && value == want.values[position]
		})
		count++
	}
	checkEnd("Backward", count)

	count = 0
	for key := range target.Keys() {
		checkStep("Keys", count, func() bool { return string(key) == want.keys[count] })
		count++
	}
	checkEnd("Keys", count)

	count = 0
	for value := range target.Values() {
		checkStep("Values", count, func() bool { return value == want.values[count] })
		count++
	}
	checkEnd("Values", count)
}

// loop iterates over the map or over a random span and changes the map at random inside the loop.
// Each step must yield the next key in the model after the last one yielded.
func (h *harness[K, V]) loop(target *modelClone[K, V]) {
	h.t.Helper()
	body := &loopBody[K, V]{
		harness:  h,
		target:   target,
		name:     "map",
		sorted:   slices.Sorted(slices.Values(target.model.keys)),
		backward: h.random.IntN(2) == 0,
	}
	var loops iterable[K, V] = target.tree
	if h.random.IntN(2) == 0 {
		random := target.randomSpan(h.maker)
		body.name, body.narrowings = random.name, random.narrowings
		loops = random.span
	}

	if !body.backward && h.random.IntN(3) == 0 {
		body.loopWithoutPairs(loops)
		return
	}
	entries := loops.All()
	if body.backward {
		entries = loops.Backward()
	}
	for key, value := range entries {
		body.checkStep(string(key), value)
		if body.shouldStop() {
			return
		}
		body.change()
	}
	body.checkEnd()
}

// loopBody follows one loop. The harness keeps the model up to date, and loopBody keeps the sorted
// keys up to date.
type loopBody[K ~string, V comparable] struct {
	harness    *harness[K, V]
	target     *modelClone[K, V]
	name       string
	narrowings []narrowing
	sorted     []string
	backward   bool

	steps int
	last  string // the key of the last step, if steps is positive
}

// loopWithoutPairs loops over Keys or Values. The value of a key is unique, so either one is enough
// to check a step.
func (l *loopBody[K, V]) loopWithoutPairs(loops iterable[K, V]) {
	l.harness.t.Helper()
	if l.harness.random.IntN(2) == 0 {
		for key := range loops.Keys() {
			l.checkStep(string(key), l.target.model.entries[string(key)].value)
			if l.shouldStop() {
				return
			}
			l.change()
		}
		l.checkEnd()
		return
	}

	for value := range loops.Values() {
		next, _ := l.next()
		l.checkStep(next, value)
		if l.shouldStop() {
			return
		}
		l.change()
	}
	l.checkEnd()
}

// next returns the key that the next step must yield.
func (l *loopBody[K, V]) next() (string, bool) {
	from, to := 0, len(l.sorted)
	if l.steps > 0 {
		position, found := slices.BinarySearch(l.sorted, l.last)
		if l.backward {
			to = position
		} else {
			from = position
			if found {
				from++
			}
		}
	}

	candidates := slices.Values(l.sorted[from:to])
	if l.backward {
		candidates = func(yield func(string) bool) {
			for i := to - 1; i >= from; i-- {
				if !yield(l.sorted[i]) {
					return
				}
			}
		}
	}
	for key := range candidates {
		if allAllow(l.narrowings, key) {
			return key, true
		}
	}
	return "", false
}

func (l *loopBody[K, V]) checkStep(key string, value V) {
	l.harness.t.Helper()
	want, found := l.next()
	wantValue := l.target.model.entries[want].value
	if !found || key != want || value != wantValue {
		require.Failf(
			l.harness.t,
			"wrong step in a loop with changes",
			"%s, backward %t, after %q: got %q, %v, want %q, %v, %t",
			l.name, l.backward, l.last, key, value, want, wantValue, found,
		)
	}
	l.steps++
	l.last = key
}

func (l *loopBody[K, V]) checkEnd() {
	l.harness.t.Helper()
	if missing, found := l.next(); found {
		require.Failf(
			l.harness.t,
			"a loop with changes ended too early",
			"%s, backward %t, after %q: want %q",
			l.name, l.backward, l.last, missing,
		)
	}
}

func (l *loopBody[K, V]) shouldStop() bool {
	return l.steps == maxLoopSteps || l.harness.random.IntN(maxLoopSteps) == 0
}

// change makes at most one random change. Most changes are close to the last key, because those
// decide what the next step yields.
func (l *loopBody[K, V]) change() {
	l.harness.t.Helper()
	random := l.harness.random
	switch choice := random.IntN(1_000); {
	case choice < 400:
		return
	case choice < 600:
		l.insert(l.nearbyKey())
	case choice < 750:
		l.delete(l.last)
	case choice < 850:
		if next, found := l.next(); found {
			l.delete(next)
		}
	case choice < 930:
		if len(l.sorted) > 0 {
			l.harness.set(l.target, l.target.model.randomKey(random))
		}
	case choice < 990:
		clone := l.harness.addClone(l.target)
		if random.IntN(2) == 0 {
			l.harness.set(clone, l.nearbyKey())
		}
	case choice < 995:
		l.harness.clear(l.target)
		l.sorted = nil
	default:
		*l.target.tree = Map[K, V]{}
		l.target.model = newReference[V]()
		l.sorted = nil
	}
}

// nearbyKey returns a key just before or just after the last one, or any key.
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

func (l *loopBody[K, V]) insert(key string) {
	l.harness.t.Helper()
	l.harness.set(l.target, key)
	if position, found := slices.BinarySearch(l.sorted, key); !found {
		l.sorted = slices.Insert(l.sorted, position, key)
	}
}

func (l *loopBody[K, V]) delete(key string) {
	l.harness.t.Helper()
	position, found := slices.BinarySearch(l.sorted, key)
	if !found {
		return
	}
	l.harness.deletePresent(l.target, key)
	l.sorted = slices.Delete(l.sorted, position, position+1)
}

func TestInsertLargestKeyDuringIteration(t *testing.T) {
	// The last leaf has room, is a full small leaf, or is full in a full tree.
	for _, size := range []int{maxEntries - 1, maxEntries, maxEntries * maxChildren} {
		tree := newSortedMap(size)
		var keys []string
		for key := range tree.All() {
			keys = append(keys, key)
			if len(keys) == size {
				tree.Set(sortedKey(size), size)
			}
		}
		require.Len(t, keys, size+1, "a map of %d entries", size)
		assert.Equal(t, sortedKey(size), keys[size])
	}
}

func TestReplaceDuringIterationKeepsChangeCount(t *testing.T) {
	const size, replaced = 3 * maxEntries, -1
	tree := newSortedMap(size)
	changes := tree.changes
	position := 0
	for _, value := range tree.All() {
		if position > 0 {
			require.Equal(t, replaced, value, "the value set before this step")
		}
		position++
		if position < size {
			tree.Set(sortedKey(position), replaced)
		}
	}
	assert.Equal(t, size, position)
	assert.Equal(t, changes, tree.changes)
}

// TestAssignNewMapDuringIteration gives the map a new value with the same change count, so only the
// root shows that the map changed.
func TestAssignNewMapDuringIteration(t *testing.T) {
	tree, _ := newMapOf("a", "b", "c")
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

func TestIterationOfUnchangedMapDoesNotSearch(t *testing.T) {
	var ascending, descending []string
	for i := range maxEntries {
		ascending = append(ascending, sortedKey(i))
		descending = append(descending, sortedKey(maxEntries-1-i))
	}
	tests := []struct {
		name string
		want []string
		loop func(tree *Map[string, int], visit func(key string))
	}{
		{"All", ascending, func(tree *Map[string, int], visit func(key string)) {
			for key := range tree.All() {
				visit(key)
			}
		}},
		{"Backward", descending, func(tree *Map[string, int], visit func(key string)) {
			for key := range tree.Backward() {
				visit(key)
			}
		}},
		{"Keys", ascending, func(tree *Map[string, int], visit func(key string)) {
			for key := range tree.Keys() {
				visit(key)
			}
		}},
		{"Values", ascending, func(tree *Map[string, int], visit func(key string)) {
			for value := range tree.Values() {
				visit(sortedKey(value))
			}
		}},
	}
	for _, tc := range tests {
		for _, replaces := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/replaces=%t", tc.name, replaces), func(t *testing.T) {
				tree := newSortedMap(maxEntries)
				var seen []string
				visit := func(key string) {
					if len(seen) == 0 {
						if replaces {
							tree.Set(key, -1)
						}
						// A search slices a key with this length and panics. A step does not read it.
						(*leaf[int])(tree.root).prefixLength = -1
					}
					seen = append(seen, key)
				}
				assert.NotPanics(t, func() { tc.loop(tree, visit) })
				assert.Equal(t, tc.want, seen)
			})
		}
	}
}

// TestNestedLoopsWithChanges runs a backward loop inside each step of a forward loop. The inner
// loop inserts a key that the outer loop must yield next and deletes the key after it.
func TestNestedLoopsWithChanges(t *testing.T) {
	target := newModelClone[string, int]()
	model := newHarness(t, 1, target, sameNumber)
	for i := range 2 * maxEntries {
		model.set(target, sortedKey(i))
	}
	newBody := func(name string, backward bool) *loopBody[string, int] {
		return &loopBody[string, int]{
			harness:  model,
			target:   target,
			name:     name,
			sorted:   slices.Sorted(slices.Values(target.model.keys)),
			backward: backward,
		}
	}

	outer := newBody("outer", false)
	for key, value := range target.tree.All() {
		outer.checkStep(key, value)
		added := key + "\x00"
		changes := !strings.HasSuffix(key, "\x00")

		inner := newBody("inner", true)
		for innerKey, innerValue := range target.tree.Backward() {
			inner.checkStep(innerKey, innerValue)
			switch {
			case changes && inner.steps == 1:
				inner.insert(added)
			case changes && inner.steps == 2:
				if position, _ := slices.BinarySearch(inner.sorted, added); position+1 < len(inner.sorted) {
					inner.delete(inner.sorted[position+1])
				}
			}
		}
		inner.checkEnd()
		outer.sorted = inner.sorted
	}
	outer.checkEnd()
}

func TestShortSpanVisitsAtMostTwoLeaves(t *testing.T) {
	const size, spanSize = 300_000, 10
	tree := newSortedMap(size)
	visitedLeaves := func(span MapSpan[string, int], backward bool) int {
		current := newCursor(span, backward)
		leaves := 1
		for current.nextLeaf() {
			leaves++
		}
		return leaves
	}

	// The spans start at every position in a leaf.
	for start := size / 2; start < size/2+maxEntries; start++ {
		spans := []MapSpan[string, int]{
			tree.From(sortedKey(start)).Below(sortedKey(start + spanSize)),
			tree.Above(sortedKey(start - 1)).To(sortedKey(start + spanSize - 1)),
		}
		for _, span := range spans {
			require.Equal(t, spanSize, span.Len())
			assert.LessOrEqual(t, visitedLeaves(span, false), 2, "forward from %d", start)
			assert.LessOrEqual(t, visitedLeaves(span, true), 2, "backward from %d", start)
		}
	}
}
