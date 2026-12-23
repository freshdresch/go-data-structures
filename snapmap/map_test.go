package snapmap

import (
	"iter"
	"math"
	"math/rand/v2"
	"runtime"
	"slices"
	"sync/atomic"
	"testing"
	"weak"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAscendingInsertsLeaveFullNodes(t *testing.T) {
	const nodes = 3
	const leaves = nodes * maxChildren
	var m Map[int, int]
	for key := range leaves * maxEntries {
		m.Set(key, key)
	}

	var layout structure
	assert.Len(t, layout.check(t, &m), leaves)
	assert.Len(t, m.index.Load().children, nodes)
	requireContents(t, ascending(leaves*maxEntries), &m, maxEntries, 2*maxEntries)
}

func TestGrowAndShrink(t *testing.T) {
	const keys = 8 * maxChildren * maxEntries
	const checkInterval = keys / 16
	random := rand.New(rand.NewPCG(1, 2))
	want := ascending(keys)
	var m Map[int, int]
	var layout structure

	for i, key := range random.Perm(keys) {
		m.Set(key, key)
		if i%checkInterval == 0 {
			layout.check(t, &m)
		}
	}
	require.NotNil(t, m.index.Load().children)
	requireContents(t, want, &m, keys/3, keys/2)

	full := m.Snapshot()
	defer full.Close()
	for i, key := range random.Perm(keys) {
		value, present := m.Delete(key)
		require.True(t, present)
		require.Equal(t, key, value)
		if i%checkInterval == 0 {
			layout.check(t, &m)
		}
	}
	assert.LessOrEqual(t, len(layout.check(t, &m)), 2, "empty leaves stayed")
	requireContents(t, nil, &m, 0, keys)
	requireContents(t, want, full, keys/3, keys/2)
}

func TestSnapshotHistory(t *testing.T) {
	const keys = 4 * maxEntries
	var m Map[int, int]
	var want model
	var held []heldSnapshot
	var layout structure
	mostLeaves := 0

	for round := range 10 {
		held = append(held, hold(&m, want))
		for key := range keys {
			m.Set(key, round)
			want = want.set(key, round)
			if key%(maxEntries/2) == 0 {
				held = append(held, hold(&m, want))
			}
		}
		mostLeaves = max(mostLeaves, len(layout.check(t, &m)))

		for key := range keys {
			m.Delete(key)
			want = want.remove(key)
			if key%(maxEntries/2) == 0 {
				held = append(held, hold(&m, want))
			}
		}
		require.Less(t, len(layout.check(t, &m)), mostLeaves)
	}

	for _, old := range held {
		requireContents(t, old.want, old.snapshot, keys/3, keys/2)
		old.snapshot.Close()
	}
}

func TestSparseLeavesMerge(t *testing.T) {
	const leaves = 50
	const keys = leaves * maxEntries
	for name, keyAt := range map[string]func(step int) int{
		"ascending":  func(step int) int { return step },
		"descending": func(step int) int { return keys - 1 - step },
	} {
		t.Run(name, func(t *testing.T) {
			var m Map[int, int]
			for key := range keys {
				m.Set(key, key)
			}
			for step := range keys {
				key := keyAt(step)
				if key%maxEntries != 0 {
					m.Delete(key)
				}
			}

			var layout structure
			assert.LessOrEqual(t, len(layout.check(t, &m)), leaves/2)
		})
	}
}

func TestChangingLargestKeyKeepsIndex(t *testing.T) {
	const largest = 4 * maxEntries
	var m Map[int, int]
	for key := range largest {
		m.Set(key, key)
	}
	m.Set(largest, largest)
	m.Delete(largest)

	index := m.index.Load()
	m.Set(largest, largest)
	m.Delete(largest)
	assert.Same(t, index, m.index.Load())
}

func TestSnapshotTableIsNoLargerThanTheMapWas(t *testing.T) {
	const spacing = 4 * maxEntries
	const keys = 3 * maxEntries
	var m Map[int, int]
	want := make(model, keys)
	for i := range want {
		want[i] = entry{key: i * spacing, value: i}
		m.Set(i*spacing, i)
	}

	var layout structure
	leavesAtStart := len(layout.check(t, &m))
	snapshot := m.Snapshot()
	defer snapshot.Close()

	for round := range 20 {
		for i := 1; i < spacing; i++ {
			m.Set(round%keys*spacing+i, i)
		}
		require.Greater(t, len(layout.check(t, &m)), leavesAtStart)
		for i := 1; i < spacing; i++ {
			m.Delete(round%keys*spacing + i)
		}
		require.LessOrEqual(t, len(snapshot.state.Load().kept), leavesAtStart)
	}
	requireContents(t, want, snapshot, spacing, 2*spacing)
}

func TestOpenSnapshotKeepsNoMergedLeaves(t *testing.T) {
	const window = 200
	const steps = 50 * window
	var m Map[int, int]
	for key := steps; key < steps+window; key++ {
		m.Set(key, key)
	}
	snapshot := m.Snapshot()
	defer snapshot.Close()
	var layout structure
	leavesAtStart := len(layout.check(t, &m))

	lastLeaves := make(map[weak.Pointer[leaf[int, int]]]struct{})
	for key := steps - 1; key >= 0; key-- {
		m.Set(key, key)
		highest := key + window
		lastLeaves[weak.Make(m.index.Load().leafFor(highest))] = struct{}{}
		m.Delete(highest)
	}

	runtime.GC()
	alive := 0
	for pointer := range lastLeaves {
		if pointer.Value() != nil {
			alive++
		}
	}
	limit := leavesAtStart + len(layout.check(t, &m))
	require.Greater(t, len(lastLeaves), limit, "too few leaves were merged away")
	assert.LessOrEqual(t, alive, limit, "the snapshot keeps leaves that were merged away")
}

// mapOfLeaves returns a map with ascending keys in leaves of the given sizes.
func mapOfLeaves(sizes ...int) (*Map[int, int], []*leaf[int, int]) {
	m := new(Map[int, int])
	m.once.Do(m.initialize)
	last := m.index.Load().firstLeaf()
	leaves := []*leaf[int, int]{last}
	count := 0

	for i, size := range sizes {
		if i > 0 {
			added := &leaf[int, int]{low: count}
			added.newest.Store(&revision[int, int]{stamp: last.newest.Load().stamp})
			last.newest.Load().next = added
			m.addToIndex(added)
			leaves = append(leaves, added)
			last = added
		}
		for range size {
			last.newest.Load().keys = append(last.newest.Load().keys, count)
			last.newest.Load().values = append(last.newest.Load().values, count)
			count++
		}
	}
	return m, leaves
}

// interrupted is a write whose steps a test does by hand. The first step publishes a revision
// and the second one stamps it.
type interrupted struct {
	m      *Map[int, int]
	before model
	after  model
	steps  []func()
}

func interruptedReplace() interrupted {
	m, leaves := mapOfLeaves(maxEntries)
	target := leaves[0]
	replacement := target.newest.Load().withValue(1, -1)
	oldest := m.Snapshot()

	return interrupted{
		m:      m,
		before: ascending(maxEntries),
		after:  ascending(maxEntries).set(1, -1),
		steps: []func(){
			func() { m.publish(target, replacement) },
			func() { m.stamp(replacement) },
			func() { oldest.state.Load().keep(target, replacement.replaced.Load()) },
			func() { m.handOver(target) },
		},
	}
}

func interruptedSplit() interrupted {
	m, leaves := mapOfLeaves(maxEntries)
	left := leaves[0]
	const middle = maxEntries / 2
	grown := left.newest.Load().with(maxEntries, maxEntries, maxEntries)
	right := &leaf[int, int]{low: middle}
	right.newest.Store(&revision[int, int]{
		keys:   grown.keys[middle:],
		values: grown.values[middle:],
		stamp:  grown.stamp,
	})
	lower := &revision[int, int]{
		keys:   grown.keys[:middle],
		values: grown.values[:middle],
		next:   right,
		stamp:  grown.stamp,
	}

	return interrupted{
		m:      m,
		before: ascending(maxEntries),
		after:  ascending(maxEntries + 1),
		steps: []func(){
			func() { m.publish(left, lower) },
			func() { m.stamp(lower) },
			func() { m.addToIndex(right) },
			func() { m.handOver(left) },
		},
	}
}

func interruptedMerge() interrupted {
	m, leaves := mapOfLeaves(maxEntries, 1, maxMergedEntries-1, maxEntries)
	left, right := leaves[1], leaves[2]
	lower, upper := left.newest.Load(), right.newest.Load()
	merged := &revision[int, int]{
		keys:   slices.Concat(lower.keys, upper.keys),
		values: slices.Concat(lower.values, upper.values),
		next:   upper.next,
		stamp:  new(atomic.Uint64),
	}
	emptied := &revision[int, int]{mergedAway: true, stamp: merged.stamp}

	entries := ascending(2*maxEntries + maxMergedEntries)
	return interrupted{
		m:      m,
		before: entries,
		after:  entries,
		steps: []func(){
			func() { m.publish(left, merged) },
			func() { m.stamp(merged) },
			func() { m.publish(right, emptied) },
			func() { m.removeFromIndex(right) },
			func() { m.handOver(left) },
			func() { m.handOver(right) },
		},
	}
}

func TestStatesInBetween(t *testing.T) {
	writes := []struct {
		name  string
		start func() interrupted
	}{
		{name: "replace", start: interruptedReplace},
		{name: "split", start: interruptedSplit},
		{name: "merge", start: interruptedMerge},
	}
	for _, tc := range writes {
		t.Run(tc.name, func(t *testing.T) {
			for done := range len(tc.start().steps) + 1 {
				requireStateInBetween(t, tc.start(), done, false)
				requireStateInBetween(t, tc.start(), done, true)
			}
		})
	}
}

// requireStateInBetween stops write after done steps, and there takes a snapshot, after a read
// of every key if readFirst is set.
func requireStateInBetween(t *testing.T, write interrupted, done int, readFirst bool) {
	t.Helper()
	isPublished, isStamped := done >= 1, done >= 2
	earlier := hold(write.m, write.before)
	for _, step := range write.steps[:done] {
		step()
	}

	if readFirst {
		current := write.before
		if isPublished {
			current = write.after
		}
		for _, wanted := range write.after {
			wantValue, wantPresent := current.get(wanted.key)
			value, present := write.m.Get(wanted.key)
			require.Equal(t, wantPresent, present, "Get(%d) after %d steps", wanted.key, done)
			require.Equal(t, wantValue, value, "Get(%d) after %d steps", wanted.key, done)
		}
	}

	// Only a stamp, which a read also sets, puts the write before a snapshot.
	during := hold(write.m, write.before)
	if isStamped || (isPublished && readFirst) {
		during = hold(write.m, write.after)
	}

	requireContents(t, earlier.want, earlier.snapshot, 1, maxEntries)
	requireContents(t, during.want, during.snapshot, 1, maxEntries)
	for _, step := range write.steps[done:] {
		step()
	}
	requireContents(t, earlier.want, earlier.snapshot, 1, maxEntries)
	requireContents(t, during.want, during.snapshot, 1, maxEntries)
	requireContents(t, write.after, write.m, 1, maxEntries)

	var layout structure
	layout.check(t, write.m)
}

func TestMergeGivesUp(t *testing.T) {
	pairs := []struct {
		name        string
		left, right int
	}{
		{name: "too many entries", left: 0, right: 1},
		{name: "not neighbors", left: 1, right: 3},
	}
	for _, tc := range pairs {
		t.Run(tc.name, func(t *testing.T) {
			m, leaves := mapOfLeaves(maxMergedEntries, 1, 1, 1)
			root := m.index.Load()
			left, right := leaves[tc.left], leaves[tc.right]
			lower, upper := left.newest.Load(), right.newest.Load()

			m.merge(left, right)
			assert.Same(t, lower, left.newest.Load())
			assert.Same(t, upper, right.newest.Load())
			assert.Same(t, root, m.index.Load())
		})
	}
}

func requireNothingHeld(t *testing.T, m *Map[int, int]) {
	t.Helper()
	assert.Empty(t, *m.snapshots.Load(), "a snapshot is open")

	var layout structure
	for _, target := range layout.check(t, m) {
		require.True(t, target.mu.TryLock(), "a leaf is locked")
		target.mu.Unlock()
	}
}

// runAborted runs body in a goroutine that body may end with a panic or runtime.Goexit.
func runAborted(body func()) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() { _ = recover() }()
		body()
	}()
	<-done
}

func TestAbortedCallbacks(t *testing.T) {
	want := ascending(3 * maxEntries)
	aborts := []struct {
		name  string
		abort func()
	}{
		{name: "panic", abort: func() { panic("abort") }},
		{name: "Goexit", abort: runtime.Goexit},
	}
	for _, tc := range aborts {
		t.Run(tc.name, func(t *testing.T) {
			m, _ := mapOfLeaves(maxEntries, maxEntries, maxEntries)

			// A stored new key would split a leaf.
			for _, key := range []int{0, 3 * maxEntries} {
				runAborted(func() {
					m.Update(key, func(int, bool) (int, Action) {
						tc.abort()
						return -1, Store
					})
				})
				requireNothingHeld(t, m)
			}

			for _, sequence := range []iter.Seq2[int, int]{m.All(), m.From(1), m.Range(1, 9)} {
				runAborted(func() {
					for range sequence {
						tc.abort()
					}
				})
				requireNothingHeld(t, m)
			}
			requireContents(t, want, m, 1, maxEntries)
		})
	}
}

func TestStoppedLoops(t *testing.T) {
	m, _ := mapOfLeaves(maxEntries, maxEntries)
	for _, sequence := range []iter.Seq2[int, int]{m.All(), m.From(1), m.Range(1, maxEntries)} {
		for range sequence {
			break
		}
		requireNothingHeld(t, m)
	}

	next, stop := iter.Pull2(m.All())
	m.Delete(0)
	key, _, ok := next()
	require.True(t, ok)
	assert.Equal(t, 1, key, "the loop started before the first call of next")
	assert.Len(t, *m.snapshots.Load(), 1)
	stop()
	requireNothingHeld(t, m)
}

func TestLoopBodyWrites(t *testing.T) {
	m, _ := mapOfLeaves(maxEntries, maxEntries, maxEntries)
	count := 0
	for key := range m.All() {
		m.Delete(3*maxEntries - 1 - key)
		m.Set(3*maxEntries+key, key)
		count++
	}
	assert.Equal(t, 3*maxEntries, count)
}

func TestUpdateReadsInCallback(t *testing.T) {
	m, _ := mapOfLeaves(maxEntries, maxEntries)
	want := ascending(2 * maxEntries)
	var inside heldSnapshot
	m.Update(1, func(old int, _ bool) (int, Action) {
		requireContents(t, want, m, 1, maxEntries)
		inside = hold(m, want)
		return old + 1, Store
	})

	requireContents(t, want, inside.snapshot, 1, maxEntries)
	requireContents(t, want.set(1, 2), m, 1, maxEntries)
	inside.snapshot.Close()
	requireNothingHeld(t, m)
}

func TestUpdateUnknownAction(t *testing.T) {
	m, _ := mapOfLeaves(1)
	assert.PanicsWithValue(t, "snapmap: Update got unknown Action(3)", func() {
		m.Update(0, func(int, bool) (int, Action) {
			return 7, Remove + 1
		})
	})
	requireContents(t, ascending(1), m, 0, 1)
	requireNothingHeld(t, m)
}

func TestClosedSnapshot(t *testing.T) {
	m, _ := mapOfLeaves(1)
	snapshot := m.Snapshot()
	sequences := map[string]iter.Seq2[int, int]{
		"All":         snapshot.All(),
		"From":        snapshot.From(0),
		"Range":       snapshot.Range(0, 1),
		"empty Range": snapshot.Range(1, 0),
	}
	snapshot.Close()
	snapshot.Close()

	calls := map[string]func(){
		"Get":   func() { snapshot.Get(0) },
		"All":   func() { snapshot.All() },
		"From":  func() { snapshot.From(0) },
		"Range": func() { snapshot.Range(1, 0) },
		"Len":   func() { snapshot.Len() },
	}
	for name, call := range calls {
		assert.PanicsWithValue(t, closedMessage, call, name)
	}
	for name, sequence := range sequences {
		assert.PanicsWithValue(t, closedMessage, func() { collect(sequence) }, "loop over %s", name)
	}
	requireNothingHeld(t, m)
}

func TestSpecialFloatKeys(t *testing.T) {
	var m Map[float64, int]
	negativeZero := math.Copysign(0, -1)
	m.Set(negativeZero, 1)
	m.Set(0, 2)
	m.Set(math.Inf(-1), 3)
	m.Set(math.NaN(), 4)
	m.Set(-math.NaN(), 5)
	// Enough keys to make NaN and zero cross splits and merges.
	for i := range 3 * maxEntries {
		m.Set(float64(i+1), 0)
	}
	for i := range 3 * maxEntries {
		m.Delete(float64(i + 1))
	}

	var keys []float64
	var values []int
	for key, value := range m.From(math.NaN()) {
		keys = append(keys, key)
		values = append(values, value)
	}
	assert.Equal(t, []int{5, 3, 2}, values)
	require.Len(t, keys, 3)
	assert.True(t, math.IsNaN(keys[0]))
	assert.True(t, math.Signbit(keys[2]), "the first zero key was replaced")

	value, present := m.Get(math.NaN())
	assert.True(t, present)
	assert.Equal(t, 5, value)
	value, present = m.Delete(math.NaN())
	assert.True(t, present)
	assert.Equal(t, 5, value)
	_, present = m.Get(math.NaN())
	assert.False(t, present)
}

func TestClosedSnapshotReleasesValues(t *testing.T) {
	type large [1 << 10]byte
	m := new(Map[int, *large])
	weakMap := weak.Make(m)
	var replaced []weak.Pointer[large]
	fill := func() {
		for key := range 3 * maxEntries {
			value := new(large)
			replaced = append(replaced, weak.Make(value))
			m.Set(key, value)
		}
	}
	countAlive := func() int {
		runtime.GC()
		alive := 0
		for _, pointer := range replaced {
			if pointer.Value() != nil {
				alive++
			}
		}
		return alive
	}

	fill()
	snapshot := m.Snapshot()
	fill()
	assert.Equal(t, 6*maxEntries, countAlive(), "the snapshot lost values")
	fill()
	assert.Equal(t, 6*maxEntries, countAlive(), "values between snapshots stayed")

	for key := range 3 * maxEntries {
		m.Delete(key)
	}
	assert.Equal(t, 3*maxEntries, countAlive(), "deleted values stayed")
	snapshot.Close()
	assert.Zero(t, countAlive(), "the closed snapshot kept values")
	runtime.KeepAlive(m)

	runtime.GC()
	assert.Nil(t, weakMap.Value(), "the closed snapshot kept the map")
	runtime.KeepAlive(snapshot)
}
