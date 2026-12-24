package snapmap

import (
	"cmp"
	"iter"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

type entry struct {
	key   int
	value int
}

// model is what a map must hold, in ascending order.
type model []entry

func ascending(count int) model {
	entries := make(model, count)
	for i := range entries {
		entries[i] = entry{key: i, value: i}
	}
	return entries
}

func (md model) find(key int) (int, bool) {
	return slices.BinarySearchFunc(md, key, func(item entry, key int) int {
		return cmp.Compare(item.key, key)
	})
}

func (md model) get(key int) (int, bool) {
	position, present := md.find(key)
	if !present {
		return 0, false
	}
	return md[position].value, true
}

func (md model) set(key, value int) model {
	position, present := md.find(key)
	if present {
		md[position].value = value
		return md
	}
	return slices.Insert(md, position, entry{key: key, value: value})
}

func (md model) remove(key int) model {
	position, present := md.find(key)
	if !present {
		return md
	}
	return slices.Delete(md, position, position+1)
}

type reader interface {
	Get(key int) (int, bool)
	All() iter.Seq2[int, int]
	From(low int) iter.Seq2[int, int]
	Range(low, high int) iter.Seq2[int, int]
}

func collect(sequence iter.Seq2[int, int]) model {
	var entries model
	for key, value := range sequence {
		entries = append(entries, entry{key: key, value: value})
	}
	return entries
}

func requireEntries(t *testing.T, want model, sequence iter.Seq2[int, int], label string) {
	t.Helper()
	got := collect(sequence)
	if !slices.Equal(want, got) {
		require.Equal(t, want, got, label)
	}
}

// requireContents checks every method that reads, with the keys around low and high as probes.
func requireContents(t *testing.T, want model, view reader, low, high int) {
	t.Helper()
	requireEntries(t, want, view.All(), "All")

	first, _ := want.find(low)
	requireEntries(t, want[first:], view.From(low), "From")
	last, _ := want.find(high)
	requireEntries(t, want[first:max(first, last)], view.Range(low, high), "Range")

	for _, key := range []int{low - 1, low, high, high + 1} {
		wantValue, wantPresent := want.get(key)
		value, present := view.Get(key)
		require.Equal(t, wantPresent, present, "Get(%d)", key)
		require.Equal(t, wantValue, value, "Get(%d)", key)
	}

	if snapshot, ok := view.(*Snapshot[int, int]); ok {
		require.Equal(t, len(want), snapshot.Len())
	}
}

// structure checks the leaves and the index of a map that no one is writing to.
type structure struct {
	stamps map[*leaf[int, int]]uint64
}

func (s *structure) check(t *testing.T, m *Map[int, int]) []*leaf[int, int] {
	t.Helper()
	root := m.index.Load()
	if root == nil {
		return nil
	}
	if s.stamps == nil {
		s.stamps = make(map[*leaf[int, int]]uint64)
	}

	indexed, _ := indexedLeaves(t, root)
	require.True(t, root.children == nil || len(root.children) > 1, "root has one child")

	current := root.firstLeaf()
	for i, expected := range indexed {
		require.Same(t, expected, current, "leaf %d of the index", i)
		newest := current.newest.Load()
		stamp := newest.stamp.Load()
		require.Positive(t, stamp)
		require.GreaterOrEqual(t, stamp, s.stamps[current])
		require.LessOrEqual(t, stamp, m.clock.Load())
		s.stamps[current] = stamp

		require.Nil(t, newest.replaced.Load())
		require.False(t, newest.mergedAway)
		require.LessOrEqual(t, len(newest.keys), maxEntries)
		require.Len(t, newest.values, len(newest.keys))
		for position, key := range newest.keys {
			isOrdered := position == 0 || newest.keys[position-1] < key
			isAboveLow := i == 0 || key >= current.low
			isBelowNext := newest.next == nil || key < newest.next.low
			if !isOrdered || !isAboveLow || !isBelowNext {
				require.Fail(t, "misplaced key", "key %d in leaf %d: %v", key, i, newest.keys)
			}
		}
		current = newest.next
	}
	require.Nil(t, current, "leaf missing from the index")
	return indexed
}

func indexedLeaves(t *testing.T, n *node[int, int]) (leaves []*leaf[int, int], height int) {
	t.Helper()
	require.NotEmpty(t, n.lows)
	require.LessOrEqual(t, len(n.lows), maxChildren)
	if n.children == nil {
		require.Len(t, n.leaves, len(n.lows))
		for i, child := range n.leaves {
			require.Equal(t, child.low, n.lows[i])
		}
		return n.leaves, 1
	}

	require.Len(t, n.children, len(n.lows))
	for i, child := range n.children {
		require.Equal(t, child.lows[0], n.lows[i])
		below, childHeight := indexedLeaves(t, child)
		require.True(t, i == 0 || childHeight == height, "uneven index")
		leaves, height = append(leaves, below...), childHeight
	}
	return leaves, height + 1
}

type heldSnapshot struct {
	snapshot *Snapshot[int, int]
	want     model
}

func hold(m *Map[int, int], want model) heldSnapshot {
	return heldSnapshot{snapshot: m.Snapshot(), want: slices.Clone(want)}
}

func FuzzMap(f *testing.F) {
	seeds, steps := 40, 300
	if testing.Short() {
		seeds, steps = 5, 300
	}
	for seed := range seeds {
		random := rand.New(rand.NewPCG(uint64(seed), 0))
		program := make([]byte, 3*steps)
		for i := range program {
			program[i] = byte(random.Uint32())
		}
		f.Add(program)
	}

	f.Fuzz(func(t *testing.T, program []byte) {
		var m Map[int, int]
		var want model
		var held []heldSnapshot
		var layout structure

		for step := 0; len(program) >= 3; step++ {
			operation, region, offset := program[0], int(program[1]), int(program[2])
			program = program[3:]
			key := region%32*maxEntries/4 + offset%maxEntries

			switch operation % 12 {
			case 0, 1:
				m.Set(key, step)
				want = want.set(key, step)
			case 2, 3:
				want = requireDelete(t, &m, want, key)
			case 4:
				want = requireUpdate(t, &m, want, key, Action(offset%3), step)
			case 5, 6:
				for i := range 2 * maxEntries {
					m.Set(key+i, step)
					want = want.set(key+i, step)
				}
			case 7, 8:
				for i := range 3 * maxEntries {
					want = requireDelete(t, &m, want, key+i)
				}
			case 9:
				held = append(held, hold(&m, want))
			case 10:
				if len(held) > 0 {
					position := offset % len(held)
					held[position].snapshot.Close()
					held = slices.Delete(held, position, position+1)
				}
			case 11:
				if len(held) > 0 {
					chosen := held[offset%len(held)]
					requireContents(t, chosen.want, chosen.snapshot, key, key+region)
				}
			}

			layout.check(t, &m)
			requireContents(t, want, &m, key, key+offset-maxEntries)
		}

		for _, old := range held {
			requireContents(t, old.want, old.snapshot, 0, maxEntries)
			old.snapshot.Close()
		}
		if m.snapshots.Load() != nil {
			require.Empty(t, *m.snapshots.Load())
		}
	})
}

func requireDelete(t *testing.T, m *Map[int, int], want model, key int) model {
	t.Helper()
	wantValue, wantPresent := want.get(key)
	value, present := m.Delete(key)
	require.Equal(t, wantPresent, present, "Delete(%d)", key)
	require.Equal(t, wantValue, value, "Delete(%d)", key)
	return want.remove(key)
}

func requireUpdate(
	t *testing.T,
	m *Map[int, int],
	want model,
	key int,
	action Action,
	next int,
) model {
	t.Helper()
	wantValue, wantPresent := want.get(key)
	m.Update(key, func(old int, present bool) (int, Action) {
		require.Equal(t, wantPresent, present, "Update(%d)", key)
		require.Equal(t, wantValue, old, "Update(%d)", key)
		return next, action
	})

	switch action {
	case Store:
		return want.set(key, next)
	case Remove:
		return want.remove(key)
	default:
		return want
	}
}
