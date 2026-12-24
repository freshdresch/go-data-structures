package concurrentmap

import (
	"iter"
	"slices"
	"sync"

	"github.com/tidwall/btree"
	"github.com/zhangyunhao116/skipmap"

	"github.com/freshdresch/go-data-structures/snapmap"
)

type orderedMap interface {
	get(key string) (int, bool)
	set(key string, value int)
	remove(key string)
}

type snapshotter interface {
	orderedMap
	// scan visits up to limit entries, which must be positive, from the first key not below from.
	scan(from string, limit int, visit func(key string, value int))
	takeSnapshot() snapshotView
}

type snapshotView interface {
	scan(from string, limit int, visit func(key string, value int))
	close()
}

type implementation struct {
	name   string
	newMap func() orderedMap
}

func implementations() []implementation {
	return []implementation{
		{name: "snapmap", newMap: func() orderedMap {
			return new(snapmapMap)
		}},
		{name: "lockedbtree", newMap: func() orderedMap {
			return new(lockedBTree)
		}},
		{name: "copiedbtree", newMap: func() orderedMap {
			return new(copiedBTree)
		}},
		{name: "skipmap", newMap: func() orderedMap {
			return skipmapMap{entries: skipmap.New[string, int]()}
		}},
	}
}

// snapshotters returns the implementations whose maps are a snapshotter.
func snapshotters() []implementation {
	return slices.DeleteFunc(implementations(), func(impl implementation) bool {
		_, ok := impl.newMap().(snapshotter)
		return !ok
	})
}

type snapmapMap struct {
	entries snapmap.Map[string, int]
}

func (m *snapmapMap) get(key string) (int, bool) {
	return m.entries.Get(key)
}

func (m *snapmapMap) set(key string, value int) {
	m.entries.Set(key, value)
}

func (m *snapmapMap) remove(key string) {
	m.entries.Delete(key)
}

func (m *snapmapMap) scan(from string, limit int, visit func(string, int)) {
	visitUpTo(m.entries.From(from), limit, visit)
}

func (m *snapmapMap) takeSnapshot() snapshotView {
	return snapmapView{snapshot: m.entries.Snapshot()}
}

type snapmapView struct {
	snapshot *snapmap.Snapshot[string, int]
}

func (v snapmapView) scan(from string, limit int, visit func(string, int)) {
	visitUpTo(v.snapshot.From(from), limit, visit)
}

func (v snapmapView) close() {
	v.snapshot.Close()
}

func visitUpTo(entries iter.Seq2[string, int], limit int, visit func(string, int)) {
	visited := 0
	for key, value := range entries {
		visit(key, value)
		visited++
		if visited == limit {
			return
		}
	}
}

type lockedBTree struct {
	mu   sync.RWMutex
	tree btree.Map[string, int]
}

func (m *lockedBTree) get(key string) (int, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.tree.Get(key)
}

func (m *lockedBTree) set(key string, value int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.tree.Set(key, value)
}

func (m *lockedBTree) remove(key string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.tree.Delete(key)
}

func (m *lockedBTree) scan(from string, limit int, visit func(string, int)) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	ascendUpTo(&m.tree, from, limit, visit)
}

func (m *lockedBTree) takeSnapshot() snapshotView {
	return btreeView{tree: m.copyTree()}
}

func (m *lockedBTree) copyTree() *btree.Map[string, int] {
	// Copy also gives the original a new copy-on-write ID, so it needs the write lock.
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.tree.Copy()
}

type copiedBTree struct {
	lockedBTree
}

func (m *copiedBTree) scan(from string, limit int, visit func(string, int)) {
	ascendUpTo(m.copyTree(), from, limit, visit)
}

type btreeView struct {
	tree *btree.Map[string, int]
}

func (v btreeView) scan(from string, limit int, visit func(string, int)) {
	ascendUpTo(v.tree, from, limit, visit)
}

// close does nothing, because the garbage collector frees a copy.
func (v btreeView) close() {}

func ascendUpTo(
	tree *btree.Map[string, int],
	from string,
	limit int,
	visit func(string, int),
) {
	visited := 0
	tree.Ascend(from, func(key string, value int) bool {
		visit(key, value)
		visited++
		return visited < limit
	})
}

type skipmapMap struct {
	entries *skipmap.OrderedMap[string, int]
}

func (m skipmapMap) get(key string) (int, bool) {
	return m.entries.Load(key)
}

func (m skipmapMap) set(key string, value int) {
	m.entries.Store(key, value)
}

func (m skipmapMap) remove(key string) {
	m.entries.Delete(key)
}
