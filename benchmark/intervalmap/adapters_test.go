package intervalmap

import (
	"cmp"

	gaissmai "github.com/gaissmai/interval"
	intervalst "github.com/rdleal/intervalst/interval"
	zyedidia "github.com/zyedidia/generic/interval"
	"go.etcd.io/etcd/pkg/v3/adt"

	"github.com/freshdresch/go-data-structures/intervalmap"
)

// rangeMap is what the benchmarks need of a library. Ranges are half-open, and both queries visit
// every result and add up the values.
type rangeMap[K any] interface {
	Set(low, high K, value int64)
	Delete(low, high K)
	Overlapping(low, high K) (count int, sum int64)
	Containing(key K) (count int, sum int64)
}

type implementation[K any] struct {
	name   string
	newMap func() rangeMap[K]
	// oneRangePerLow marks a library that cannot hold two ranges with the same low.
	oneRangePerLow bool
}

func intImplementations() []implementation[int64] {
	return []implementation[int64]{
		{name: "intervalmap", newMap: newOwnMap[int64]},
		{name: "gaissmai", newMap: newGaissmai},
		{name: "intervalst", newMap: newIntIntervalst},
		{name: "zyedidia", newMap: newIntZyedidia, oneRangePerLow: true},
		{name: "etcd", newMap: newIntEtcd},
	}
}

// gaissmai has no string keys.
func stringImplementations() []implementation[string] {
	return []implementation[string]{
		{name: "intervalmap", newMap: newOwnMap[string]},
		{name: "intervalst", newMap: newStringIntervalst},
		{name: "zyedidia", newMap: newStringZyedidia, oneRangePerLow: true},
		{name: "etcd", newMap: newStringEtcd},
	}
}

type ownMap[K cmp.Ordered] struct {
	ranges intervalmap.Map[K, int64]
}

func newOwnMap[K cmp.Ordered]() rangeMap[K] {
	return &ownMap[K]{}
}

func (m *ownMap[K]) Set(low, high K, value int64) {
	m.ranges.Set(low, high, value)
}

func (m *ownMap[K]) Delete(low, high K) {
	m.ranges.Delete(low, high)
}

func (m *ownMap[K]) Overlapping(low, high K) (count int, sum int64) {
	for _, value := range m.ranges.Overlapping(low, high) {
		count++
		sum += value
	}
	return count, sum
}

func (m *ownMap[K]) Containing(key K) (count int, sum int64) {
	for _, value := range m.ranges.Containing(key) {
		count++
		sum += value
	}
	return count, sum
}

// gaissmaiBounds holds inclusive bounds. The keys are never negative, so converting them to
// unsigned keeps their order.
type gaissmaiBounds struct {
	first, last int64
}

func (bounds gaissmaiBounds) Bounds() (uint8, gaissmai.Uint128, gaissmai.Uint128) {
	first := gaissmai.Uint128{Lo: uint64(bounds.first)}
	last := gaissmai.Uint128{Lo: uint64(bounds.last)}
	return 0, first, last
}

type gaissmaiItem struct {
	gaissmaiBounds
	value int64
}

type gaissmaiMap struct {
	tree gaissmai.Tree[*gaissmaiItem]
}

func newGaissmai() rangeMap[int64] {
	return &gaissmaiMap{}
}

func (m *gaissmaiMap) Set(low, high, value int64) {
	m.tree.Insert(&gaissmaiItem{
		gaissmaiBounds: gaissmaiBounds{first: low, last: high - 1},
		value:          value,
	})
}

func (m *gaissmaiMap) Delete(low, high int64) {
	m.tree.Delete(gaissmaiBounds{first: low, last: high - 1})
}

func (m *gaissmaiMap) Overlapping(low, high int64) (count int, sum int64) {
	return m.visit(gaissmaiBounds{first: low, last: high - 1})
}

func (m *gaissmaiMap) Containing(key int64) (count int, sum int64) {
	return m.visit(gaissmaiBounds{first: key, last: key})
}

func (m *gaissmaiMap) visit(query gaissmaiBounds) (count int, sum int64) {
	for item := range m.tree.Overlapping(query) {
		count++
		sum += item.value
	}
	return count, sum
}

// intervalstMap stores inclusive bounds of type B for half-open ranges of type K. lowBound of a
// key is also the bound that a point query for the key needs.
type intervalstMap[K, B any] struct {
	tree      *intervalst.SearchTree[int64, B]
	lowBound  func(K) B
	highBound func(K) B
}

func newIntervalst[K, B any](
	compare intervalst.CmpFunc[B],
	lowBound func(K) B,
	highBound func(K) B,
) rangeMap[K] {
	return &intervalstMap[K, B]{
		tree: intervalst.NewSearchTreeWithOptions[int64](
			compare,
			intervalst.TreeWithIntervalPoint(),
		),
		lowBound:  lowBound,
		highBound: highBound,
	}
}

func newIntIntervalst() rangeMap[int64] {
	return newIntervalst(
		cmp.Compare[int64],
		func(low int64) int64 { return low },
		func(high int64) int64 { return high - 1 },
	)
}

// stringBound makes the library's inclusive comparisons exact for half-open string ranges, which
// have no last key: the end at a key sorts just before the start at that key.
type stringBound struct {
	key  string
	side int8
}

const (
	endSide   int8 = -1
	startSide int8 = 0
)

func compareStringBounds(a, b stringBound) int {
	if order := cmp.Compare(a.key, b.key); order != 0 {
		return order
	}
	return cmp.Compare(a.side, b.side)
}

func newStringIntervalst() rangeMap[string] {
	return newIntervalst(
		compareStringBounds,
		func(low string) stringBound { return stringBound{key: low, side: startSide} },
		func(high string) stringBound { return stringBound{key: high, side: endSide} },
	)
}

func (m *intervalstMap[K, B]) Set(low, high K, value int64) {
	if err := m.tree.Insert(m.lowBound(low), m.highBound(high), value); err != nil {
		panic(err)
	}
}

func (m *intervalstMap[K, B]) Delete(low, high K) {
	if err := m.tree.Delete(m.lowBound(low), m.highBound(high)); err != nil {
		panic(err)
	}
}

func (m *intervalstMap[K, B]) Overlapping(low, high K) (count int, sum int64) {
	values, _ := m.tree.AllIntersections(m.lowBound(low), m.highBound(high))
	return tally(values)
}

func (m *intervalstMap[K, B]) Containing(key K) (count int, sum int64) {
	point := m.lowBound(key)
	values, _ := m.tree.AllIntersections(point, point)
	return tally(values)
}

func tally(values []int64) (count int, sum int64) {
	for _, value := range values {
		sum += value
	}
	return len(values), sum
}

type zyedidiaMap[K cmp.Ordered] struct {
	tree *zyedidia.Tree[K, int64]
	// after returns the smallest key above key, to make a range that holds only key.
	after func(key K) K
}

func newIntZyedidia() rangeMap[int64] {
	return &zyedidiaMap[int64]{
		tree:  zyedidia.New[int64, int64](),
		after: func(key int64) int64 { return key + 1 },
	}
}

func newStringZyedidia() rangeMap[string] {
	return &zyedidiaMap[string]{
		tree:  zyedidia.New[string, int64](),
		after: func(key string) string { return key + "\x00" },
	}
}

func (m *zyedidiaMap[K]) Set(low, high K, value int64) {
	m.tree.Put(low, high, value)
}

// The library identifies a range by its low alone.
func (m *zyedidiaMap[K]) Delete(low, _ K) {
	m.tree.Remove(low)
}

func (m *zyedidiaMap[K]) Overlapping(low, high K) (count int, sum int64) {
	found := m.tree.Overlaps(low, high)
	for _, entry := range found {
		sum += entry.Val
	}
	return len(found), sum
}

func (m *zyedidiaMap[K]) Containing(key K) (count int, sum int64) {
	return m.Overlapping(key, m.after(key))
}

type etcdMap[K any] struct {
	tree     adt.IntervalTree
	interval func(low, high K) adt.Interval
	point    func(key K) adt.Interval
}

func newIntEtcd() rangeMap[int64] {
	return &etcdMap[int64]{
		tree:     adt.NewIntervalTree(),
		interval: adt.NewInt64Interval,
		point:    adt.NewInt64Point,
	}
}

func newStringEtcd() rangeMap[string] {
	return &etcdMap[string]{
		tree:     adt.NewIntervalTree(),
		interval: adt.NewStringInterval,
		point:    adt.NewStringPoint,
	}
}

func (m *etcdMap[K]) Set(low, high K, value int64) {
	m.tree.Insert(m.interval(low, high), value)
}

func (m *etcdMap[K]) Delete(low, high K) {
	m.tree.Delete(m.interval(low, high))
}

func (m *etcdMap[K]) Overlapping(low, high K) (count int, sum int64) {
	return m.visit(m.interval(low, high))
}

func (m *etcdMap[K]) Containing(key K) (count int, sum int64) {
	return m.visit(m.point(key))
}

func (m *etcdMap[K]) visit(query adt.Interval) (count int, sum int64) {
	m.tree.Visit(query, func(entry *adt.IntervalValue) bool {
		value, ok := entry.Val.(int64)
		if !ok {
			panic("etcd: a value is not an int64")
		}
		count++
		sum += value
		return true
	})
	return count, sum
}
