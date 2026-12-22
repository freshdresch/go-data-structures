package buzztree

import "strings"

type boundKind uint8

const (
	unbounded boundKind = iota
	inclusive
	exclusive
)

// bound is one end of a span. The key counts only if the kind is not unbounded.
type bound struct {
	key  string
	kind boundKind
}

// allowsAbove reports whether key is inside the bound when it is the low end of a span.
func (b bound) allowsAbove(key string) bool {
	switch b.kind {
	case inclusive:
		return key >= b.key
	case exclusive:
		return key > b.key
	default:
		return true
	}
}

// allowsBelow reports whether key is inside the bound when it is the high end of a span.
func (b bound) allowsBelow(key string) bool {
	switch b.kind {
	case inclusive:
		return key <= b.key
	case exclusive:
		return key < b.key
	default:
		return true
	}
}

// isEqualBeforeLow reports whether a key equal to the bound is before the span when the bound is
// its low end.
func (b bound) isEqualBeforeLow() bool {
	return b.kind == exclusive
}

// isEqualWithinHigh reports whether a key equal to the bound is inside the span when the bound is
// its high end.
func (b bound) isEqualWithinHigh() bool {
	return b.kind == inclusive
}

// MapSpan is a live view of the keys in a range. It holds no entries of its own, so it sees later
// changes to the map. The zero MapSpan is empty.
//
// A span keeps its bound keys alive. If a bound is a key that a map returned, the span also keeps
// alive what that key keeps alive.
//
// For concurrent use, a method that looks up entries counts as a read of the map, and so does each
// step of an iterator.
type MapSpan[K ~string, V any] struct {
	source    *Map[K, V] // nil only in the zero MapSpan, which is empty
	low, high bound
}

// span returns the span with no bounds. It panics on a nil map, so that every method that returns
// a span or an iterator panics when it is called and not when the result is used.
func (m *Map[K, V]) span() MapSpan[K, V] {
	if m == nil {
		panic("buzztree: method called on a nil Map")
	}
	return MapSpan[K, V]{source: m}
}

// From returns a view of the keys that are at least low.
func (m *Map[K, V]) From(low K) MapSpan[K, V] {
	return m.span().From(low)
}

// Above returns a view of the keys that are greater than low.
func (m *Map[K, V]) Above(low K) MapSpan[K, V] {
	return m.span().Above(low)
}

// To returns a view of the keys that are at most high.
func (m *Map[K, V]) To(high K) MapSpan[K, V] {
	return m.span().To(high)
}

// Below returns a view of the keys that are less than high.
func (m *Map[K, V]) Below(high K) MapSpan[K, V] {
	return m.span().Below(high)
}

// Prefix returns a view of the keys that start with prefix.
func (m *Map[K, V]) Prefix(prefix K) MapSpan[K, V] {
	return m.span().Prefix(prefix)
}

// From returns a view of the keys in the span that are at least low.
func (s MapSpan[K, V]) From(low K) MapSpan[K, V] {
	return s.narrowLow(bound{key: string(low), kind: inclusive})
}

// Above returns a view of the keys in the span that are greater than low.
func (s MapSpan[K, V]) Above(low K) MapSpan[K, V] {
	return s.narrowLow(bound{key: string(low), kind: exclusive})
}

// To returns a view of the keys in the span that are at most high.
func (s MapSpan[K, V]) To(high K) MapSpan[K, V] {
	return s.narrowHigh(bound{key: string(high), kind: inclusive})
}

// Below returns a view of the keys in the span that are less than high.
func (s MapSpan[K, V]) Below(high K) MapSpan[K, V] {
	return s.narrowHigh(bound{key: string(high), kind: exclusive})
}

// Prefix returns a view of the keys in the span that start with prefix.
func (s MapSpan[K, V]) Prefix(prefix K) MapSpan[K, V] {
	narrowed := s.From(prefix)
	end, hasEnd := prefixEnd(string(prefix))
	if !hasEnd {
		return narrowed
	}
	return narrowed.Below(K(end))
}

// prefixEnd returns the smallest string that is greater than every string that starts with prefix.
// It reports false if there is none.
func prefixEnd(prefix string) (string, bool) {
	last := len(prefix) - 1
	for last >= 0 && prefix[last] == 0xff {
		last--
	}
	if last < 0 {
		return "", false
	}

	end := []byte(prefix[:last+1])
	end[last]++
	return string(end), true
}

// narrowLow returns the span with the stricter of its low bound and low.
func (s MapSpan[K, V]) narrowLow(low bound) MapSpan[K, V] {
	if s.source == nil {
		return s
	}

	order := strings.Compare(low.key, s.low.key)
	isStricterAtSameKey := order == 0 && low.kind == exclusive
	if s.low.kind == unbounded || order > 0 || isStricterAtSameKey {
		s.low = low
	}
	return s
}

// narrowHigh returns the span with the stricter of its high bound and high.
func (s MapSpan[K, V]) narrowHigh(high bound) MapSpan[K, V] {
	if s.source == nil {
		return s
	}

	order := strings.Compare(high.key, s.high.key)
	isStricterAtSameKey := order == 0 && high.kind == exclusive
	if s.high.kind == unbounded || order < 0 || isStricterAtSameKey {
		s.high = high
	}
	return s
}

// lowRank returns the number of keys in the map that are before the low bound.
func (s MapSpan[K, V]) lowRank() int {
	if s.low.kind == unbounded {
		return 0
	}
	return s.source.countBelow(s.low.key, s.low.isEqualBeforeLow())
}

// highRank returns the number of keys in the map that are not after the high bound.
func (s MapSpan[K, V]) highRank() int {
	if s.high.kind == unbounded {
		return s.source.length
	}
	return s.source.countBelow(s.high.key, s.high.isEqualWithinHigh())
}

// Len returns the number of entries in the span. It does not walk the entries.
func (s MapSpan[K, V]) Len() int {
	_, length := s.ranks()
	return length
}

// ranks returns the number of keys in the map that are before the span, and the number of keys in
// the span. Both are 0 for the zero span.
func (s MapSpan[K, V]) ranks() (before, length int) {
	if s.source == nil {
		return 0, 0
	}
	before = s.lowRank()
	return before, max(0, s.highRank()-before)
}

// Min returns the entry with the smallest key in the span. It reports false if the span is empty.
//
// The key can keep up to 20 KiB of key storage alive. To keep a key for a long time, copy it with
// strings.Clone.
func (s MapSpan[K, V]) Min() (K, V, bool) {
	return s.firstEntry(false)
}

// Max returns the entry with the largest key in the span. It reports false if the span is empty.
//
// The key can keep up to 20 KiB of key storage alive. To keep a key for a long time, copy it with
// strings.Clone.
func (s MapSpan[K, V]) Max() (K, V, bool) {
	return s.firstEntry(true)
}

// Nth returns the entry at position i in key order, counted from 0 at the start of the span. It
// panics if i is negative or not less than Len.
//
// The key can keep up to 20 KiB of key storage alive. To keep a key for a long time, copy it with
// strings.Clone.
func (s MapSpan[K, V]) Nth(i int) (K, V) {
	before, length := s.ranks()
	if i < 0 || i >= length {
		panic(outOfRange(i, length))
	}
	return s.source.entryAt(before + i)
}

// Index returns the position of key in key order, counted from 0 at the start of the span. It
// returns -1 if the key is absent or outside the span.
func (s MapSpan[K, V]) Index(key K) int {
	if s.source == nil {
		return -1
	}
	if !s.low.allowsAbove(string(key)) || !s.high.allowsBelow(string(key)) {
		return -1
	}

	index := s.source.Index(key)
	if index < 0 {
		return -1
	}
	return index - s.lowRank()
}
