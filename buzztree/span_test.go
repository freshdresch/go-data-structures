package buzztree

import (
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type narrowingKind int

const (
	narrowFrom narrowingKind = iota
	narrowAbove
	narrowTo
	narrowBelow
	narrowToPrefix
	narrowingKindCount
)

func (k narrowingKind) String() string {
	return [...]string{"From", "Above", "To", "Below", "Prefix"}[k]
}

// narrowing is one call of a method that narrows a span.
type narrowing struct {
	kind narrowingKind
	key  string
}

// allows is the model of a narrowing.
func (n narrowing) allows(key string) bool {
	switch n.kind {
	case narrowFrom:
		return key >= n.key
	case narrowAbove:
		return key > n.key
	case narrowTo:
		return key <= n.key
	case narrowBelow:
		return key < n.key
	default:
		return strings.HasPrefix(key, n.key)
	}
}

func allAllow(narrowings []narrowing, key string) bool {
	for _, narrowed := range narrowings {
		if !narrowed.allows(key) {
			return false
		}
	}
	return true
}

func narrowSpan[K ~string, V any](span MapSpan[K, V], next narrowing) MapSpan[K, V] {
	key := K(next.key)
	switch next.kind {
	case narrowFrom:
		return span.From(key)
	case narrowAbove:
		return span.Above(key)
	case narrowTo:
		return span.To(key)
	case narrowBelow:
		return span.Below(key)
	default:
		return span.Prefix(key)
	}
}

// contents holds the entries that a map or a span should have, in key order.
type contents[V any] struct {
	keys   []string
	values []V
}

// within returns the entries that every narrowing allows. They are next to each other.
func (c contents[V]) within(narrowings []narrowing) contents[V] {
	from := 0
	for from < len(c.keys) && !allAllow(narrowings, c.keys[from]) {
		from++
	}
	to := from
	for to < len(c.keys) && allAllow(narrowings, c.keys[to]) {
		to++
	}
	return contents[V]{keys: c.keys[from:to], values: c.values[from:to]}
}

// checkSpan compares every method of span that reads entries with the entries it should have.
func checkSpan[K ~string, V comparable](
	t *testing.T,
	name string,
	span MapSpan[K, V],
	want contents[V],
) {
	t.Helper()
	checkIterators(t, name, span, want)
	size := len(want.keys)
	if length := span.Len(); length != size {
		require.Failf(t, "wrong length", "%s: got %d, want %d", name, length, size)
	}
	require.Panics(t, func() { span.Nth(-1) }, name)
	require.Panics(t, func() { span.Nth(size) }, name)

	smallest, smallestValue, hasSmallest := span.Min()
	largest, largestValue, hasLargest := span.Max()
	if size == 0 {
		require.False(t, hasSmallest, "Min of %s", name)
		require.False(t, hasLargest, "Max of %s", name)
		return
	}
	require.True(t, hasSmallest, "Min of %s", name)
	require.True(t, hasLargest, "Max of %s", name)
	require.Equal(t, want.keys[0], string(smallest), "Min of %s", name)
	require.Equal(t, want.values[0], smallestValue, "Min of %s", name)
	require.Equal(t, want.keys[size-1], string(largest), "Max of %s", name)
	require.Equal(t, want.values[size-1], largestValue, "Max of %s", name)

	for _, position := range []int{0, size / 3, size / 2, size - 1} {
		key, value := span.Nth(position)
		require.Equal(t, want.keys[position], string(key), "Nth(%d) of %s", position, name)
		require.Equal(t, want.values[position], value, "Nth(%d) of %s", position, name)
		require.Equal(t, position, span.Index(key), "Index(%q) of %s", key, name)
	}
}

// newMapOf returns a map with the given keys, which must be sorted, and its contents.
func newMapOf(keys ...string) (*Map[string, int], contents[int]) {
	tree := &Map[string, int]{}
	whole := contents[int]{keys: keys}
	for value, key := range keys {
		tree.Set(key, value)
		whole.values = append(whole.values, value)
	}
	return tree, whole
}

func TestSpans(t *testing.T) {
	keys := []string{"", "a", "a\x00", "a\xff", "a\xff\xffz", "b", "c", "\xfe", "\xff", "\xff\xffz"}
	tests := []struct {
		name string
		span func(tree *Map[string, int]) MapSpan[string, int]
		want []string
	}{
		{
			name: "half-open range",
			span: func(tree *Map[string, int]) MapSpan[string, int] { return tree.From("a").Below("b") },
			want: []string{"a", "a\x00", "a\xff", "a\xff\xffz"},
		},
		{
			name: "range that holds no possible key",
			span: func(tree *Map[string, int]) MapSpan[string, int] { return tree.From("t").Below("c") },
		},
		{
			name: "bounds that cross with entries between them",
			span: func(tree *Map[string, int]) MapSpan[string, int] { return tree.From("c").Below("a") },
		},
		{
			name: "Below the empty key",
			span: func(tree *Map[string, int]) MapSpan[string, int] { return tree.Below("") },
		},
		{
			name: "To the empty key",
			span: func(tree *Map[string, int]) MapSpan[string, int] { return tree.To("") },
			want: []string{""},
		},
		{
			name: "From the empty key",
			span: func(tree *Map[string, int]) MapSpan[string, int] { return tree.From("") },
			want: keys,
		},
		{
			name: "Above the empty key",
			span: func(tree *Map[string, int]) MapSpan[string, int] { return tree.Above("") },
			want: keys[1:],
		},
		{
			name: "Above the largest key",
			span: func(tree *Map[string, int]) MapSpan[string, int] { return tree.Above("\xff\xffz") },
		},
		{
			name: "looser low bound after a strict one",
			span: func(tree *Map[string, int]) MapSpan[string, int] { return tree.From("c").From("a") },
			want: []string{"c", "\xfe", "\xff", "\xff\xffz"},
		},
		{
			name: "looser high bound after a strict one",
			span: func(tree *Map[string, int]) MapSpan[string, int] { return tree.To("a").To("c") },
			want: []string{"", "a"},
		},
		{
			name: "From after Above with the same key",
			span: func(tree *Map[string, int]) MapSpan[string, int] {
				return tree.Above("c").From("c").Below("\xff")
			},
			want: []string{"\xfe"},
		},
		{
			name: "Above after From with the same key",
			span: func(tree *Map[string, int]) MapSpan[string, int] {
				return tree.From("c").Above("c").Below("\xff")
			},
			want: []string{"\xfe"},
		},
		{
			name: "To after Below with the same key",
			span: func(tree *Map[string, int]) MapSpan[string, int] { return tree.Below("a").To("a") },
			want: []string{""},
		},
		{
			name: "Below after To with the same key",
			span: func(tree *Map[string, int]) MapSpan[string, int] { return tree.To("a").Below("a") },
			want: []string{""},
		},
		{
			name: "Prefix",
			span: func(tree *Map[string, int]) MapSpan[string, int] { return tree.Prefix("a") },
			want: []string{"a", "a\x00", "a\xff", "a\xff\xffz"},
		},
		{
			name: "Prefix that ends in 0xff",
			span: func(tree *Map[string, int]) MapSpan[string, int] { return tree.Prefix("a\xff") },
			want: []string{"a\xff", "a\xff\xffz"},
		},
		{
			name: "Prefix of only 0xff",
			span: func(tree *Map[string, int]) MapSpan[string, int] { return tree.Prefix("\xff") },
			want: []string{"\xff", "\xff\xffz"},
		},
		{
			name: "empty Prefix",
			span: func(tree *Map[string, int]) MapSpan[string, int] { return tree.Prefix("") },
			want: keys,
		},
		{
			name: "Prefix does not widen a span",
			span: func(tree *Map[string, int]) MapSpan[string, int] {
				return tree.Above("a").To("a\xff").Prefix("a")
			},
			want: []string{"a\x00", "a\xff"},
		},
		{
			name: "zero span",
			span: func(*Map[string, int]) MapSpan[string, int] { return MapSpan[string, int]{} },
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tree, _ := newMapOf(keys...)
			span := tc.span(tree)
			want := contents[int]{keys: tc.want}
			for _, key := range tc.want {
				want.values = append(want.values, slices.Index(keys, key))
			}
			checkSpan(t, tc.name, span, want)
			for _, key := range keys {
				assert.Equal(t, slices.Index(tc.want, key), span.Index(key), "Index(%q)", key)
			}
		})
	}
}

func TestSpanBoundsOnOneKey(t *testing.T) {
	present, _ := newMapOf("a", "b", "c")
	absent, _ := newMapOf("a", "c")
	for _, low := range []narrowingKind{narrowFrom, narrowAbove} {
		for _, high := range []narrowingKind{narrowTo, narrowBelow} {
			name := low.String() + " and " + high.String()
			span := func(tree *Map[string, int]) MapSpan[string, int] {
				lowOnly := narrowSpan(tree.span(), narrowing{kind: low, key: "b"})
				return narrowSpan(lowOnly, narrowing{kind: high, key: "b"})
			}
			checkSpan(t, name+", absent", span(absent), contents[int]{})
			assert.Equal(t, -1, span(absent).Index("b"), name)

			var want contents[int]
			if low == narrowFrom && high == narrowTo {
				want = contents[int]{keys: []string{"b"}, values: []int{1}}
			}
			checkSpan(t, name+", present", span(present), want)
		}
	}
}

func TestNarrowingZeroSpanGivesEmptySpan(t *testing.T) {
	var zero MapSpan[string, int]
	for kind := range narrowingKindCount {
		checkSpan(t, kind.String(), narrowSpan(zero, narrowing{kind: kind, key: "a"}), contents[int]{})
	}
}

func TestSpanSeesLaterChanges(t *testing.T) {
	var tree Map[string, int]
	span := tree.From("b")
	entries := span.All()
	checkSpan(t, "empty map", span, contents[int]{})

	tree.Set("a", 0)
	tree.Set("b", 1)
	tree.Set("c", 2)
	checkSpan(t, "after inserts", span, contents[int]{keys: []string{"b", "c"}, values: []int{1, 2}})
	for range 2 {
		var keys []string
		for key := range entries {
			keys = append(keys, key)
		}
		assert.Equal(t, []string{"b", "c"}, keys, "each use starts from the beginning")
	}
}

// A walk would allocate its path.
func TestSpanLenAllocatesNothing(t *testing.T) {
	tree := newSortedMap(10 * maxEntries)
	require.Equal(t, 1, tree.height)
	span := tree.From(sortedKey(maxEntries / 2)).Below(sortedKey(9 * maxEntries))

	var length int
	allocations := testing.AllocsPerRun(10, func() { length = span.Len() })

	assert.Zero(t, allocations)
	assert.Equal(t, 9*maxEntries-maxEntries/2, length)
}

func TestSpanNthPanicsOutOfRange(t *testing.T) {
	tree := newSortedMap(5)
	span := tree.From(sortedKey(2))
	assert.PanicsWithValue(t, "buzztree: index 3 is out of range for length 3", func() {
		span.Nth(3)
	})
}
