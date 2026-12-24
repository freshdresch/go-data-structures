package buzztree

import (
	"fmt"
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

type narrowing struct {
	kind narrowingKind
	key  string
}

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

type narrowings []narrowing

func (n narrowings) allow(key string) bool {
	return !slices.ContainsFunc(n, func(narrowed narrowing) bool { return !narrowed.allows(key) })
}

func (n narrowings) String() string {
	var text strings.Builder
	for _, narrowed := range n {
		fmt.Fprintf(&text, ".%s(%q)", narrowed.kind, narrowed.key)
	}
	return text.String()
}

func narrowSpan[K ~string, V any](span MapSpan[K, V], bounds narrowings) MapSpan[K, V] {
	for _, next := range bounds {
		key := K(next.key)
		switch next.kind {
		case narrowFrom:
			span = span.From(key)
		case narrowAbove:
			span = span.Above(key)
		case narrowTo:
			span = span.To(key)
		case narrowBelow:
			span = span.Below(key)
		default:
			span = span.Prefix(key)
		}
	}
	return span
}

// within returns one range, because the entries that every narrowing allows are next to each other.
func (c *contents[V]) within(bounds narrowings) contents[V] {
	from := 0
	for from < len(c.keys) && !bounds.allow(c.keys[from]) {
		from++
	}
	to := from
	for to < len(c.keys) && bounds.allow(c.keys[to]) {
		to++
	}
	return contents[V]{keys: c.keys[from:to], values: c.values[from:to]}
}

func TestSpans(t *testing.T) {
	keys := []string{"", "a", "a\x00", "a\xff", "a\xff\xffz", "c", "\xfe", "\xff", "\xff\xffz"}
	var tree Map[string, int]
	var whole contents[int]
	for value, key := range keys {
		tree.Set(key, value)
		whole.set(key, value)
	}

	var bounds narrowings
	for _, key := range append([]string{"b"}, keys...) {
		for kind := range narrowingKindCount {
			bounds = append(bounds, narrowing{kind: kind, key: key})
		}
	}
	for _, first := range bounds {
		for _, second := range bounds {
			both := narrowings{first, second}
			span, want := narrowSpan(tree.span(), both), whole.within(both)
			checkView(t, both.String(), span, want)
			require.Panics(t, func() { span.Nth(-1) }, both)
			require.Panics(t, func() { span.Nth(span.Len()) }, both)
			for _, key := range append(keys, "b") {
				require.Equal(t, slices.Index(want.keys, key), span.Index(key), "%q in %s", key, both)
			}
		}
		zero := narrowSpan(MapSpan[string, int]{}, narrowings{first})
		checkView(t, "zero span", zero, contents[int]{})
		assert.Equal(t, -1, zero.Index("a"))
	}
}

func TestSpanSeesLaterChanges(t *testing.T) {
	var tree Map[string, int]
	span := tree.From("b")
	entries := span.All()
	checkView(t, "empty map", span, contents[int]{})

	tree.Set("a", 0)
	tree.Set("b", 1)
	tree.Set("c", 2)
	checkView(t, "after inserts", span, contents[int]{keys: []string{"b", "c"}, values: []int{1, 2}})
	for range 2 {
		var keys []string
		for key := range entries {
			keys = append(keys, key)
		}
		assert.Equal(t, []string{"b", "c"}, keys, "each use starts from the beginning")
	}
}
