package buzztree

import (
	"slices"
	"strings"
	"unsafe"
)

const (
	maxEntries = 64 // entries in a leaf

	// A smaller leaf merges with a neighbor if the result has at most maxMergedEntries.
	minEntries       = maxEntries / 4
	maxMergedEntries = maxEntries * 3 / 4

	// smallLeafCapacity is the number of entries for which a new small leaf has room.
	smallLeafCapacity = 4

	maxInlineKeySize = 256
	longKeyMarker    = maxInlineKeySize + 1

	// maxBufferGrowthPercent limits a buffer sized for growth, relative to the bytes it must hold.
	maxBufferGrowthPercent = 150
)

// owner identifies the map that may write to a node in place. It must not be empty, because Go
// can give every zero-size allocation the same address.
type owner struct{ _ byte }

// keyRef locates a key. When length is longKeyMarker, offset is an index into leaf.longKeys.
type keyRef struct{ offset, length uint32 }

// leaf holds entries in key order. The heads, refs, and values always have the same length, and
// every slot past it is zero, so that the garbage collector can free what deleted entries used.
//
// The bytes in the buffer never change, and only one leaf can append to a buffer. Any other leaf
// that shares it has a slice with no spare capacity. Keys that the map returned can therefore
// point into the buffer.
//
// Every field with a pointer comes first, because the garbage collector scans a value only up to
// its last pointer.
type leaf[V any] struct {
	owner        *owner
	buffer       []byte
	longKeys     []string // an empty string is a free place
	values       []V
	heads        []uint64
	refs         []keyRef
	liveBytes    int  // bytes in buffer that belong to keys in the leaf
	prefixLength int  // common prefix of the first and last keys
	small        bool // the slices grow and do not belong to a fixedLeaf
}

// fixedLeaf is a leaf and its arrays in one allocation. The slices of the leaf point into them.
type fixedLeaf[V any] struct {
	leaf[V]
	headArray  [maxEntries]uint64
	refArray   [maxEntries]keyRef
	valueArray [maxEntries]V
}

func newFixedLeaf[V any](owner *owner) *leaf[V] {
	fixed := &fixedLeaf[V]{}
	fixed.owner = owner
	fixed.heads = fixed.headArray[:0]
	fixed.refs = fixed.refArray[:0]
	fixed.values = fixed.valueArray[:0]
	return &fixed.leaf
}

func newSmallLeaf[V any](owner *owner, capacity int) *leaf[V] {
	return &leaf[V]{
		owner:  owner,
		values: make([]V, 0, capacity),
		heads:  make([]uint64, 0, capacity),
		refs:   make([]keyRef, 0, capacity),
		small:  true,
	}
}

// The spare quarter keeps steady deletes and inserts from copying the buffer each time.
func sizeWithSpareQuarter(need int) int {
	return need + need/4
}

// sizeForGrowth assumes that the keys to come are as long on average as the count keys in need.
func sizeForGrowth(need, count, slots int) int {
	limit := need * maxBufferGrowthPercent / 100
	fullLeaf := need * slots / count
	return max(sizeWithSpareQuarter(need), min(limit, fullLeaf))
}

func isInline(key string) bool {
	return len(key) <= maxInlineKeySize
}

// copyLeaf returns a copy of source that shares only the memory of the keys.
func copyLeaf[V any](source *leaf[V], owner *owner) *leaf[V] {
	var result *leaf[V]
	if source.small {
		result = newSmallLeaf[V](owner, cap(source.heads))
	} else {
		result = newFixedLeaf[V](owner)
	}
	result.fillFrom(source)
	return result
}

// convertToFixed returns a fixed-size leaf with the entries of a small leaf. If source belongs to
// owner, the caller must drop it, because the result takes over the spare room in its buffer.
func convertToFixed[V any](source *leaf[V], owner *owner) *leaf[V] {
	result := newFixedLeaf[V](owner)
	result.fillFrom(source)
	if source.owner == owner {
		result.buffer = source.buffer
	}
	return result
}

// fillFrom gives an empty leaf the entries of source. Its slice of the buffer has no spare
// capacity, so an append copies the buffer.
func (l *leaf[V]) fillFrom(source *leaf[V]) {
	l.buffer = slices.Clip(source.buffer)
	l.longKeys = slices.Clone(source.longKeys)
	l.values = append(l.values, source.values...)
	l.heads = append(l.heads, source.heads...)
	l.refs = append(l.refs, source.refs...)
	l.liveBytes = source.liveBytes
	l.prefixLength = source.prefixLength
}

// newLeafFromRange returns a fixed-size leaf with the entries of source in [from, to).
func newLeafFromRange[V any](source *leaf[V], from, to int, owner *owner) *leaf[V] {
	result := newFixedLeaf[V](owner)
	size := sizeForGrowth(source.inlineBytes(from, to), to-from, maxEntries)
	result.buffer = make([]byte, 0, size)
	result.appendEntries(source, from, to)
	result.resetPrefix()
	return result
}

// mergeLeaves only reads left and right, because other maps can share them.
func mergeLeaves[V any](left, right *leaf[V], owner *owner) *leaf[V] {
	result := newFixedLeaf[V](owner)
	result.buffer = make([]byte, 0, sizeWithSpareQuarter(left.liveBytes+right.liveBytes))
	result.appendEntries(left, 0, len(left.heads))
	result.appendEntries(right, 0, len(right.heads))
	result.resetPrefix()
	return result
}

// key returns the key at index without a copy. The string stays valid after any later change,
// because the memory it points to never changes.
func (l *leaf[V]) key(index int) string {
	ref := l.refs[index]
	switch ref.length {
	case longKeyMarker:
		return l.longKeys[ref.offset]
	case 0:
		// The offset can equal the length of the buffer, where taking an address panics.
		return ""
	default:
		return unsafe.String(&l.buffer[ref.offset], int(ref.length))
	}
}

// find returns the index of key, or the index where it belongs. The leaf must not be empty.
func (l *leaf[V]) find(key string) (index int, found bool) {
	prefix := l.key(0)[:l.prefixLength]
	if !strings.HasPrefix(key, prefix) {
		if key < prefix {
			return 0, false
		}
		return len(l.heads), false
	}

	low, high := equalRun(l.heads, head(key[l.prefixLength:]))
	for low < high {
		middle := int(uint(low+high) >> 1)
		order := strings.Compare(l.key(middle), key)
		if order == 0 {
			return middle, true
		}
		if order < 0 {
			low = middle + 1
		} else {
			high = middle
		}
	}
	return low, false
}

// countBelow returns the number of keys in the leaf that are less than key, or at most key if
// orEqual is set. The leaf must not be empty.
func (l *leaf[V]) countBelow(key string, orEqual bool) int {
	count, found := l.find(key)
	if found && orEqual {
		count++
	}
	return count
}

// insertAt adds an entry at index. The leaf must have fewer than maxEntries entries.
func (l *leaf[V]) insertAt(index int, key string, value V) {
	if len(l.heads) == cap(l.heads) {
		l.growSlots()
	}
	ref := l.storeKey(key)

	l.heads = openSlot(l.heads, index)
	l.refs = openSlot(l.refs, index)
	l.values = openSlot(l.values, index)
	l.refs[index] = ref
	l.values[index] = value

	isEdge := index == 0 || index == len(l.heads)-1
	if isEdge && l.updatePrefix() {
		return
	}
	l.heads[index] = head(key[l.prefixLength:])
}

// growSlots doubles the capacity of a small leaf.
func (l *leaf[V]) growSlots() {
	capacity := min(2*cap(l.heads), maxEntries)
	l.heads = append(make([]uint64, 0, capacity), l.heads...)
	l.refs = append(make([]keyRef, 0, capacity), l.refs...)
	l.values = append(make([]V, 0, capacity), l.values...)
}

func (l *leaf[V]) storeKey(key string) keyRef {
	if !isInline(key) {
		return l.storeLongKey(strings.Clone(key))
	}

	if cap(l.buffer)-len(l.buffer) < len(key) {
		need := l.liveBytes + len(key)
		size := sizeForGrowth(need, len(l.heads)+1, cap(l.heads))
		// After deletes, the map may keep its size and never grow into more room.
		if len(l.buffer) > l.liveBytes {
			size = sizeWithSpareQuarter(need)
		}
		l.rebuildBuffer(size)
	}
	return l.appendInlineKey(key)
}

// storeLongKey keeps key itself, so its memory must not belong to a caller.
func (l *leaf[V]) storeLongKey(key string) keyRef {
	place := slices.Index(l.longKeys, "")
	if place < 0 {
		place = len(l.longKeys)
		l.longKeys = append(l.longKeys, "")
	}
	l.longKeys[place] = key
	return keyRef{offset: uint32(place), length: longKeyMarker}
}

// appendInlineKey requires room for key in the buffer.
func (l *leaf[V]) appendInlineKey(key string) keyRef {
	ref := keyRef{offset: uint32(len(l.buffer)), length: uint32(len(key))}
	l.buffer = append(l.buffer, key...)
	l.liveBytes += len(key)
	return ref
}

// rebuildBuffer moves the live keys to a new buffer. Its size must fit them and any key to add.
func (l *leaf[V]) rebuildBuffer(size int) {
	buffer := make([]byte, 0, size)
	if len(l.buffer) == l.liveBytes {
		l.buffer = append(buffer, l.buffer...)
		return
	}

	for i, ref := range l.refs {
		if ref.length == longKeyMarker {
			continue
		}
		key := l.key(i)
		l.refs[i].offset = uint32(len(buffer))
		buffer = append(buffer, key...)
	}
	l.buffer = buffer
}

func (l *leaf[V]) removeAt(index int) V {
	removed := l.values[index]
	ref := l.refs[index]
	if ref.length == longKeyMarker {
		l.longKeys[ref.offset] = ""
	} else {
		l.liveBytes -= int(ref.length)
	}

	l.heads = closeSlot(l.heads, index)
	l.refs = closeSlot(l.refs, index)
	l.values = closeSlot(l.values, index)

	remaining := len(l.heads)
	isEdge := index == 0 || index == remaining
	if isEdge && remaining > 0 {
		l.updatePrefix()
	}

	deadBytes := len(l.buffer) - l.liveBytes
	if 2*deadBytes > len(l.buffer) {
		l.rebuildBuffer(sizeWithSpareQuarter(l.liveBytes))
	}
	return removed
}

// truncate also rebuilds the key storage, so that the leaf does not keep the dropped keys alive.
func (l *leaf[V]) truncate(count int) {
	clear(l.heads[count:])
	clear(l.refs[count:])
	clear(l.values[count:])
	l.heads = l.heads[:count]
	l.refs = l.refs[:count]
	l.values = l.values[:count]

	oldLongKeys := l.longKeys
	l.longKeys = nil
	for i, ref := range l.refs {
		if ref.length == longKeyMarker {
			l.refs[i] = l.storeLongKey(oldLongKeys[ref.offset])
		}
	}

	l.liveBytes = l.inlineBytes(0, count)
	l.rebuildBuffer(sizeForGrowth(l.liveBytes, count, cap(l.heads)))
	l.resetPrefix()
}

// inlineBytes returns the number of buffer bytes that the entries in [from, to) use.
func (l *leaf[V]) inlineBytes(from, to int) int {
	total := 0
	for _, ref := range l.refs[from:to] {
		if ref.length != longKeyMarker {
			total += int(ref.length)
		}
	}
	return total
}

// appendEntries adds the entries of source in [from, to) after the last entry. The buffer must
// have room for them, and the caller must call resetPrefix afterward. Long keys are not cloned,
// because their memory never changes.
func (l *leaf[V]) appendEntries(source *leaf[V], from, to int) {
	for i := from; i < to; i++ {
		key := source.key(i)
		var ref keyRef
		if isInline(key) {
			ref = l.appendInlineKey(key)
		} else {
			ref = keyRef{offset: uint32(len(l.longKeys)), length: longKeyMarker}
			l.longKeys = append(l.longKeys, key)
		}
		l.refs = append(l.refs, ref)
	}
	l.values = append(l.values, source.values[from:to]...)
	l.heads = l.heads[:len(l.refs)]
}

// updatePrefix recomputes the prefix after the first or last key changed. The heads depend only on
// the length of the prefix. If it changed, updatePrefix recomputes all of them and returns true.
func (l *leaf[V]) updatePrefix() bool {
	length := commonPrefixLength(l.key(0), l.key(len(l.refs)-1))
	if length == l.prefixLength {
		return false
	}
	l.setPrefixLength(length)
	return true
}

// resetPrefix recomputes the prefix and every head.
func (l *leaf[V]) resetPrefix() {
	l.setPrefixLength(commonPrefixLength(l.key(0), l.key(len(l.refs)-1)))
}

func (l *leaf[V]) setPrefixLength(length int) {
	l.prefixLength = length
	for i := range l.heads {
		l.heads[i] = head(l.key(i)[length:])
	}
}

// openSlot makes slots one longer, within its capacity, and moves the elements from index on up by
// one. The caller must store a value at index.
func openSlot[T any](slots []T, index int) []T {
	slots = slots[:len(slots)+1]
	copy(slots[index+1:], slots[index:])
	return slots
}

// closeSlot removes the element at index and clears the slot that this frees.
func closeSlot[T any](slots []T, index int) []T {
	last := len(slots) - 1
	copy(slots[index:], slots[index+1:])
	clear(slots[last:])
	return slots[:last]
}
