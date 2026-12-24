// Package rangemap provides an ordered map from ranges of keys to values, in which every key has
// at most one value. Setting a range in a [Map] overwrites whatever it covers, and neighbors that
// touch and have equal values become one range. If ranges can overlap, use
// [github.com/freshdresch/go-data-structures/intervalmap].
//
// # Ends of ranges
//
// Ranges are half-open, so [Range] contains Low and not High. To include the last key, convert it
// to an end that is one past it.
//
//   - For integers, use last + 1 in a type that can hold it.
//   - For strings, use last + "\x00".
//   - For floats, use [math.Nextafter] or [math.Nextafter32] toward positive infinity.
//
// The largest value of an integer type and positive infinity cannot be inside a range, and
// strings have no largest value. The first range from [Map.Backward] has the highest end in the
// map. Two ranges touch only if the end of one equals the start of the other.
//
// Times can be int64 keys from [time.Time.UnixNano], which covers the years 1678 to 2262. Outside
// of them, also for the zero [time.Time], the result is meaningless and there is no error.
//
// Convert sequence numbers that wrap to numbers that do not, such as offsets from the start of a
// stream.
//
// # Values must be true for every key
//
// A range that is cut keeps its value in both parts, so a value must not depend on where its
// range starts.
//
//   - For extents, store the physical position minus the logical one, not the physical start.
//     Extents that are next to each other in both then also become one.
//   - For buffers, store a pointer to a struct with the buffer and the key of its first byte.
//     Different pointers never become one range.
//   - To keep the first value of a key instead of the last one, collect the [Map.Gaps] of the new
//     range, and then set only those.
//
// Set and Delete do not report what they replace. If the program has to release it, loop over
// [Map.Overlapping] with the same bounds first, and cut the results with max and min.
//
// Values are compared with ==. When equal values become one range, the value of the last Set stays,
// also for the keys outside of its bounds. That matters only for equal values that differ in their
// bits, such as 0.0 and -0.0. A NaN equals nothing, so ranges with it never become one.
//
// If the value type is or contains an interface, == panics for two values of the same type that
// cannot be compared, such as slices. [Map.Set] can then panic long after the first of them was
// stored. It makes every comparison before it changes the map, and [Map.Delete] compares nothing.
// For such values, use pointers.
//
// For a set of keys, use struct{} as the value type. Large values should also be pointers, because
// a change can move dozens of them.
//
// # Data that arrives in pieces
//
// For reassembly, collect the [Map.Gaps] between the bounds of new data, and set only those. A
// program that deletes the keys that it delivered must first drop new data that ends at or before
// the first key that it has not delivered, and raise the low bound of other data to that key.
// Otherwise Gaps returns delivered keys again when they arrive late.
//
// For received numbers without data, nothing needs to be deleted, because everything before the
// first hole is one range.
//
// Check bounds that come from another computer first. Set panics if low is greater than high, which
// also happens when an offset plus a length wraps. A peer can also create a range for every second
// key, so check [Map.Len] and limit it.
//
// To find the first range after a position, take the first result of [Map.Overlapping] from there
// to a high end, and leave the loop. That range can start before the position.
//
// # Memory of string keys
//
// A Map keeps the strings that it got as bounds, also those of Delete, which can become the bound
// of a range that is cut. A piece of a larger string keeps all of it alive, so consider
// [strings.Clone].
//
// # Changes during a loop
//
// The body of a loop over a Map must not call Set or Delete, unless it then leaves the loop.
// Otherwise the loop panics when it goes on, even if the call changed nothing or came in the last
// pass. To change what a loop finds, collect the ranges first:
//
//	var expired []rangemap.Range[int64]
//	for span, lease := range leases.All() {
//		if lease.isExpired(now) {
//			expired = append(expired, span)
//		}
//	}
//	for _, span := range expired {
//		leases.Delete(span.Low, span.High)
//	}
//
// An iterator reads the Map when the loop runs, not when the method is called, and can be used
// again. A for range loop directly over a method of a Map does not allocate.
package rangemap
