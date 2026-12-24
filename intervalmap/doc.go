// Package intervalmap provides an ordered map from ranges of keys to values. The ranges can
// overlap. A [Map] finds the ranges that contain a key or overlap another range, in order, and
// skips whole groups of the others. If ranges must never overlap, use
// [github.com/freshdresch/go-data-structures/rangemap].
//
// # Ends of ranges
//
// Ranges are half-open, so [Range] contains Low and not High, and ranges that only touch do not
// overlap. To include the last key, convert it to an end that is one past it. The bounds of a
// query need the same conversion as those of a stored range.
//
//   - For integers, use last + 1 in a type that can hold it. For ports, that is uint32(last) + 1,
//     because in uint16 the end after 65535 would be 0.
//   - For strings, use last + "\x00".
//   - For floats, use [math.Nextafter] or [math.Nextafter32] toward positive infinity, which
//     itself cannot be inside a range.
//
// The largest value of an integer type cannot be inside a range either, and strings have no
// largest value. For a range without an end, use an end above every key in the program.
//
// Times can be int64 keys from [time.Time.UnixNano], which is already an exclusive end when the
// time is the first moment after the range. It covers the years 1678 to 2262. Outside of them,
// also for the zero time, the result is meaningless and there is no error. Coarser units round,
// so a range can lose its last part.
//
// For IP addresses, github.com/gaissmai/interval is a better fit.
//
// # Values and memory
//
// A Map holds one value for each exact range. To keep several, use a value type that holds them,
// such as a slice. Large values should be pointers, because the map reserves room for up to 32
// values at a time, and an insert moves some of the values next to the new one. A string key that
// is a piece of a larger string keeps all of it alive, so consider [strings.Clone].
//
// A Map does not merge or cut ranges. A program whose ranges must not overlap has to check with
// [Map.Overlapping] before it inserts.
//
// # Changes during a loop
//
// The body of a loop over a Map can replace the value of a range that is in the Map, and a loop
// that has not reached the range yet returns the new value. The body must not add or delete a
// range, unless it then leaves the loop. Otherwise the loop panics when it goes on, also if the
// body made that change in its last pass. To delete what a loop finds, collect the ranges first:
//
//	var canceled []intervalmap.Range[int64]
//	for span := range bookings.Overlapping(closedFrom, closedUntil) {
//		canceled = append(canceled, span)
//	}
//	for _, span := range canceled {
//		bookings.Delete(span.Low, span.High)
//	}
//
// An iterator reads the Map when the loop runs, not when the method is called, and can be used
// again. A for range loop directly over a method of a Map does not allocate.
package intervalmap
