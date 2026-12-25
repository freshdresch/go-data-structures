// Package slotmap compares the slotmap package with other ways to refer to objects that can be
// deleted: a Go map with a counter for keys that holds the values, the same map with pointers to
// the values, and plain pointers. It is in the benchmark module, like the other comparisons.
//
// A benchmark row is named by its parts: impl is the implementation, size is the number of entries,
// kept is the share of them that was not deleted before a loop, and value says whether the values
// that a garbage collection visits have a pointer.
package slotmap
