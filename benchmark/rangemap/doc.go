// Package rangemap compares the rangemap package with other ways to map ranges of keys to
// values: the regiontree package of axisds, a sorted slice, and, for arriving segments only, a
// slice that is scanned from the start and holds only keys, without values. It is in the benchmark
// module, so the root module gains no dependency on them.
//
// A benchmark row is named by its parts: n is the number of ranges that the writes aim for,
// values is how many different values they set, loss and lag say which share of the segments is
// lost and how many segments later a lost one arrives, order is how a map was filled before its
// memory was measured, and impl is the implementation.
package rangemap
