// Package orderedmap compares buzztree with other ordered maps and with the built-in map. It holds
// only tests and benchmarks.
//
// Every implementation runs behind the same interface, so each operation that a benchmark times
// includes one call through an interface. Scans also call one visit function for each entry. These
// costs are the same for all implementations, except that a scan of part makes one more closure
// call for each entry, which turns the byte slice that part holds into a string. They weigh most in
// the fastest rows.
//
// Buzztree copies each key when it inserts it. The other maps keep the caller's string, so the time
// and the bytes of Insert include key copies only for buzztree. Footprint gives every map its own
// copies of the keys, so its bytes include the keys for every implementation.
//
// Benchmarks are named Benchmark<Operation>/impl=<name>/keys=<name>/size=<entries>. To add the
// keys in a file, one key on each line, set ORDEREDMAP_KEYS to its absolute path. Empty lines are
// left out. Churn, Delete, ScanAndDelete, and ScanAndInsert run only with 1,000,000 entries. A
// benchmark of an operation that an implementation does not offer is skipped, and
// go test -v lists it.
package orderedmap
