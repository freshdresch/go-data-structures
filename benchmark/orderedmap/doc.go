// Package orderedmap compares buzztree with other ordered maps and with the built-in map. It holds
// only tests and benchmarks.
//
// Every implementation runs behind the same interface, so each operation that a benchmark times
// includes one call through an interface. Scans also call one visit function for each entry. These
// costs are the same for all implementations, and they weigh most in the fastest rows.
//
// Benchmarks are named Benchmark<Operation>/impl=<name>/keys=<name>/size=<entries>. To add the
// keys in a file, one key on each line, set ORDEREDMAP_KEYS to its path. A benchmark of an
// operation that an implementation does not offer is skipped, and go test -v lists it.
package orderedmap
