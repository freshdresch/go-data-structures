// Package orderedmap compares buzztree with other ordered maps and with the built-in map. It holds
// only tests and benchmarks.
//
// Every implementation runs behind the same interface, so each operation that a benchmark times
// includes one call through an interface. Scans also call one visit function for each entry. These
// costs are the same for all implementations, except that scans and seeks of part make one more
// closure call for each entry, which turns the byte slice that part holds into a string. They weigh
// most in the fastest rows.
//
// With several processors, garbage collection runs on idle cores and hardly shows in the time of an
// operation, so run the write rows with -cpu 1 too. A short run of Churn may contain no garbage
// collection, so give its runs with -cpu 1 several seconds, such as -benchtime=5s.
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
//
// The generated keys, the order of the keys in a file, and the order of probes come from fixed
// seeds. So that rounds can differ, set ORDEREDMAP_SEED to an integer, which is added to every
// seed. A value that is not an integer fails the run. go test can return a cached result for a new
// value of ORDEREDMAP_SEED, so pass -count=1 with it.
package orderedmap
