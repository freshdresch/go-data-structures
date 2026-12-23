// Package concurrentmap compares snapmap with a tidwall/btree behind a sync.RWMutex, whose scans
// hold the read lock (lockedbtree) or read a Copy (copiedbtree), and with skipmap, which has no
// scan from a key and no snapshot, so it has no rows for those.
//
// Rows are BenchmarkX/load=<name>/impl=<name>/size=<n>, without the parts that a benchmark does
// not vary, and -cpu sets the number of goroutines. ns/op is the time per operation of all
// goroutines together, so with 11 goroutines one call takes about 11 times as long.
//
// A load of N starts with N of 2N keys, so about half of the gets and removes find their key, and
// a quarter of the writes change nothing.
// CONCURRENTMAP_SEED, an integer, changes the keys and the random choices.
//
// To read the results:
//   - A write after a snapshot or Copy costs more until its leaf or node is copied, so
//     WriteWithOpenSnapshot depends on -benchtime. InsertAscending does too, as its map grows.
//   - BenchmarkSnapshot has no writes, so it leaves out what writes pay after a Copy.
//   - The inserts of InsertAscending share a counter, and are only roughly in order with several
//     goroutines.
//   - A scan that starts near the last key visits fewer entries than its load names.
//   - Run BenchmarkMemory with -benchtime=1x. Only its B/entry means something.
package concurrentmap
