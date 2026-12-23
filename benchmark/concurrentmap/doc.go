// Package concurrentmap compares snapmap with a tidwall/btree behind a sync.RWMutex, whose scans
// hold the read lock (lockedbtree) or read a Copy (copiedbtree), and with skipmap, which has no
// scan from a key and no snapshot, so it has no rows for those.
//
// Rows are BenchmarkX/load=<name>/impl=<name>/size=<n>, and -cpu sets the number of goroutines.
// A load of N starts with N of 2N keys, so about half of the gets and removes find their key.
// CONCURRENTMAP_SEED, an integer, changes the keys and the random choices.
//
// To read the results:
//   - A write after a snapshot or Copy costs more until its leaf or node is copied, so
//     WriteWithOpenSnapshot depends on -benchtime. InsertAscending does too, as its map grows.
//   - BenchmarkSnapshot has no writes, so it leaves out what writes pay after a Copy.
//   - A scan that starts near the last key visits fewer entries than its load names.
//   - Run BenchmarkMemory with -benchtime=1x. Only its B/entry means something.
package concurrentmap
