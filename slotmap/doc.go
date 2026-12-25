// Package slotmap provides a table that stores values and gives out a small key for each one. A
// [Key] finds its value in a [Map] without hashing, and finds nothing once the value was deleted.
// It fits tables of connections, sessions, or timers that many parts of a program refer to and
// that can disappear at any time.
//
// Use a Go map instead for keys that mean something, such as an address, and for many maps with a
// few entries each.
//
// # Keys
//
// A Map never gives out a key twice, so the key of a deleted entry finds nothing for as long as
// the Map lives. Keep the key, not a pointer, in code that can outlive the entry.
//
// A key belongs to the Map that returned it. Another Map can have an entry with an equal key, and
// the compiler reports a mistake only if the types of the values differ.
//
// A value that needs its own key can get it through [Map.Pointer] after the insert.
//
// # Pointers
//
// Values never move, so a pointer from [Map.Pointer] or [Map.All] stays valid until its entry is
// deleted. After that, it points to a zero value, and later to the value of another entry, so do
// not use it. If the program needs the value after the delete, such as to close a
// connection, take it from the result of [Map.Delete].
//
// A goroutine can use a pointer while another one, with the exclusive access that [Map] asks for,
// inserts entries or deletes other ones, but not while it calls [Map.Clear]. [Map.Get] and Delete
// copy the value, so they must not run while another goroutine writes it through a pointer.
//
// # Memory
//
// A Map allocates 64 slots at a time, also for its first entry, and each slot has room for one
// value. Insert, Get, and Delete copy the value. Store large values as pointers. Get then returns
// the stored pointer, so such a Map needs no Pointer. On 32-bit platforms, a Map with values of
// more than about 32 MiB does not compile.
//
// A Map keeps the memory of its largest size for later inserts. Delete and Clear overwrite the
// value, so the garbage collector can free what it points to. To free all memory of a Map, assign
// Map[V]{} to it. That needs exclusive access, and no loop over the Map may be running. It starts
// the keys again, so an old key can then find a new entry.
//
// A Map does not use a slot again after 2³¹ entries, so a program that inserts and deletes without
// a pause slowly makes a Map larger.
//
// A pointer to a value keeps the 64 values around it alive, with everything that they point to,
// even if the program drops the Map.
//
// # Loops
//
// The body of a loop over [Map.All] can insert and delete entries. The loop does not visit an
// entry that is deleted before the loop reaches it. It may visit an entry that is inserted during
// the loop, and it always ends. This closes what was idle for too long:
//
//	for key, session := range sessions.All() {
//		if session.lastSeen.After(cutoff) {
//			continue
//		}
//		expired, _ := sessions.Delete(key)
//		if err := expired.connection.Close(); err != nil {
//			logger.Warn("close expired session", "err", err)
//		}
//	}
//
// The time of a loop and of Clear also depends on the largest size that the Map ever had.
//
// An iterator reads the Map when the loop runs, not when All is called, and can be used again.
package slotmap
