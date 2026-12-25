# slotmap

`slotmap` is a table that stores values and gives out a small key for each one. The key finds its value without hashing, and finds nothing once the value was deleted, even if its place holds another value by then.

```sh
go get github.com/freshdresch/go-data-structures/slotmap
```

The package needs Go 1.25.5 or later and uses only the standard library.

## Example

```go
package main

import (
	"fmt"
	"time"

	"github.com/freshdresch/go-data-structures/slotmap"
)

type connection struct {
	peer string
	idle time.Duration
}

func main() {
	var connections slotmap.Map[connection]
	first := connections.Insert(connection{peer: "192.0.2.1"})
	second := connections.Insert(connection{peer: "192.0.2.2"})

	// Change an entry in place.
	if stored, found := connections.Pointer(first); found {
		stored.idle = 90 * time.Second
	}

	// Expire what was idle for too long. Delete returns the value, which is needed to close it.
	for key, stored := range connections.All() {
		if stored.idle <= time.Minute {
			continue
		}
		expired, _ := connections.Delete(key)
		fmt.Println("closed", expired.peer, "after", expired.idle)
	}

	// A new entry can take the place of the deleted one. The old key still finds nothing.
	third := connections.Insert(connection{peer: "192.0.2.3"})
	_, found := connections.Get(first)
	fmt.Println("old key found:", found)

	for _, key := range []slotmap.Key[connection]{second, third} {
		open, _ := connections.Get(key)
		fmt.Println("open", open.peer)
	}
	fmt.Println("entries:", connections.Len())
}
```

Output:

```text
closed 192.0.2.1 after 1m30s
old key found: false
open 192.0.2.2
open 192.0.2.3
entries: 2
```

## When to use it

Use `slotmap` for objects that many parts of a program refer to and that can disappear at any time, such as connections, sessions, flows, and timers. Each part keeps the key, and a lookup tells it whether the object is still there. The figures are in the [measurements](#measurements).

- **Compared with a Go map with a counter for keys:** lookups were about 3 to 4 times as fast, an insert right after a delete 2 to 4 times, and loops 8 times or more. With 100,000 entries, a lookup took 3.1 ns against 12 ns, a delete with an insert took 14 ns against 52 ns, and a loop took 0.08 ms against 0.87 ms. The lead is smaller if [many deletes come before the inserts](#delete-an-entry-and-insert-another), or if the program can tell the Go map [how many entries to expect](#fill-an-empty-map).
- **A Go map is better for keys that mean something,** such as an address or a name, because a `slotmap` chooses its own keys. It is also better for many maps with a few entries each. A map with 10 entries of 64 bytes allocates 4.9 KB as a `slotmap`, because it makes room for 64 values at a time, and 2.0 KB as a Go map.
- **A plain pointer is better when nothing refers to an object after its end.** With 100,000 objects, following it took 2.3 ns, against 3.1 ns for a lookup. With 1 million, it took 9.6 ns against 18 ns. But a pointer keeps a deleted object alive and gives no sign that the object is gone. The garbage collector also visits every pointer. With 1 million objects and 8 references to each, one collection took 8.9 ms with pointers and 0.5 ms with keys. With a pointer in each object, it took 10 ms with pointers and 2.1 ms with keys.

## What to know

- A map never gives out a key twice, so the key of a deleted entry finds nothing for as long as the map lives. Keep the key, not a pointer, in code that can outlive the entry.
- A key belongs to the map that returned it. Another map can have an entry with an equal key, and the compiler reports a mistake only if the types of the values differ. The zero `Key` finds nothing in any map.
- A value that needs its own key can get it through `Pointer` after the insert.
- `encoding/json` writes a `Key` as `{}` without an error, so do not store keys as JSON.
- Values never move, so a pointer from `Pointer` or `All` stays valid until its entry is deleted. After that, you must not use it. Take the value from the result of `Delete`.
- Several goroutines can call `Get`, `Pointer`, `Len`, and `All` at once. `Insert`, `Delete`, and `Clear` need exclusive access to the map, also against a loop over `All` until it ends.
- A goroutine can use a pointer while another one, with that exclusive access, inserts entries or deletes other ones, but not while it calls `Clear`. `Get` and `Delete` copy the value, so they must not run while another goroutine writes it through a pointer.
- The body of a loop over `All` can insert and delete entries. The loop does not visit an entry that is deleted before the loop reaches it. It may visit an entry that is inserted during the loop, and it always ends. The order is not specified.
- A map allocates 64 slots at a time, and each slot has room for one value. `Insert`, `Get`, and `Delete` copy the value. Store large values as pointers. On 32-bit platforms, a map with values of more than about 32 MiB does not compile.
- A map keeps the memory of its largest size for later inserts, and the time of a loop and of `Clear` depends on that size. `Delete` and `Clear` overwrite the value, so the garbage collector can free what it points to.
- A map does not use a slot again after 2³¹ entries, so a program that inserts and deletes without a pause slowly makes a map larger.
- To free all memory of a map, assign `slotmap.Map[V]{}` to it. That needs exclusive access, and no loop over the map may be running. It starts the keys again, so an old key can then find a new entry.
- A pointer to a value keeps the 64 values around it alive, with everything that they point to, even if the program drops the map.
- Do not copy a map after first use. `go vet` reports copies.
- A map has at most 2³² − 64 slots. `Insert` panics when it needs another one.

## How it works

The values are in pages of 64 slots, and a page never moves. A key holds the position of a slot and a generation. The generation of a slot goes up with each insert and each delete. A key finds its value only while the slot still has the generation of the key. A lookup reads the page from a slice and then the slot, and hashes nothing.

`Delete` puts the slot on a free list, and `Insert` takes the slot that was freed last. `Insert` does not use a slot again after 2³¹ entries, so none of its keys can come back. Each page has a bit for every slot that holds an entry, and `All` visits only those slots.

## Measurements

- Machine: an Apple M3 Pro and Go 1.27.5. There are no measurements on Linux.
- Each figure is the median of 7 rounds, unless its section says otherwise. Other programs ran during them, so treat differences under about 20% as ties.
- Values are 64 bytes without pointers. The Go map has `uint64` keys from a counter and holds the values themselves, and the Go map of pointers holds a pointer to each value. All three are called through the same interface.
- Before a lookup, a replacement, or a loop, each store was filled and then had as many random entries deleted and inserted as it holds. Lookups go through the live keys in random order.

### Look up a random entry and read one field

`slotmap` uses `Pointer` here. "Plain pointer" follows a pointer without a lookup.

| Entries | `slotmap` | Go map | Go map of pointers | Plain pointer |
|---|---|---|---|---|
| 1,000 | 2.3 ns | 6.9 ns | 7.0 ns | 2.2 ns |
| 100,000 | 3.1 ns | 12 ns | 14 ns | 2.3 ns |
| 1 million | 18 ns | 51 ns | 62 ns | 9.6 ns |

The processor can work on several of these lookups at once, because none depends on the one before.

A lookup that copies the whole value, with `Get` for `slotmap`, and then passes the copy to a function:

| Entries | `slotmap` | Go map | Go map of pointers |
|---|---|---|---|
| 1,000 | 4.8 ns | 18 ns | 19 ns |
| 100,000 | 6.9 ns | 38 ns | 43 ns |
| 1 million | 29 ns | 165 ns | 220 ns |

The cause of these large differences is unknown, so compare the maps by the first table.

### Delete an entry and insert another

| Entries | `slotmap` | Go map | Go map of pointers |
|---|---|---|---|
| 1,000 | 12 ns | 49 ns | 47 ns |
| 100,000 | 14 ns | 52 ns | 49 ns |
| 1 million | 67 ns | 147 ns | 120 ns |

Here, each insert follows a delete and takes its slot, which is still in the processor's cache. Another benchmark deletes 100,000 of 1 million entries and then inserts 100,000. There, a delete with an insert took 101 ns with `slotmap`, 150 ns with the Go map, and 130 ns with the Go map of pointers. These are the fastest of 25 rounds, because other programs disturbed them.

### Fill an empty map

Each figure is the time for one insert, in the fastest of 25 rounds. The program made the "sized Go map" with room for all entries. `slotmap` has no such option.

| Entries | `slotmap` | Go map | Sized Go map | Go map of pointers |
|---|---|---|---|---|
| 10 | 38 ns | 36 ns | 24 ns | 38 ns |
| 1,000 | 9.6 ns | 45 ns | 17 ns | 42 ns |
| 100,000 | 9.5 ns | 40 ns | 17 ns | 46 ns |

Another benchmark timed the longest single insert while it filled a map with 1 million entries. That insert took 0.06 ms with `slotmap`, 0.13 ms with the Go map, and 0.20 ms with the Go map of pointers. Neither Go map was sized.

### Loop

The first five rows give the time for each entry that is left. The last row gives the time of the whole loop.

| Entries | `slotmap` | Go map | Go map of pointers |
|---|---|---|---|
| 1,000 | 0.65 ns | 6.4 ns | 6.4 ns |
| 100,000 | 0.78 ns | 8.7 ns | 8.3 ns |
| 100,000, half of them left | 1.2 ns | 15 ns | 11 ns |
| 100,000, a tenth of them left | 1.4 ns | 23 ns | 20 ns |
| 1 million | 1.1 ns | 9.2 ns | 15 ns |
| 10 left of 1 million, for the whole loop | 0.008 ms | 2.2 ms | 1.6 ms |

### Memory

Bytes for each entry after inserts only, without the memory for the keys that the program keeps:

| Entries | `slotmap` | Go map | Go map of pointers |
|---|---|---|---|
| 100,000 | 76 B | 105 B | 88 B |
| 600,000 | 76 B | 140 B | 96 B |
| 800,000 | 76 B | 105 B | 88 B |
| 1 million | 76 B | 168 B | 102 B |

### Garbage collection

The time of one collection with 1 million entries and 8 references to each. The references are keys, or pointers in the last column. The second row has values with a pointer in them, all to the same small object. Values that point to objects of their own take longer with every store.

| Values | `slotmap` | Go map | Go map of pointers | Plain pointers |
|---|---|---|---|---|
| Without pointers | 0.5 ms | 0.3 ms | 4.3 ms | 8.9 ms |
| With a pointer | 2.1 ms | 2.0 ms | 7.3 ms | 10 ms |

## Run the benchmarks and tests

The [benchmarks](../benchmark/slotmap) are in the benchmark module, which is a separate Go module, so run them from inside `benchmark/`. They need Go 1.27 or later. From the repository root:

```sh
(cd benchmark && go test -run '^$' -bench 'Get|Pointer|Replace|InsertAll|Loop' -benchtime 50ms -count 7 ./slotmap)
(cd benchmark && go test -run '^$' -bench 'Memory|SlowestInsert' -benchtime 1x -count 7 ./slotmap)
(cd benchmark && go test -run '^$' -bench Collection -benchtime 10x -count 7 ./slotmap)
```

For the figures that are the fastest of 25 rounds, use `-benchtime 20ms -count 25`.

Run the tests from the repository root:

```sh
go test ./slotmap
go test -race ./slotmap
go test -run '^$' -fuzz FuzzMap -fuzztime 30s ./slotmap
```
