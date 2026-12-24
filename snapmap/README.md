# snapmap

`snapmap` provides `Map[K cmp.Ordered, V any]`, an in-memory ordered map for many goroutines. Writes to different parts of the key space run in parallel, and `Map.Get` takes no lock. A scan sees the map as it was at one instant while writers go on, and so does a snapshot, which costs the same to take at any map size.

```sh
go get github.com/freshdresch/go-data-structures/snapmap
```

The package needs Go 1.25.5 or later.

## Example

```go
package main

import (
	"fmt"
	"sync"

	"github.com/freshdresch/go-data-structures/snapmap"
)

func main() {
	var stock snapmap.Map[string, int]

	var wg sync.WaitGroup
	for _, fruit := range []string{"apple", "fig", "pear", "fig", "apple", "fig"} {
		wg.Go(func() {
			stock.Update(fruit, func(count int, _ bool) (int, snapmap.Action) {
				return count + 1, snapmap.Store
			})
		})
	}
	wg.Wait()

	snapshot := stock.Snapshot()
	defer snapshot.Close()

	stock.Set("cherry", 7)
	stock.Delete("fig")

	for fruit, count := range snapshot.Range("a", "g") {
		fmt.Println("snapshot:", fruit, count)
	}
	for fruit, count := range stock.Range("a", "g") {
		fmt.Println("live:", fruit, count)
	}
}
```

Output:

```text
snapshot: apple 2
snapshot: fig 3
live: apple 2
live: cherry 7
```

## When to use it

Use `snapmap` when several goroutines on several cores write to one large map, and you also need keys in order, consistent scans, or snapshots. With 1 million keys and 11 goroutines on 11 cores, it finished 5.3 million `Set` and `Delete` calls per second, and each call took about 2.1 µs. A quarter of those calls changed nothing. A [`tidwall/btree`](https://github.com/tidwall/btree) behind a `sync.RWMutex` finished 1.0 million, at about 10.6 µs for each call.

Choose something else in these cases. The figures are from the [measurements](#measurements).

- One goroutine or one core uses the map. Use a B-tree, behind a lock if you need one. On 1 core with 1 million keys, a write call took 1.2 µs with `snapmap` and 0.8 µs with the locked B-tree.
- Writes are rare, and you mostly scan or take snapshots. Use a B-tree behind a lock. If long scans must not block writers, copy the tree under the lock and scan the copy, because that copy takes constant time. A scan of 10,000 entries took 40 µs on 1 core with `snapmap` and 24 µs with either B-tree.
- You run very many short scans over the live map. Each one takes a snapshot of its own. On 11 cores, `snapmap` finished 1.8 million scans of one entry per second, and the locked B-tree 8.7 million. If your goroutines can share one `Snapshot`, `snapmap` finished 15 million.
- The map is small, many goroutines write to it, and you do not need consistent scans. Use [`skipmap`](https://github.com/zhangyunhao116/skipmap). With 1,000 keys on 11 cores, it finished 17 million write calls per second, and `snapmap` 7.5 million.
- Your keys only grow. All inserts then go to the same small group of entries, and more cores do not help. On 11 cores, `snapmap` finished 3.2 million inserts in ascending order per second, and the locked B-tree 6.8 million.
- You do not need keys in order. Use `sync.Map` or another concurrent hash map. None was measured here.

## What it can do

The zero value of `Map` is an empty map. All methods of `Map` and `Snapshot` are safe for concurrent use.

| Group | Methods of `Map` | Methods of `Snapshot` |
|---|---|---|
| Read one key | `Get` | `Get` |
| Write one key | `Set`, `Delete`, `Update` | none |
| Loop in ascending key order | `All`, `From(low)`, `Range(low, high)` | `All`, `From(low)`, `Range(low, high)` |
| Take, count, and release | `Snapshot` | `Len`, `Close` |

`Range(low, high)` includes `low` and stops before `high`. `Update` reads and changes one entry atomically. Your callback gets the current value and whether the key is present, and returns a value and an `Action`:

| Action | Effect |
|---|---|
| `Keep` | Leaves the entry as it is, present or absent. |
| `Store` | Stores the returned value. |
| `Remove` | Removes the entry. |

## What to know

### Snapshots and loops

- Call `Close` on every `Snapshot`. An open snapshot keeps the entries of its time alive, though never more than those plus the current ones. A snapshot that you never close does so for as long as the map lives.
- A write that changes an entry checks each open snapshot, so keep at most some hundreds open. In one rough run, `Set` on a map with 1,000 keys took 117 ns with no snapshot open, 147 ns with 100, and 507 ns with 1,000. Open snapshots also slow down `Map.Snapshot` and `Close`.
- A read of a snapshot can wait for a short time while a writer hands over old entries to it. `Map.Get` never waits.
- After `Close`, the other methods of the snapshot panic, and so does the start of a loop. A second `Close` does nothing.
- A loop over a `Map` takes its own snapshot and closes it when the loop ends. The loop body can write to the map, and the loop does not see those writes. With `iter.Pull2`, the snapshot stays open until the sequence ends or you call `stop`.

### Update callbacks

- `Update` calls your callback once, and writers of nearby keys wait for it. Keep it short.
- The callback can read the map, loop over it, and take or close snapshots. None of them see its change yet.
- The callback must not write to the map or wait for a goroutine that does, because that can deadlock.
- If the callback panics or ends its goroutine, the map does not change. `Update` panics on an unknown `Action`.

### Keys, values, and size

- Store large values as pointers. A write copies up to 32 keys and values. With 1 million 35-byte string keys and `int` values, a write that changed the map allocated about 550 bytes.
- Values are copied by assignment. What a value points to is shared with every snapshot.
- Clone a string key that is part of a large buffer, for example with `strings.Clone`. The map can keep a key after you delete it, and the key then keeps the whole buffer alive.
- Keys are ordered as by `cmp.Compare`, so all NaN keys are one key, and so are `-0` and `+0`.
- `Map` has no `Len`, because a shared counter would slow every insert and delete. `Snapshot.Len` visits every leaf, so its time grows with the map.
- Do not copy a `Map` after first use.

## How it works

The entries are in leaves of up to 32 keys, and an immutable B+ tree index leads to the leaves. A writer locks one leaf (more for a split or a merge), builds a new copy of its entries, and publishes it with one atomic store, so readers never see a leaf change. Every copy gets a time stamp from a clock that only snapshots advance. When a writer replaces a copy that an open snapshot needs, it hands the old copy to that snapshot, so a snapshot shares every leaf that has not changed.

## Measurements

These figures compare `snapmap` with `skipmap` v0.10.1 and with two uses of `tidwall/btree` v1.8.2. The locked B-tree is behind a `sync.RWMutex` and holds the read lock while it scans. The copied B-tree is the same, but it makes a constant-time copy under the write lock for each scan, so writers go on during the scan.

- Machine: an Apple M3 Pro with 5 performance cores and 6 efficiency cores, and Go 1.27.5. linux/amd64 is not measured.
- Entries: string keys of 35 bytes and `int` values.
- Load: a map of N keys starts with N of 2N possible keys. Writes are half sets and half deletes, so the map keeps its size. About half of the reads and deletes do not find their key, so a quarter of the writes change nothing.
- Units: the rows for several cores have one goroutine on each core, and count the calls that all of them finish together. To get the time of one call, divide the number of cores by that rate. For example, 11 cores that finish 5.3 million calls per second need about 2.1 µs for each.
- Noise: each figure is the median of 5 rounds. Other programs ran on the machine at times. Two sets of runs of the same B-tree code differed by up to 14%, so treat differences under about 20% as ties.

### 1 million keys

| Load | Map | 1 core, time of a call | 4 cores, calls per second | 11 cores, calls per second |
|---|---|---|---|---|
| Reads only | `snapmap` | 732 ns | 5.1 million | 9.0 million |
| | Locked B-tree | 662 ns | 5.6 million | 7.4 million |
| | `skipmap` | 1,924 ns | 2.1 million | 4.1 million |
| 10% writes | `snapmap` | 791 ns | 4.9 million | 8.6 million |
| | Locked B-tree | 666 ns | 1.3 million | 1.3 million |
| | `skipmap` | 2,134 ns | 1.8 million | 3.7 million |
| 50% writes | `snapmap` | 962 ns | 4.0 million | 6.8 million |
| | Locked B-tree | 831 ns | 1.1 million | 1.1 million |
| | `skipmap` | 2,241 ns | 1.8 million | 3.3 million |
| Writes only | `snapmap` | 1,184 ns | 3.1 million | 5.3 million |
| | Locked B-tree | 840 ns | 1.0 million | 1.0 million |
| | `skipmap` | 2,088 ns | 1.7 million | 4.1 million |
| 50% writes, 5% scans of 100 entries | `snapmap` | 990 ns | 3.4 million | 4.5 million |
| | Locked B-tree | 792 ns | 1.1 million | 1.0 million |
| Writes only, with a snapshot open | `snapmap` | 1,062 ns | 3.3 million | 4.4 million |
| | Locked B-tree | 842 ns | 1.0 million | 1.0 million |

With the copied B-tree, the load with 5% scans reached 0.70 million calls per second on 11 cores, because a write after a copy has to copy nodes.

### 1,000 keys

| Load | Map | 1 core, time of a call | 4 cores, calls per second | 11 cores, calls per second |
|---|---|---|---|---|
| Reads only | `snapmap` | 90 ns | 41 million | 75 million |
| | Locked B-tree | 91 ns | 20 million | 9.2 million |
| | `skipmap` | 119 ns | 33 million | 58 million |
| 10% writes | `snapmap` | 106 ns | 28 million | 30 million |
| | Locked B-tree | 92 ns | 7.9 million | 7.7 million |
| | `skipmap` | 122 ns | 28 million | 46 million |
| 50% writes | `snapmap` | 170 ns | 14 million | 13 million |
| | Locked B-tree | 102 ns | 7.1 million | 7.0 million |
| | `skipmap` | 160 ns | 20 million | 26 million |
| Writes only | `snapmap` | 240 ns | 8.2 million | 7.5 million |
| | Locked B-tree | 108 ns | 5.8 million | 4.0 million |
| | `skipmap` | 178 ns | 16 million | 17 million |

### Scans

The scans run over 200,000 keys, and nothing writes to the map meanwhile. "Shared snapshot" means that all goroutines scan one `Snapshot`. The other `snapmap` rows scan the live map, which takes a snapshot for each scan.

| Load | Map | 1 core, time of a call | 4 cores, calls per second | 11 cores, calls per second |
|---|---|---|---|---|
| Scan of 1 entry | `snapmap` | 611 ns | 2.0 million | 1.8 million |
| | `snapmap`, shared snapshot | 435 ns | 8.8 million | 15 million |
| | Locked B-tree | 415 ns | 8.9 million | 8.7 million |
| | Copied B-tree | 477 ns | 3.0 million | 3.9 million |
| Scan of 100 entries | `snapmap` | 1,257 ns | 1.5 million | 1.5 million |
| | `snapmap`, shared snapshot | 1,115 ns | 3.9 million | 6.6 million |
| | Locked B-tree | 764 ns | 5.3 million | 7.6 million |
| | Copied B-tree | 761 ns | 2.3 million | 3.0 million |
| Scan of 10,000 entries | `snapmap` | 40.5 µs | 0.10 million | 0.15 million |
| | `snapmap`, shared snapshot | 39.4 µs | 0.10 million | 0.16 million |
| | Locked B-tree | 24.2 µs | 0.16 million | 0.26 million |
| | Copied B-tree | 23.7 µs | 0.16 million | 0.26 million |

### Snapshots and ascending inserts

| Load | Map | 1 core, time of a call | 11 cores, calls per second |
|---|---|---|---|
| Take and close a snapshot, 1 million keys | `snapmap` | 58 ns | 3.8 million |
| | Copied B-tree | 20 ns | 9.1 million |
| Inserts in ascending order | `snapmap` | 326 ns | 3.2 million |
| | Locked B-tree | 108 ns | 6.8 million |
| | Copied B-tree | 110 ns | 6.8 million |
| | `skipmap` | 248 ns | 5.3 million |

### Memory

With 1 million entries inserted in random order, `snapmap` kept 79 bytes per entry, including the key. The B-tree kept 85, and `skipmap` 152.

## Run the benchmarks and tests

The [benchmarks](../benchmark/concurrentmap/bench_test.go) are in the benchmark module, which is a separate Go module, so run them from inside `benchmark/`. From the repository root:

```sh
(cd benchmark && go test -run '^$' -bench . -cpu 1,4,11 -count 5 -timeout 0 ./concurrentmap)
(cd benchmark && go test -run '^$' -bench '^BenchmarkMemory$' -benchtime 1x ./concurrentmap)
```

The first command runs every load for about a second at each number of cores, which takes more than 25 minutes. The second reports memory, and only its `B/entry` column means something. The figures above come from fixed iteration counts, such as `-benchtime 500000x` for the mixed loads, and from a different `CONCURRENTMAP_SEED` in each round, so yours will differ somewhat. The [package comment](../benchmark/concurrentmap/doc.go) says how to read the rows.

Run the tests from the repository root:

```sh
go test ./snapmap
go test -race ./snapmap
```

Run them also with this [script](../scripts/snapmap-small-leaves.sh), which finds ordering bugs that a normal run often misses. It tests a temporary copy of the package with leaves of 4 entries, so that splits and merges are far more common, and its writers pause at random between the steps of a write:

```sh
scripts/snapmap-small-leaves.sh
scripts/snapmap-small-leaves.sh -race
```
