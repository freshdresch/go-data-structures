# snapmap

`snapmap` provides `Map[K cmp.Ordered, V any]`, an in-memory ordered map for many goroutines. Writes to different parts of the key space run in parallel, and `Get` takes no lock. A scan sees the map as it was at one instant while writers go on, and so does a snapshot, which costs the same to take at any map size.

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

Use `snapmap` when several goroutines on several cores write to one map and you also need keys in order, consistent scans, or snapshots. With 1 million keys on 11 cores, a write took 167 ns, and 932 ns with a [`tidwall/btree`](https://github.com/tidwall/btree) behind a `sync.RWMutex`.

Choose something else in these cases. All times are from the [measurements](#measurements), in nanoseconds per operation over all cores.

- One goroutine or one core at a time uses the map. Use a B-tree behind a lock, or with no lock for one goroutine. On 1 core with 1 million keys, a write took 1,156 ns with `snapmap` and 803 ns with the locked B-tree, and a read took 788 ns and 643 ns.
- You do not need keys in order. Use `sync.Map` or another concurrent hash map. None was measured here.
- The map is small, many goroutines write to it, and you do not need consistent scans. Use [`skipmap`](https://github.com/zhangyunhao116/skipmap). With 1,000 keys on 11 cores, a write took 55 ns with `skipmap` and 151 ns with `snapmap`.
- Your keys only grow. All inserts then go to the last leaf, and more cores do not help. On 11 cores, an insert in ascending order took 328 ns with `snapmap` and 157 ns with the locked B-tree.
- You run very many short scans over the live map. Each one takes its own snapshot, so a scan of one entry took 578 ns on 11 cores. If your goroutines can share one `Snapshot`, the same scan took 61 ns.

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
- Each open snapshot also slows down writes, `Map.Snapshot`, and `Close` a little.
- After `Close`, the other methods of the snapshot panic, and so does the start of a loop. A second `Close` does nothing.
- A loop over a `Map` takes its own snapshot and closes it when the loop ends. The loop body can write to the map, and the loop does not see those writes. With `iter.Pull2`, the snapshot stays open until the sequence ends or you call `stop`.

### Update callbacks

- `Update` calls your callback once, and writers of nearby keys wait for it. Keep it short.
- The callback can read the map, loop over it, and take or close snapshots. None of them see its change yet.
- The callback must not write to the map or wait for a goroutine that does, because that can deadlock.
- If the callback panics or ends its goroutine, the map does not change. `Update` panics on an unknown `Action`.

### Keys, values, and size

- Store large values as pointers. A write copies up to 32 keys and values. With 1 million 35-byte string keys and `int` values, each write allocated about 410 bytes, against 11 for the locked B-tree.
- Values are copied by assignment. What a value points to is shared with every snapshot.
- Clone a string key that is part of a large buffer, for example with `strings.Clone`. The map can keep a key after you delete it, and the key then keeps the whole buffer alive.
- Keys are ordered as by `cmp.Compare`, so all NaN keys are one key, and so are `-0` and `+0`.
- `Map` has no `Len`, because a shared counter would slow every insert and delete. `Snapshot.Len` visits every leaf, so its time grows with the map.
- Do not copy a `Map` after first use.

## How it works

The entries are in leaves of up to 32 keys, and an immutable B+ tree index leads to the leaves. A writer locks one leaf (more for a split or a merge), builds a new copy of its entries, and publishes it with one atomic store, so readers never see a leaf change. Every copy gets a time stamp from a clock that only snapshots advance. When a writer replaces a copy that an open snapshot needs, it hands the old copy to that snapshot, so a snapshot shares every leaf that has not changed.

## Measurements

These figures compare `snapmap` with a `tidwall/btree` behind a `sync.RWMutex` (the locked B-tree) and with `skipmap`.

- Machine: Apple M3 Pro with Go 1.27.5.
- Entries: 35-byte string keys and `int` values.
- Load: a map of N keys starts with N of 2N possible keys. Writes are half sets and half deletes, so the map keeps its size.
- The locked B-tree holds the read lock while it scans.
- Each time is the median of 5 rounds, in nanoseconds per operation over all cores. It is not the latency of one call.
- Single rounds were up to about twice as slow, so treat differences under about 20% as ties.
- linux/amd64 is not measured.

### 1 million keys

| Load | Map | 1 core | 4 cores | 11 cores |
|---|---|---|---|---|
| Reads only | `snapmap` | 788 ns | 227 ns | 141 ns |
| | Locked B-tree | 643 ns | 215 ns | 145 ns |
| | `skipmap` | 1,701 ns | 449 ns | 224 ns |
| 10% writes | `snapmap` | 795 ns | 239 ns | 112 ns |
| | Locked B-tree | 769 ns | 750 ns | 754 ns |
| | `skipmap` | 1,783 ns | 437 ns | 237 ns |
| 50% writes | `snapmap` | 914 ns | 231 ns | 139 ns |
| | Locked B-tree | 789 ns | 876 ns | 881 ns |
| | `skipmap` | 1,773 ns | 453 ns | 228 ns |
| Writes only | `snapmap` | 1,156 ns | 314 ns | 167 ns |
| | Locked B-tree | 803 ns | 924 ns | 932 ns |
| | `skipmap` | 2,053 ns | 527 ns | 269 ns |
| 50% writes, 5% scans of 100 entries | `snapmap` | 1,068 ns | 263 ns | 205 ns |
| | Locked B-tree | 740 ns | 950 ns | 939 ns |
| Writes only, with a snapshot open | `snapmap` | 1,253 ns | 280 ns | 184 ns |
| | Locked B-tree | 832 ns | 938 ns | 1,076 ns |

A B-tree that is copied under its lock before each scan lets writers go on during the scan. In the load with 5% scans, it took 1,454 ns on 11 cores, because writes after a copy have to copy nodes.

### 1,000 keys

| Load | Map | 1 core | 4 cores | 11 cores |
|---|---|---|---|---|
| Reads only | `snapmap` | 90 ns | 24 ns | 13 ns |
| | Locked B-tree | 86 ns | 51 ns | 115 ns |
| | `skipmap` | 109 ns | 28 ns | 19 ns |
| 10% writes | `snapmap` | 112 ns | 38 ns | 37 ns |
| | Locked B-tree | 93 ns | 145 ns | 151 ns |
| | `skipmap` | 121 ns | 35 ns | 21 ns |
| Writes only | `snapmap` | 248 ns | 113 ns | 151 ns |
| | Locked B-tree | 109 ns | 203 ns | 290 ns |
| | `skipmap` | 172 ns | 59 ns | 55 ns |

### Scans and ascending inserts

The scans run over 200,000 keys. "Shared snapshot" means that all goroutines scan one `Snapshot`. The other `snapmap` rows scan the live map, which takes a snapshot for each scan.

| Load | Map | 1 core | 11 cores |
|---|---|---|---|
| Scan of 1 entry | `snapmap` | 586 ns | 578 ns |
| | `snapmap`, shared snapshot | 391 ns | 61 ns |
| | Locked B-tree | 390 ns | 123 ns |
| Scan of 100 entries | `snapmap` | 1,057 ns | 686 ns |
| | `snapmap`, shared snapshot | 947 ns | 146 ns |
| | Locked B-tree | 862 ns | 173 ns |
| Scan of 10,000 entries | `snapmap` | 39,210 ns | 6,772 ns |
| | `snapmap`, shared snapshot | 39,930 ns | 6,991 ns |
| | Locked B-tree | 25,960 ns | 5,022 ns |
| Inserts in ascending order | `snapmap` | 322 ns | 328 ns |
| | Locked B-tree | 105 ns | 157 ns |
| | `skipmap` | 249 ns | 230 ns |

### Memory

| Map | Memory per entry, with the key |
|---|---|
| `snapmap` | 79 B |
| Locked B-tree | 85 B |
| `skipmap` | 152 B |

## Run the benchmarks and tests

The [benchmarks](../benchmark/concurrentmap/bench_test.go) are in the benchmark module, which is a separate Go module, so run them from inside `benchmark/`. From the repository root:

```sh
(cd benchmark && go test -run '^$' -bench . -cpu 1,4,11 -count 5 -timeout 0 ./concurrentmap)
(cd benchmark && go test -run '^$' -bench '^BenchmarkMemory$' -benchtime 1x ./concurrentmap)
```

The first command runs every load. The second reports memory, and only its `B/entry` column means something. The [package comment](../benchmark/concurrentmap/doc.go) says how to read the rows.

Run the tests from the repository root:

```sh
go test ./snapmap
go test -race ./snapmap
```

Splits and merges are far more common with small leaves, which shows some ordering bugs that the normal sizes hide. This [script](../scripts/snapmap-small-leaves.sh) runs the tests against a temporary copy of the package with leaves of 4 entries:

```sh
scripts/snapmap-small-leaves.sh
scripts/snapmap-small-leaves.sh -race
```
