# buzztree

`buzztree` provides `Map[K ~string, V any]`, an ordered map for string keys built on a B+ tree. It keeps keys in byte order, the order of `<` on Go strings, and is built for keys that share long prefixes, such as `tenant-0001/orders/42`.

```sh
go get github.com/freshdresch/go-data-structures/buzztree
```

## Example

```go
package main

import (
	"fmt"

	"github.com/freshdresch/go-data-structures/buzztree"
)

func main() {
	var orders buzztree.Map[string, string] // The zero value is ready to use.
	orders.Set("tenant-1/orders/7", "shipped")
	orders.Set("tenant-2/orders/1", "open")
	orders.Set("tenant-1/orders/9", "open")
	orders.Set("tenant-1/orders/8", "paid")
	fmt.Println("order 8:", orders.Get("tenant-1/orders/8"))

	tenant := orders.Prefix("tenant-1/")
	fmt.Println("orders of tenant-1:", tenant.Len())
	for key, state := range tenant.Backward() {
		fmt.Println(key, state)
	}

	next, _, _ := orders.Above("tenant-1/orders/8").Min()
	fmt.Println("after order 8:", next)

	snapshot := orders.Clone()
	orders.Delete("tenant-1/orders/7")
	first, _ := snapshot.Nth(0)
	fmt.Println("first in snapshot:", first)
	fmt.Println("its position now:", orders.Index(first))
}
```

Output:

```text
order 8: paid
orders of tenant-1: 3
tenant-1/orders/9 open
tenant-1/orders/8 paid
tenant-1/orders/7 shipped
after order 8: tenant-1/orders/9
first in snapshot: tenant-1/orders/7
its position now: -1
```

## When to use it

Use `buzztree` when you need string keys in order and you search or scan them, especially if the keys share long prefixes or the map is large enough for garbage collection cost to matter.

Choose something else in these cases, based on the [benchmarks](#measurements), with tenant keys unless a case names others:

- If you do not need order, use a Go map. In a map of 1 million keys, its lookups and random inserts are more than four times as fast.
- If you build or scan very many small maps, [`tidwall/btree`](https://github.com/tidwall/btree) is faster. It builds a map of 10 keys in 0.49 µs, against 0.89 µs, and scans it in 17 ns, against 35 ns. Its lookups are slower than those of `buzztree`, at both 10 and 1,000 keys.
- If allocation rate matters, note that random inserts allocate 318 bytes per key in total, against 71 for `tidwall/btree`, which keeps the caller's key instead of copying it. Sorted inserts allocate 89 against 52.
- If you delete most of a large map and keep the rest, a map that lost 90% of its keys keeps 142 bytes per remaining key, against 96 for `tidwall/btree`.
- If you scan keys of more than 256 bytes, or short words, `tidwall/btree` is faster. With 1 million keys of 300 bytes, a scan takes 26 ns for each key, against 17 ns. With the 235,976 words of `/usr/share/dict/words` on macOS, it takes 3.4 ns, against 2.2 ns.
- If you load keys that are already in order, the `Load` method of `tidwall/btree` takes 26 ns for each key, against 92 ns with `Set` of `buzztree`.
- If random inserts or writes after a clone dominate, [`statedb/part`](https://github.com/cilium/statedb) is faster. The first insert after a `Clone` of 1 million keys takes 2.1 µs, against 0.77 µs for `statedb/part`. `tidwall/btree` takes about as long as `buzztree`.

## What it can do

- `Set`, `Get`, `Lookup`, `Contains`, and `Delete` work on one key. `Lookup` also reports whether the key is present.
- `Min` and `Max` return the entries at the ends. On a span they find the neighbors of a key, as in `m.Below(key).Max()`.
- `All` and `Backward` iterate over entries in ascending and descending order. `Keys` and `Values` iterate in ascending order.
- `From`, `Above`, `To`, `Below`, and `Prefix` return a span, a live view of part of the map. `From` and `To` include their bound, and `Above` and `Below` exclude it. Spans can be narrowed further, as in `m.From(low).Below(high)`.
- `Nth` returns the entry at a position, `Index` returns the position of a key, and `Len` on a span counts its entries without walking them. All three work on a map and on a span.
- `Clone` takes constant time. The two maps share nodes until one of them writes.
- The map may change during iteration. Each step yields the next key after the last one, in the direction of the iterator. A loop that keeps inserting keys ahead of the iterator does not end.

Run `go doc -all github.com/freshdresch/go-data-structures/buzztree` for every method.

## What to know

- The map returns keys without copying them. A returned key can keep up to 20 KiB of key storage alive, and a key of more than 256 bytes keeps only itself alive. If you keep a few keys for a long time, copy them with `strings.Clone`. For keys of a named string type `K`, write `K(strings.Clone(string(key)))`.
- Values are stored in the nodes, so inserts move them, and the first write to a node after `Clone` copies all of its values. Store pointers to large values.
- The rules for concurrent use are those of a Go map. Concurrent reads are safe, and a write needs exclusive access. `Clone` counts as a write. After it returns, different goroutines can use the two maps, including to write. `Clone` copies values by assignment, so anything a value points to stays shared.
- Do not copy a `Map` after first use. Use `Clone`. `go vet` reports copies.

## How it works

All entries are in the leaves of a B+ tree, which hold up to 64 entries each. Inner nodes have up to 32 children. A search compares the prefix that the keys of a node share once, then compares the next 8 bytes of each candidate as an integer. Each leaf copies its keys of up to 256 bytes into one buffer, which gives the garbage collector fewer pointers to follow. Inner nodes count the entries below each child, which answers position lookups. Clones share nodes and copy a node before they write to it. The [package source](map.go) has the API documentation.

## Measurements

These figures are for maps of 1 million "tenant" keys such as `tenant-0001/collection/orders/id/3f9a...`, about 50 bytes long, with `int` values. These keys start alike, which suits `buzztree`. [When to use it](#when-to-use-it) has figures for other keys. The figures were measured on an Apple M3 Pro with Go 1.27.5 and are medians of 6 rounds (3 rounds for memory and garbage collection). Lower is better, and differences under about 10% are ties. linux/amd64 has not been measured.

| Operation | `buzztree` | `tidwall/btree` v1.8.2 | `statedb/part` v0.9.5 | `x/exp/collection/sorted` b60be12c2001 | Go map |
|---|---|---|---|---|---|
| Lookup | 401 ns | 582 ns | 415 ns | 1,144 ns | 90 ns |
| Scan, per key | 9.4 ns | 13 ns | 47 ns | 85 ns | n/a |
| Seek and read 100 | 1.5 µs | 1.9 µs | 5.4 µs | 9.5 µs | n/a |
| Random insert, per key | 397 ns | 491 ns | 283 ns | 868 ns | 92 ns |
| Delete, per key | 466 ns | 628 ns | 521 ns | 1,160 ns | 141 ns |
| Clone, then replace one value | 1.3 µs | 1.6 µs | 0.96 µs | not measured | not measured |
| Memory per key | 95 B | 94 B | 142 B | 121 B | 113 B |
| Memory per remaining key after deleting 90% | 142 B | 96 B | 170 B | 121 B | 616 B |
| CPU time per garbage collection | 13 ms | 40 ms | 245 ms | 151 ms | 32 ms |

A Go map is not ordered. `sorted.Map` and a Go map copy every entry when they are cloned, so the clone row leaves them out at this size. `buzztree` copies each new key while the others keep the caller's string, which explains part of its insert allocations. The memory figures include the key bytes for every implementation.

The benchmarks are a separate module that needs Go 1.27. To run them from the repository root:

```sh
cd benchmark
go test -run '^$' -bench . ./orderedmap
```

The full set is large. From the same `benchmark` directory, this example runs lookups and scans for two implementations at one size:

```sh
go test -run '^$' -bench '^Benchmark(Get|Scan)$/impl=(buzztree|tidwall)$/keys=tenant$/^size=1000000$' ./orderedmap
```

The [benchmark package documentation](../benchmark/orderedmap/doc.go) describes the workloads and their limits.
