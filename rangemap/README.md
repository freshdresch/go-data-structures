# rangemap

`rangemap` is an ordered map from ranges of keys to values, in which every key has at most one value. Setting a range overwrites whatever it covers. Neighbors that touch and have equal values become one range.

```sh
go get github.com/freshdresch/go-data-structures/rangemap
```

The package needs Go 1.25.5 or later and uses only the standard library.

## Examples

### Overwriting and cutting

A range holds the keys from its low end up to, but not including, its high end.

```go
package main

import (
	"fmt"

	"github.com/freshdresch/go-data-structures/rangemap"
)

func main() {
	var shifts rangemap.Map[int, string]
	shifts.Set(0, 24, "Ana")
	shifts.Set(9, 17, "Ben")
	shifts.Delete(12, 13)
	for hours, name := range shifts.All() {
		fmt.Println(hours.Low, hours.High, name)
	}

	hours, name, found := shifts.Find(10)
	fmt.Println(hours.Low, hours.High, name, found)

	// Every hour is Ana's again, so the ranges become one.
	shifts.Set(9, 17, "Ana")
	fmt.Println(shifts.Len())
}
```

Output:

```text
0 9 Ana
9 12 Ben
13 17 Ben
17 24 Ana
9 12 Ben true
1
```

### Missing data

A `Map[K, struct{}]` is a set of keys. `Gaps` lists what is missing between two bounds.

```go
package main

import (
	"fmt"

	"github.com/freshdresch/go-data-structures/rangemap"
)

func main() {
	var received rangemap.Map[int64, struct{}]
	receive := func(offset, length int64) {
		received.Set(offset, offset+length, struct{}{})
	}
	receive(0, 1000)
	receive(3000, 1000)
	receive(1000, 500)

	for missing := range received.Gaps(0, 4000) {
		fmt.Println("missing", missing.Low, missing.High)
	}
	for last := range received.Backward() {
		fmt.Println("last", last.Low, last.High)
		break
	}
}
```

Output:

```text
missing 1500 3000
last 3000 4000
```

### Received data

These are the steps of a TCP or QUIC receiver. Each takes logarithmic time in the number of ranges, and none loops over the whole map.

```go
package main

import (
	"fmt"
	"math"

	"github.com/freshdresch/go-data-structures/rangemap"
)

func main() {
	var received rangemap.Map[int64, struct{}]
	received.Set(3000, 4000, struct{}{})
	received.Set(6000, 7000, struct{}{})

	// The whole block that new data became a part of, for a SACK option.
	received.Set(4000, 5000, struct{}{})
	block, _, _ := received.Find(4000)
	fmt.Println("block", block.Low, block.High)

	// The first range that ends after a position. It can start before the position.
	for span := range received.Overlapping(5500, math.MaxInt64) {
		fmt.Println("next", span.Low, span.High)
		break
	}

	// Remove everything up to a position.
	received.Delete(0, 5000)
	fmt.Println("ranges", received.Len())
}
```

Output:

```text
block 3000 5000
next 6000 7000
ranges 1
```

## When to use it

Use `rangemap` when a later range replaces an earlier one, and the keys are integers, floats, or strings. Examples are received sequence numbers, file extents, the state of pages, and schedules. The figures below are from the [measurements](#measurements).

- **Compared with a sorted slice of ranges:** the slice is the better choice for data that rarely changes, or for up to a few hundred ranges. Its loops are faster and its lookups slightly faster, but a write that changes the number of ranges moves everything behind it. With 1 million ranges, overwriting a random one took 171 µs, and 0.32 µs with `rangemap`. The slice pays off there only with [more than a thousand reads for each write](#reads-and-writes-together).
- **Compared with [`regiontree`](https://github.com/RaduBerinde/axisds):** `rangemap` took about half the time or less for lookups and loops, and about a fifth or less for writes. `regiontree` can also compute a new value from the old one, clone a map cheaply, loop backward over a part of the map, and use keys with a comparison function.
- **For very few ranges that only hold keys,** such as the acknowledged data of one connection, a small slice that is scanned from the start is the fastest: 6 ns for each segment against 21 ns with 1 range on average, and 8 ns against 16 ns with 10.

`rangemap` does not hold ranges that overlap. It also has no index by size, so an allocator that looks for a large enough gap needs one of its own.

## Values must be true for every key

A range that is cut keeps its value in both parts, so a value must not depend on where its range starts.

- **Extents:** store the physical position minus the logical one, not the physical start. Extents that are next to each other in both then also become one range.
- **Buffers:** store a pointer to a struct with the buffer and the key of its first byte. Different pointers never become one range.
- **Keeping the first value instead of the last one:** collect the `Gaps` between the bounds of the new range, and then set only those.

`Set` and `Delete` do not report what they replace. If the program has to release it, such as the blocks of an extent, loop over `Overlapping` with the same bounds first, and cut the results with `max` and `min`.

Values are compared with `==`. For values that cannot be compared, such as slices, use pointers. A value type that is or contains an interface compiles, but `Set` panics when it compares two values that cannot be compared.

## Data from another computer

- `Set` does nothing if `low == high`, and otherwise panics unless `low < high`. Check bounds from outside the program first. An offset plus a length can wrap to a smaller number.
- A peer that sends every second key creates a range for each one. Check `Len` and limit it.
- If a reassembler deletes the keys that it delivered, `Gaps` returns them again when they arrive late. First drop new data that ends at or before the first key that is not delivered yet, and raise the low bound of other data to that key.
- Convert sequence numbers that wrap to numbers that do not, such as offsets from the start of the stream.

## Ends of ranges

To include the last key, use an end that is one past it.

| Keys | End of a range that includes `last` |
|---|---|
| Integers | `last + 1`, in a type that can hold it |
| Strings | `last + "\x00"` |
| Floats | `math.Nextafter(last, math.Inf(1))`, or `math.Nextafter32(last, float32(math.Inf(1)))` for `float32` |

- The largest value of an integer type and positive infinity cannot be inside a range. Strings have no largest value. The first range from `Backward` has the highest end in the map.
- Times can be `int64` keys from `UnixNano`, which covers the years 1678 to 2262. Outside of them, also for the zero `time.Time`, the result is meaningless and there is no error.

## What to know

- `Overlapping` returns whole ranges, which can reach out of the bounds that you asked for. `Gaps` cuts its results at the bounds.
- A loop panics if it goes on after its body called `Set` or `Delete`, even if the call changed nothing. To change what a loop finds, collect the ranges first, or leave the loop.
- Several goroutines can read a map at once. If any goroutine calls `Set` or `Delete`, you must synchronize every access.
- Do not copy a map after first use. `go vet` reports copies.
- Use pointers for large values, because a change can move dozens of them.
- `Find`, a change to a few ranges, and the first result of a loop take logarithmic time in the number of ranges. Leaving a loop early skips the rest of its work. One `Set` or `Delete` over very many ranges takes time in proportion to their number. Over 1 million ranges, it took about 8 ms.
- Most writes allocate nothing. A write allocates when the first leaf grows, or when a node splits and the map has no removed one to use again. A map keeps at most one removed leaf and one removed inner node. While 4,000 separate ranges moved forward, a `Set` with its `Delete` allocated nothing. When 5% of the segments of a stream arrived 100,000 segments late, the map needed a new leaf about once in 20,000 segments.
- If one `Set` or `Delete` empties several leaves, the map keeps only one of them and allocates the others again when it needs them. In a map of 4,000 ranges, adding 200 and then deleting 200 with one call allocated about 4.5 times.
- A map that is empty again keeps up to three nodes. They take less than 5 KB with 8-byte keys and values. Each leaf has room for 64 ranges with their values, so large values take much more.
- A map keeps the strings that it got as bounds. A piece of a larger string keeps all of it in memory, and `strings.Clone` avoids that.

## How it works

The map is a B+ tree with up to 62 ranges in each leaf and up to 62 children in each inner node. Because ranges never overlap, their starts and ends have the same order, so an inner node stores only where the last range of each child ends.

Most writes change one leaf. A write that covers more removes the ranges of one leaf after another, and then stores the new range. The first leaf starts with room for 4 ranges and doubles, so a small map takes little memory.

## Measurements

- Machine: an Apple M3 Pro and Go 1.27.5, on one core. Linux is not measured.
- Each time is the median of 5 rounds, unless its table says otherwise. Other programs ran during many of them, so treat differences under about 20% as ties.
- Keys and values are `int64`, and values are random from 1 to 1,000.
- "Sorted slice" is a slice of ranges with binary search. "Scanned slice" is searched from the start and holds only keys, as in [`golang.org/x/net/quic`](https://go.googlesource.com/net/+/master/quic/rangeset.go). `regiontree` is from `axisds` v3 at commit `54e03a7b4b4a`.
- gVisor's [`segment`](https://github.com/google/gvisor/tree/master/pkg/segment) is a template that generates code for integer keys, not a package to import. The version from commit `88ed0b2c0e0c` was measured with a copy for `int64` that is not in this repository.

### Overwrite a random range

The first column is the average number of ranges in the map, rounded. The rows up to 1,000 ranges give the fastest of 21 rounds, because other programs disturbed them most. In every one of these rounds, `rangemap` was faster than `regiontree` and gVisor.

| Ranges | `rangemap` | `regiontree` | gVisor | Sorted slice |
|---|---|---|---|---|
| 6 | 34 ns | 197 ns | 82 ns | 27 ns |
| 18 | 47 ns | 325 ns | 111 ns | 41 ns |
| 67 | 69 ns | 453 ns | 132 ns | 56 ns |
| 256 | 78 ns | 644 ns | 147 ns | 83 ns |
| 1,000 | 86 ns | 754 ns | 171 ns | 170 ns |
| 10,000 | 131 ns | 999 ns | 233 ns | 1,534 ns |
| 100,000 | 170 ns | 1,236 ns | 290 ns | 16,680 ns |
| 1 million | 316 ns | 1,610 ns | 607 ns | 170,800 ns |

### Look up a key

| Ranges | `rangemap` | `regiontree` | gVisor | Sorted slice |
|---|---|---|---|---|
| 21 | 17 ns | 47 ns | 17 ns | 15 ns |
| 1,053 | 44 ns | 93 ns | 50 ns | 40 ns |
| 9,894 | 67 ns | 136 ns | 82 ns | 63 ns |
| 99,839 | 99 ns | 198 ns | 138 ns | 93 ns |
| 997,664 | 194 ns | 433 ns | 445 ns | 161 ns |

### Loop over 11 to 13 ranges

| Ranges | `rangemap` | `regiontree` | gVisor | Sorted slice |
|---|---|---|---|---|
| 21 | 61 ns | 192 ns | 43 ns | 21 ns |
| 1,053 | 90 ns | 274 ns | 83 ns | 49 ns |
| 9,894 | 117 ns | 374 ns | 146 ns | 76 ns |
| 99,839 | 158 ns | 481 ns | 258 ns | 113 ns |
| 997,664 | 309 ns | 846 ns | 664 ns | 176 ns |

### Reads and writes together

The lookups and loops above read a map that is already built, so they leave out what it costs to keep a slice in order. The slice is never sorted again, but a write that changes the number of ranges moves all ranges behind it, as nearly every random overwrite does. This is how many reads for each random overwrite the slice needs to make up for that:

| Ranges | Extra time for a write to the slice | Lookups for each write | Loops for each write |
|---|---|---|---|
| 10,000 | 1.4 µs | about 300 | about 35 |
| 100,000 | 16.5 µs | about 3,000 | about 360 |
| 1 million | 170 µs | about 5,000 | about 1,300 |

These are calculated from the medians in the tables. The lookups differ by less than 20%, which counts as a tie above, so the numbers of lookups show only the order of magnitude.

### Segments that arrive with losses

Segments of 1,460 keys arrive in order, except that a lost one arrives later. Everything before the first hole is deleted. Each figure is the time for one segment with its delete. The last row gives the fastest of 11 rounds, because other programs disturbed it.

| Loss, delay of a lost segment | Average ranges | `rangemap` | `regiontree` | gVisor | Sorted slice | Scanned slice |
|---|---|---|---|---|---|---|
| 1%, 100 segments | 1 | 21 ns | 125 ns | 16 ns | 13 ns | 6 ns |
| 1%, 1,000 segments | 10 | 16 ns | 159 ns | 14 ns | 11 ns | 8 ns |
| 5%, 1,000 segments | 47 | 21 ns | 205 ns | 24 ns | 14 ns | 25 ns |
| 5%, 20,000 segments | 950 | 29 ns | 339 ns | 38 ns | 29 ns | 422 ns |
| 5%, 100,000 segments | 4,750 | 42 ns | 611 ns | 62 ns | 119 ns | 2,819 ns |

### Overwrite 1 million ranges with one

Each figure is the median of 5 runs, which varied by up to a factor of 2.7.

| `rangemap` | `regiontree` | gVisor | Sorted slice |
|---|---|---|---|
| 8 ms | 292 ms | 37 ms | 1 ms |

### Memory

| Map | `rangemap` | `regiontree` | gVisor | Sorted slice |
|---|---|---|---|---|
| 1 million ranges after random writes, for each range | 46 B | 54 B | 70 B | not measured |
| 1 million ranges set in ascending order, for each range | 27 B | 76 B | 104 B | 28 B |
| A whole map with 1 range | 224 B | 456 B | 208 B | 48 B |
| A whole map with 10 ranges | 512 B | 1,064 B | 832 B | 408 B |

The queries of all of these allocate nothing. An overwrite of a random range allocates less than once in 100 writes with `rangemap`, and once on average with `regiontree`.

## Run the benchmarks and tests

The [benchmarks](../benchmark/rangemap) are in the benchmark module, which is a separate Go module, so run them from inside `benchmark/`. From the repository root:

```sh
(cd benchmark && go test -run '^$' -bench 'Overwrite|Find|Overlapping|Segments' -cpu 1 -benchtime 50ms -count 5 ./rangemap)
(cd benchmark && go test -run '^$' -bench SetOverAll -cpu 1 -benchtime 3x ./rangemap)
(cd benchmark && go test -run '^$' -bench Memory -benchtime 1x ./rangemap)
```

Run the tests from the repository root:

```sh
go test ./rangemap
go test -race ./rangemap
go test -run '^$' -fuzz FuzzMap -fuzztime 30s ./rangemap
```
