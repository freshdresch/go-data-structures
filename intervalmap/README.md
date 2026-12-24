# intervalmap

`intervalmap` is an ordered map from ranges of keys to values. The ranges can overlap. The map finds the ranges that contain a key or overlap another range, in order, without looking at every range.

```sh
go get github.com/freshdresch/go-data-structures/intervalmap
```

The package needs Go 1.25.5 or later and uses only the standard library.

## Examples

### Rules for ports

A range holds the keys from its low end up to, but not including, its high end. The end of a range is therefore one past its last port, which needs more than 16 bits for port 65535.

```go
package main

import (
	"fmt"

	"github.com/freshdresch/go-data-structures/intervalmap"
)

func main() {
	var rules intervalmap.Map[uint32, string]
	allow := func(first, last uint16, rule string) {
		rules.Set(uint32(first), uint32(last)+1, rule)
	}
	allow(0, 1023, "system")
	allow(443, 443, "https")
	allow(1024, 65535, "user")

	for ports, rule := range rules.Containing(443) {
		fmt.Println(rule, ports.Low, ports.High-1)
	}
}
```

Output:

```text
system 0 1023
https 443 443
```

### Bookings that overlap a time

The body of a loop must not add or delete a range, so this program collects the ranges first and deletes them afterward.

```go
package main

import (
	"fmt"

	"github.com/freshdresch/go-data-structures/intervalmap"
)

func main() {
	var bookings intervalmap.Map[int, string]
	bookings.Set(9, 11, "standup")
	bookings.Set(10, 12, "review")
	bookings.Set(12, 14, "lunch")

	// The room is closed from 10 to 12. Lunch starts at 12, so it can stay.
	var canceled []intervalmap.Range[int]
	for span := range bookings.Overlapping(10, 12) {
		canceled = append(canceled, span)
	}
	for _, span := range canceled {
		name, _ := bookings.Delete(span.Low, span.High)
		fmt.Println("canceled", name)
	}
	fmt.Println("left:", bookings.Len())
}
```

Output:

```text
canceled standup
canceled review
left: 1
```

## When to use it

Use `intervalmap` when ranges can overlap and the keys are integers, floats, or strings. In the [measurements](#measurements), it was faster than four other Go libraries in every timed row, and its queries allocated nothing. With 1 million ranges and integer keys, it found the 2 ranges around a point in 0.27 µs, and the next fastest library took 0.80 µs.

Other libraries are a better choice in these cases:

- **IP addresses:** [`gaissmai/interval`](https://github.com/gaissmai/interval) keeps IPv4 and IPv6 apart in one tree and takes ranges that include their last address. It can also find the most specific range around a point and the ranges inside a range, loop backward, and keep old versions of the tree. Readers of an old version need no lock while another goroutine makes a new one. It needs Go 1.27.
- **Several values for one range, or keys with a comparison function:** [`rdleal/intervalst`](https://github.com/rdleal/intervalst) has both. It also has rank, select, floor, and ceiling, and it can save a tree. Several goroutines can share one, because it takes a lock on every call.
- **Ranges that never overlap, with cutting and merging:** gVisor's [`segment`](https://github.com/google/gvisor/tree/master/pkg/segment) package has them for integer keys. It is a template that generates code, not a package to import directly.

`intervalmap` does not cut or merge ranges. A program that must keep its ranges apart has to check with `Overlapping` before it calls `Set`.

## Ends of ranges

To include the last key, use an end that is one past it. The bounds of a query need the same conversion as those of a stored range.

| Keys | End of a range that includes `last` |
|---|---|
| Integers | `last + 1`, in a type that can hold it |
| Strings | `last + "\x00"` |
| Floats | `math.Nextafter(last, math.Inf(1))`, or `math.Nextafter32(last, float32(math.Inf(1)))` for `float32` |

- The largest value of an integer type, and positive infinity, cannot be inside a range. Strings have no largest value. For a range without an end, use an end above every key in the program.
- Times can be `int64` keys from `UnixNano`. That is already an exclusive end if the time is the first moment after the range. It covers the years 1678 to 2262. Outside of them, also for the zero `time.Time`, the result is meaningless and there is no error. Coarser units, such as `Unix`, round, so a range can lose its last part.

## What to know

- `Set` panics unless `low < high`. Check bounds that come from outside the program first. `Get`, `Delete`, and `Overlapping` find nothing for such bounds, and `Containing` finds nothing for a NaN.
- The map holds one value for each exact range. To keep several, use a value type that holds them, such as a slice.
- A loop panics if it goes on after its body added or deleted a range, also in its last pass. The body can replace the value of a range that is in the map, and it can change the map and then leave the loop.
- Several goroutines can read a map at once. If any goroutine changes it, which includes replacing a value, you must synchronize every access.
- Do not copy a map after first use. `go vet` reports copies.
- Use pointers for large values, because the map reserves room for up to 32 values at a time, and an insert moves some of them.
- The first range allocates about 800 bytes with 8-byte keys and values, so the map does not suit programs with very many tiny maps.
- A string key that is a piece of a larger string keeps all of it in memory. `strings.Clone` avoids that.

## How it works

The map is a B+ tree with up to 32 entries in each node. The ranges are in the leaves, ordered by their low end and then by their high end. For each child, an inner node stores where the child's first range starts and the largest high end of all ranges below it. A query skips a child if that largest end is not after the start of the query, and stops at the first child that starts at or after the end of the query.

A query with `k` results visits at most `k + 1` paths from the root to a leaf. The low ends in a node are next to each other in memory, and so are the high ends, so a query over numbers loads few cache lines. A comparison of strings has to follow a pointer to the bytes, so the gain is smaller there.

## Measurements

- Machine: an Apple M3 Pro and Go 1.27.5, on one core. Linux is not measured.
- Each time is the median of 5 rounds. Other programs ran during some of them, and single rounds took 0.6 to 2.5 times the median. The size of a gap is therefore approximate, but the slowest round of `intervalmap` was faster than the fastest round of every other library in every timed row.
- Keys are `int64`, or strings of 40 bytes of which the first 27 are the same. Values are `int64`.
- Libraries: `gaissmai/interval` v0.11.0, `rdleal/intervalst` v1.5.0, `zyedidia/generic` v1.2.1, and `etcd/pkg/v3/adt` v3.7.5. A dash means that the library does not support the row. `gaissmai/interval` has no string keys, and `zyedidia/generic` cannot hold two ranges with the same low end.

The ranges are laid out in three ways:

- **Even:** random low ends, and lengths up to 4 times the average gap between them. About 2 ranges contain a point.
- **Mixed:** the same with lengths up to 3 gaps, but 1% of the ranges can be up to 1,700 gaps long. On average, 7 ranges contain a point with 1,000 ranges in the map, and 10 with 1 million.
- **Equal lows:** all ranges start at the same key. The points are chosen so that about 6 ranges contain each.

### Ranges that contain a point

| Keys, layout | Ranges | `intervalmap` | `gaissmai` | `intervalst` | `zyedidia` | `etcd` |
|---|---|---|---|---|---|---|
| Integers, even | 1,000 | 50 ns | 110 ns | 164 ns | 109 ns | 308 ns |
| | 100,000 | 104 ns | 319 ns | 393 ns | 253 ns | 636 ns |
| | 1 million | 268 ns | 1,280 ns | 1,220 ns | 795 ns | 1,815 ns |
| Integers, mixed | 1,000 | 137 ns | 232 ns | 613 ns | 274 ns | 1,269 ns |
| | 100,000 | 356 ns | 983 ns | 2,100 ns | 772 ns | 2,818 ns |
| | 1 million | 743 ns | 5,780 ns | 8,265 ns | 2,432 ns | 11,250 ns |
| Integers, equal lows | 1,000 | 57 ns | 88 ns | 159 ns | – | 369 ns |
| | 100,000 | 70 ns | 109 ns | 192 ns | – | 542 ns |
| Strings, even | 1,000 | 173 ns | – | 282 ns | 260 ns | 502 ns |
| | 1 million | 1,256 ns | – | 2,150 ns | 1,791 ns | 3,541 ns |

### Ranges that overlap a range

The range of the query is 10 average gaps wide. It overlaps about 12 ranges with the even layout, and 17 to 20 with the mixed one.

| Keys, layout | Ranges | `intervalmap` | `gaissmai` | `intervalst` | `zyedidia` | `etcd` |
|---|---|---|---|---|---|---|
| Integers, even | 1,000 | 76 ns | 146 ns | 296 ns | 239 ns | 443 ns |
| | 100,000 | 135 ns | 456 ns | 592 ns | 491 ns | 853 ns |
| | 1 million | 355 ns | 1,972 ns | 1,977 ns | 1,549 ns | 2,965 ns |
| Integers, mixed | 1,000 | 163 ns | 313 ns | 754 ns | 416 ns | 1,324 ns |
| | 100,000 | 385 ns | 1,161 ns | 2,293 ns | 1,041 ns | 3,050 ns |
| | 1 million | 980 ns | 6,259 ns | 9,163 ns | 3,025 ns | 10,700 ns |
| Strings, even | 1,000 | 248 ns | – | 549 ns | 653 ns | 727 ns |
| | 1 million | 1,554 ns | – | 3,519 ns | 3,190 ns | 5,284 ns |

### Changes

Each figure is for 4 changes together: delete a random range, set a new one, delete that one, and set the first one again.

| Keys, layout | Ranges | `intervalmap` | `gaissmai` | `intervalst` | `zyedidia` | `etcd` |
|---|---|---|---|---|---|---|
| Integers, even | 1,000 | 276 ns | 570 ns | 1,142 ns | 347 ns | 682 ns |
| | 100,000 | 499 ns | 1,525 ns | 2,103 ns | 782 ns | 1,571 ns |
| | 1 million | 927 ns | 3,890 ns | 4,403 ns | 2,262 ns | 3,226 ns |
| Integers, mixed | 1,000 | 283 ns | 581 ns | 1,218 ns | 351 ns | 772 ns |
| | 100,000 | 530 ns | 1,535 ns | 2,317 ns | 822 ns | 1,498 ns |
| | 1 million | 933 ns | 3,643 ns | 4,146 ns | 2,047 ns | 3,406 ns |
| Integers, equal lows | 1,000 | 291 ns | 602 ns | 1,265 ns | – | 724 ns |
| | 100,000 | 533 ns | 1,398 ns | 2,332 ns | – | 1,701 ns |
| Strings, even | 1,000 | 573 ns | – | 1,780 ns | 821 ns | 1,040 ns |
| | 1 million | 2,740 ns | – | 7,408 ns | 4,728 ns | 5,265 ns |

### Memory

These are the bytes on the heap for each range with integer keys, the even layout, and 1 million ranges inserted. An `int64` range with its value is 24 bytes.

| Order of changes | `intervalmap` | `gaissmai` | `intervalst` | `zyedidia` | `etcd` |
|---|---|---|---|---|---|
| Inserted at random | 39 B | 104 B | 96 B | 64 B | 120 B |
| Inserted in ascending order | 28 B | 104 B | 96 B | 64 B | 120 B |
| 75% deleted at random afterward | 76 B | 104 B | 96 B | 64 B | 126 B |

After many deletes, the nodes of `intervalmap` are partly empty, so it then uses more memory for each range than `zyedidia/generic`.

### What the comparison includes

- Every query visits all of its results and adds up the values.
- The queries of `intervalmap` allocate nothing. The others allocate 1 to 5 times for each query. For `gaissmai/interval`, that is 4 allocations with a `for range` loop over the results. For a point query of `zyedidia/generic` with string keys, one allocation comes from building the end of the range, `key + "\x00"`.
- `rdleal/intervalst` takes a lock on every call, and the others do not.
- `rdleal/intervalst` and `zyedidia/generic` return a new slice for each query. `intervalst` returns only the values, and the others also give the ranges.

## Run the benchmarks and tests

The [benchmarks](../benchmark/intervalmap) are a separate Go module that needs Go 1.27, so run them from its folder. From the repository root:

```sh
(cd benchmark/intervalmap && go test -run '^$' -bench 'Containing|Overlapping|Update' -cpu 1 -benchtime 50ms -count 5)
(cd benchmark/intervalmap && go test -run '^$' -bench Memory -benchtime 1x)
```

Run the tests from the repository root. The last command checks that all of the libraries give the same answers:

```sh
go test ./intervalmap
go test -race ./intervalmap
go test -run '^$' -fuzz FuzzMap -fuzztime 30s ./intervalmap
(cd benchmark/intervalmap && go test)
```
