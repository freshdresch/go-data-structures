# Go data structures

Generic data structures and collection helpers for Go: fixed-capacity buffers, an ordered map for
string keys (`buzztree`), a map from ranges to values (`intervalmap`), a map of ranges that never
overlap (`rangemap`), concurrent ring queues, a table that gives out its own keys (`slotmap`), a
concurrent ordered map (`snapmap`), map-backed sets, a timer wheel, statistics over a window of
time (`windowstats`), and functions that complement the standard `maps` and `slices` packages.
Import the packages you need. There is no Go package at the module root.

## Packages

| Package | Use it for |
|---|---|
| [`buffer`](buffer/README.md) | Reuse fixed-capacity storage and consume elements from either end. |
| [`buzztree`](buzztree/README.md) | Keep string keys in order, with range, prefix, and position lookups. |
| [`intervalmap`](intervalmap/README.md) | Find the ranges that contain a key or overlap another range. |
| [`rangemap`](rangemap/README.md) | Give ranges of keys a value, overwrite parts of them, and list what is missing. |
| [`ring/dpdk`](ring/dpdk/README.md) | Transfer values or batches, modeled on DPDK's `rte_ring`. |
| [`ring/frontier`](ring/README.md) | Transfer values or batches with no wait for earlier callers. |
| [`set`](set/README.md) | Track membership and compute unions, intersections, and differences. |
| [`slotmap`](slotmap/README.md) | Refer to objects by small keys that find nothing after the object is deleted. |
| [`snapmap`](snapmap/README.md) | Share an ordered map between goroutines, with consistent scans and snapshots. |
| [`timerwheel`](timerwheel/README.md) | Track many timers in one goroutine, or notify many goroutines when theirs fire. |
| [`windowstats`](windowstats/README.md) | Ask for quantiles and rates over the last minute or any other window of time. |
| [`xmaps`](xmaps/README.md) | Collect keys or values, invert a map, or merge maps into a new result. |
| [`xslices`](xslices/README.md) | Remove duplicates, partition elements, and find or reverse elements. |

The library packages use only the Go standard library. Tests and the separate benchmark
module have additional dependencies.

## Install

Use Go 1.25.5 or later, as declared in [go.mod](go.mod). In your own Go module, add the package
you want:

```sh
go get github.com/freshdresch/go-data-structures/set
```

Replace `set` with `buffer`, `buzztree`, `intervalmap`, `rangemap`, `ring/dpdk`, `ring/frontier`,
`slotmap`, `snapmap`, `timerwheel`, `windowstats`, `xmaps`, or `xslices` for another package. Import
paths share the prefix `github.com/freshdresch/go-data-structures/`.

## Example

This program uses five of the packages. It runs sequentially so that the output is reproducible.

```go
package main

import (
	"fmt"
	"log"

	"github.com/freshdresch/go-data-structures/buffer"
	"github.com/freshdresch/go-data-structures/ring/dpdk"
	"github.com/freshdresch/go-data-structures/set"
	"github.com/freshdresch/go-data-structures/xmaps"
	"github.com/freshdresch/go-data-structures/xslices"
)

func main() {
	pending := buffer.NewBuffer[int](4)
	pending.Append(10, 20, 30)
	pending.Consume(2)
	pending.Append(40, 50, 60)
	fmt.Println("buffer:", pending.Slice())

	queue, err := dpdk.NewSPSCQueue[string](4)
	if err != nil {
		log.Fatal(err)
	}
	if err := queue.Enqueue("job"); err != nil {
		log.Fatal(err)
	}
	job, err := queue.Dequeue()
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("queue:", job)

	wanted := set.Of("read", "write")
	granted := set.Of("read")
	missing := wanted.Difference(granted)
	fmt.Println("missing write:", missing.Contains("write"))
	fmt.Println("wanted unchanged:", wanted.Len())

	defaults := map[string]int{"workers": 2}
	overrides := map[string]int{"workers": 4}
	config := xmaps.Merge(defaults, overrides)
	fmt.Println("workers:", config["workers"])
	byCount, err := xmaps.Invert(config)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("setting:", byCount[4])

	values := xslices.Unique([]int{3, 1, 3, 2, 1})
	odd, even := xslices.Partition(values, func(value int) bool {
		return value%2 != 0
	})
	fmt.Println("unique:", values)
	fmt.Println("odd:", odd, "even:", even)
}
```

Output:

```text
buffer: [30 40 50 60]
queue: job
missing write: true
wanted unchanged: 2
workers: 4
setting: workers
unique: [3 1 2]
odd: [3 1] even: [2]
```

## Buffers

[`Buffer[T]`](buffer/buffer.go) separates the live elements from the backing array's capacity.
`Consume` advances the front without copying. When an append needs more space at the end,
the buffer compacts live elements to the front. Capacity stays fixed. `Append` and `Grow` panic
if the result would exceed it.

Use `Grow` to reserve elements to fill directly, or `AvailableBuffer` to build a slice for an
immediately following append. `Grow` can expose stale values. `GrowAndZero` clears new elements.
Removal and reset methods also have `AndZero` variants. `CompactAndZero` moves the live elements
and clears all other previously written storage.

[`BytesBuffer`](buffer/bytes_buffer.go) adds `io.Reader` and `io.Writer` methods to a byte buffer.
Unlike a growing `bytes.Buffer`, it has fixed capacity. `Write` and `WriteString` append as much
as fits, then return the number written and `buffer.ErrFull` if the input did not fit.

[`Pool[T]`](buffer/pool.go) reuses buffers of one capacity. Construct it with `NewPool`.
`Get` returns an empty buffer and can allocate. With `zeroOnPut` set to `true`, `Put` also clears
previously written elements, including elements already removed. Without it, stale values can
remain in the backing array.

`Slice`, `Bytes`, and slices returned by `Grow` share the buffer's storage. Follow their documented
lifetimes and aliasing restrictions. After `Put`, stop using both the buffer and any slices into it.

## Ordered map

[`buzztree.Map[K ~string, V any]`](buzztree/map.go) keeps string keys in byte order. It iterates in both directions, returns live views of a key range or prefix, finds entries by position, and clones in constant time. Its zero value is ready to use. The [`buzztree` guide](buzztree/README.md) says when another map is the better choice.

## Interval map

[`intervalmap`](intervalmap/README.md) maps ranges of keys to values, and the ranges can overlap. `Containing` loops over the ranges that contain a key, and `Overlapping` over those that overlap another range, both in order and without allocating. Ranges include their low end and not their high end.

Keys are integers, floats, or strings. For IP addresses, [`gaissmai/interval`](https://github.com/gaissmai/interval) is a better fit.

## Range map

[`rangemap`](rangemap/README.md) maps ranges of keys to values, and every key has at most one value. `Set` overwrites whatever the new range covers and cuts ranges that reach out of it. Neighbors that touch and have equal values become one range. `Gaps` lists the parts of a range that have no value, such as data that has not arrived.

Keys are integers, floats, or strings, and values must work with `==`.

## Slot map

[`Map[V any]`](slotmap/map.go) stores values and gives out a small key for each one. A key finds its value without hashing, and finds nothing once the value was deleted. Values never move, so a pointer to one stays valid until its entry is deleted. It fits connections, sessions, or timers that many parts of a program refer to and that can disappear at any time.

For keys that mean something, such as an address, and for many maps with a few entries each, use a Go map. The [`slotmap` guide](slotmap/README.md) has the rules for keys and pointers.

## Ring buffers

The [ring buffers](ring/README.md) come in two packages with the same type names and methods.
[`ring/dpdk`](ring/dpdk/README.md) is modeled on DPDK's `rte_ring`: a returned enqueue's values
are visible to consumers, and DPDK's relaxed tail sync is available as an option.
`ring/frontier` lets callers on a concurrent side publish without waiting for one another, which
is much faster for single-element transfers under contention, but a returned call's effect can
stay invisible to the other side while an earlier caller on its side is unfinished.
`ring/frontier` implements `MPSCQueue`, `SPMCQueue`, and `MPMCQueue`.

`ring/frontier` is the best all-round choice for a concurrent side. It moves a batch of 32 values
at about 2 to 3 ns per value. Vyukov-style queues such as xsync's `MPMCQueue` are faster for
single values, but they have no batch API. Choose `ring/dpdk` when a returned call must mean its
effect is visible, when you need its tuning options, or for SPSC. The
[ring buffer guide](ring/README.md#choosing-a-queue) compares the queues with xsync, Workiva, and
channels.

Choose a type according to which sides your application serializes:

| Type | Producers | Consumers |
|---|---|---|
| `SPSCQueue[T]` | One at a time | One at a time |
| `SPMCQueue[T]` | One at a time | Concurrent |
| `MPSCQueue[T]` | Concurrent | One at a time |
| `MPMCQueue[T]` | Concurrent | Concurrent |

SPSC means single producer, single consumer. The other names substitute multiple producers,
multiple consumers, or both. Opposite sides can run concurrently in every type.
Use the matching `NewSPSCQueue`, `NewSPMCQueue`, `NewMPSCQueue`, or `NewMPMCQueue` constructor.
Capacity must be a power of two from 1 through `2^30`, and every slot is usable.

`Enqueue` and `Dequeue` transfer one value or report `ErrFull` and `ErrEmpty`, respectively.
Bulk methods transfer a whole batch or nothing. Burst methods transfer a prefix and report how
many values moved. Construction options control batch limits, slot clearing, and counts.
`ring/dpdk` adds options for publication behavior on concurrent sides.

A `ring/dpdk` call on a concurrent side can wait internally for another call's progress. A
`ring/frontier` call never waits for another caller, but a stalled caller can hold back the other
side's view of later calls. The queues have no close, cancellation, or notification API. Read the
[ring buffer guide](ring/README.md) and the [`ring/dpdk` guide](ring/dpdk/README.md) for ownership
rules, waiting behavior, options, and the limits of count snapshots before using a queue
concurrently.

## Sets

[`Set[K comparable]`](set/set.go) stores unique elements in a Go map. Its zero value is ready to
use. `Of`, `FromSlice`, and `Collect` construct sets from values, slices, and iterators.

`Union`, `Intersection`, `Difference`, and `Disjunction` return new sets without modifying their
inputs. `Disjunction` is the symmetric difference: elements present in exactly one input.
`Update` adds another set in place. `DifferenceUpdate`, `IntersectionUpdate`, and
`DisjunctionUpdate` apply the corresponding operation in place.

Use `Contains` for membership, `IsSubset` and `IsSuperset` for containment, and `All` to iterate.
`All` and `ToSlice` have unspecified order. Sort a slice when order matters.
Do not copy a set after first use, and do not modify it while iterating with `All`.

## Concurrent ordered map

[`Map[K cmp.Ordered, V any]`](snapmap/map.go) is an ordered map for many goroutines. Writes to different parts of the key space run in parallel, `Get` takes no lock, and scans and snapshots see the map as it was at one instant. Call `Close` on every snapshot.

It is built for large maps with writers on several cores. With 1 million keys on 11 cores of an Apple M3 Pro, it finished 5.3 million `Set` and `Delete` calls per second, a quarter of which changed nothing, and a `tidwall/btree` behind a `sync.RWMutex` finished 1.0 million. On 1 core the locked B-tree is faster, at 0.8 µs for a call against 1.2 µs. The [`snapmap` guide](snapmap/README.md) says when to choose something else and lists all measurements.

## Timer wheel

[`timerwheel`](timerwheel/README.md) tracks many timers. A `Wheel` belongs to one goroutine, such as a packet loop, which passes in the time and gets back the timers that are due. A `Dispatcher` owns a wheel on its own goroutine and tells any number of subscribers that their alarms fired. A timer that was stopped is never returned, even if it had already fired.

Deadlines round up to a tick that you choose. A short tick gives low delay, and a tick near 100 µs used less CPU time than `time.AfterFunc` when tens of thousands of timers fired per second, for a delay of about 0.1 ms. A program with few timers is served better by `time.Timer`.

## Window statistics

[`windowstats`](windowstats/README.md) answers questions about the recent past from a bounded amount of memory. A `Histogram` gives quantiles, the number of values and its rate, and their sum over a window of time, such as the last minute. A `Counter` gives only a sum and its rate. Every method takes the time, so a service that went idle does not keep reporting its last busy minute. Quantiles are at most 1.6% away from the exact value.

With few values in a window, keep them and sort them. If the numbers only go to a dashboard, use a histogram of Prometheus or VictoriaMetrics. The [`windowstats` guide](windowstats/README.md) has the rules for times and concurrency.

## Map and slice helpers

[`xmaps`](xmaps/maps.go) complements the standard `maps` package:

- `Keys` and `Values` return new slices with capacity allocated for the source map's length.
  Their order is unspecified, as with map iteration.
- `Invert` swaps keys and values into a new map. If values repeat, it returns a nil map and an
  error that wraps `ErrDuplicateValue`. Match it with `errors.Is`.
- `Merge` returns a new map. When keys repeat, later input maps win.

[`xslices`](xslices/slices.go) complements the standard `slices` package:

- `Unique` removes all duplicates and preserves first-seen order.
- `Partition` returns matching and nonmatching elements, each in its original order.
- `Reversed` returns a reversed copy. `Reverse` changes the input in place.
- `IndexOf`, `LastIndexOf`, and `IndicesOf` find the first, last, or all matching positions.
  The first two return `-1` when an element is absent.

`Reverse`, `IndexOf`, and `Contains` delegate to the corresponding standard `slices` functions.
`Unique`, `Reversed`, and `Partition` return new slices and leave the input unchanged.
Copies of elements are shallow throughout these packages.

## Concurrency and ownership

Coordinate concurrent access to buffers, sets, and the maps and slices passed to helper functions.
`Pool.Get` and `Pool.Put` support concurrent callers, but an individual buffer still needs an owner
or external synchronization. Do not copy a pool after first use.
A `buzztree.Map` follows the rules of a Go map, and `Clone` counts as a write.

Construct ring buffers before sharing them, and do not copy them after use. Synchronize handoffs of
a serialized producer or consumer side. `Reset` requires exclusive access against all queue use.
Values copied through a collection can still refer to shared objects that need synchronization.

A `snapmap.Map` and its snapshots are safe for concurrent use. Do not copy a map after first use.

## Development and benchmarks

From the repository root, run the library tests and race checks:

```sh
go test ./...
go test -race ./...
```

The comparison benchmarks live in a [separate module](benchmark/README.md). Run its tests and
lint checks separately. With `golangci-lint` installed, check all three modules:

```sh
golangci-lint run
(cd benchmark && go test ./... && go test -race ./... && golangci-lint run)
(cd benchmark/intervalmap && go test ./... && golangci-lint run)
```

The two benchmark modules need Go 1.27.

Bazel is optional. [.bazelversion](.bazelversion) pins Bazel 9.3.1, and [MODULE.bazel](MODULE.bazel)
selects the Go SDK from `go.mod`. With Bazelisk installed, test the packages:

```sh
bazelisk test //buffer/... //buzztree/... //intervalmap/... //rangemap/... //ring/... //set/... \
    //slotmap/... //snapmap/... //timerwheel/... //windowstats/... //xmaps/... //xslices/...
```

The [benchmark methodology](benchmark/README.md) describes workloads and comparison limits.
The [scripts guide](scripts/README.md) covers benchmark runners and their requirements.
The [ring comparison reports](benchmark/README.md) list measurements against channels, a mutex
queue, xsync, and Workiva.

Licensed under the [Apache License 2.0](LICENSE).
