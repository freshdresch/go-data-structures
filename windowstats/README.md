# windowstats

`windowstats` answers questions about the recent past from a bounded amount of memory, such as "what were the 99th percentile latency and the request rate over the last minute?" A program records values as they happen and can ask at any time, such as for a health check, load shedding, an adaptive timeout, or a status page.

- A `Histogram` gives quantiles, the number of values and its rate, and their sum.
- A `Counter` gives only a sum and its rate, such as bytes per second, in 8 bytes for each slice of the window.

```sh
go get github.com/freshdresch/go-data-structures/windowstats
```

The package needs Go 1.25.5 or later and uses only the standard library.

## Example

```go
package main

import (
	"fmt"
	"sync"
	"time"

	"github.com/freshdresch/go-data-structures/windowstats"
)

// latencyWindow can be used by many goroutines.
type latencyWindow struct {
	mu        sync.RWMutex
	latencies *windowstats.Histogram[time.Duration]
}

func (w *latencyWindow) record(now time.Time, latency time.Duration) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.latencies.Record(now, latency)
}

// print uses one lock and one time for all reads, so they describe the same values.
func (w *latencyWindow) print(now time.Time) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	median, ok := w.latencies.Quantile(now, 0.5)
	if !ok {
		fmt.Println("no requests in the last minute")
		return
	}
	slowest, _ := w.latencies.Quantile(now, 1)
	fmt.Println("median:", median.Round(2*time.Millisecond))
	fmt.Println("slowest:", slowest)
	fmt.Println("requests per second:", w.latencies.CountRate(now))
}

func main() {
	// 60 slices of a second make a window of a minute.
	now := time.Now()
	window := &latencyWindow{
		latencies: windowstats.NewHistogram[time.Duration](now, time.Second, 60),
	}
	for request := range 100 {
		now = now.Add(100 * time.Millisecond)
		window.record(now, time.Duration(request+1)*time.Millisecond)
	}

	window.print(now)
	window.print(now.Add(time.Hour))
}
```

Output:

```text
median: 50ms
slowest: 100ms
requests per second: 10
no requests in the last minute
```

The example makes up its times. A program passes `time.Now()`, or the time that it already took to measure the latency.

## When to use it

Use `windowstats` when the program itself acts on recent numbers or shows them, and records too many values to keep them all. The figures are in the [measurements](#measurements).

- **With few values, keep them and sort them.** A slice of the values with their times gives exact quantiles, and a program with a few thousand values in its window can afford both the memory and the sort.
- **If the numbers only go to a dashboard, use a histogram of Prometheus or VictoriaMetrics.** The server can compute quantiles and rates over any window that you ask it for, and can add up several processes.
- **For a smaller error, use HdrHistogram** with 2 or more significant digits. Its `WindowedHistogram` does not know about time, so the program has to rotate it, and a read adds up all of its slices.

## Choose the window

The constructors take the time when recording begins, the length of a slice, and the number of slices. The window is their product. `NewHistogram[time.Duration](time.Now(), time.Second, 60)` covers the last minute.

The window is cut into slices of equal length, counted from the start, and it drops a whole slice at a time. A read covers the current slice up to now and the `sliceCount − 1` slices before it. With 60 slices of a second, that is from 59 to just under 60 seconds. With one slice, it is nothing at the start of each slice. `Span` gives the exact length, which is also shorter while less than a window has passed since the start.

More slices make the covered time more even, and take more memory and more time for some calls. Tens or hundreds of slices are a good choice. Thousands are not.

## What to know

- **Time.** Every method takes the time, so a read never reports a busy minute that is long over. Take the start and all other times from `time.Now` and additions to it, so that they have a monotonic reading. That clock can stop while the computer sleeps.
- **Late values.** Time only moves forward. A time before the start, or before the latest one that was passed to `Record` or `Add`, counts as that latest time. A value that arrives late therefore counts as new, however old it is. This happens when goroutines read the clock before they take a lock.
- **The zero time** is a mistake, such as a field that was never set. Every method panics if it gets one.
- **A time in the future** that is passed to `Record` or `Add` moves the window there for good. Later values then count as recorded at that time until the clock reaches it. The only repair is to make a new value. A read with a wrong time returns a wrong answer, but changes nothing.
- **Times more than about 292 years after the start** count as that limit. A start that is longer ago than that is not checked, and time stands still with it.
- **Quantile ranks.** `Quantile(now, q)` returns the value at rank `ceil(q × count)` in sorted order, and at least rank 1. The product is a `float64`, so the rank can be one off from a calculation by hand, such as 8 for 0.28 of 25 values, and more than one off above 2⁵³ values. It returns false if the window has no values, and panics if `q` is NaN or not between 0 and 1.
- **Error.** Quantiles 0 and 1 give the exact smallest and largest value. Other results are at most 1/64 (1.6%) away from the value at the rank, and exact below 64.
- **Negative values** count as 0 in a `Histogram`, also in its sum, because a clock that is set back can make a latency negative. A `Counter` accepts them as they are.
- **Sums** wrap around when they do not fit into the value type. A sum is right again once the values that made it too large have left the window.
- **Rates.** `CountRate` is the number of values, and `Counter.Rate` the sum, divided by `Span` in seconds. Both are 0 if `Span` is 0. A rate rests on very little time just after the start, and with one slice also at the start of each slice, so look at `Span` before you act on it.
- **Concurrency.** Several goroutines can read at once. `Record` and `Add` need exclusive access, also against reads, so a `sync.RWMutex` fits. Values that belong together, such as two quantiles and a count, need one lock and one time for all of the reads, as in the example.
- **Memory never shrinks.** A `Histogram` has 15 KB of totals and about 0.5 KB for each slice, which the constructor allocates. A slice also needs 256 bytes for the values below 32 and for each range from one power of two to the next that its values fall into, which is at most 15 KB. It keeps them for its next use. With 60 slices, a `Histogram` takes at most about 970 KB.
- **Allocations.** `Record` allocates only when a value falls into a range that its slice never had. Reads never allocate.
- **Do not copy** a `Histogram` or a `Counter`. `go vet` reports copies. The methods of the zero value panic.
- **Constructors** panic if the start is the zero time or earlier, if the length or number of slices is not positive, or if the window does not fit into a `time.Duration`.

## How it works

A histogram counts values in cells. Values below 64 have a cell each. Above that, each range from one power of two to the next has 32 cells of equal width, and a quantile reports the middle of a cell. A ring holds the counts of each slice, and a running total holds the counts of all of them. When a slice leaves the window, `Record` or `Add` subtracts its counts from the total. A read changes nothing. If slices have expired since the last value, it leaves them out on a copy of its own.

`Record` and `Add` take constant time, except for the first call in a new slice, which removes what has expired. A quantile takes the least time if the last `Record` was in the current slice, and the most if about half of the slices have expired since. Both grow with the number of slices.

## Measurements

- Machine: an Apple M3 Pro and Go 1.27.5. There are no measurements on Linux. Times are medians of 7 rounds, each with every row once, while the computer was 56 to 75% idle between the rounds.
- The values are latencies with a log-normal distribution, a median of 200 µs, and a sigma of 1. The window is one minute.
- The other libraries are [`hdrhistogram-go`](https://github.com/HdrHistogram/hdrhistogram-go) 1.4.0 with 1 and 2 significant digits, [`kevinconway/rolling`](https://github.com/kevinconway/rolling) 3.0.0 with its `Percentile` function, and the summaries of [`VictoriaMetrics/metrics`](https://github.com/VictoriaMetrics/metrics) 1.45.1 and [`prometheus/client_golang`](https://github.com/prometheus/client_golang) 1.25.0. `FastPercentile` of `rolling` estimates a quantile without a sort and was not measured. The benchmark rotates HdrHistogram's `WindowedHistogram` by time.
- The Prometheus summary has 5 age buckets and the objectives 0.5 with an error of 0.05 and 0.99 with an error of 0.001. These errors are in the rank, not in the value.
- The two summaries have no number of slices to choose and take no time from the caller. Prometheus reads the clock for each value. VictoriaMetrics never does, because a goroutine moves its window every 30 seconds, so its window covers from half a minute to a minute. All other rows get a time from the benchmark.
- HdrHistogram has a range of 1 µs to 1 hour.

Reading a p99 from a window of 60 slices took 0.23 µs. It took 0.64 µs with Prometheus, 13 µs with VictoriaMetrics, and 66 µs with the coarser setting of HdrHistogram. One goroutine recorded about as fast as with the other libraries, except for Prometheus, which needs 407 ns for each value. VictoriaMetrics records almost twice as many values per second from many goroutines, and needs a tenth of the memory, but its p99 was 15% too low.

### Record a value

One goroutine records, and time advances 100 µs for each value. The windows have 60 slices, and are full when the measurement starts. The times do not include reading the clock, except for Prometheus. A program that has no time at hand needs about 31 ns more for each value, but not with VictoriaMetrics.

| Implementation | Time for each value |
|---|---|
| `windowstats` | 11 ns |
| HdrHistogram, 1 digit | 10 ns |
| HdrHistogram, 2 digits | 10 ns |
| `rolling` | 12 ns |
| VictoriaMetrics | 13 ns |
| Prometheus | 407 ns |

### Record from many goroutines

11 goroutines record into one value for about 0.1 s, so the window hardly moves. VictoriaMetrics and Prometheus have their own lock, and the others are behind a `sync.Mutex`. The goroutines read the clock for each value, except for VictoriaMetrics, which needs no time.

| Implementation | Values per second, all goroutines together |
|---|---|
| `windowstats` | 6.1 million |
| HdrHistogram, 1 digit | 6.6 million |
| HdrHistogram, 2 digits | 6.4 million |
| `rolling` | 6.7 million |
| VictoriaMetrics | 11.6 million |
| Prometheus | 2.6 million |

### Read the 99th percentile

The window holds 600,000 values, spread evenly over it. VictoriaMetrics offers a quantile only in the text for a scrape, so its time includes writing and parsing that text.

A program that wants several quantiles pays for each one with `windowstats`. HdrHistogram adds up its slices once for all of them, and the two summaries always compute all that they were set up with, which are three for VictoriaMetrics and two for Prometheus.

| Implementation | 10 slices | 60 slices |
|---|---|---|
| `windowstats` | 0.19 µs | 0.23 µs |
| HdrHistogram, 1 digit | 12 µs | 66 µs |
| HdrHistogram, 2 digits | 63 µs | 353 µs |
| `rolling` | 180 ms | 179 ms |

| Implementation | Read p99 |
|---|---|
| VictoriaMetrics | 13 µs |
| Prometheus, 5 age buckets | 0.64 µs |

The same read with `windowstats` and 60 slices, when some slices have expired since the last value:

| Expired slices | Read p99 |
|---|---|
| 1 | 1.1 µs |
| 30 | 5.9 µs |
| 59 | 0.70 µs |

### Move the window

The time of the one `Record` that moves a `windowstats` histogram with 60 slices and 10,000 values in each slice. It includes one reading of the clock.

| The window moves by | Time of the call |
|---|---|
| One slice | 0.28 µs |
| The whole window | 3.4 µs |

### Counter

A `Counter[uint64]` with 60 slices.

| Method | Time of a call |
|---|---|
| `Add` | 9 ns |
| `Rate` | 14 ns |

### Memory

The heap that each implementation takes after one window of 600,000 values, before the first read.

| Implementation | 10 slices | 60 slices |
|---|---|---|
| `windowstats` | 58 KB | 239 KB |
| HdrHistogram, 1 digit | 47 KB | 258 KB |
| HdrHistogram, 2 digits | 317 KB | 1.8 MB |
| `rolling` | 5.6 MB | 5.9 MB |

| Implementation | Memory |
|---|---|
| VictoriaMetrics | 23 KB |
| Prometheus, 5 age buckets | 174 KB |

### Error

How far each quantile of the same 600,000 values is from the value at rank `ceil(q × count)` of the sorted values. HdrHistogram, `rolling`, and `windowstats` use 60 slices. VictoriaMetrics keeps a random sample of 1,000 values, so its figures are from one sample. Prometheus allows an error in the rank, which was 0.05 for p50 here.

| Implementation | p50 | p99 | p99.9 |
|---|---|---|---|
| `windowstats` | −0.4% | +0.7% | +1.4% |
| HdrHistogram, 1 digit | +2.6% | +1.5% | +5.8% |
| HdrHistogram, 2 digits | +0.1% | +0.3% | +0.7% |
| `rolling` | 0 | 0 | 0 |
| VictoriaMetrics | +2.8% | −15% | −27% |
| Prometheus | +12% | +2.9% | Not an objective |

## Run the benchmarks and tests

The [benchmarks](../benchmark/windowstats) are in the benchmark module, which is a separate Go module, so run them from inside `benchmark/`. They need Go 1.27 or later. From the repository root:

```sh
(cd benchmark && go test -run '^$' -bench . -benchtime 100ms -count 7 ./windowstats)
(cd benchmark && go test -run MemoryAndError -v -count 1 ./windowstats)
```

The first command gives the times, and the second the memory and the errors. For the results above, the first one ran seven times with `-count 1`, so that a busy moment did not hit one row only.

Run the tests from the repository root:

```sh
go test ./windowstats
go test -race ./windowstats
go test -run '^$' -fuzz FuzzWindow -fuzztime 30s ./windowstats
```
