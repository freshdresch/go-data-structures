// Package windowstats answers questions about the recent past from a bounded amount of memory, such
// as "what were the 99th percentile latency and the request rate over the last minute?"
//
// A [Histogram] gives quantiles, the number of values and its rate, and their sum. A [Counter]
// gives only a sum and its rate, such as bytes per second, in 8 bytes for each slice of the window.
//
//	latencies := windowstats.NewHistogram[time.Duration](time.Now(), time.Second, 60)
//	latencies.Record(now, latency)
//	p99, ok := latencies.Quantile(now, 0.99)
//
// # Window
//
// The window is cut into slices of equal length, counted from start, and drops a whole slice at a
// time. A read covers the current slice up to now and the sliceCount − 1 slices before it. With 60
// slices of a second, that is from 59 to just under 60 seconds. With one slice, it is nothing at
// the start of each slice. Span gives the exact length.
//
// A rate rests on very little time just after start, and with one slice also at the start of each
// slice. Look at Span before you act on it.
//
// # Time
//
// Every method takes the time, so a read never reports a busy minute that is long over. Take start
// and all other times from [time.Now] and additions to it, so that they have a monotonic reading.
// That clock can stop while the computer sleeps.
//
// Time only moves forward. A time before start, or before the latest one that was passed to Record
// or Add, counts as that latest time. A value that arrives late therefore counts as new. The zero
// [time.Time] is a mistake, and every method panics if it gets one.
//
// A time in the future that is passed to Record or Add moves the window there for good, and later
// values count as recorded at that time until the clock reaches it. The only repair is to make a
// new Histogram or Counter. A read with a wrong time returns a wrong answer, but changes nothing.
//
// Times more than about 292 years after start count as that limit. Time stands still with a start
// that is longer ago than that.
//
// # Concurrency
//
// Several goroutines can read at once. Record and Add need exclusive access, also against reads, so
// a [sync.RWMutex] fits. Values that belong together, such as two quantiles and a count, need one
// lock and one time for all of the reads, as in the example.
//
// # Memory and speed
//
// A Histogram has 15 KB of totals and about 0.5 KB for each slice, which the constructor allocates.
// A slice also needs 256 bytes for the values below 32 and for each range from one power of two to
// the next that its values fall into, which is at most 15 KB. Record allocates them when a slice
// first needs them. The slice keeps them for its next use, so memory never shrinks. With 60 slices,
// a Histogram takes at most about 970 KB. Reads never allocate.
//
// Record and Add take constant time, except for the first call in a new slice, which removes what
// has expired. A quantile takes the least time if the last Record was in the current slice, and the
// most if half of the slices have expired since. Both grow with the number of slices, so prefer
// tens or hundreds of them to thousands.
package windowstats
