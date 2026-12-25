// Package windowstats compares the windowstats package with other libraries that keep statistics
// over a window of time: HdrHistogram with 1 and with 2 significant digits, kevinconway/rolling,
// and the summaries of VictoriaMetrics and Prometheus.
//
// A benchmark row is named by its parts: impl is the implementation, slices is the number of slices
// in the window, expired is the number of slices that have left the window since the last value,
// moved says how far a value moves the window, and op is the method of a counter.
//
// The summaries of VictoriaMetrics and Prometheus ignore the times that the benchmarks pass, so
// their window moves with the real time. Prometheus reads the clock for each value, and
// VictoriaMetrics moves its window from a goroutine. They have no number of slices to choose.
package windowstats
