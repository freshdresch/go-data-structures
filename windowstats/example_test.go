package windowstats_test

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

type latencySummary struct {
	median, slowest time.Duration
	perSecond       float64
}

// summary uses one lock and one time for all reads, so they describe the same values.
func (w *latencyWindow) summary(now time.Time) (latencySummary, bool) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	median, ok := w.latencies.Quantile(now, 0.5)
	if !ok {
		return latencySummary{}, false
	}
	slowest, _ := w.latencies.Quantile(now, 1)
	return latencySummary{
		median:    median,
		slowest:   slowest,
		perSecond: w.latencies.CountRate(now),
	}, true
}

func Example() {
	now := time.Now()
	window := &latencyWindow{
		latencies: windowstats.NewHistogram[time.Duration](now, time.Second, 60),
	}
	for request := range 100 {
		now = now.Add(100 * time.Millisecond)
		window.record(now, time.Duration(request+1)*time.Millisecond)
	}

	if recent, ok := window.summary(now); ok {
		fmt.Println("median about 50ms:", recent.median.Round(2*time.Millisecond))
		fmt.Println("slowest:", recent.slowest)
		fmt.Println("requests per second:", recent.perSecond)
	}

	_, ok := window.summary(now.Add(time.Hour))
	fmt.Println("values after an idle hour:", ok)
	// Output:
	// median about 50ms: 50ms
	// slowest: 100ms
	// requests per second: 10
	// values after an idle hour: false
}
