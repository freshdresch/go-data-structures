package windowstats

import (
	"bytes"
	"context"
	"math"
	"math/rand/v2"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/HdrHistogram/hdrhistogram-go"
	"github.com/VictoriaMetrics/metrics"
	"github.com/kevinconway/rolling/v3"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"

	"github.com/freshdresch/go-data-structures/windowstats"
)

const (
	window       = time.Minute
	recordSlices = 60
	latencyCount = 1 << 16
)

// latencies are log-normal with a median of 200 µs and a sigma of 1.
var latencies = func() []time.Duration {
	random := rand.New(rand.NewPCG(1, 2))
	values := make([]time.Duration, latencyCount)
	for i := range values {
		values[i] = time.Duration(float64(200*time.Microsecond) * math.Exp(random.NormFloat64()))
	}
	return values
}()

func latencyAt(index int) time.Duration {
	return latencies[index&(latencyCount-1)]
}

// alignedNow returns a time at the start of a minute, with a monotonic reading. rolling counts its
// slices from the Unix epoch, so a window that starts here has the same slices in every store.
func alignedNow() time.Time {
	now := time.Now()
	return now.Add(-now.Sub(now.Truncate(window)))
}

type store interface {
	record(now time.Time, latency time.Duration)
	quantile(now time.Time, quantile float64) time.Duration
}

type implementation struct {
	name      string
	sliced    bool      // the caller chooses the number of slices
	takesTime bool      // recording needs the time from the caller
	locks     bool      // several goroutines can record without a lock of their own
	quantiles []float64 // those of the compared quantiles that the store can answer
	newStore  func(tb testing.TB, start time.Time, sliceCount int) store
}

var comparedQuantiles = []float64{0.5, 0.99, 0.999}

var implementations = []implementation{
	{
		name:      "windowstats",
		sliced:    true,
		takesTime: true,
		quantiles: comparedQuantiles,
		newStore:  newWindowStore,
	},
	{
		name:      "hdr1digit",
		sliced:    true,
		takesTime: true,
		quantiles: comparedQuantiles,
		newStore:  newHDRStore(1),
	},
	{
		name:      "hdr2digits",
		sliced:    true,
		takesTime: true,
		quantiles: comparedQuantiles,
		newStore:  newHDRStore(2),
	},
	{
		name:      "rolling",
		sliced:    true,
		takesTime: true,
		quantiles: comparedQuantiles,
		newStore:  newRollingStore,
	},
	{
		name:      "victoriametrics",
		locks:     true,
		quantiles: comparedQuantiles,
		newStore:  newVictoriaStore,
	},
	{
		name:      "prometheus",
		locks:     true,
		quantiles: []float64{0.5, 0.99}, // its objectives
		newStore:  newPrometheusStore,
	},
}

type windowStore struct {
	histogram *windowstats.Histogram[time.Duration]
}

func newWindowStore(_ testing.TB, start time.Time, sliceCount int) store {
	sliceLength := window / time.Duration(sliceCount)
	return &windowStore{
		histogram: windowstats.NewHistogram[time.Duration](start, sliceLength, sliceCount),
	}
}

func (s *windowStore) record(now time.Time, latency time.Duration) {
	s.histogram.Record(now, latency)
}

func (s *windowStore) quantile(now time.Time, quantile float64) time.Duration {
	value, _ := s.histogram.Quantile(now, quantile)
	return value
}

// hdrStore rotates a WindowedHistogram by time, which the library leaves to its caller.
type hdrStore struct {
	histogram   *hdrhistogram.WindowedHistogram
	start       time.Time
	sliceLength time.Duration
	sliceEnd    time.Duration // the time since start at which the current slice ends
}

func newHDRStore(digits int) func(testing.TB, time.Time, int) store {
	return func(_ testing.TB, start time.Time, sliceCount int) store {
		const lowest, highest = int64(time.Microsecond), int64(time.Hour)
		sliceLength := window / time.Duration(sliceCount)
		return &hdrStore{
			histogram:   hdrhistogram.NewWindowed(sliceCount, lowest, highest, digits),
			start:       start,
			sliceLength: sliceLength,
			sliceEnd:    sliceLength,
		}
	}
}

func (s *hdrStore) rotateTo(now time.Time) {
	for now.Sub(s.start) >= s.sliceEnd {
		s.histogram.Rotate()
		s.sliceEnd += s.sliceLength
	}
}

func (s *hdrStore) record(now time.Time, latency time.Duration) {
	s.rotateTo(now)
	// It fails only for a value above the highest one, and no latency here is near an hour.
	_ = s.histogram.Current.RecordValue(int64(latency))
}

func (s *hdrStore) quantile(now time.Time, quantile float64) time.Duration {
	s.rotateTo(now)
	return time.Duration(s.histogram.Merge().ValueAtQuantile(quantile * 100))
}

type rollingStore struct {
	policy *rolling.TimePolicy[float64]
	// The library's reductions keep their buffer for the next call.
	percentiles map[float64]rolling.Reduction[float64]
}

func newRollingStore(_ testing.TB, _ time.Time, sliceCount int) store {
	sliceLength := window / time.Duration(sliceCount)
	return &rollingStore{
		policy:      rolling.NewTimePolicy(rolling.NewWindow[float64](sliceCount), sliceLength),
		percentiles: make(map[float64]rolling.Reduction[float64]),
	}
}

func (s *rollingStore) record(now time.Time, latency time.Duration) {
	s.policy.AppendWithTimestamp(context.Background(), float64(latency), now)
}

func (s *rollingStore) quantile(now time.Time, quantile float64) time.Duration {
	percentile, ok := s.percentiles[quantile]
	if !ok {
		percentile = rolling.Percentile[float64](quantile * 100)
		s.percentiles[quantile] = percentile
	}
	return time.Duration(s.policy.ReduceWithTimestamp(context.Background(), percentile, now))
}

// victoriaStore reads a quantile from the text for a scrape, the only way that the library offers.
type victoriaStore struct {
	tb      testing.TB
	set     *metrics.Set
	summary *metrics.Summary
	text    bytes.Buffer
}

func newVictoriaStore(tb testing.TB, _ time.Time, _ int) store {
	set := metrics.NewSet()
	// The library holds on to every summary until it is unregistered.
	tb.Cleanup(set.UnregisterAllMetrics)
	return &victoriaStore{
		tb:      tb,
		set:     set,
		summary: set.NewSummaryExt("latency", window, comparedQuantiles),
	}
}

func (s *victoriaStore) record(_ time.Time, latency time.Duration) {
	s.summary.Update(float64(latency))
}

func (s *victoriaStore) quantile(_ time.Time, quantile float64) time.Duration {
	s.text.Reset()
	s.set.WritePrometheus(&s.text)

	prefix := `latency{quantile="` + strconv.FormatFloat(quantile, 'g', -1, 64) + `"} `
	for line := range strings.Lines(s.text.String()) {
		text, found := strings.CutPrefix(line, prefix)
		if !found {
			continue
		}
		value, err := strconv.ParseFloat(strings.TrimSpace(text), 64)
		require.NoError(s.tb, err)
		return time.Duration(value)
	}
	require.Failf(s.tb, "quantile not found", "quantile %v in %q", quantile, s.text.String())
	return 0
}

type prometheusStore struct {
	tb      testing.TB
	summary prometheus.Summary
}

func newPrometheusStore(tb testing.TB, _ time.Time, _ int) store {
	return &prometheusStore{
		tb: tb,
		summary: prometheus.NewSummary(prometheus.SummaryOpts{
			Name:       "latency",
			Help:       "Latency in nanoseconds.",
			MaxAge:     window,
			AgeBuckets: 5,
			Objectives: map[float64]float64{0.5: 0.05, 0.99: 0.001},
		}),
	}
}

func (s *prometheusStore) record(_ time.Time, latency time.Duration) {
	s.summary.Observe(float64(latency))
}

func (s *prometheusStore) quantile(_ time.Time, quantile float64) time.Duration {
	var written dto.Metric
	require.NoError(s.tb, s.summary.Write(&written))
	for _, estimate := range written.GetSummary().GetQuantile() {
		if estimate.GetQuantile() == quantile {
			return time.Duration(estimate.GetValue())
		}
	}
	require.Failf(s.tb, "quantile not found", "quantile %v is not an objective", quantile)
	return 0
}

// lockedStore makes a store without a lock of its own safe for several goroutines that record.
type lockedStore struct {
	mu      sync.Mutex
	guarded store
}

func (s *lockedStore) record(now time.Time, latency time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.guarded.record(now, latency)
}

func (s *lockedStore) quantile(now time.Time, quantile float64) time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.guarded.quantile(now, quantile)
}
