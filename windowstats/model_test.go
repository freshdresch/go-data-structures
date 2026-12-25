package windowstats_test

import (
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/freshdresch/go-data-structures/windowstats"
)

var start = time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)

// script chooses the steps of one run. It reads as zeros after its end.
type script []byte

func (s *script) next() int64 {
	if len(*s) == 0 {
		return 0
	}
	value := (*s)[0]
	*s = (*s)[1:]
	return int64(value)
}

// bits64 picks a number of any size, often one next to a power of two or to the edge of a cell.
func (s *script) bits64() uint64 {
	leading := uint64(s.next()) << 56
	shift := s.next() % 64
	return leading>>shift + uint64(s.next()%3) - 1
}

type recording[V ~int64 | ~uint64] struct {
	at    time.Duration
	value V
}

// answers holds what both types return for one time.
type answers[V ~int64 | ~uint64] struct {
	count              uint64
	sum, counterSum    V
	span, counterSpan  time.Duration
	rate, counterRate  float64
	smallest, largest  V
	hasFirst, hasFinal bool
}

// model keeps every value with its time, next to a Histogram and a Counter that got the same calls.
type model[V ~int64 | ~uint64] struct {
	histogram *windowstats.Histogram[V]
	counter   *windowstats.Counter[V]

	sliceLength time.Duration
	sliceCount  int64
	recordings  []recording[V]
	latest      time.Duration
}

func newModel[V ~int64 | ~uint64](steps *script) *model[V] {
	lengths := []time.Duration{1, 7, time.Millisecond, time.Second, 1000 * time.Hour}
	sliceLength := lengths[steps.next()%int64(len(lengths))]
	sliceCount := 1 + steps.next()%9
	return &model[V]{
		histogram:   windowstats.NewHistogram[V](start, sliceLength, int(sliceCount)),
		counter:     windowstats.NewCounter[V](start, sliceLength, int(sliceCount)),
		sliceLength: sliceLength,
		sliceCount:  sliceCount,
	}
}

// pickTime returns a time close to the latest one, often at the edge of a slice. It can be before
// the latest one and before start.
func (m *model[V]) pickTime(steps *script) time.Duration {
	sliceStart := m.latest - m.latest%m.sliceLength
	edge := time.Duration(steps.next()%3 - 1)
	switch steps.next() % 8 {
	case 0, 1:
		return m.latest
	case 2, 3:
		return m.latest + (sliceStart+m.sliceLength-m.latest)*time.Duration(steps.next())/256
	case 4:
		return sliceStart + m.sliceLength + edge
	case 5:
		return sliceStart + time.Duration(steps.next()%(m.sliceCount+1))*m.sliceLength + edge
	case 6:
		return sliceStart + time.Duration(m.sliceCount+steps.next()%20)*m.sliceLength + edge
	default:
		return m.latest - time.Duration(steps.next())*m.sliceLength/64
	}
}

func (m *model[V]) record(at time.Duration, value V) {
	now := start.Add(at)
	m.histogram.Record(now, value)
	m.counter.Add(now, value)
	m.latest = max(m.latest, at)
	m.recordings = append(m.recordings, recording[V]{at: m.latest, value: value})
}

// want returns the expected answers at a time, and the values in the window in sorted order.
func (m *model[V]) want(at time.Duration) (answers[V], []V) {
	at = max(at, m.latest)
	windowStart := max(at-at%m.sliceLength-time.Duration(m.sliceCount-1)*m.sliceLength, 0)
	want := answers[V]{span: at - windowStart, counterSpan: at - windowStart}

	var sorted []V
	for _, recorded := range m.recordings {
		if recorded.at < windowStart {
			continue
		}
		value := max(recorded.value, 0)
		sorted = append(sorted, value)
		want.sum += value
		want.counterSum += recorded.value
	}
	slices.Sort(sorted)

	want.count = uint64(len(sorted))
	if want.span > 0 {
		want.rate = float64(want.count) / want.span.Seconds()
		want.counterRate = float64(want.counterSum) / want.span.Seconds()
	}
	if len(sorted) > 0 {
		want.smallest, want.hasFirst = sorted[0], true
		want.largest, want.hasFinal = sorted[len(sorted)-1], true
	}
	return want, sorted
}

func (m *model[V]) requireMatch(t *testing.T, at time.Duration) {
	t.Helper()
	now := start.Add(at)
	got := answers[V]{
		count:       m.histogram.Count(now),
		sum:         m.histogram.Sum(now),
		counterSum:  m.counter.Sum(now),
		span:        m.histogram.Span(now),
		counterSpan: m.counter.Span(now),
		rate:        m.histogram.CountRate(now),
		counterRate: m.counter.Rate(now),
	}
	got.smallest, got.hasFirst = m.histogram.Quantile(now, 0)
	got.largest, got.hasFinal = m.histogram.Quantile(now, 1)
	want, sorted := m.want(at)
	require.Equal(t, want, got, "at %v, latest %v", at, m.latest)
	if len(sorted) == 0 {
		return
	}

	for _, quantile := range []float64{0.01, 0.1, 0.25, 0.5, 0.75, 0.9, 0.99} {
		rank := max(int(math.Ceil(quantile*float64(len(sorted)))), 1)
		exact := sorted[rank-1]
		result, ok := m.histogram.Quantile(now, quantile)
		require.True(t, ok)
		require.GreaterOrEqual(t, result, want.smallest)
		require.LessOrEqual(t, result, want.largest)
		distance := max(result, exact) - min(result, exact)
		require.LessOrEqual(
			t,
			distance, exact/64,
			"quantile %v at %v, latest %v: got %d, want %d",
			quantile, at, m.latest, result, exact,
		)
	}
}

const maxScriptBytes = 2048

func checkAgainstModel[V ~int64 | ~uint64](t *testing.T, input []byte) {
	t.Helper()
	steps := script(input[:min(len(input), maxScriptBytes)])
	tested := newModel[V](&steps)
	for len(steps) > 0 {
		at := tested.pickTime(&steps)
		value := V(steps.bits64())
		for range 1 + steps.next()%4 {
			tested.record(at, value)
			value += V(steps.next())
		}

		tested.requireMatch(t, at)
		tested.requireMatch(t, tested.pickTime(&steps))
		sliceStart := tested.latest - tested.latest%tested.sliceLength
		for passed := range tested.sliceCount + 1 {
			later := sliceStart + time.Duration(passed+1)*tested.sliceLength
			tested.requireMatch(t, later-1)
			tested.requireMatch(t, later)
		}
		// The reads at later times must not have changed anything.
		tested.requireMatch(t, at)
	}
}

func randomScript(seed uint64) []byte {
	random := rand.New(rand.NewPCG(seed, 0))
	input := make([]byte, maxScriptBytes)
	for index := range input {
		input[index] = byte(random.Uint32())
	}
	return input
}

func TestWindowMatchesModel(t *testing.T) {
	t.Parallel()
	for seed := range uint64(20) {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			t.Parallel()
			input := randomScript(seed)
			checkAgainstModel[time.Duration](t, input)
			checkAgainstModel[uint64](t, input)
		})
	}
}

func FuzzWindow(f *testing.F) {
	f.Add([]byte("record, wait, and read"))
	f.Add(randomScript(0)[:200])
	f.Fuzz(func(t *testing.T, input []byte) {
		checkAgainstModel[time.Duration](t, input)
		checkAgainstModel[uint64](t, input)
	})
}
