package timerwheel_test

import (
	"fmt"
	"math"
	"math/rand/v2"
	"runtime"
	"slices"
	"testing"
	"time"
	"weak"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/freshdresch/go-data-structures/timerwheel"
)

const (
	tick = time.Microsecond

	// notPending is larger than every deadline, so the earliest deadline is a plain minimum.
	notPending = int64(math.MaxInt64)
	// outOfRange stands for a deadline that is too distant for a time.Duration.
	outOfRange = notPending - 1

	maxScriptBytes = 4096
)

var start = time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)

// script chooses the calls of one run. It reads as zeros after its end.
type script []byte

func (s *script) next() int64 {
	if len(*s) == 0 {
		return 0
	}
	value := (*s)[0]
	*s = (*s)[1:]
	return int64(value)
}

// tickNear picks a tick next to the start of a slot at any level, or beyond the highest level.
func (s *script) tickNear(current int64) int64 {
	slotTicks := int64(1) << (8 * (s.next() % 5))
	slotsAhead := s.next() + 1
	return current - current%slotTicks + slotsAhead*slotTicks + s.next()%3 - 1
}

// remainder picks part of a tick.
func (s *script) remainder() time.Duration {
	return time.Duration(s.next()) * tick / 256
}

func timeOf(ticks int64) time.Time {
	return start.Add(time.Duration(ticks) * tick)
}

// wheelModel runs a script on a wheel and on a plain list of deadlines, which it counts in ticks.
type wheelModel struct {
	t         *testing.T
	script    script
	wheel     *timerwheel.Wheel[int]
	timers    []*timerwheel.Timer[int]
	deadlines []int64
	current   int64
}

func checkAgainstModel(t *testing.T, input []byte) {
	t.Helper()
	const timerCount = 12
	model := &wheelModel{
		t:         t,
		script:    input[:min(len(input), maxScriptBytes)],
		wheel:     timerwheel.New[int](start, tick),
		deadlines: slices.Repeat([]int64{notPending}, timerCount),
	}
	for index := range timerCount {
		model.timers = append(model.timers, &timerwheel.Timer[int]{Value: index})
	}

	for len(model.script) > 0 {
		model.step()
	}
}

func (m *wheelModel) step() {
	index := int(m.script.next()) % len(m.timers)
	switch m.script.next() % 6 {
	case 0, 1, 2:
		m.set(index)
	case 3:
		wasPending := m.deadlines[index] != notPending
		require.Equal(m.t, wasPending, m.wheel.Stop(m.timers[index]))
		m.deadlines[index] = notPending
	case 4:
		m.advance(m.script.tickNear(m.current), m.script.remainder())
	case 5:
		// The step back also covers the time of the last call and times before the start.
		m.advance(m.checkNext()-m.script.next()%3, 0)
	}
}

func (m *wheelModel) set(index int) {
	deadline := m.script.tickNear(m.current)
	switch m.script.next() % 16 {
	case 0:
		deadline = m.current - m.script.next()
	case 1:
		m.wheel.Set(m.timers[index], start.AddDate(1000, 0, 0))
		m.deadlines[index] = outOfRange
		return
	}

	m.wheel.Set(m.timers[index], timeOf(deadline).Add(-m.script.remainder()))
	m.deadlines[index] = max(deadline, m.current+1)
}

func (m *wheelModel) advance(now int64, remainder time.Duration) {
	m.wheel.Advance(timeOf(now).Add(remainder))
	m.current = max(m.current, now)
	m.checkNext()

	for timer := range m.wheel.Due() {
		returned := m.deadlines[timer.Value]
		require.LessOrEqual(m.t, returned, m.current, "timer is early or was stopped")
		require.Equal(m.t, slices.Min(m.deadlines), returned, "an earlier timer is still due")
		m.deadlines[timer.Value] = notPending

		if m.script.next()%2 == 1 {
			m.step()
		}
		if m.script.next()%8 == 1 {
			return
		}
	}
	require.Greater(m.t, slices.Min(m.deadlines), m.current, "a due timer was not returned")
}

// checkNext returns the tick of Next, or the current tick if no timer is pending.
func (m *wheelModel) checkNext() int64 {
	next, ok := m.wheel.Next()
	earliest := slices.Min(m.deadlines)
	require.Equal(m.t, earliest != notPending, ok)
	if !ok {
		return m.current
	}

	nextTick := int64(next.Sub(start) / tick)
	if earliest <= m.current {
		require.Equal(m.t, m.current, nextTick)
		return nextTick
	}
	require.Greater(m.t, nextTick, m.current, "a caller that waits for Next would not progress")
	require.LessOrEqual(m.t, nextTick, earliest)
	return nextTick
}

func TestWheelMatchesModel(t *testing.T) {
	t.Parallel()
	for seed := range uint64(200) {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			random := rand.New(rand.NewPCG(seed, 0))
			input := make([]byte, 1024)
			for index := range input {
				input[index] = byte(random.Uint32())
			}
			checkAgainstModel(t, input)
		})
	}
}

func FuzzWheelMatchesModel(f *testing.F) {
	f.Add([]byte("set, stop, move, and advance"))
	f.Fuzz(checkAgainstModel)
}

func TestNextStaysInRangeOfDuration(t *testing.T) {
	t.Parallel()
	const year = 365 * 24 * time.Hour
	wheel := timerwheel.New[int](start, 200*year)
	wheel.Set(&timerwheel.Timer[int]{}, start.Add(250*year))

	next, ok := wheel.Next()
	require.True(t, ok)
	assert.Equal(t, start.Add(math.MaxInt64), next)
}

func TestNewRejectsTick(t *testing.T) {
	t.Parallel()
	assert.Panics(t, func() { timerwheel.New[int](start, 0) })
	assert.Panics(t, func() { timerwheel.New[int](start, -tick) })
}

func TestNextSkipsEmptyTimeAndStoppedTimers(t *testing.T) {
	t.Parallel()
	wheel := timerwheel.New[int](start, tick)
	var distant timerwheel.Timer[int]
	wheel.Set(&distant, start.Add(time.Hour))
	for index := range int64(10_000) {
		var stopped timerwheel.Timer[int]
		wheel.Set(&stopped, timeOf(index))
		wheel.Stop(&stopped)
	}

	const levels = 4
	for range levels {
		next, ok := wheel.Next()
		require.True(t, ok)
		wheel.Advance(next)
		for timer := range wheel.Due() {
			assert.Same(t, &distant, timer)
			assert.Equal(t, start.Add(time.Hour), next)
			return
		}
	}
	assert.Fail(t, "Next stopped at more than one slot for each level")
}

func TestPollingDoesNotAllocate(t *testing.T) {
	if testing.CoverMode() != "" {
		t.Skip("coverage counters can keep the compiler from inlining Due and Take")
	}

	wheel := timerwheel.New[int](start, tick)
	var timer timerwheel.Timer[int]
	now := start
	fired := 0
	allocations := testing.AllocsPerRun(100, func() {
		wheel.Set(&timer, now)
		now = now.Add(tick)
		wheel.Advance(now)
		for range wheel.Due() {
			fired++
		}
	})
	assert.Zero(t, allocations)
	assert.Equal(t, 101, fired, "AllocsPerRun makes one more call first")

	subscriber := timerwheel.NewDispatcher[int](tick).Subscribe()
	allocations = testing.AllocsPerRun(100, func() {
		for range subscriber.Take() {
			fired++
		}
	})
	assert.Zero(t, allocations)
}

func TestKeptTimerHoldsNoOther(t *testing.T) {
	t.Parallel()
	tests := map[string]func(*timerwheel.Wheel[int], *timerwheel.Timer[int]){
		"stopped": func(wheel *timerwheel.Wheel[int], kept *timerwheel.Timer[int]) {
			wheel.Stop(kept)
		},
		"stopped while due": func(wheel *timerwheel.Wheel[int], kept *timerwheel.Timer[int]) {
			wheel.Advance(timeOf(1))
			wheel.Stop(kept)
		},
		"returned": func(wheel *timerwheel.Wheel[int], kept *timerwheel.Timer[int]) {
			wheel.Advance(timeOf(1))
			for timer := range wheel.Due() {
				if timer == kept {
					break
				}
			}
		},
	}
	for name, release := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			wheel := timerwheel.New[int](start, tick)
			var others []weak.Pointer[timerwheel.Timer[int]]
			setOther := func() {
				other := new(timerwheel.Timer[int])
				wheel.Set(other, timeOf(1))
				others = append(others, weak.Make(other))
			}
			kept := new(timerwheel.Timer[int])
			setOther()
			wheel.Set(kept, timeOf(1))
			setOther()

			release(wheel, kept)
			runtime.GC()
			for _, other := range others {
				assert.Nil(t, other.Value())
			}
			runtime.KeepAlive(kept)
		})
	}
}

func ExampleWheel() {
	now := time.Now()
	wheel := timerwheel.New[string](now, time.Millisecond)

	var retransmit, idle timerwheel.Timer[string]
	retransmit.Value = "retransmit"
	idle.Value = "idle"
	wheel.Set(&retransmit, now.Add(20*time.Millisecond))
	wheel.Set(&idle, now.Add(30*time.Second))

	// A real loop handles other work here and reads the clock again.
	now = now.Add(25 * time.Millisecond)
	wheel.Advance(now)
	for timer := range wheel.Due() {
		fmt.Println(timer.Value)
	}
	fmt.Println(wheel.Stop(&idle), wheel.Stop(&retransmit))
	// Output:
	// retransmit
	// true false
}
