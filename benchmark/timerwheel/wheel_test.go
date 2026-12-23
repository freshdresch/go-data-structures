package timerwheel_test

import (
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/freshdresch/go-data-structures/timerwheel"
)

const (
	nearestDelay = 30 * time.Second
	delaySpread  = 30 * time.Second
	movedDelay   = 60 * time.Second

	refireWithin = 30 * time.Second
	// By this simulated time, the initial spread of deadlines no longer shapes the firing rate.
	fireWarmup = 90 * time.Second

	wheelTick = 100 * time.Microsecond
	pollStep  = 100 * time.Nanosecond
)

var liveCounts = []int{100, 10_000, 1_000_000}

type namedTick struct {
	name string
	tick time.Duration
}

type liveWheel struct {
	wheel    *timerwheel.Wheel[struct{}]
	timers   []*timerwheel.Timer[struct{}]
	earliest time.Time
}

type fireSimulation struct {
	rng   *rand.Rand
	wheel *timerwheel.Wheel[struct{}]
	now   time.Time
}

func BenchmarkStartStop(b *testing.B) {
	for _, live := range liveCounts {
		b.Run(liveName(live), func(b *testing.B) {
			rng := newRand()

			runtimeTimers := newRuntimeTimers(rng, live)
			b.Run("impl=AfterFunc", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					time.AfterFunc(spreadDelay(rng), ignoreFiring).Stop()
				}
			})
			b.Run("impl=TimerReset", func(b *testing.B) {
				timer := time.AfterFunc(spreadDelay(rng), ignoreFiring)
				defer timer.Stop()
				b.ReportAllocs()
				for b.Loop() {
					timer.Reset(spreadDelay(rng))
					timer.Stop()
				}
			})
			stopRuntimeTimers(runtimeTimers)

			pending := newLiveWheel(rng, time.Now(), wheelTick, live)
			b.Run("impl=Wheel", func(b *testing.B) {
				timer := new(timerwheel.Timer[struct{}])
				b.ReportAllocs()
				for b.Loop() {
					pending.wheel.Set(timer, time.Now().Add(spreadDelay(rng)))
					pending.wheel.Stop(timer)
				}
			})
			b.Run("impl=WheelSharedNow", func(b *testing.B) {
				timer := new(timerwheel.Timer[struct{}])
				now := time.Now()
				b.ReportAllocs()
				for b.Loop() {
					pending.wheel.Set(timer, now.Add(spreadDelay(rng)))
					pending.wheel.Stop(timer)
				}
			})
		})
	}
}

func BenchmarkMove(b *testing.B) {
	for _, live := range liveCounts {
		b.Run(liveName(live), func(b *testing.B) {
			rng := newRand()

			runtimeTimers := newRuntimeTimers(rng, live)
			b.Run("impl=TimerReset", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					runtimeTimers[rng.IntN(live)].Reset(movedDelay)
				}
			})
			stopRuntimeTimers(runtimeTimers)

			pending := newLiveWheel(rng, time.Now(), wheelTick, live)
			b.Run("impl=Wheel", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					pending.wheel.Set(pending.timers[rng.IntN(live)], time.Now().Add(movedDelay))
				}
			})
			b.Run("impl=WheelSharedNow", func(b *testing.B) {
				now := time.Now()
				b.ReportAllocs()
				for b.Loop() {
					pending.wheel.Set(pending.timers[rng.IntN(live)], now.Add(movedDelay))
				}
			})
		})
	}
}

func BenchmarkFire(b *testing.B) {
	ticks := []namedTick{
		{name: "100us", tick: 100 * time.Microsecond},
		{name: "1ms", tick: time.Millisecond},
	}
	for _, setting := range ticks {
		b.Run("tick="+setting.name, func(b *testing.B) {
			for _, live := range liveCounts {
				simulation := newFireSimulation(setting.tick, live)
				b.Run(liveName(live), simulation.run)
			}
		})
	}
}

func BenchmarkPoll(b *testing.B) {
	for _, live := range liveCounts {
		b.Run(liveName(live), func(b *testing.B) {
			start := time.Now()
			pending := newLiveWheel(newRand(), start, wheelTick, live)
			now := start
			b.ReportAllocs()
			for b.Loop() {
				now = now.Add(pollStep)
				if !now.Before(pending.earliest) {
					b.StopTimer()
					pending = newLiveWheel(newRand(), start, wheelTick, live)
					now = start.Add(pollStep)
					b.StartTimer()
				}

				pending.wheel.Advance(now)
				for range pending.wheel.Due() {
				}
			}
		})
	}
}

func liveName(live int) string {
	return fmt.Sprintf("live=%d", live)
}

func newRand() *rand.Rand {
	return rand.New(rand.NewPCG(1, 2))
}

func randomDuration(
	rng *rand.Rand,
	limit time.Duration,
) time.Duration {
	return time.Duration(rng.Int64N(int64(limit)))
}

func spreadDelay(rng *rand.Rand) time.Duration {
	return nearestDelay + randomDuration(rng, delaySpread)
}

func ignoreFiring() {}

func newRuntimeTimers(
	rng *rand.Rand,
	live int,
) []*time.Timer {
	timers := make([]*time.Timer, live)
	for i := range timers {
		timers[i] = time.AfterFunc(spreadDelay(rng), ignoreFiring)
	}
	return timers
}

func stopRuntimeTimers(timers []*time.Timer) {
	for _, timer := range timers {
		timer.Stop()
	}
}

func newLiveWheel(
	rng *rand.Rand,
	start time.Time,
	tick time.Duration,
	live int,
) *liveWheel {
	pending := &liveWheel{
		wheel:    timerwheel.New[struct{}](start, tick),
		timers:   make([]*timerwheel.Timer[struct{}], live),
		earliest: start.Add(nearestDelay + delaySpread),
	}
	for i := range pending.timers {
		deadline := start.Add(spreadDelay(rng))
		if deadline.Before(pending.earliest) {
			pending.earliest = deadline
		}
		pending.timers[i] = new(timerwheel.Timer[struct{}])
		pending.wheel.Set(pending.timers[i], deadline)
	}
	return pending
}

func newFireSimulation(
	tick time.Duration,
	live int,
) *fireSimulation {
	start := time.Now()
	rng := newRand()
	simulation := &fireSimulation{
		rng:   rng,
		wheel: newLiveWheel(rng, start, tick, live).wheel,
		now:   start,
	}
	for simulation.now.Before(start.Add(fireWarmup)) {
		simulation.fireNext()
	}
	return simulation
}

// fireNext moves the simulated time to the next wake-up and returns how many timers fired.
func (s *fireSimulation) fireNext() int {
	// Every fired timer is set again, so the wheel always has a next time.
	s.now, _ = s.wheel.Next()
	s.wheel.Advance(s.now)

	fired := 0
	for timer := range s.wheel.Due() {
		s.wheel.Set(timer, s.now.Add(randomDuration(s.rng, refireWithin)))
		fired++
	}
	return fired
}

func (s *fireSimulation) run(b *testing.B) {
	b.ReportAllocs()
	b.ResetTimer()
	fired := 0
	for fired < b.N {
		fired += s.fireNext()
	}

	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(fired), "ns/fired")
	b.ReportMetric(0, "ns/op")
}
