package timerwheel_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"runtime"
	"slices"
	"testing"
	"testing/synctest"
	"time"
	"weak"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/freshdresch/go-data-structures/timerwheel"
)

type (
	intDispatcher = timerwheel.Dispatcher[int]
	intSubscriber = timerwheel.Subscriber[int]
	intAlarm      = timerwheel.Alarm[int]
)

// testDispatcher runs body in a synctest bubble with a dispatcher whose Run waits for work.
func testDispatcher(t *testing.T, body func(t *testing.T, dispatcher *intDispatcher)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		dispatcher := timerwheel.NewDispatcher[int](tick)
		go func() {
			assert.ErrorIs(t, dispatcher.Run(t.Context()), context.Canceled)
		}()
		synctest.Wait()
		body(t, dispatcher)
	})
}

// setAlarms sets one alarm for each value from 0 to count-1, all with the same deadline.
func setAlarms(subscriber *intSubscriber, count int, deadline time.Time) []*intAlarm {
	var alarms []*intAlarm
	for value := range count {
		alarm := subscriber.NewAlarm(value)
		alarm.Set(deadline)
		alarms = append(alarms, alarm)
	}
	return alarms
}

// setFired returns a subscriber and its alarms, which have fired but were not taken yet.
func setFired(t *testing.T, dispatcher *intDispatcher, count int) (*intSubscriber, []*intAlarm) {
	t.Helper()
	subscriber := dispatcher.Subscribe()
	alarms := setAlarms(subscriber, count, time.Now().Add(tick))
	time.Sleep(tick)
	require.True(t, isReady(subscriber))
	return subscriber, alarms
}

// isReady lets the dispatcher finish its work first.
func isReady(subscriber *intSubscriber) bool {
	synctest.Wait()
	select {
	case <-subscriber.Ready():
		return true
	default:
		return false
	}
}

func TestAlarmFiresAtRoundedDeadline(t *testing.T) {
	t.Parallel()
	tests := map[string]struct {
		deadline, want time.Duration
	}{
		"before the start": {deadline: -time.Hour, want: tick},
		"at the start":     {deadline: 0, want: tick},
		"within a tick":    {deadline: 299*tick + 1, want: 300 * tick},
		"on a tick":        {deadline: 300 * tick, want: 300 * tick},
		"many ticks away":  {deadline: 3*time.Hour + 1, want: 3*time.Hour + tick},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			testDispatcher(t, func(t *testing.T, dispatcher *intDispatcher) {
				started := time.Now()
				subscriber := dispatcher.Subscribe()
				setAlarms(subscriber, 1, started.Add(tc.deadline))

				<-subscriber.Ready()
				assert.Equal(t, tc.want, time.Since(started))
				assert.Equal(t, []int{0}, slices.Collect(subscriber.Take()))
			})
		})
	}
}

func TestPassedDeadlineFires(t *testing.T) {
	t.Parallel()
	testDispatcher(t, func(t *testing.T, dispatcher *intDispatcher) {
		subscriber, alarms := setFired(t, dispatcher, 1)
		assert.Len(t, slices.Collect(subscriber.Take()), 1)

		for _, passed := range []time.Duration{0, 3 * tick} {
			alarms[0].Set(time.Now().Add(-passed))
			<-subscriber.Ready()
			assert.Equal(t, []int{0}, slices.Collect(subscriber.Take()))
		}
	})
}

func TestDistantAlarmDoesNotFire(t *testing.T) {
	t.Parallel()
	testDispatcher(t, func(t *testing.T, dispatcher *intDispatcher) {
		subscriber := dispatcher.Subscribe()
		setAlarms(subscriber, 1, time.Now().AddDate(1000, 0, 0))

		time.Sleep(24 * time.Hour)
		assert.False(t, isReady(subscriber), "Wait also returns only when Run is not busy")
	})
}

func TestEarlierDeadlineWakesRun(t *testing.T) {
	t.Parallel()
	tests := map[string]func(*intAlarm){
		"new alarm": func(*intAlarm) {},
		"alarm in the wheel": func(alarm *intAlarm) {
			alarm.Set(time.Now().Add(time.Minute))
		},
		"alarm whose request waits": func(alarm *intAlarm) {
			alarm.Set(time.Now().Add(2 * time.Hour))
		},
	}
	for name, prepare := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			testDispatcher(t, func(t *testing.T, dispatcher *intDispatcher) {
				setAlarms(dispatcher.Subscribe(), 1, time.Now().Add(time.Hour))
				synctest.Wait()
				subscriber := dispatcher.Subscribe()
				alarm := subscriber.NewAlarm(0)
				prepare(alarm)
				synctest.Wait()

				moved := time.Now()
				alarm.Set(moved.Add(5 * tick))
				<-subscriber.Ready()
				assert.Equal(t, 5*tick, time.Since(moved))
				assert.Equal(t, []int{0}, slices.Collect(subscriber.Take()))
			})
		})
	}
}

func TestAlarmSetBeforeRunFires(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		dispatcher := timerwheel.NewDispatcher[int](tick)
		subscriber := dispatcher.Subscribe()
		setAlarms(subscriber, 1, time.Now().Add(tick))
		time.Sleep(3 * tick)
		assert.False(t, isReady(subscriber))

		go func() {
			assert.ErrorIs(t, dispatcher.Run(t.Context()), context.Canceled)
		}()
		assert.True(t, isReady(subscriber))
		assert.Equal(t, []int{0}, slices.Collect(subscriber.Take()))
		assert.Panics(t, func() { _ = dispatcher.Run(t.Context()) }, "second call")
	})
}

func TestFiredAlarmIsStoppedOrMoved(t *testing.T) {
	t.Parallel()
	testDispatcher(t, func(t *testing.T, dispatcher *intDispatcher) {
		subscriber, alarms := setFired(t, dispatcher, 2)

		moved := time.Now()
		assert.True(t, alarms[0].Stop())
		assert.False(t, alarms[0].Stop())
		alarms[1].Set(moved.Add(4 * tick))
		assert.Empty(t, slices.Collect(subscriber.Take()))

		<-subscriber.Ready()
		assert.Equal(t, 4*tick, time.Since(moved))
		assert.Equal(t, []int{1}, slices.Collect(subscriber.Take()))
		assert.False(t, alarms[1].Stop(), "a returned alarm is not set")
	})
}

func TestLoopBodyStopsAndMovesAlarms(t *testing.T) {
	t.Parallel()
	testDispatcher(t, func(t *testing.T, dispatcher *intDispatcher) {
		subscriber, alarms := setFired(t, dispatcher, 3)

		var returned []int
		for value := range subscriber.Take() {
			returned = append(returned, value)
			alarms[(value+1)%3].Stop()
			alarms[(value+2)%3].Set(time.Now().Add(2 * tick))
		}
		require.Len(t, returned, 1)

		time.Sleep(2 * tick)
		require.True(t, isReady(subscriber))
		assert.Equal(t, []int{(returned[0] + 2) % 3}, slices.Collect(subscriber.Take()))
	})
}

func TestBreakSignalsReady(t *testing.T) {
	t.Parallel()
	testDispatcher(t, func(t *testing.T, dispatcher *intDispatcher) {
		subscriber, _ := setFired(t, dispatcher, 3)
		for range subscriber.Take() {
			break
		}
		require.True(t, isReady(subscriber))
		assert.Len(t, slices.Collect(subscriber.Take()), 2)
	})
}

func TestPanicInLoopLeavesTheRest(t *testing.T) {
	t.Parallel()
	testDispatcher(t, func(t *testing.T, dispatcher *intDispatcher) {
		subscriber, _ := setFired(t, dispatcher, 3)
		assert.Panics(t, func() {
			for range subscriber.Take() {
				panic("loop body failed")
			}
		})
		require.True(t, isReady(subscriber))
		assert.Len(t, slices.Collect(subscriber.Take()), 2)
	})
}

func TestBreakLeavesTheRest(t *testing.T) {
	t.Parallel()
	testDispatcher(t, func(t *testing.T, dispatcher *intDispatcher) {
		subscriber, _ := setFired(t, dispatcher, 3)
		subscriber.NewAlarm(3).Set(time.Now().Add(tick))

		var returned []int
		for value := range subscriber.Take() {
			returned = append(returned, value)
			break
		}
		time.Sleep(tick)
		for isReady(subscriber) {
			returned = slices.AppendSeq(returned, subscriber.Take())
		}
		assert.ElementsMatch(t, []int{0, 1, 2, 3}, returned)
	})
}

func TestNestedTakeReturnsEachAlarmOnce(t *testing.T) {
	t.Parallel()
	testDispatcher(t, func(t *testing.T, dispatcher *intDispatcher) {
		subscriber, _ := setFired(t, dispatcher, 5)

		var returned []int
		for outer := range subscriber.Take() {
			returned = append(returned, outer)
			for inner := range subscriber.Take() {
				returned = append(returned, inner)
				break
			}
		}
		assert.ElementsMatch(t, []int{0, 1, 2, 3, 4}, returned)
	})
}

func TestSlowSubscriberDoesNotDelayAnother(t *testing.T) {
	t.Parallel()
	testDispatcher(t, func(t *testing.T, dispatcher *intDispatcher) {
		started := time.Now()
		slow := dispatcher.Subscribe()
		for count := range time.Duration(5) {
			slow.NewAlarm(0).Set(started.Add(count * tick))
		}
		subscriber := dispatcher.Subscribe()
		setAlarms(subscriber, 1, started.Add(6*tick))

		<-subscriber.Ready()
		assert.Equal(t, 6*tick, time.Since(started))
		assert.Len(t, slices.Collect(slow.Take()), 5)
	})
}

// randomSubscriber changes its alarms at random and checks every alarm that Take returns.
type randomSubscriber struct {
	t          *testing.T
	random     *rand.Rand
	subscriber *intSubscriber
	alarms     []*intAlarm
	// deadlines has no entry for an alarm that is not set.
	deadlines map[int]time.Time
}

func (s *randomSubscriber) change() {
	index := s.random.IntN(len(s.alarms))
	if s.random.IntN(4) == 0 {
		_, wasSet := s.deadlines[index]
		assert.Equal(s.t, wasSet, s.alarms[index].Stop())
		delete(s.deadlines, index)
		return
	}
	deadline := time.Now().Add(time.Duration(s.random.Int64N(int64(20 * tick))))
	s.alarms[index].Set(deadline)
	s.deadlines[index] = deadline
}

func (s *randomSubscriber) take() {
	for index := range s.subscriber.Take() {
		deadline, wasSet := s.deadlines[index]
		assert.True(s.t, wasSet, "alarm was stopped or returned already")
		assert.False(s.t, time.Now().Before(deadline), "alarm is early")
		delete(s.deadlines, index)
		if s.random.IntN(2) == 0 {
			s.change()
		}
		if s.random.IntN(8) == 0 {
			return
		}
	}
}

// run changes alarms in the first half of its steps, and lets those that are set fire in the rest.
func (s *randomSubscriber) run(polls bool) {
	const steps = 1000
	for step := range steps {
		if step < steps/2 {
			s.change()
		}
		pause := time.Duration(s.random.IntN(3)) * tick
		if polls {
			time.Sleep(pause)
			s.take()
			continue
		}
		select {
		case <-s.subscriber.Ready():
			s.take()
		case <-time.After(pause):
		}
	}
	assert.Empty(s.t, s.deadlines, "alarm was not returned")
}

func TestManySubscribers(t *testing.T) {
	t.Parallel()
	testDispatcher(t, func(t *testing.T, dispatcher *intDispatcher) {
		for seed := range uint64(16) {
			subscriber := dispatcher.Subscribe()
			random := &randomSubscriber{
				t:          t,
				random:     rand.New(rand.NewPCG(seed, 0)),
				subscriber: subscriber,
				alarms:     setAlarms(subscriber, 8, time.Now()),
				deadlines:  map[int]time.Time{},
			}
			for value := range random.alarms {
				random.deadlines[value] = time.Now()
			}
			go random.run(seed%2 == 0)
		}
		// Run and the subscribers must all be done by then.
		time.Sleep(time.Second)
	})
}

func TestKeptAlarmHoldsNoOther(t *testing.T) {
	t.Parallel()
	tests := map[string]func(cancel func(), subscriber *intSubscriber, alarms []*intAlarm){
		"stopped": func(_ func(), subscriber *intSubscriber, alarms []*intAlarm) {
			for _, alarm := range alarms {
				alarm.Stop()
			}
			// Run applies the stops when an earlier alarm wakes it.
			setAlarms(subscriber, 1, time.Now())
			<-subscriber.Ready()
			assert.Len(t, slices.Collect(subscriber.Take()), 1)
		},
		"in the wheel when Run returned": func(cancel func(), _ *intSubscriber, _ []*intAlarm) {
			cancel()
		},
		"in the queue when Run returned": func(cancel func(), _ *intSubscriber, alarms []*intAlarm) {
			for _, alarm := range alarms {
				alarm.Set(time.Now().Add(2 * time.Hour))
			}
			cancel()
		},
	}
	for name, release := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				dispatcher := timerwheel.NewDispatcher[int](tick)
				go func() {
					assert.ErrorIs(t, dispatcher.Run(ctx), context.Canceled)
				}()
				subscriber := dispatcher.Subscribe()
				alarms := setAlarms(subscriber, 3, time.Now().Add(time.Hour))
				synctest.Wait()

				release(cancel, subscriber, alarms)
				synctest.Wait()
				kept := alarms[1]
				first, last := weak.Make(alarms[0]), weak.Make(alarms[2])
				clear(alarms)
				runtime.GC()
				assert.Nil(t, first.Value())
				assert.Nil(t, last.Value())
				runtime.KeepAlive(kept)
				cancel()
			})
		})
	}
}

func ExampleDispatcher() {
	ctx, cancel := context.WithCancel(context.Background())
	dispatcher := timerwheel.NewDispatcher[string](time.Millisecond)
	stopped := make(chan error, 1)
	go func() { stopped <- dispatcher.Run(ctx) }()

	// Each subscriber usually has a goroutine of its own.
	alarms := dispatcher.Subscribe()
	retransmit := alarms.NewAlarm("retransmit")
	idle := alarms.NewAlarm("idle")
	retransmit.Set(time.Now().Add(5 * time.Millisecond))
	idle.Set(time.Now().Add(30 * time.Second))

	// A real loop also selects on ctx.Done and its other work.
	<-alarms.Ready()
	for name := range alarms.Take() {
		fmt.Println(name)
	}
	fmt.Println(idle.Stop(), retransmit.Stop())

	cancel()
	fmt.Println(<-stopped)
	// Output:
	// retransmit
	// true false
	// context canceled
}
