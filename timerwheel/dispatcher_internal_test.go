package timerwheel

import (
	"context"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testTick = time.Millisecond

func countRequests(dispatcher *Dispatcher[int]) int {
	count := 0
	requests := dispatcher.requests.takeAll()
	for requests.removeOldest() != nil {
		count++
	}
	return count
}

// startAsleep returns a dispatcher whose Run sleeps until an alarm that is an hour away.
func startAsleep(t *testing.T) *Dispatcher[int] {
	t.Helper()
	dispatcher := NewDispatcher[int](testTick)
	dispatcher.Subscribe().NewAlarm(0).Set(time.Now().Add(time.Hour))
	go func() {
		assert.ErrorIs(t, dispatcher.Run(t.Context()), context.Canceled)
	}()
	synctest.Wait()
	return dispatcher
}

func TestRequestsThatCanWaitDoNotWakeRun(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		dispatcher := startAsleep(t)
		subscriber := dispatcher.Subscribe()
		moved, stopped, unset := subscriber.NewAlarm(0), subscriber.NewAlarm(1), subscriber.NewAlarm(2)
		moved.Set(time.Now().Add(time.Minute))
		// Much earlier than moved, or this request could wait too.
		stopped.Set(time.Now().Add(time.Second))
		synctest.Wait()
		require.True(t, dispatcher.requests.isEmpty())

		moved.Set(time.Now().Add(2 * time.Minute))
		stopped.Stop()
		unset.Stop()
		synctest.Wait()
		assert.Equal(t, 2, countRequests(dispatcher))
	})
}

func TestRunAppliesManyWaitingRequests(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		dispatcher := startAsleep(t)
		subscriber := dispatcher.Subscribe()
		deadline := time.Now().Add(2 * time.Hour)
		for value := range maxWaiting - 1 {
			subscriber.NewAlarm(value).Set(deadline)
		}
		synctest.Wait()
		require.EqualValues(t, maxWaiting-1, dispatcher.waiting.Load())

		subscriber.NewAlarm(0).Set(deadline)
		synctest.Wait()
		assert.Zero(t, dispatcher.waiting.Load())
		assert.True(t, dispatcher.requests.isEmpty())
	})
}

func TestRunReturnsWhileRequestsArrive(t *testing.T) {
	t.Parallel()
	const subscriberCount = 4
	dispatcher := NewDispatcher[int](testTick)
	early := dispatcher.Subscribe()
	early.NewAlarm(7).Set(dispatcher.clock.start)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stopped := make(chan error, 1)
	go func() { stopped <- dispatcher.Run(ctx) }()
	<-early.Ready()

	var producers, producing sync.WaitGroup
	producing.Add(subscriberCount)
	runReturned := make(chan struct{})
	for range subscriberCount {
		producers.Go(func() {
			changeUntil(runReturned, dispatcher.Subscribe(), &producing)
		})
	}
	producing.Wait()
	cancel()
	require.ErrorIs(t, <-stopped, context.Canceled)
	close(runReturned)
	producers.Wait()
	assert.LessOrEqual(t, countRequests(dispatcher), subscriberCount)
	assert.Equal(t, []int{7}, slices.Collect(early.Take()))

	early.NewAlarm(0).Set(time.Now())
	assert.True(t, dispatcher.requests.isEmpty())
}

// changeUntil sets and stops many alarms until done closes, and reports its first pass to started.
func changeUntil(done <-chan struct{}, subscriber *Subscriber[int], started *sync.WaitGroup) {
	alarms := make([]*Alarm[int], 64)
	for index := range alarms {
		alarms[index] = subscriber.NewAlarm(index)
	}
	for pass := 0; ; pass++ {
		for _, alarm := range alarms {
			alarm.Set(time.Now().Add(time.Hour))
			alarm.Stop()
		}
		if pass == 0 {
			started.Done()
		}
		select {
		case <-done:
			return
		default:
		}
	}
}

func TestFiringAndTakingDoNotAllocate(t *testing.T) {
	if testing.CoverMode() != "" {
		t.Skip("coverage counters can keep the compiler from inlining Take")
	}

	dispatcher := NewDispatcher[int](testTick)
	subscriber := dispatcher.Subscribe()
	alarm := subscriber.NewAlarm(1)
	now := dispatcher.clock.start
	taken := 0
	allocations := testing.AllocsPerRun(100, func() {
		now = now.Add(testTick)
		alarm.Set(now)
		dispatcher.applyRequests()
		dispatcher.fireDue(now.Add(testTick))
		for value := range subscriber.Take() {
			taken += value
		}
		now = now.Add(testTick)
	})
	assert.Zero(t, allocations)
	assert.Equal(t, 101, taken, "AllocsPerRun makes one more call first")
}

func TestMoveBetweenApplyingAndFiring(t *testing.T) {
	t.Parallel()
	dispatcher := NewDispatcher[int](testTick)
	subscriber := dispatcher.Subscribe()
	alarm := subscriber.NewAlarm(0)
	alarm.Set(dispatcher.clock.timeAt(5))
	dispatcher.applyRequests()
	alarm.Set(dispatcher.clock.timeAt(9))

	dispatcher.fireDue(dispatcher.clock.timeAt(5))
	assert.Empty(t, slices.Collect(subscriber.Take()), "alarm is early")

	dispatcher.applyRequests()
	dispatcher.fireDue(dispatcher.clock.timeAt(9))
	assert.Equal(t, []int{0}, slices.Collect(subscriber.Take()))
}

func TestRequestBeforeRunPublishesKeepsItAwake(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		dispatcher := NewDispatcher[int](testTick)
		subscriber := dispatcher.Subscribe()
		subscriber.NewAlarm(0).Set(dispatcher.clock.timeAt(100))
		dispatcher.applyRequests()
		subscriber.NewAlarm(1).Set(dispatcher.clock.timeAt(1))
		require.Empty(t, dispatcher.wake, "Run is awake")

		dispatcher.sleepUnlessRequested(t.Context(), time.NewTimer(0), dispatcher.publishNext())
		assert.Zero(t, time.Since(dispatcher.clock.start))
	})
}

// Run takes a request before its producer counts it, and sleeps while others reach the limit.
func TestRequestCountsBeforeItReadsPublishedTick(t *testing.T) {
	t.Parallel()
	dispatcher := NewDispatcher[int](testTick)
	subscriber := dispatcher.Subscribe()
	subscriber.NewAlarm(0).Set(dispatcher.clock.timeAt(1))
	added := dispatcher.addRequest(subscriber.NewAlarm(1), notSet)
	dispatcher.applyRequests()
	dispatcher.publishNext()
	for value := range maxWaiting {
		subscriber.NewAlarm(value).Set(dispatcher.clock.timeAt(2))
	}
	require.Empty(t, dispatcher.wake)

	dispatcher.countAndWake(notSet, added)
	assert.Len(t, dispatcher.wake, 1)
}
