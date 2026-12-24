package timerwheel

import (
	"context"
	"iter"
	"math"
	"sync/atomic"
	"time"
)

const (
	// notSet is the tick of an alarm that is not set. No deadline has this tick.
	notSet ticks = 0

	// The published tick is one of these, or the tick at which Run wakes by itself.
	awake    ticks = 0
	finished ticks = -1
	never    ticks = math.MaxInt64

	// maxWaiting bounds the memory of requests that wait while Run sleeps, and the time to apply them.
	maxWaiting = 1024
)

// Dispatcher tells subscribers when their alarms fire. Create it with [NewDispatcher].
type Dispatcher[T any] struct {
	_ noCopy

	clock   tickClock
	started atomic.Bool

	// published is awake, finished, or the tick until which Run sleeps.
	published atomic.Int64
	requests  queue[T]
	// waiting counts the entries in requests. It is negative while Run has taken one that its
	// producer has not counted yet.
	waiting atomic.Int64
	wake    chan struct{}

	// wheel belongs to the goroutine of Run.
	wheel *Wheel[*Alarm[T]]
}

// Subscriber hears when its alarms fire. Create it with [Dispatcher.Subscribe]. Use it and its
// alarms from one goroutine at a time.
//
// To free its memory, stop its alarms and loop over [Subscriber.Take] once. The dispatcher can hold
// up to about 1,000 stopped alarms and their values until it wakes for another alarm.
type Subscriber[T any] struct {
	_ noCopy

	dispatcher *Dispatcher[T]
	ready      chan struct{}
	fired      queue[T]
	// taken holds alarms that Take has removed from fired but not returned yet.
	taken list[T]
}

// Alarm is a timer that belongs to one subscriber. Create it with [Subscriber.NewAlarm].
type Alarm[T any] struct {
	_ noCopy

	value      T
	subscriber *Subscriber[T]

	// current belongs to the subscriber's goroutine, and applied and timer to that of Run.
	current ticks
	applied ticks
	timer   Timer[*Alarm[T]]

	requested atomic.Int64
	fired     atomic.Int64

	requestEntry entry[T]
	firedEntry   entry[T]
}

// NewDispatcher returns a dispatcher whose deadlines round up to a tick. It panics unless tick is
// positive. Alarms fire only while [Dispatcher.Run] runs.
//
// An alarm can be up to two ticks late, plus the time to wake the goroutines. If very many alarms
// have deadlines close together, spread them over several dispatchers, because one call to
// [Wheel.Advance] that moves them delays every other alarm.
func NewDispatcher[T any](tick time.Duration) *Dispatcher[T] {
	wheel := New[*Alarm[T]](time.Now(), tick)
	return &Dispatcher[T]{
		clock: wheel.clock,
		wake:  make(chan struct{}, 1),
		wheel: wheel,
	}
}

// Run fires alarms until ctx ends, and then returns ctx.Err(). It panics if it is called twice.
//
// Alarms that were set before Run starts fire once it does, and stay in memory until then even if
// they were stopped. After Run returns, no other alarm fires.
func (d *Dispatcher[T]) Run(ctx context.Context) error {
	if d.started.Swap(true) {
		panic("timerwheel: Run called twice")
	}

	sleepTimer := time.NewTimer(maxDuration)
	sleepTimer.Stop()
	for ctx.Err() == nil {
		d.published.Store(int64(awake))
		d.applyRequests()
		d.fireDue(time.Now())
		d.sleepUnlessRequested(ctx, sleepTimer, d.publishNext())
	}

	d.finish()
	return ctx.Err()
}

// Subscribe returns a new subscriber. It can be called from any goroutine at any time.
func (d *Dispatcher[T]) Subscribe() *Subscriber[T] {
	return &Subscriber[T]{dispatcher: d, ready: make(chan struct{}, 1)}
}

// NewAlarm returns an alarm that is not set. [Subscriber.Take] returns value when it fires.
func (s *Subscriber[T]) NewAlarm(value T) *Alarm[T] {
	alarm := &Alarm[T]{value: value, subscriber: s}
	alarm.timer.Value = alarm
	alarm.requestEntry.alarm = alarm
	alarm.firedEntry.alarm = alarm
	return alarm
}

// Ready receives a value when [Subscriber.Take] may have something to return. After it does, loop
// over Take, or Ready may stay silent. It also stays silent for alarms after [Dispatcher.Run]
// returns, so watch the context of Run too.
func (s *Subscriber[T]) Ready() <-chan struct{} {
	return s.ready
}

// Take returns the values of the alarms that fired, in no particular order. It never blocks, and
// can return nothing after a value from [Subscriber.Ready]. A subscriber that polls ignores Ready.
//
// The loop body can set and stop any alarm of the subscriber, including one that fired but was not
// returned yet. If any are left when the loop ends, Ready receives a value again, and later calls
// return them.
func (s *Subscriber[T]) Take() iter.Seq[T] {
	// Take stays small enough to inline, because a loop over it allocates otherwise.
	return s.takeFired
}

// Set starts the alarm, or moves its deadline. After a move, [Subscriber.Take] does not return the
// alarm for the old deadline. A deadline that has passed fires as soon as possible. Compute
// deadline as [New] describes. After [Dispatcher.Run] has returned, the alarm does not fire.
func (a *Alarm[T]) Set(deadline time.Time) {
	a.change(a.subscriber.dispatcher.clock.deadlineTicks(deadline))
}

// Stop keeps the alarm from being returned, even if it has fired, and reports whether it was set.
func (a *Alarm[T]) Stop() bool {
	wasSet := a.current != notSet
	a.change(notSet)
	return wasSet
}

// change makes deadline the current tick, and asks Run to apply it to the wheel.
func (a *Alarm[T]) change(deadline ticks) {
	if deadline == a.current {
		return
	}
	a.current = deadline

	dispatcher := a.subscriber.dispatcher
	if ticks(dispatcher.published.Load()) == finished {
		return
	}
	added := dispatcher.addRequest(a, deadline)
	dispatcher.countAndWake(deadline, added)
}

func (d *Dispatcher[T]) addRequest(alarm *Alarm[T], deadline ticks) bool {
	// Store before adding, or Run could take the entry and apply the tick of an earlier request.
	alarm.requested.Store(int64(deadline))
	added, _ := d.requests.add(&alarm.requestEntry)
	return added
}

// countAndWake counts a request that was added, and wakes Run if the request cannot wait.
func (d *Dispatcher[T]) countAndWake(deadline ticks, added bool) {
	// Count before reading the published tick, or Run could sleep while maxWaiting requests wait.
	reachesLimit := added && d.waiting.Add(1) >= maxWaiting
	published := ticks(d.published.Load())
	if published == awake || published == finished {
		return
	}

	// This also applies to a request that was not added, because it can replace a later deadline.
	isEarlier := deadline != notSet && deadline < published
	if isEarlier || reachesLimit {
		signal(d.wake)
	}
}

func (d *Dispatcher[T]) applyRequests() {
	requests := d.requests.takeAll()
	taken := int64(0)
	for alarm := requests.removeOldest(); alarm != nil; alarm = requests.removeOldest() {
		taken++
		alarm.applied = ticks(alarm.requested.Load())
		if alarm.applied == notSet {
			d.wheel.Stop(&alarm.timer)
		} else {
			d.wheel.setTicks(&alarm.timer, alarm.applied)
		}
	}
	d.waiting.Add(-taken)
}

func (d *Dispatcher[T]) fireDue(now time.Time) {
	d.wheel.Advance(now)
	for timer := range d.wheel.Due() {
		alarm := timer.Value
		// Store before adding, or the subscriber could take the entry and drop the alarm. The
		// requested tick would be wrong here, because it can be one that the wheel has not seen yet.
		alarm.fired.Store(int64(alarm.applied))
		_, wasEmpty := alarm.subscriber.fired.add(&alarm.firedEntry)
		if wasEmpty {
			signal(alarm.subscriber.ready)
		}
	}
}

func (d *Dispatcher[T]) publishNext() ticks {
	next, ok := d.wheel.nextTicks()
	if !ok {
		next = never
	}
	d.published.Store(int64(next))
	return next
}

// sleepUnlessRequested waits for a wake-up, the end of ctx, or the tick that Run has published.
func (d *Dispatcher[T]) sleepUnlessRequested(
	ctx context.Context,
	sleepTimer *time.Timer,
	until ticks,
) {
	// Check after publishing, because a request that did not see the tick has not woken Run.
	if !d.requests.isEmpty() {
		return
	}

	var due <-chan time.Time
	if until != never {
		sleepTimer.Reset(time.Until(d.clock.timeAt(until)))
		defer sleepTimer.Stop()
		due = sleepTimer.C
	}

	select {
	case <-ctx.Done():
	case <-d.wake:
	case <-due:
	}
}

// finish unlinks the alarms that did not fire, so that a kept one holds no others in memory.
func (d *Dispatcher[T]) finish() {
	// Publish first, so that requests stop arriving.
	d.published.Store(int64(finished))
	d.wheel.stopAll()
	requests := d.requests.takeAll()
	for !requests.isEmpty() {
		requests.removeOldest()
	}
}

func (s *Subscriber[T]) takeFired(yield func(T) bool) {
	if s.taken.isEmpty() {
		if s.fired.isEmpty() {
			return
		}
		s.taken = s.fired.takeAll()
	}

	defer s.signalRest()
	for alarm := s.taken.removeOldest(); alarm != nil; alarm = s.taken.removeOldest() {
		// The alarm can have been stopped or moved since it fired.
		isCurrent := alarm.current != notSet && alarm.current == ticks(alarm.fired.Load())
		if !isCurrent {
			continue
		}
		alarm.current = notSet
		if !yield(alarm.value) {
			return
		}
	}
}

// signalRest covers a break, and alarms that fired while Ready still held an earlier value.
func (s *Subscriber[T]) signalRest() {
	if !s.taken.isEmpty() || !s.fired.isEmpty() {
		signal(s.ready)
	}
}

// signal sends unless a value is waiting already, so it never blocks.
func signal(receiver chan<- struct{}) {
	select {
	case receiver <- struct{}{}:
	default:
	}
}
