package timerwheel_test

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/freshdresch/go-data-structures/timerwheel"
)

const (
	firingSpan   = time.Second
	minimumLead  = 300 * time.Millisecond
	startMargin  = 10 * time.Millisecond
	lostAfter    = 5 * time.Second
	settlingTime = 50 * time.Millisecond

	movers     = 8
	moveCalls  = 20_000
	movedAhead = 30 * time.Millisecond

	// moveStep makes every call move the deadline to another tick, by turns later and earlier,
	// because a move within a tick does nothing in a dispatcher.
	moveStep = time.Millisecond

	lonelyDelay     = 300 * time.Millisecond
	alarmsPerSetter = 10_000
)

type firingLoad struct {
	rate, subscribers int
}

type namedDuration struct {
	name     string
	duration time.Duration
}

// firing is one timer of a firing run. Only its subscriber writes late and returns.
type firing struct {
	deadline time.Time
	late     time.Duration
	returns  int
}

// inbox is what a subscriber waits on. A [timerwheel.Subscriber] is one.
type inbox interface {
	Ready() <-chan struct{}
	Take() iter.Seq[*firing]
}

// mailbox is what a program that uses [time.AfterFunc] would write to reach a subscriber.
type mailbox struct {
	ready chan struct{}

	mu      sync.Mutex
	pending []*firing
	// spare is the slice taken last, which only the subscriber touches until it is pending again.
	spare []*firing
}

type firingRun struct {
	start   time.Time
	firings []firing
	inboxes []inbox
	stop    func()
}

type subscriberTally struct {
	wakes, returned int
}

type firingTally struct {
	late            []time.Duration
	cpu             time.Duration
	wakes, returned int
}

func BenchmarkFiring(b *testing.B) {
	loads := []firingLoad{
		{rate: 5_000, subscribers: 8},
		{rate: 50_000, subscribers: 8},
		{rate: 50_000, subscribers: 1000},
		{rate: 250_000, subscribers: 8},
	}
	ticks := []namedDuration{
		{name: "20us", duration: 20 * time.Microsecond},
		{name: "100us", duration: 100 * time.Microsecond},
		{name: "1ms", duration: time.Millisecond},
	}
	for _, load := range loads {
		name := fmt.Sprintf("rate=%d/subs=%d", load.rate, load.subscribers)
		b.Run(name, func(b *testing.B) {
			b.Run("impl=AfterFunc", func(b *testing.B) {
				benchmarkFiring(b, load, newAfterFuncRun)
			})
			for _, tick := range ticks {
				b.Run("impl=Dispatcher/tick="+tick.name, func(b *testing.B) {
					benchmarkFiring(b, load, func(load firingLoad, lead time.Duration) *firingRun {
						return newDispatcherRun(b, tick.duration, load, lead)
					})
				})
			}
		})
	}
}

func BenchmarkMoveFromOthers(b *testing.B) {
	paces := []namedDuration{
		{name: "0"},
		{name: "20us", duration: 20 * time.Microsecond},
	}
	for _, pace := range paces {
		b.Run("pace="+pace.name, func(b *testing.B) {
			b.Run("impl=Nothing", func(b *testing.B) {
				benchmarkMoves(b, pace.duration, newIdleMovers)
			})
			b.Run("impl=TimerReset", func(b *testing.B) {
				benchmarkMoves(b, pace.duration, newTimerMovers)
			})
			b.Run("impl=Dispatcher", func(b *testing.B) {
				benchmarkMoves(b, pace.duration, func() ([]func(time.Duration), func()) {
					return newAlarmMovers(b)
				})
			})
		})
	}
}

// BenchmarkFireWhileOthersSet reports how late one alarm is while other goroutines keep setting
// distant alarms without a pause.
func BenchmarkFireWhileOthersSet(b *testing.B) {
	for _, setters := range []int{0, 4} {
		b.Run(fmt.Sprintf("setters=%d", setters), func(b *testing.B) {
			var total time.Duration
			runs := 0
			for b.Loop() {
				total += lateWhileOthersSet(b, setters)
				runs++
			}

			b.ReportMetric(float64(total.Nanoseconds())/float64(runs), "late-ns")
			b.ReportMetric(0, "ns/op")
		})
	}
}

// startDispatcher returns a running dispatcher, and a function that stops it and waits for Run.
func startDispatcher[T any](
	b *testing.B,
	tick time.Duration,
) (*timerwheel.Dispatcher[T], func()) {
	dispatcher := timerwheel.NewDispatcher[T](tick)
	ctx, cancel := context.WithCancel(b.Context())
	stopped := make(chan error, 1)
	go func() {
		stopped <- dispatcher.Run(ctx)
	}()

	return dispatcher, func() {
		cancel()
		if err := <-stopped; !errors.Is(err, context.Canceled) {
			b.Errorf("run dispatcher: %v", err)
		}
	}
}

func percentile(
	sorted []time.Duration,
	percent int,
) float64 {
	return float64(sorted[(len(sorted)-1)*percent/100].Nanoseconds())
}

// reportCPU reports nothing where the process's CPU time cannot be read.
func reportCPU(
	b *testing.B,
	used time.Duration,
	count int,
	unit string,
) {
	if _, ok := processCPU(); !ok {
		return
	}
	b.ReportMetric(float64(used.Nanoseconds())/float64(count), unit)
}

func benchmarkFiring(
	b *testing.B,
	load firingLoad,
	newRun func(firingLoad, time.Duration) *firingRun,
) {
	var tally firingTally
	for b.Loop() {
		run := prepareFiring(load, newRun)
		tally.measure(b, run)
		run.stop()
	}

	slices.Sort(tally.late)
	reportCPU(b, tally.cpu, len(tally.late), "cpu-ns/timer")
	b.ReportMetric(percentile(tally.late, 50), "p50-late-ns")
	b.ReportMetric(percentile(tally.late, 99), "p99-late-ns")
	b.ReportMetric(float64(tally.returned)/float64(tally.wakes), "timers/wake")
	b.ReportMetric(0, "ns/op")
}

// prepareFiring sets the timers again with a longer lead until they are all set before it ends.
func prepareFiring(
	load firingLoad,
	newRun func(firingLoad, time.Duration) *firingRun,
) *firingRun {
	for lead := minimumLead; ; lead *= 2 {
		run := newRun(load, lead)
		runtime.GC()
		if time.Until(run.start) > startMargin {
			return run
		}
		run.stop()
	}
}

// newSchedule returns a run that has its deadlines but nothing that will fire them yet.
func newSchedule(
	load firingLoad,
	lead time.Duration,
) *firingRun {
	rng := newRand()
	run := &firingRun{
		start:   time.Now().Add(lead),
		firings: make([]firing, load.rate*int(firingSpan/time.Second)),
		inboxes: make([]inbox, load.subscribers),
	}
	for i := range run.firings {
		run.firings[i].deadline = run.start.Add(randomDuration(rng, firingSpan))
	}
	return run
}

func newAfterFuncRun(
	load firingLoad,
	lead time.Duration,
) *firingRun {
	run := newSchedule(load, lead)
	boxes := make([]*mailbox, load.subscribers)
	for i := range boxes {
		boxes[i] = &mailbox{ready: make(chan struct{}, 1)}
		run.inboxes[i] = boxes[i]
	}

	timers := make([]*time.Timer, len(run.firings))
	for i := range run.firings {
		due := &run.firings[i]
		box := boxes[i%len(boxes)]
		timers[i] = time.AfterFunc(time.Until(due.deadline), func() {
			box.put(due)
		})
	}
	run.stop = func() {
		stopRuntimeTimers(timers)
	}
	return run
}

func newDispatcherRun(
	b *testing.B,
	tick time.Duration,
	load firingLoad,
	lead time.Duration,
) *firingRun {
	dispatcher, stop := startDispatcher[*firing](b, tick)
	run := newSchedule(load, lead)
	run.stop = stop

	subscribers := make([]*timerwheel.Subscriber[*firing], load.subscribers)
	for i := range subscribers {
		subscribers[i] = dispatcher.Subscribe()
		run.inboxes[i] = subscribers[i]
	}
	for i := range run.firings {
		due := &run.firings[i]
		subscribers[i%len(subscribers)].NewAlarm(due).Set(due.deadline)
	}
	return run
}

func (m *mailbox) put(due *firing) {
	m.mu.Lock()
	m.pending = append(m.pending, due)
	m.mu.Unlock()

	select {
	case m.ready <- struct{}{}:
	default:
	}
}

func (m *mailbox) Ready() <-chan struct{} {
	return m.ready
}

func (m *mailbox) Take() iter.Seq[*firing] {
	m.mu.Lock()
	taken := m.pending
	m.pending = m.spare[:0]
	m.mu.Unlock()

	m.spare = taken
	return slices.Values(taken)
}

// measure runs the subscribers until every timer has arrived, and adds what they saw to the tally.
func (total *firingTally) measure(
	b *testing.B,
	run *firingRun,
) {
	delivered := make(chan struct{}, len(run.inboxes))
	finish := make(chan struct{})
	tallies := make([]subscriberTally, len(run.inboxes))
	var subscribers sync.WaitGroup
	for i, source := range run.inboxes {
		expected := len(run.firings) / len(run.inboxes)
		if i < len(run.firings)%len(run.inboxes) {
			expected++
		}
		subscribers.Go(func() {
			tallies[i] = receiveFirings(source, expected, delivered, finish)
		})
	}

	time.Sleep(time.Until(run.start))
	before, _ := processCPU()
	waitForDeliveries(delivered, len(run.inboxes), time.Until(run.start)+firingSpan+lostAfter)
	after, _ := processCPU()
	total.cpu += after - before

	// A timer that is returned twice can arrive after every timer has arrived once.
	time.Sleep(settlingTime)
	close(finish)
	subscribers.Wait()

	for _, tally := range tallies {
		total.wakes += tally.wakes
		total.returned += tally.returned
	}
	total.collectLateness(b, run.firings)
}

func (total *firingTally) collectLateness(
	b *testing.B,
	firings []firing,
) {
	lost, early, repeated := 0, 0, 0
	for _, due := range firings {
		if due.returns == 0 {
			lost++
			continue
		}
		if due.returns > 1 {
			repeated++
		}
		if due.late < 0 {
			early++
		}
		total.late = append(total.late, due.late)
	}

	if lost+early+repeated > 0 {
		b.Fatalf("timers lost: %d, early: %d, returned twice: %d", lost, early, repeated)
	}
}

// receiveFirings sends on delivered once it has all it expects, and returns after finish closes.
func receiveFirings(
	source inbox,
	expected int,
	delivered chan<- struct{},
	finish <-chan struct{},
) subscriberTally {
	var tally subscriberTally
	missing := expected
	take := func() {
		for due := range source.Take() {
			due.late = time.Since(due.deadline)
			due.returns++
			tally.returned++
			if due.returns > 1 {
				continue
			}
			missing--
			if missing == 0 {
				delivered <- struct{}{}
			}
		}
	}

	for {
		select {
		case <-finish:
			take()
			return tally
		case <-source.Ready():
			tally.wakes++
			take()
		}
	}
}

// waitForDeliveries gives up after limit, so that a lost timer fails the run and does not hang it.
func waitForDeliveries(
	delivered <-chan struct{},
	count int,
	limit time.Duration,
) {
	expired := time.After(limit)
	for range count {
		select {
		case <-delivered:
		case <-expired:
			return
		}
	}
}

// newIdleMovers shows what the measurement itself costs.
func newIdleMovers() ([]func(time.Duration), func()) {
	return slices.Repeat([]func(time.Duration){func(time.Duration) {}}, movers), func() {}
}

func newTimerMovers() ([]func(time.Duration), func()) {
	timers := make([]*time.Timer, movers)
	moves := make([]func(time.Duration), movers)
	for i := range moves {
		timers[i] = time.AfterFunc(movedAhead, ignoreFiring)
		moves[i] = func(delay time.Duration) {
			timers[i].Reset(delay)
		}
	}
	return moves, func() {
		stopRuntimeTimers(timers)
	}
}

func newAlarmMovers(b *testing.B) ([]func(time.Duration), func()) {
	dispatcher, stop := startDispatcher[struct{}](b, wheelTick)
	moves := make([]func(time.Duration), movers)
	for i := range moves {
		alarm := dispatcher.Subscribe().NewAlarm(struct{}{})
		moves[i] = func(delay time.Duration) {
			alarm.Set(time.Now().Add(delay))
		}
	}
	return moves, stop
}

func benchmarkMoves(
	b *testing.B,
	pace time.Duration,
	newMovers func() ([]func(time.Duration), func()),
) {
	var took []time.Duration
	var cpu time.Duration
	for b.Loop() {
		moves, stop := newMovers()
		calls, used := timeMoves(moves, pace)
		stop()
		took = append(took, calls...)
		cpu += used
	}

	slices.Sort(took)
	b.ReportMetric(percentile(took, 50), "p50-ns")
	b.ReportMetric(percentile(took, 99), "p99-ns")
	reportCPU(b, cpu, len(took), "cpu-ns/call")
	b.ReportMetric(0, "ns/op")
}

// timeMoves calls each move on its own goroutine, and returns the time of every call and the CPU
// time that the process used meanwhile.
func timeMoves(
	moves []func(time.Duration),
	pace time.Duration,
) ([]time.Duration, time.Duration) {
	took := make([]time.Duration, len(moves)*moveCalls)
	release := make(chan struct{})
	var callers sync.WaitGroup
	for i, move := range moves {
		own := took[i*moveCalls : (i+1)*moveCalls]
		callers.Go(func() {
			<-release
			for call := range own {
				delay := movedAhead + time.Duration(call%2)*moveStep
				began := time.Now()
				move(delay)
				own[call] = time.Since(began)
				spin(began, pace)
			}
		})
	}

	before, _ := processCPU()
	close(release)
	callers.Wait()
	after, _ := processCPU()
	return took, after - before
}

// spin waits without sleeping, because a sleep is far too coarse for a pace of microseconds.
func spin(
	since time.Time,
	pace time.Duration,
) {
	for {
		if time.Since(since) >= pace {
			return
		}
	}
}

// lateWhileOthersSet returns how late one alarm arrives while setters goroutines set other alarms.
func lateWhileOthersSet(
	b *testing.B,
	setters int,
) time.Duration {
	dispatcher, stop := startDispatcher[struct{}](b, wheelTick)
	defer stop()

	fired := make(chan struct{})
	var others sync.WaitGroup
	defer others.Wait()
	defer close(fired)
	for range setters {
		others.Go(func() {
			setUntil(fired, dispatcher.Subscribe())
		})
	}

	subscriber := dispatcher.Subscribe()
	deadline := time.Now().Add(lonelyDelay)
	subscriber.NewAlarm(struct{}{}).Set(deadline)
	expired := time.After(lonelyDelay + lostAfter)
	for {
		select {
		case <-subscriber.Ready():
		case <-expired:
			b.Fatal("the alarm did not fire")
		}
		for range subscriber.Take() {
			late := time.Since(deadline)
			if late < 0 {
				b.Fatalf("the alarm fired %v early", -late)
			}
			return late
		}
	}
}

func setUntil(
	done <-chan struct{},
	subscriber *timerwheel.Subscriber[struct{}],
) {
	alarms := make([]*timerwheel.Alarm[struct{}], alarmsPerSetter)
	for i := range alarms {
		alarms[i] = subscriber.NewAlarm(struct{}{})
	}
	for {
		for _, alarm := range alarms {
			alarm.Set(time.Now().Add(nearestDelay))
		}
		select {
		case <-done:
			return
		default:
		}
	}
}
