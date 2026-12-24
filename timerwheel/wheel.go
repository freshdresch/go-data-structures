package timerwheel

import (
	"iter"
	"math/bits"
	"time"
)

const (
	levelCount = 4
	slotBits   = 8
	slotCount  = 1 << slotBits
	wordBits   = 64

	// inDueList is the value of Timer.placed for a timer that is due but not returned yet.
	inDueList ticks = -1
)

// noCopy makes go vet report a copy of any struct that has a field of this type.
type noCopy struct{}

func (*noCopy) Lock()   {}
func (*noCopy) Unlock() {}

// Timer is one timer. The zero value is ready to pass to [Wheel.Set].
//
// While it is pending, do not copy, overwrite, or move it, or pass it to another wheel. The wheel
// loses timers silently if you do. Stop it before you reset a struct that holds it or grow a slice
// of timers.
type Timer[T any] struct {
	_ noCopy

	// Value is for the caller. The wheel never reads it.
	Value T

	deadline ticks
	// placed is the start of the slot that holds the timer, or inDueList.
	placed ticks
	next   *Timer[T]
	// link is the address of the pointer to this timer, or nil if the timer is not pending.
	link **Timer[T]
}

// Wheel tracks timers for one goroutine at a time. Create it with [New].
//
// A pending timer that outlives its wheel keeps the others in memory until you stop it.
type Wheel[T any] struct {
	_ noCopy

	clock   tickClock
	current ticks
	levels  [levelCount]level[T]

	due *Timer[T]
	// dueEnd is the address of the nil pointer at the end of the due list.
	dueEnd **Timer[T]
}

// level holds a run of slots. Each slot of level l covers slotCount^l ticks.
type level[T any] struct {
	slots [slotCount]*Timer[T]
	// marked has a bit for each slot. A slot that holds a timer is always marked, and one whose
	// timers were stopped stays marked until unmarkEmptyAndFindNext passes it.
	marked [slotCount / wordBits]uint64
}

// New returns an empty wheel. It panics unless tick is positive. Deadlines round up to a multiple
// of tick after start, so a shorter tick means less delay, but not always more CPU time.
//
// Compute start and every other time as [time.Now] plus a duration. UTC, Local, In, AddDate, Round,
// Truncate, and parsing give a time without a monotonic reading. Timers then fire early or late
// when the wall clock is changed.
//
// Every time but a deadline must be within about 292 years of start, so start cannot be the zero
// [time.Time].
func New[T any](start time.Time, tick time.Duration) *Wheel[T] {
	if tick <= 0 {
		panic("timerwheel: tick must be positive")
	}

	wheel := &Wheel[T]{clock: tickClock{start: start, tick: tick}}
	wheel.dueEnd = &wheel.due
	return wheel
}

// Set starts timer, or moves its deadline if it is pending. A deadline that has passed fires at
// the next tick.
func (w *Wheel[T]) Set(timer *Timer[T], deadline time.Time) {
	w.setTicks(timer, w.clock.deadlineTicks(deadline))
}

// Stop keeps timer from being returned, even if it is due, and reports whether it was pending.
func (w *Wheel[T]) Stop(timer *Timer[T]) bool {
	if timer.link == nil {
		return false
	}
	w.unlink(timer)
	return true
}

// Advance moves the wheel to now. Loop over [Wheel.Due] afterward to get the timers that are due.
// If now is not later than in the last call, no other timer becomes due.
//
// When many timers have deadlines close together, one call can take long because it moves all of
// them closer, even if none is due yet.
func (w *Wheel[T]) Advance(now time.Time) {
	w.advanceTo(w.clock.elapsedTicks(now))
}

// Due returns the timers that are due, and removes each one from the wheel as it returns it.
//
// The loop body can set and stop any timer, including one that is due but not returned yet, and
// can call [Wheel.Advance], which can add to the loop. If the loop ends early, the next one returns
// the rest. Timers from an earlier tick come first, and the order within a tick is unspecified.
func (w *Wheel[T]) Due() iter.Seq[*Timer[T]] {
	// Due stays small enough to inline, because a loop over it allocates otherwise.
	return w.takeDue
}

// Next returns when to call [Wheel.Advance] again, or false if no timer is pending. The time can be
// before the first timer becomes due, but never after. It has passed if due timers are waiting.
func (w *Wheel[T]) Next() (time.Time, bool) {
	next, ok := w.nextTicks()
	if !ok {
		return time.Time{}, false
	}
	return w.clock.timeAt(next), true
}

func (w *Wheel[T]) setTicks(timer *Timer[T], deadline ticks) {
	deadline = max(deadline, w.current+1)

	if timer.link != nil {
		// The timer can stay in its slot, because advanceTo places it again when the slot comes up.
		staysInSlot := timer.placed != inDueList && deadline >= timer.placed
		if staysInSlot {
			timer.deadline = deadline
			return
		}
		w.unlink(timer)
	}

	timer.deadline = deadline
	w.place(timer)
}

func (w *Wheel[T]) nextTicks() (ticks, bool) {
	if w.due != nil {
		return w.current, true
	}
	return w.unmarkEmptyAndFindNextStart()
}

func (w *Wheel[T]) advanceTo(now ticks) {
	// Moving backward would break the rule that every timer is 1 to 255 slots ahead.
	if now <= w.current {
		return
	}

	for {
		next, ok := w.unmarkEmptyAndFindNextStart()
		if !ok || next > now {
			break
		}
		w.current = next
		w.emptyCurrentSlots()
	}
	w.current = now
}

func (w *Wheel[T]) takeDue(yield func(*Timer[T]) bool) {
	for w.due != nil {
		timer := w.due
		w.unlink(timer)
		if !yield(timer) {
			return
		}
	}
}

// stopAll stops every timer that is not due yet.
func (w *Wheel[T]) stopAll() {
	for index := range w.levels {
		slots := &w.levels[index].slots
		for position := range slots {
			for slots[position] != nil {
				w.unlink(slots[position])
			}
		}
	}
}

// emptyCurrentSlots moves the timers of every slot that starts at the current tick to the due list
// or to a later slot.
func (w *Wheel[T]) emptyCurrentSlots() {
	for index := range w.levels {
		slot := slotAt(w.current, index)
		if slotStart(slot, index) != w.current {
			continue
		}

		timer := w.levels[index].take(slot)
		for timer != nil {
			next := timer.next
			if timer.deadline <= w.current {
				w.appendDue(timer)
			} else {
				w.place(timer)
			}
			timer = next
		}
	}
}

// unmarkEmptyAndFindNextStart returns the start of the first slot that holds a timer, if any does.
func (w *Wheel[T]) unmarkEmptyAndFindNextStart() (ticks, bool) {
	var earliest ticks
	found := false
	for index := range w.levels {
		slot, ok := w.levels[index].unmarkEmptyAndFindNext(slotAt(w.current, index))
		if !ok {
			continue
		}
		start := slotStart(slot, index)
		if !found || start < earliest {
			earliest = start
			found = true
		}
	}
	return earliest, found
}

// place needs a deadline after the current tick, and uses the lowest level that reaches it.
func (w *Wheel[T]) place(timer *Timer[T]) {
	for index := range w.levels {
		slot := slotAt(timer.deadline, index)
		if slot-slotAt(w.current, index) < slotCount {
			w.placeInSlot(timer, index, slot)
			return
		}
	}

	// No level reaches the deadline, so the timer waits in the furthest slot and is placed again.
	highest := levelCount - 1
	w.placeInSlot(timer, highest, slotAt(w.current, highest)+slotCount-1)
}

func (w *Wheel[T]) placeInSlot(timer *Timer[T], index int, slot int64) {
	timer.placed = slotStart(slot, index)

	first := w.levels[index].markAndPointToFirst(slot)
	timer.next = *first
	timer.link = first
	if timer.next != nil {
		timer.next.link = &timer.next
	}
	*first = timer
}

func (w *Wheel[T]) appendDue(timer *Timer[T]) {
	timer.placed = inDueList
	timer.next = nil
	timer.link = w.dueEnd
	*w.dueEnd = timer
	w.dueEnd = &timer.next
}

// unlink clears the pointers of timer, so that it keeps no other timer in memory.
func (w *Wheel[T]) unlink(timer *Timer[T]) {
	*timer.link = timer.next
	if timer.next != nil {
		timer.next.link = timer.link
	} else if timer.placed == inDueList {
		w.dueEnd = timer.link
	}

	timer.next = nil
	timer.link = nil
}

// markAndPointToFirst returns the address of the pointer to the first timer of slot.
func (l *level[T]) markAndPointToFirst(slot int64) **Timer[T] {
	position := slot % slotCount
	l.marked[position/wordBits] |= 1 << (position % wordBits)
	return &l.slots[position]
}

// take empties slot and returns its first timer.
func (l *level[T]) take(slot int64) *Timer[T] {
	l.unmark(slot)
	position := slot % slotCount
	first := l.slots[position]
	l.slots[position] = nil
	return first
}

// unmarkEmptyAndFindNext needs current to be empty, because the search does not reach its position.
func (l *level[T]) unmarkEmptyAndFindNext(current int64) (int64, bool) {
	slot := current + 1
	for slot < current+slotCount {
		position := slot % slotCount
		word := l.marked[position/wordBits] >> (position % wordBits)
		if word == 0 {
			slot += wordBits - position%wordBits
			continue
		}

		slot += int64(bits.TrailingZeros64(word))
		if l.slots[slot%slotCount] != nil {
			return slot, true
		}
		l.unmark(slot)
	}
	return 0, false
}

func (l *level[T]) unmark(slot int64) {
	position := slot % slotCount
	l.marked[position/wordBits] &^= 1 << (position % wordBits)
}

// slotAt returns the number of the slot that holds count at the level with this index.
func slotAt(count ticks, index int) int64 {
	return int64(count >> (index * slotBits))
}

func slotStart(slot int64, index int) ticks {
	return ticks(slot) << (index * slotBits)
}
