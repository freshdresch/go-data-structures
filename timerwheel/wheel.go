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
// While it is pending, it must not be copied, overwritten, moved in memory, or passed to another
// wheel, or the wheel loses timers silently. Stop it before you reset a struct that holds it or
// grow a slice of timers, because go vet reports neither.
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
// Pending timers refer to each other. A program that drops a wheel but keeps one of its pending
// timers keeps the others in memory too, unless it stops that timer.
type Wheel[T any] struct {
	_ noCopy

	clock   tickClock
	current ticks
	pending int
	levels  [levelCount]level[T]

	due *Timer[T]
	// dueEnd is the address of the nil pointer at the end of the due list.
	dueEnd **Timer[T]
}

// level holds a run of slots. Each slot of level l covers slotCount^l ticks.
type level[T any] struct {
	slots [slotCount]*Timer[T]
	// marked has a bit for each slot. A slot that holds a timer is always marked, and one whose
	// timers were stopped stays marked until firstUsedAfter meets it.
	marked [slotCount / wordBits]uint64
}

// New returns an empty wheel. It panics unless tick is positive. Deadlines round up to a multiple
// of tick after start, so a timer is due less than one tick after its deadline, unless the wheel
// had already reached the deadline when it was set.
//
// A longer tick usually uses less CPU time, but not always, so measure with your own load.
//
// Every time passed to the wheel must be within the range of a [time.Duration] from start, which
// is about 292 years, except that a deadline can be later. The zero [time.Time] is out of range of
// the present, so a wheel that starts there does not work.
//
// Take start and every other time from [time.Now], or compute them from such a time. If one has no
// monotonic reading, because it was parsed or truncated, timers fire early or late when the wall
// clock is changed.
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

// Stop reports whether it kept timer from being returned. A stopped timer is not returned until it
// is set again.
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
// Advance skips empty time, but it moves distant timers closer in groups. When many timers have
// deadlines close together, one call can move all of them, even if none is due yet.
func (w *Wheel[T]) Advance(now time.Time) {
	w.advanceTo(w.clock.elapsedTicks(now))
}

// Due returns the timers that are due, and removes each one from the wheel as it returns it.
//
// A timer is pending until then. The loop body can call any method of the wheel on any timer,
// including one that is due but not returned yet. If the loop ends early, the next loop returns
// the remaining timers. All loops share one list of due timers, so calling [Wheel.Advance] in the
// loop body can add to the loop.
//
// Timers from an earlier tick come first. The order within a tick is unspecified.
func (w *Wheel[T]) Due() iter.Seq[*Timer[T]] {
	// Due stays small enough to inline, because a loop over it allocates otherwise.
	return w.takeDue
}

// Next returns when to call [Wheel.Advance] again, or false if no timer is pending. The time is
// never later than the first tick at which a timer becomes due, but it can be earlier. While due
// timers have not been returned yet, it is the current tick, which has passed.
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
	w.pending++
}

func (w *Wheel[T]) nextTicks() (ticks, bool) {
	if w.due != nil {
		return w.current, true
	}
	if w.pending == 0 {
		return 0, false
	}
	return w.nextSlotStart()
}

func (w *Wheel[T]) advanceTo(now ticks) {
	// Moving backward would break the rule that every timer is 1 to 255 slots ahead.
	if now <= w.current {
		return
	}

	for {
		next, ok := w.nextSlotStart()
		if !ok || next > now {
			break
		}
		w.current = next
		w.emptyCurrentSlots()
	}
	w.current = now
}

// takeDue removes each due timer before it yields it, until the due list is empty.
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

// nextSlotStart returns the start of the first slot that holds a timer.
func (w *Wheel[T]) nextSlotStart() (ticks, bool) {
	var earliest ticks
	found := false
	for index := range w.levels {
		slot, ok := w.levels[index].firstUsedAfter(slotAt(w.current, index))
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

// place puts timer in the lowest level that reaches its deadline. The deadline must be after the
// current tick.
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

	first := w.levels[index].mark(slot)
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

// unlink makes a pending timer not pending, and clears its pointers so that it holds no other
// timer in memory.
func (w *Wheel[T]) unlink(timer *Timer[T]) {
	*timer.link = timer.next
	if timer.next != nil {
		timer.next.link = timer.link
	} else if timer.placed == inDueList {
		w.dueEnd = timer.link
	}

	timer.next = nil
	timer.link = nil
	w.pending--
}

// mark sets the bit of slot and returns the address of the pointer to its first timer.
func (l *level[T]) mark(slot int64) **Timer[T] {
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

// firstUsedAfter returns the first slot after current that holds a timer, and unmarks the empty
// slots before it. It relies on the current slot not being marked, because its position would stand
// for the slot that is slotCount ahead.
func (l *level[T]) firstUsedAfter(current int64) (int64, bool) {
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
