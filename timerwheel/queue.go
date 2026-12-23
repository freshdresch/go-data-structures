package timerwheel

import "sync/atomic"

// queue is a linked list of alarms that any number of goroutines add to and one takes from.
type queue[T any] struct {
	newest atomic.Pointer[entry[T]]
}

// entry is an alarm's place in one queue.
type entry[T any] struct {
	alarm *Alarm[T]
	next  *entry[T]
	// queued is true from when a producer adds the entry until the consumer removes it from a list.
	queued atomic.Bool
}

// list holds entries that the consumer took from a queue, oldest first.
type list[T any] struct {
	oldest *entry[T]
}

// add adds item unless it is queued already. The caller stores the values that go with it first.
func (q *queue[T]) add(item *entry[T]) (added, wasEmpty bool) {
	if !item.queued.CompareAndSwap(false, true) {
		return false, false
	}

	for {
		newest := q.newest.Load()
		item.next = newest
		if q.newest.CompareAndSwap(newest, item) {
			return true, newest == nil
		}
	}
}

func (q *queue[T]) isEmpty() bool {
	return q.newest.Load() == nil
}

// takeAll reverses the entries, because the queue links each one to the next older one.
func (q *queue[T]) takeAll() list[T] {
	var oldest *entry[T]
	item := q.newest.Swap(nil)
	for item != nil {
		next := item.next
		item.next = oldest
		oldest = item
		item = next
	}
	return list[T]{oldest: oldest}
}

func (l *list[T]) isEmpty() bool {
	return l.oldest == nil
}

// removeOldest returns nil if the list is empty. The caller reads the values that go with the alarm
// afterward, because a producer that finds the entry queued has only replaced them.
func (l *list[T]) removeOldest() *Alarm[T] {
	item := l.oldest
	if item == nil {
		return nil
	}

	l.oldest = item.next
	item.next = nil
	// A producer can add the entry again from here on, so its link must be done with.
	item.queued.Store(false)
	return item.alarm
}
