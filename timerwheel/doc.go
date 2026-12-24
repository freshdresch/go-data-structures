// Package timerwheel tracks many timers for programs that set, move, and stop them often.
//
// A [Wheel] belongs to one goroutine at a time, such as a packet loop. It has no lock, no
// goroutine, and no clock. The owner passes the time to [Wheel.Advance], and [Wheel.Due] returns
// the timers that are due. [Wheel.Next] says when to call Advance again. Setting, moving, and
// stopping a timer allocate nothing and take constant time, however many timers are pending.
//
// A [Dispatcher] runs one goroutine that owns a wheel, and tells any number of subscribers, each on
// its own goroutine, that their alarms fired. A [Subscriber] waits on [Subscriber.Ready] together
// with its other work, or polls [Subscriber.Take]. An [Alarm] that was stopped or moved is never
// returned for its old deadline, even if it has fired already.
//
// Deadlines round up to a tick, so no timer or alarm is early. A program with few timers, or one
// that needs exact deadlines, is served better by [time.Timer].
package timerwheel
