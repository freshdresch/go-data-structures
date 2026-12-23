// Package timerwheel tracks many timers for programs that set, move, and stop them often.
//
// A [Wheel] belongs to one goroutine at a time, such as a packet loop. It has no lock, no
// goroutine, and no clock. The owner passes the time to [Wheel.Advance], and [Wheel.Due] returns
// the timers that are due. [Wheel.Next] says when to call Advance again. Setting, moving, and
// stopping a timer allocate nothing and take constant time, however many timers are pending.
//
// Deadlines round up to a tick, so a timer is never due early. A program with few timers, or one
// that needs exact deadlines, is served better by [time.Timer].
package timerwheel
