package timerwheel

import (
	"math"
	"time"
)

const maxDuration = time.Duration(math.MaxInt64)

// ticks is a point in time, counted in whole ticks since the start.
type ticks int64

type tickClock struct {
	start time.Time
	tick  time.Duration
}

// deadlineTicks rounds up, so that a timer is never early. It returns at least 1.
func (c tickClock) deadlineTicks(deadline time.Time) ticks {
	elapsed := deadline.Sub(c.start)
	if elapsed <= 0 {
		return 1
	}

	// Sub returns maxDuration for a distant deadline, so adding before the division would overflow.
	count := ticks(elapsed / c.tick)
	if elapsed%c.tick != 0 {
		count++
	}
	return count
}

// elapsedTicks rounds down, and returns 0 for a time before the start.
func (c tickClock) elapsedTicks(now time.Time) ticks {
	return ticks(max(now.Sub(c.start), 0) / c.tick)
}

// timeAt returns the start plus maxDuration for a tick that is further away than that.
func (c tickClock) timeAt(count ticks) time.Time {
	if count > ticks(maxDuration/c.tick) {
		return c.start.Add(maxDuration)
	}
	return c.start.Add(time.Duration(count) * c.tick)
}
