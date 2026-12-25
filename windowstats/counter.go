package windowstats

import "time"

// Counter keeps the sum of the amounts in a window of time. Create it with [NewCounter], and do not
// copy it. Every method panics if now is the zero time or if the Counter is a zero value.
//
// Several goroutines can call Sum, Rate, and Span at once. Add needs exclusive access.
type Counter[V ~int64 | ~uint64] struct {
	_ noCopy

	window window
	sums   []V
	total  V // the sum of all sums, also of slices that expired since the last Add
}

// NewCounter returns a counter whose window is sliceCount × sliceLength long, such as a minute for
// 60 slices of a second. It panics under the same conditions as [NewHistogram].
func NewCounter[V ~int64 | ~uint64](
	start time.Time,
	sliceLength time.Duration,
	sliceCount int,
) *Counter[V] {
	return &Counter[V]{
		window: newWindow(start, sliceLength, sliceCount),
		sums:   make([]V, sliceCount),
	}
}

// Add adds an amount, which can be negative if V is signed, at the time now. A time in the future
// moves the window there for good.
func (c *Counter[V]) Add(now time.Time, amount V) {
	elapsed := c.window.elapsedAt(now)
	if !c.window.isInNewestSlice(elapsed) {
		c.moveTo(elapsed)
	}
	c.window.latest = elapsed

	c.sums[c.window.position] += amount
	c.total += amount
}

// Sum returns the sum of the amounts in the window. It wraps around if it does not fit into V, and
// is right again once the amounts that made it too large have left the window.
func (c *Counter[V]) Sum(now time.Time) V {
	expired := c.window.expiredBy(c.window.elapsedAt(now))
	return withoutExpired(&c.window, expired, c.total, func(position int) V {
		return c.sums[position]
	})
}

// Rate returns [Counter.Sum] for each second of [Counter.Span], or 0 if the span is 0. It rests on
// little time while the span is short.
func (c *Counter[V]) Rate(now time.Time) float64 {
	return c.window.rateAt(now, float64(c.Sum(now)))
}

// Span returns the length of time that the window covers at now. It is up to a slice shorter than
// the whole window, or the time since start if that is less.
func (c *Counter[V]) Span(now time.Time) time.Duration {
	return c.window.spanAt(now)
}

func (c *Counter[V]) moveTo(elapsed time.Duration) {
	expired := c.window.expiredBy(elapsed)
	if expired == len(c.sums) {
		clear(c.sums)
		c.total = 0
	} else {
		for index := range expired {
			sum := &c.sums[c.window.positionFromOldest(index)]
			c.total -= *sum
			*sum = 0
		}
	}
	c.window.moveTo(elapsed)
}
