package windowstats

import (
	"math"
	"time"
)

const maxDuration = time.Duration(math.MaxInt64)

// noCopy makes go vet report a copy of a struct that has it as a field.
type noCopy struct{}

func (*noCopy) Lock()   {}
func (*noCopy) Unlock() {}

// window maps times to a ring of slices, which are numbered from start. All times that its methods
// take or return as a time.Duration are relative to start.
type window struct {
	start       time.Time
	sliceLength time.Duration
	sliceCount  int

	latest   time.Duration
	newest   int64 // the number of the slice that holds latest
	position int   // the place of that slice in the ring
}

func newWindow(start time.Time, sliceLength time.Duration, sliceCount int) window {
	if start.IsZero() {
		panic("windowstats: start must not be the zero time")
	}
	if sliceLength <= 0 {
		panic("windowstats: slice length must be positive")
	}
	if sliceCount <= 0 {
		panic("windowstats: slice count must be positive")
	}
	if sliceLength > maxDuration/time.Duration(sliceCount) {
		panic("windowstats: window is too long for a time.Duration")
	}
	return window{start: start, sliceLength: sliceLength, sliceCount: sliceCount}
}

// elapsedAt returns the latest time if now is earlier.
func (w *window) elapsedAt(now time.Time) time.Duration {
	return max(now.Sub(w.start), w.latest)
}

// isInNewestSlice needs a time that is not before the latest one.
func (w *window) isInNewestSlice(elapsed time.Duration) bool {
	return elapsed-time.Duration(w.newest)*w.sliceLength < w.sliceLength
}

// expiredBy returns how many of the oldest slices in the ring have left the window at elapsed.
func (w *window) expiredBy(elapsed time.Duration) int {
	passed := int64(elapsed/w.sliceLength) - w.newest
	return int(min(passed, int64(w.sliceCount)))
}

func (w *window) moveTo(elapsed time.Duration) {
	w.latest = elapsed
	w.newest = int64(elapsed / w.sliceLength)
	w.position = int(w.newest % int64(w.sliceCount))
}

// positionFromOldest returns the place in the ring of the oldest slice for 0, and of the newest one
// for sliceCount - 1.
func (w *window) positionFromOldest(index int) int {
	position := w.position + 1 + index
	if position >= w.sliceCount {
		position -= w.sliceCount
	}
	return position
}

func (w *window) spanAt(now time.Time) time.Duration {
	elapsed := w.elapsedAt(now)
	oldest := max(int64(elapsed/w.sliceLength)-int64(w.sliceCount-1), 0)
	return elapsed - time.Duration(oldest)*w.sliceLength
}

func (w *window) rateAt(now time.Time, amount float64) float64 {
	span := w.spanAt(now)
	if span == 0 {
		return 0
	}
	return amount / span.Seconds()
}

// withoutExpired returns the part of total that belongs to slices that have not expired. It visits
// the expired slices or the others, whichever are fewer.
func withoutExpired[V ~int64 | ~uint64](
	w *window,
	expired int,
	total V,
	amountAt func(position int) V,
) V {
	if expired <= w.sliceCount-expired {
		for index := range expired {
			total -= amountAt(w.positionFromOldest(index))
		}
		return total
	}

	var live V
	for index := expired; index < w.sliceCount; index++ {
		live += amountAt(w.positionFromOldest(index))
	}
	return live
}
