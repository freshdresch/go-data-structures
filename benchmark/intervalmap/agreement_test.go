package intervalmap

import (
	"cmp"
	"testing"

	"github.com/stretchr/testify/assert"
)

const (
	checkedQueries = 300
	checkedSize    = 3000
)

func TestAdaptersAgree(t *testing.T) {
	for _, shape := range []string{shapeEven, shapeMixed, shapeEqualLows} {
		numbers := newDataset(shape, checkedSize)
		ints := func(number int64) int64 { return number }

		t.Run("keys=int/shape="+shape, func(t *testing.T) {
			checkAgreement(t, intImplementations(), shape, numbers, numbers, ints)
		})
		t.Run("keys=string/shape="+shape, func(t *testing.T) {
			texts := stringDataset(numbers)
			checkAgreement(t, stringImplementations(), shape, numbers, texts, stringKey)
		})
	}
}

// checkAgreement compares each implementation with a plain search, before and after deletes. The
// queries at and next to the ends of stored ranges catch a wrong conversion from half-open.
func checkAgreement[K cmp.Ordered](
	t *testing.T,
	implementations []implementation[K],
	shape string,
	numbers *dataset[int64],
	data *dataset[K],
	key func(int64) K,
) {
	t.Helper()

	points := data.points[:checkedQueries:checkedQueries]
	windows := data.windows[:checkedQueries:checkedQueries]
	for _, stored := range numbers.ranges[:checkedQueries] {
		for _, end := range []int64{max(stored.low, 1), stored.high} {
			points = append(points, key(end-1), key(end), key(end+1))
			windows = append(windows, span[K]{low: key(end - 1), high: key(end)})
			windows = append(windows, span[K]{low: key(end), high: key(end + 1)})
		}
	}

	for _, impl := range implementations {
		if shape == shapeEqualLows && impl.oneRangePerLow {
			continue
		}
		t.Run("impl="+impl.name, func(t *testing.T) {
			ranges := impl.newMap()
			fill(ranges, data.ranges)
			checkQueries(t, ranges, data.ranges, points, windows)

			half := len(data.ranges) / 2
			for _, stored := range data.ranges[:half] {
				ranges.Delete(stored.low, stored.high)
			}
			checkQueries(t, ranges, data.ranges[half:], points, windows)
		})
	}
}

func checkQueries[K cmp.Ordered](
	t *testing.T,
	ranges rangeMap[K],
	stored []entry[K],
	points []K,
	windows []span[K],
) {
	t.Helper()

	for _, point := range points {
		wantCount, wantSum := search(stored, func(candidate span[K]) bool {
			return candidate.low <= point && point < candidate.high
		})
		count, sum := ranges.Containing(point)
		if !assert.Equal(t, wantCount, count, "count containing %v", point) {
			return
		}
		if !assert.Equal(t, wantSum, sum, "sum containing %v", point) {
			return
		}
	}

	for _, window := range windows {
		wantCount, wantSum := search(stored, func(candidate span[K]) bool {
			return candidate.low < window.high && window.low < candidate.high
		})
		count, sum := ranges.Overlapping(window.low, window.high)
		if !assert.Equal(t, wantCount, count, "count overlapping %v", window) {
			return
		}
		if !assert.Equal(t, wantSum, sum, "sum overlapping %v", window) {
			return
		}
	}
}

func search[K any](stored []entry[K], matches func(span[K]) bool) (count int, sum int64) {
	for _, candidate := range stored {
		if matches(candidate.span) {
			count++
			sum += candidate.value
		}
	}
	return count, sum
}
