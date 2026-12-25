package windowstats

import (
	"fmt"
	"math"
	"runtime"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestMemoryAndError logs the heap that each store takes for one window of values, and how far its
// quantiles are from those of the sorted values.
func TestMemoryAndError(t *testing.T) {
	exact := make([]float64, valuesInWindow)
	for i := range exact {
		exact[i] = float64(latencyAt(i))
	}
	slices.Sort(exact)

	for _, impl := range implementations {
		sliceCounts := []int{10, 60}
		if !impl.sliced {
			sliceCounts = []int{recordSlices}
		}
		for _, sliceCount := range sliceCounts {
			name := "impl=" + impl.name
			if impl.sliced {
				name = fmt.Sprintf("%s/slices=%d", name, sliceCount)
			}
			t.Run(name, func(t *testing.T) {
				checkMemoryAndError(t, impl, sliceCount, exact)
			})
		}
	}
}

func checkMemoryAndError(t *testing.T, impl implementation, sliceCount int, exact []float64) {
	start := alignedNow()
	before := collectAndMeasureHeap()
	filled := impl.newStore(t, start, sliceCount)
	now := fillWindow(filled, start)
	t.Logf("heap %d bytes", collectAndMeasureHeap()-before)

	for _, quantile := range impl.quantiles {
		rank := int(math.Ceil(quantile * float64(len(exact))))
		want := exact[rank-1]
		got := float64(filled.quantile(now, quantile))
		t.Logf("p%g error %+.3f%%", quantile*100, (got/want-1)*100)
		if impl.name == "windowstats" {
			assert.InDelta(t, want, got, want/64, "quantile %v", quantile)
		}
	}
	runtime.KeepAlive(filled)
}

func collectAndMeasureHeap() int64 {
	// The second collection frees what a sync.Pool still held after the first.
	runtime.GC()
	runtime.GC()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return int64(stats.HeapAlloc)
}
