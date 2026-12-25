package windowstats

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCellsCoverAllValues(t *testing.T) {
	t.Parallel()
	lowest := uint64(0)
	width := uint64(1)
	for groupIndex := range groupCount {
		if groupIndex > 1 {
			width *= 2
		}
		for cell := range cellsPerGroup {
			highest := lowest + (width - 1)
			for _, value := range []uint64{lowest, highest} {
				gotGroup, gotCell := cellOf(value)
				require.Equal(t, [2]int{groupIndex, cell}, [2]int{gotGroup, gotCell}, "%d", value)
			}

			middle := cellMiddle(groupIndex, cell)
			require.LessOrEqual(t, middle-lowest, lowest/64, "from %d to %d", lowest, highest)
			require.LessOrEqual(t, highest-middle, highest/64, "from %d to %d", lowest, highest)
			lowest = highest + 1
		}
	}
	require.Zero(t, lowest, "the last cell must end at the largest value and wrap around")
}
