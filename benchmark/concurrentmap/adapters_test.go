package concurrentmap

import (
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type entry struct {
	key   string
	value int
}

func compareKey(item entry, key string) int {
	return strings.Compare(item.key, key)
}

func expectedScan(model []entry, from string, limit int) []entry {
	start, _ := slices.BinarySearchFunc(model, from, compareKey)
	end := min(start+limit, len(model))
	return append([]entry{}, model[start:end]...)
}

func collectScan(
	scan func(string, int, func(string, int)),
	from string,
	limit int,
) []entry {
	visited := []entry{}
	scan(from, limit, func(key string, value int) {
		visited = append(visited, entry{key: key, value: value})
	})
	return visited
}

// TestAdapters checks that every implementation does the same as a sorted slice.
func TestAdapters(t *testing.T) {
	const (
		operations    = 5000
		snapshotEvery = 500
	)
	keys := new(keyCache).keys(t, 300)

	for _, impl := range implementations() {
		t.Run(impl.name, func(t *testing.T) {
			tested := impl.newMap()
			rng := rand.New(rand.NewPCG(seed(t), 0))
			var model, frozen []entry
			var view snapshotView

			for step := range operations {
				key := keys[rng.IntN(len(keys))]
				position, present := slices.BinarySearchFunc(model, key, compareKey)

				switch rng.IntN(4) {
				case 0:
					tested.set(key, step)
					if present {
						model[position].value = step
					} else {
						model = slices.Insert(model, position, entry{key: key, value: step})
					}
				case 1:
					tested.remove(key)
					if present {
						model = slices.Delete(model, position, position+1)
					}
				case 2:
					value, found := tested.get(key)
					require.Equal(t, present, found, "step %d, key %q", step, key)
					if present {
						require.Equal(t, model[position].value, value, "step %d, key %q", step, key)
					}
				case 3:
					if !impl.scans {
						continue
					}
					limit := 1 + rng.IntN(50)
					visited := collectScan(tested.scan, key, limit)
					require.Equal(t, expectedScan(model, key, limit), visited, "step %d", step)
				}

				if !impl.scans || step%snapshotEvery != 0 {
					continue
				}
				if view != nil {
					assert.Equal(t, frozen, collectScan(view.scan, "", len(keys)), "step %d", step)
					view.close()
				}
				maps, ok := tested.(snapshotter)
				require.True(t, ok, "%s must be a snapshotter", impl.name)
				view = maps.takeSnapshot()
				frozen = expectedScan(model, "", len(keys))
			}

			if view != nil {
				view.close()
			}
		})
	}
}
