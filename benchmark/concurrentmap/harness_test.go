package concurrentmap

import (
	"fmt"
	"math/rand/v2"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
)

const (
	fixedSeed    = 0x5eed
	seedVariable = "CONCURRENTMAP_SEED"
)

func seed(tb testing.TB) uint64 {
	tb.Helper()
	text, set := os.LookupEnv(seedVariable)
	if !set {
		return fixedSeed
	}
	extra, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		tb.Fatalf("%s: %v", seedVariable, err)
	}
	return fixedSeed + uint64(extra)
}

func orderKey(tenant int, order uint64) string {
	return fmt.Sprintf("tenant-%04d/orders/%016x", tenant, order)
}

// keyCache keeps the keys of one size only, so that other sizes do not add to the heap.
type keyCache struct {
	size   int
	cached []string
}

// keys returns 2*size distinct keys in random order. A load takes the first size of them.
func (c *keyCache) keys(tb testing.TB, size int) []string {
	tb.Helper()
	if c.size == size {
		return c.cached
	}

	rng := rand.New(rand.NewPCG(seed(tb), uint64(size)))
	used := make(map[string]bool, 2*size)
	keys := make([]string, 0, 2*size)
	for len(keys) < 2*size {
		key := orderKey(rng.IntN(10000), rng.Uint64())
		if used[key] {
			continue
		}
		used[key] = true
		keys = append(keys, key)
	}

	c.size, c.cached = size, keys
	return keys
}

// load stores copies of the first half of keys in empty and returns it. Lookups then use other
// memory than the stored keys, as in most programs.
func load(empty orderedMap, keys []string) orderedMap {
	for i, key := range keys[:len(keys)/2] {
		empty.set(strings.Clone(key), i)
	}
	return empty
}

// runParallel times one call of the function that newWorker returns per iteration. newWorker is
// called once on each goroutine, and the values that the calls return are kept alive.
func runParallel(b *testing.B, newWorker func(rng *rand.Rand) func() int) {
	b.Helper()
	base := seed(b)
	var streams atomic.Uint64
	var sink atomic.Int64

	runtime.GC()
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		work := newWorker(rand.New(rand.NewPCG(base, streams.Add(1))))
		total := 0
		for pb.Next() {
			total += work()
		}
		sink.Add(int64(total))
	})
	b.StopTimer()
	runtime.KeepAlive(sink.Load())
}
