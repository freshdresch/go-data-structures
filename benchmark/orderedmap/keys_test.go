package orderedmap

import (
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	keyFileVariable = "ORDEREDMAP_KEYS"

	tenantCount   = 1000
	longKeySize   = 300
	groupSize     = 64
	outlierPeriod = 1000
	longPeriod    = 100

	// A benchmark that inserts absent keys needs this many even when its map is smaller.
	minAbsentKeys = 100
)

var collections = []string{"orders", "customers", "sessions", "invoices", "events"}

// keySource returns the next count keys of a key set. No two calls return the same key, except
// for the keys of a file, which has no keys beyond its lines.
type keySource func(count int) []string

type keySet struct {
	name string
	// Only the key sets that set this run every benchmark, and only they have absent keys.
	runsAll bool
	// prefixLength is the length of the prefixes that BenchmarkPrefixLen counts.
	prefixLength int
	// limit is the number of keys the set can give, or 0 if it has no limit.
	limit     int
	newSource func() keySource
}

// keySets returns the generated key sets, and the set of the key file if one is named.
func keySets(tb testing.TB) []keySet {
	sets := []keySet{
		{name: "tenant", runsAll: true, prefixLength: len("tenant-0000"), newSource: tenantKeys},
		{name: "short", runsAll: true, prefixLength: 2, newSource: shortKeys},
		{name: "ascending", newSource: ascendingKeys},
		{name: "equalheads", newSource: equalHeadKeys},
		{name: "outlier", newSource: outlierKeys},
		{name: "long", newSource: longKeys},
		{name: "mixedlong", newSource: mixedLongKeys},
	}

	path := os.Getenv(keyFileVariable)
	if path == "" {
		return sets
	}
	lines := readKeyFile(tb, path)
	return append(sets, keySet{
		name:  "file",
		limit: len(lines),
		newSource: func() keySource {
			return func(count int) []string {
				// Reading again gives every caller strings of its own, which the footprint
				// benchmark needs so that it can drop them.
				return readKeyFile(tb, path)[:count]
			}
		},
	})
}

// readKeyFile returns the distinct lines of the file in a fixed random order.
func readKeyFile(tb testing.TB, path string) []string {
	contents, err := os.ReadFile(path)
	require.NoError(tb, err)

	seen := make(map[string]struct{})
	var lines []string
	for line := range strings.Lines(string(contents)) {
		line = strings.TrimSuffix(line, "\n")
		if _, isRepeat := seen[line]; isRepeat {
			continue
		}
		seen[line] = struct{}{}
		lines = append(lines, strings.Clone(line))
	}
	shuffle(newRandom(1), lines)
	return lines
}

func newRandom(seed uint64) *rand.Rand {
	return rand.New(rand.NewPCG(seed, 0x6f72646572656473))
}

func shuffle[T any](random *rand.Rand, values []T) {
	random.Shuffle(len(values), func(i, j int) {
		values[i], values[j] = values[j], values[i]
	})
}

// shuffledCopies returns copies of the keys in a random order. Lookups and deletes use copies,
// because a string comparison returns early for equal pointers, which would favor the maps that
// keep the strings they were given.
func shuffledCopies(keys []string) []string {
	copies := make([]string, len(keys))
	for i, key := range keys {
		copies[i] = strings.Clone(key)
	}
	shuffle(newRandom(2), copies)
	return copies
}

// distinctKeys returns a source of the keys that next makes, without repeats.
func distinctKeys(next func() string) keySource {
	seen := make(map[string]struct{})
	return func(count int) []string {
		keys := make([]string, 0, count)
		for len(keys) < count {
			key := next()
			if _, isRepeat := seen[key]; isRepeat {
				continue
			}
			seen[key] = struct{}{}
			keys = append(keys, key)
		}
		return keys
	}
}

func tenantKey(random *rand.Rand, tenant int, id uint64) string {
	return fmt.Sprintf(
		"tenant-%04d/collection/%s/id/%016x",
		tenant, collections[random.IntN(len(collections))], id,
	)
}

func shortKey(random *rand.Rand) string {
	return fmt.Sprintf("%016x", random.Uint64())
}

func padToLongKey(key string) string {
	return key + strings.Repeat("x", longKeySize-len(key))
}

func tenantKeys() keySource {
	random := newRandom(10)
	return distinctKeys(func() string {
		return tenantKey(random, random.IntN(tenantCount), random.Uint64())
	})
}

func shortKeys() keySource {
	random := newRandom(11)
	return distinctKeys(func() string {
		return shortKey(random)
	})
}

func ascendingKeys() keySource {
	random := newRandom(12)
	var nextIDs [tenantCount]uint64
	return distinctKeys(func() string {
		tenant := random.IntN(tenantCount)
		nextIDs[tenant]++
		return tenantKey(random, tenant, nextIDs[tenant])
	})
}

// equalHeadKeys gives whole groups on each call, so that a map built from one call has runs of
// keys whose heads are equal.
func equalHeadKeys() keySource {
	random := newRandom(13)
	randomBytes := func(length int) string {
		bytes := make([]byte, length)
		for i := range bytes {
			bytes[i] = byte(random.UintN(256))
		}
		return string(bytes)
	}
	groups := distinctKeys(func() string {
		return randomBytes(5)
	})

	return func(count int) []string {
		keys := make([]string, 0, count+groupSize)
		for _, group := range groups((count + groupSize - 1) / groupSize) {
			suffixes := distinctKeys(func() string {
				return randomBytes(4)
			})
			for _, suffix := range suffixes(groupSize) {
				keys = append(keys, group+"/constant12/"+suffix)
			}
		}
		keys = keys[:count]
		shuffle(random, keys)
		return keys
	}
}

func outlierKeys() keySource {
	const sharedPrefix = "region/europe/cluster/primary/table/row/"
	random := newRandom(14)
	made := 0
	return distinctKeys(func() string {
		key := sharedPrefix + shortKey(random)
		// The first key is an outlier, so that the smallest maps have one too.
		if made%outlierPeriod == 0 {
			key = "~" + key[1:]
		}
		made++
		return key
	})
}

func longKeys() keySource {
	next := tenantKeys()
	return func(count int) []string {
		keys := next(count)
		for i, key := range keys {
			keys[i] = padToLongKey(key)
		}
		return keys
	}
}

func mixedLongKeys() keySource {
	random := newRandom(15)
	made := 0
	return distinctKeys(func() string {
		key := shortKey(random)
		if made%longPeriod == 0 {
			key = padToLongKey(key)
		}
		made++
		return key
	})
}

// prefixEnd returns the smallest string above every string that starts with prefix. The prefix
// must not be empty or end in the byte 0xff, which no key of the sets that run every benchmark
// does.
func prefixEnd(prefix string) string {
	end := []byte(prefix)
	end[len(end)-1]++
	return string(end)
}

type keyData struct {
	present []string
	absent  []string // nil unless the set runs every benchmark
}

// keyCache holds the last key data used, so that the heap never holds the keys of two rows.
var keyCache struct {
	name string
	data keyData
}

func loadKeys(set keySet, size int) keyData {
	name := fmt.Sprintf("%s/%d", set.name, size)
	if keyCache.name == name {
		return keyCache.data
	}

	dropKeys()
	source := set.newSource()
	data := keyData{present: source(size)}
	if set.runsAll {
		data.absent = source(max(size, minAbsentKeys))
	}
	keyCache.name, keyCache.data = name, data
	return data
}

func dropKeys() {
	keyCache.name, keyCache.data = "", keyData{}
}

func TestEqualHeadKeysFormRuns(t *testing.T) {
	const groups = 100
	keys := equalHeadKeys()(groups * groupSize)
	slices.Sort(keys)

	for start := 0; start < len(keys); start += groupSize {
		last := start + groupSize - 1
		require.Equal(t, keys[start][:17], keys[last][:17], "run at %d", start)
		if start > 0 {
			assert.NotEqual(t, keys[start-1][:5], keys[start][:5], "run at %d", start)
		}
	}
}
