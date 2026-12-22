package orderedmap

import (
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	keyFileVariable = "ORDEREDMAP_KEYS"
	seedVariable    = "ORDEREDMAP_SEED"

	tenantCount   = 1000
	longKeySize   = 300
	groupSize     = 16
	outlierPeriod = 4
	longPeriod    = 100

	// Random parts of keys have from minHexDigits to maxHexDigits digits, so that the keys of a
	// set do not all fill their allocations equally well.
	minHexDigits = 8
	maxHexDigits = 23

	// A benchmark that inserts absent keys needs this many even when its map is smaller.
	minAbsentKeys = 100

	// A benchmark that builds maps of up to largestRotatedCount keys takes rotatedKeySets key sets
	// in turn, because the branch predictor learns the order of a single small set.
	largestRotatedCount = 1000
	rotatedKeySets      = 512
)

var collections = []string{"orders", "customers", "sessions", "invoices", "events"}

// seedOffset is added to every seed. TestMain sets it before anything draws a random number.
var seedOffset uint64

func TestMain(m *testing.M) {
	offset, err := readSeedOffset()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	seedOffset = offset
	m.Run()
}

// readSeedOffset returns the integer in the seed variable, or 0 if the variable is not set.
func readSeedOffset() (uint64, error) {
	text, isSet := os.LookupEnv(seedVariable)
	if !isSet {
		return 0, nil
	}
	offset, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%s must hold an integer: %w", seedVariable, err)
	}
	// A negative offset wraps around, which gives another seed like any other offset.
	return uint64(offset), nil
}

// keySource returns the next count keys of a key set in a new slice. No two calls return the same
// key, except for the keys of a file, which start over in a new order after the last line.
type keySource func(count int) []string

type keySet struct {
	name string
	// Only the key sets that set this run every benchmark, and only they have absent keys.
	runsAll bool
	// prefixLength is the length of the prefixes that BenchmarkPrefixLen counts.
	prefixLength int
	// smallestSize is the smallest map in which the keys have the property they are made for.
	smallestSize int
	// limit is the number of keys the set can give, or 0 if it has no limit.
	limit     int
	newSource func() keySource
}

func (s keySet) limitedSize(size int) int {
	if s.limit == 0 {
		return size
	}
	return min(size, s.limit)
}

// usableSizes returns the sizes that suit the set, limited to the number of keys it has.
func (s keySet) usableSizes(sizes []int) []int {
	var usable []int
	for _, size := range sizes {
		if size >= s.smallestSize {
			usable = append(usable, s.limitedSize(size))
		}
	}
	return slices.Compact(usable)
}

// keySets returns the generated key sets, and the set of the key file if one is named.
func keySets(tb testing.TB) []keySet {
	sets := []keySet{
		{name: "tenant", runsAll: true, prefixLength: len("tenant-0000"), newSource: tenantKeys},
		{name: "short", runsAll: true, prefixLength: 2, newSource: shortKeys},
		// In smaller maps, a tenant has about one key, so nothing ascends.
		{name: "ascending", smallestSize: largestSize, newSource: ascendingKeys},
		// Fewer keys than a few groups have no runs of equal heads.
		{name: "equalheads", smallestSize: 1000, newSource: equalHeadKeys},
		{name: "region", newSource: regionKeys},
		{name: "outlier", newSource: outlierKeys},
		{name: "long", newSource: longKeys},
		{name: "mixedlong", newSource: mixedLongKeys},
	}

	path := os.Getenv(keyFileVariable)
	if path == "" {
		return sets
	}
	lines := readKeyFile(tb, path)
	require.NotEmpty(tb, lines, "%s names %q, which has no keys", keyFileVariable, path)
	return append(sets, keySet{
		name:  "file",
		limit: len(lines),
		newSource: func() keySource {
			// Reading again gives every source strings of its own, which the footprint benchmark
			// needs so that it can drop them.
			return fileKeys(readKeyFile(tb, path))
		},
	})
}

// fileKeys takes over lines and gives at most all of them in one call.
func fileKeys(lines []string) keySource {
	random := newRandom(16)
	next := 0
	return func(count int) []string {
		if next+count > len(lines) {
			shuffle(random, lines)
			next = 0
		}
		keys := slices.Clone(lines[next : next+count])
		next += count
		return keys
	}
}

// readKeyFile returns the distinct lines of the file, without empty ones, in a fixed random order.
func readKeyFile(tb testing.TB, path string) []string {
	contents, err := os.ReadFile(path)
	require.NoError(tb, err, "%s must name a readable file", keyFileVariable)

	seen := make(map[string]struct{})
	var lines []string
	for line := range strings.Lines(string(contents)) {
		line = strings.TrimSuffix(line, "\n")
		if line == "" {
			continue
		}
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
	return rand.New(rand.NewPCG(seed+seedOffset, 0x6f72646572656473))
}

func shuffle[T any](random *rand.Rand, values []T) {
	random.Shuffle(len(values), func(first, second int) {
		values[first], values[second] = values[second], values[first]
	})
}

// copies returns a copy of each key. Lookups and deletes use copies, because a string comparison
// returns early for equal pointers, which would favor the maps that keep the strings they were
// given. ScanAndDelete is different. It deletes the keys that its scan yields, as a caller would.
func copies(keys []string) []string {
	copied := make([]string, len(keys))
	for i, key := range keys {
		copied[i] = strings.Clone(key)
	}
	return copied
}

func shuffledCopies(keys []string) []string {
	shuffled := copies(keys)
	shuffle(newRandom(2), shuffled)
	return shuffled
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

func randomHex(random *rand.Rand, length int) string {
	digits := make([]byte, length)
	for i := range digits {
		digits[i] = "0123456789abcdef"[random.IntN(16)]
	}
	return string(digits)
}

func tenantKey(random *rand.Rand, tenant int, id string) string {
	return fmt.Sprintf(
		"tenant-%04d/collection/%s/id/%s",
		tenant, collections[random.IntN(len(collections))], id,
	)
}

func shortKey(random *rand.Rand) string {
	return randomHex(random, minHexDigits+random.IntN(maxHexDigits-minHexDigits+1))
}

func padToLongKey(key string) string {
	return key + strings.Repeat("x", longKeySize-len(key))
}

func tenantKeys() keySource {
	random := newRandom(10)
	return distinctKeys(func() string {
		return tenantKey(random, random.IntN(tenantCount), shortKey(random))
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
		// The counter has a fixed width, so the digits after it do not change the order.
		counter := fmt.Sprintf("%0*x", minHexDigits, nextIDs[tenant])
		rest := randomHex(random, random.IntN(maxHexDigits-minHexDigits+1))
		return tenantKey(random, tenant, counter+rest)
	})
}

// equalHeadKeys gives whole groups on each call, so that a map built from one call has runs of
// keys whose heads are equal. A group is smaller than a leaf of buzztree, so most leaves span
// several groups. A leaf inside one group has distinct heads, so the row is a mixture.
func equalHeadKeys() keySource {
	random := newRandom(13)
	randomBytes := func(length int) string {
		raw := make([]byte, length)
		for i := range raw {
			raw[i] = byte(random.UintN(256))
		}
		return string(raw)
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

// regionKeys is the control for outlierKeys. Its keys all share a prefix of 40 bytes.
func regionKeys() keySource {
	random := newRandom(14)
	return distinctKeys(func() string {
		return "region/europe/cluster/primary/table/row/" + shortKey(random)
	})
}

// outlierKeys gives the keys of regionKeys, but some start with another byte. There are enough of
// them that the separators in the root of a tree include both kinds and share no prefix.
func outlierKeys() keySource {
	next := regionKeys()
	made := 0
	return func(count int) []string {
		keys := next(count)
		for i, key := range keys {
			if made%outlierPeriod == 0 {
				keys[i] = "~" + key[1:]
			}
			made++
		}
		return keys
	}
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

// rebuildKeys returns the key sets of count keys that a benchmark builds its maps from in turn. It
// returns one set if count is large. The keys belong to the caller.
func rebuildKeys(set keySet, count int) [][]string {
	batches := make([][]string, 1)
	if count <= largestRotatedCount {
		batches = make([][]string, rotatedKeySets)
	}

	source := set.newSource()
	for i := range batches {
		batches[i] = source(count)
	}
	return batches
}

func dropKeys() {
	keyCache.name, keyCache.data = "", keyData{}
}

func TestEqualHeadKeysFormRuns(t *testing.T) {
	const groups = 100
	// A split leaves a leaf of buzztree with this many entries.
	const halfLeaf = 32
	keys := equalHeadKeys()(groups * groupSize)
	slices.Sort(keys)

	for start := 0; start < len(keys); start += groupSize {
		last := start + groupSize - 1
		require.Equal(t, keys[start][:17], keys[last][:17], "run at %d", start)
		if start > 0 {
			assert.NotEqual(t, keys[start-1][:5], keys[start][:5], "run at %d", start)
		}
	}
	for start := range len(keys) - halfLeaf + 1 {
		last := start + halfLeaf - 1
		require.NotEqual(t, keys[start][:5], keys[last][:5], "leaf at %d is in one group", start)
	}
}

// Keys at regular intervals through the sorted keys stand for the separators in the root of a tree.
func TestOutlierKeysReachTheRoot(t *testing.T) {
	const separators = 8
	keys := outlierKeys()(1000)
	slices.Sort(keys)

	outliers := 0
	for i := range separators {
		if keys[(i+1)*len(keys)/(separators+1)][0] == '~' {
			outliers++
		}
	}
	assert.Positive(t, outliers)
	assert.Less(t, outliers, separators)
}
