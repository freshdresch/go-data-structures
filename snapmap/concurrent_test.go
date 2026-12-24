package snapmap

import (
	"math/rand/v2"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func stressTime() time.Duration {
	if testing.Short() {
		return 200 * time.Millisecond
	}
	return 3 * time.Second
}

const (
	stressWriters       = 4
	stressReaders       = 5
	stressWrites        = 5000
	stressKeysPerWriter = 3 * maxEntries
)

// replay is the state of one writer's keys after its first operations. Those are a function of
// seed, and the value that an operation stores is the count of operations up to it.
type replay struct {
	seed    uint64
	writer  int
	applied int
	values  [stressKeysPerWriter]int // 0 for an absent key
}

// operation returns what the writer does after count operations. A value of 0 is a removal.
func (r *replay) operation(count int) (key, value int) {
	random := rand.New(rand.NewPCG(r.seed, uint64(r.writer)<<32|uint64(count)))
	// Phases of mostly inserts and mostly deletes split and merge the same leaves repeatedly.
	isShrinking := count/stressKeysPerWriter%2 == 1
	deletePercent := 15
	if isShrinking {
		deletePercent = 85
	}

	key = random.IntN(stressKeysPerWriter)
	if random.IntN(100) < deletePercent {
		return key, 0
	}
	return key, count + 1
}

func (r *replay) advance(count int) {
	for r.applied < count {
		key, value := r.operation(r.applied)
		r.values[key] = value
		r.applied++
	}
}

// reaches advances until the state is got, and reports whether that took at most limit
// operations in total.
func (r *replay) reaches(got *[stressKeysPerWriter]int, limit int) bool {
	different := 0
	for key, value := range r.values {
		if got[key] != value {
			different++
		}
	}

	for different > 0 && r.applied < limit {
		key, value := r.operation(r.applied)
		if r.values[key] != got[key] {
			different--
		}
		if value != got[key] {
			different++
		}
		r.values[key] = value
		r.applied++
	}
	return different == 0
}

// allows reports whether key can have value now or after some operations up to limit.
func (r *replay) allows(key, value, limit int) bool {
	if r.values[key] == value {
		return true
	}
	for count := r.applied; count < limit; count++ {
		changed, next := r.operation(count)
		if changed == key && next == value {
			return true
		}
	}
	return false
}

type stressRun struct {
	m        Map[int, int]
	seed     uint64
	started  [stressWriters]atomic.Int64
	finished [stressWriters]atomic.Int64
	stopped  atomic.Bool
}

func (run *stressRun) write(writer int) {
	operations := replay{seed: run.seed, writer: writer}
	for count := range stressWrites {
		key, value := operations.operation(count)
		run.started[writer].Store(int64(count + 1))
		if value == 0 {
			run.m.Delete(key*stressWriters + writer)
		} else {
			run.m.Set(key*stressWriters+writer, value)
		}
		run.finished[writer].Store(int64(count + 1))
	}
}

// read checks reads and snapshots against the operations of the writers. What it saw once is a
// lower bound for everything it sees later.
func (run *stressRun) read(t *testing.T) {
	var replays [stressWriters]replay
	for writer := range replays {
		replays[writer] = replay{seed: run.seed, writer: writer}
	}
	var held []heldSnapshot
	defer func() {
		for _, old := range held {
			old.snapshot.Close()
		}
	}()

	for !run.stopped.Load() && !t.Failed() {
		for writer := range replays {
			operations := &replays[writer]
			for range 4 {
				operations.advance(int(run.finished[writer].Load()))
				key := rand.IntN(stressKeysPerWriter)
				value, _ := run.m.Get(key*stressWriters + writer)
				limit := int(run.started[writer].Load())
				isAllowed := operations.allows(key, value, limit)
				if !assert.True(t, isAllowed, "seed %d: Get(%d) = %d", run.seed, key, value) {
					return
				}
				operations.advance(value)
			}
		}

		for writer := range replays {
			replays[writer].advance(int(run.finished[writer].Load()))
		}
		snapshot := run.m.Snapshot()
		var limits [stressWriters]int
		for writer := range limits {
			limits[writer] = int(run.started[writer].Load())
		}

		current := heldSnapshot{snapshot: snapshot, want: collect(snapshot.All())}
		held = append(held, current)
		var got [stressWriters][stressKeysPerWriter]int
		for _, item := range current.want {
			got[item.key%stressWriters][item.key/stressWriters] = item.value
		}
		for writer := range replays {
			isPrefix := replays[writer].reaches(&got[writer], limits[writer])
			if !assert.True(
				t,
				isPrefix,
				"seed %d: snapshot is not a prefix of writer %d", run.seed, writer,
			) {
				return
			}
		}

		position := rand.IntN(len(held))
		if !sameContents(t, held[position], run.seed) {
			return
		}
		if len(held) > 8 {
			held[position].snapshot.Close()
			held = append(held[:position], held[position+1:]...)
		}
	}
}

func sameContents(t *testing.T, held heldSnapshot, seed uint64) bool {
	t.Helper()
	want, snapshot := held.want, held.snapshot
	for key := range stressWriters * stressKeysPerWriter {
		wantValue, wantPresent := want.get(key)
		value, present := snapshot.Get(key)
		samePresence := assert.Equal(t, wantPresent, present, "seed %d, key %d", seed, key)
		sameValue := assert.Equal(t, wantValue, value, "seed %d, key %d", seed, key)
		if !samePresence || !sameValue {
			return false
		}
	}
	sameLen := assert.Equal(t, len(want), snapshot.Len(), "seed %d", seed)
	sameEntries := assert.Equal(t, want, collect(snapshot.All()), "seed %d", seed)
	return sameLen && sameEntries
}

func TestSnapshotsHoldPrefixOfEachWriter(t *testing.T) {
	deadline := time.Now().Add(stressTime())
	for time.Now().Before(deadline) && !t.Failed() {
		run := &stressRun{seed: rand.Uint64()}
		var writers, readers sync.WaitGroup
		for writer := range stressWriters {
			writers.Go(func() { run.write(writer) })
		}
		for range stressReaders {
			readers.Go(func() { run.read(t) })
		}
		writers.Wait()
		run.stopped.Store(true)
		readers.Wait()

		requireNothingHeld(t, &run.m)
		for writer := range stressWriters {
			operations := replay{seed: run.seed, writer: writer}
			operations.advance(stressWrites)
			for key, want := range operations.values {
				value, _ := run.m.Get(key*stressWriters + writer)
				require.Equal(t, want, value, "seed %d, key %d", run.seed, key)
			}
		}
	}
}

func TestSnapshotHasWhatAReadSaw(t *testing.T) {
	const keys = 64 * maxEntries
	deadline := time.Now().Add(stressTime() / 2)
	for time.Now().Before(deadline) && !t.Failed() {
		var m Map[int, int]
		var inserting atomic.Int64
		order := rand.Perm(keys)

		var workers sync.WaitGroup
		workers.Go(func() {
			for i, key := range order {
				inserting.Store(int64(i))
				m.Set(key, key)
			}
		})
		for range 3 {
			workers.Go(func() {
				for {
					i := int(inserting.Load())
					key := order[i]
					_, seen := m.Get(key)
					for !seen {
						runtime.Gosched()
						_, seen = m.Get(key)
					}
					snapshot := m.Snapshot()
					_, present := snapshot.Get(key)
					snapshot.Close()
					if !assert.True(t, present, "the snapshot misses key %d", key) {
						return
					}
					if i == keys-1 {
						return
					}
				}
			})
		}
		workers.Wait()
	}
}

func TestSplitNextToMerge(t *testing.T) {
	deadline := time.Now().Add(stressTime() / 2)
	for time.Now().Before(deadline) && !t.Failed() {
		m, _ := mapOfLeaves(maxEntries, 1, maxEntries)
		var unfinished atomic.Int32
		unfinished.Store(2)
		var writers sync.WaitGroup
		writers.Go(func() {
			m.Set(-1, -1)
			unfinished.Add(-1)
		})
		writers.Go(func() {
			// The empty leaf merges into the new leaf of the split, if it finds that one.
			m.Delete(maxEntries)
			unfinished.Add(-1)
		})

		for unfinished.Load() > 0 {
			snapshot := m.Snapshot()
			assert.GreaterOrEqual(t, snapshot.Len(), 2*maxEntries, "a snapshot misses entries")
			snapshot.Close()
		}
		writers.Wait()
	}
}

func TestCloseDuringReads(t *testing.T) {
	const keys = 4 * maxEntries
	var m Map[int, int]
	var stopped atomic.Bool
	var writers sync.WaitGroup
	for range 3 {
		writers.Go(func() {
			for !stopped.Load() {
				first := rand.IntN(keys)
				for key := first; key < first+maxEntries; key++ {
					m.Set(key, rand.Int())
				}
				for key := first; key < first+maxEntries; key++ {
					m.Delete(key)
				}
			}
		})
	}

	deadline := time.Now().Add(stressTime() / 2)
	for time.Now().Before(deadline) && !t.Failed() {
		closing, open := m.Snapshot(), m.Snapshot()
		wantClosing, wantOpen := collect(closing.All()), collect(open.All())
		var readers sync.WaitGroup
		for range 2 {
			readers.Go(func() {
				defer func() {
					if message := recover(); message != nil {
						assert.Equal(t, closedMessage, message)
					}
				}()
				for {
					key := rand.IntN(keys)
					wantValue, wantPresent := wantClosing.get(key)
					value, present := closing.Get(key)
					assert.Equal(t, wantPresent, present)
					assert.Equal(t, wantValue, value)
					assert.Equal(t, wantClosing, collect(closing.All()))
				}
			})
			readers.Go(func() {
				for range 10 {
					assert.Equal(t, wantOpen, collect(open.All()))
					assert.Equal(t, len(wantOpen), open.Len())
				}
			})
		}
		for range rand.IntN(50) {
			runtime.Gosched()
		}
		closing.Close()
		readers.Wait()
		open.Close()
	}
	stopped.Store(true)
	writers.Wait()
	requireNothingHeld(t, &m)
}

func TestUpdatesAreNotLost(t *testing.T) {
	const workers = 8
	const increments = 3000
	const counters = 2 * maxEntries
	var m Map[int, int]
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for i := range increments {
				m.Update(i%counters, func(old int, _ bool) (int, Action) {
					return old + 1, Store
				})
				// Keys in between split and merge the leaves of the counters.
				m.Set(counters+i%counters, 0)
				m.Delete(counters + i%counters)
			}
		})
	}
	wg.Wait()

	total := 0
	for _, value := range m.All() {
		total += value
	}
	assert.Equal(t, workers*increments, total)
	requireNothingHeld(t, &m)
}

func TestConcurrentFirstUse(t *testing.T) {
	rounds := 2000
	if testing.Short() {
		rounds = 200
	}
	for range rounds {
		var m Map[int, int]
		start := make(chan struct{})
		var wg sync.WaitGroup
		for key := range 3 {
			wg.Go(func() {
				<-start
				m.Set(key, key)
				value, present := m.Get(key)
				assert.True(t, present)
				assert.Equal(t, key, value)
			})
			wg.Go(func() {
				<-start
				value, present := m.Get(key)
				assert.True(t, value == key || !present)
			})
			wg.Go(func() {
				<-start
				snapshot := m.Snapshot()
				defer snapshot.Close()
				assert.LessOrEqual(t, snapshot.Len(), 3)
			})
		}
		close(start)
		wg.Wait()
		requireContents(t, ascending(3), &m, 0, 2)
	}
}

func TestReadsDuringSplitsAndMerges(t *testing.T) {
	const spacing = maxEntries
	const permanentPerWriter = 4
	// More goroutines than cores, so that the scheduler also pauses writers between two steps.
	workers := 2 * runtime.GOMAXPROCS(0)
	permanent := workers * permanentPerWriter
	var m Map[int, int]
	for i := range permanent {
		m.Set(i*spacing, i)
	}

	var stopped atomic.Bool
	var wg sync.WaitGroup
	for worker := range workers {
		wg.Go(func() {
			// Leaves of few permanent keys merge whenever the keys in between are gone.
			begin := worker * permanentPerWriter * spacing
			end := begin + permanentPerWriter*spacing
			for !stopped.Load() {
				for key := begin; key < end; key++ {
					if key%spacing != 0 {
						m.Set(key, key)
					}
				}
				for key := begin; key < end; key++ {
					if key%spacing != 0 {
						m.Delete(key)
					}
				}
			}
		})
		wg.Go(func() {
			for !stopped.Load() {
				first := rand.IntN(workers) * permanentPerWriter
				value, present := m.Get(first * spacing)
				if !assert.True(t, present) {
					return
				}
				if !assert.Equal(t, first, value) {
					return
				}

				found := 0
				for key := range m.Range(first*spacing, (first+permanentPerWriter)*spacing) {
					if key%spacing == 0 {
						found++
					}
				}
				if !assert.Equal(t, permanentPerWriter, found, "a loop missed keys") {
					return
				}
			}
		})
	}
	time.Sleep(stressTime())
	stopped.Store(true)
	wg.Wait()
	requireNothingHeld(t, &m)
}
