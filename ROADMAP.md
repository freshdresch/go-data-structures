# Roadmap

Work intended for later. Nothing here is designed or scheduled.

## Medium term

None.

## Long term

None.

## Possible

These ideas are left from a search of Intel's Threading Building Blocks (TBB), Google's Abseil, and Meta's Folly for structures that Go lacks. For each one, search for Go libraries again, and measure a prototype before a design. Compare it with the best version that a programmer would write by hand in a few dozen lines, and not only with a mutex or a channel. A concurrent array that grows without moving its elements failed that comparison.

### Broadcast ring

A ring buffer in which every reader gets every value, such as for market data, events, or logs. The queues in `ring` give each value to only one consumer. This idea comes first, because it can build on `ring`: the layout of the cache lines, the batches, and the benchmark harness.

- **Main decision:** what happens when a reader is slow. Either the writer waits for the slowest reader, as in the LMAX Disruptor, or it overwrites old values and the reader learns how many it missed.
- **Second decision:** one writer or several. One writer is much simpler.
- **Difficulty in Go:** if the writer can overwrite a slot while a reader copies it, that is a data race, even if the reader checks a sequence number afterward. Values then need atomic words, pointers, or a lock for each slot.
- **Existing Go libraries to read and measure first:** [`golang-cz/ringbuf`](https://github.com/golang-cz/ringbuf) (one writer, readers can lose values), [`pintomau/go-spmc-ring`](https://pkg.go.dev/github.com/pintomau/go-spmc-ring) (one writer, modeled on the Disruptor), and [`juno/broadcast`](https://pkg.go.dev/github.com/NethermindEth/juno/broadcast) (overwrites old values, and senders share a mutex). If one of them does the job well, there is no need for a package.

### Concurrent slot map

A version of `slotmap` that many goroutines can change without one lock around it, for tables of connections or sessions that every core uses. The model is Folly's [`IndexedMemPool`](https://github.com/facebook/folly/blob/main/folly/IndexedMemPool.h), which gives out 4-byte indexes and never returns memory while the pool lives.

- **What carries over from `slotmap`:** pages of 64 slots that never move, and generations that make old keys find nothing.
- **What must change:** the single free list. Folly has several short lists that threads use according to their core, and moves entries to a global list in bulk. Go has no public way to ask for the current core, so the lists need another rule, such as a `sync.Pool` or a random choice.
- **Main difficulty:** a reader can copy a value while another goroutine deletes it and reuses the slot. Folly leaves that check to the caller. In Go it is a data race, so the design needs a lock for each slot or page, or values behind atomic pointers.
- **Compare with:** `slotmap` behind a `sync.RWMutex`, several `slotmap` maps with a lock each, `sync.Map`, and `xsync.Map`.

### Relaxed concurrent priority queue

A priority queue for many goroutines in which a pop returns one of the highest priorities, and not always the highest. That gives up strict order for less contention, such as for schedulers and parallel searches. The model is Folly's [`RelaxedConcurrentPriorityQueue`](https://github.com/facebook/folly/blob/main/folly/concurrency/container/RelaxedConcurrentPriorityQueue.h), which builds on the paper "Mounds: Array-Based Concurrent Priority Queues" (Liu and Spear, 2012).

- **Folly's method:** a heap in which each node is a sorted list. A pop takes a batch from the root, 16 entries by default, into a shared buffer that the next pops empty with one atomic addition each. A batch of 0 gives strict order.
- **A simpler method to try first:** several heaps with a lock each. A push goes to a random heap, and a pop takes the better one of two random heaps (a "MultiQueue").
- **Main decision:** which promise about the order the package can state and test, such as how far a result can be from the highest priority.
- **Compare with:** `container/heap` behind a mutex.
- **Unknown:** whether a Go library already does this. The search did not cover it.

## Ruled out

- **A concurrent array that grows without moving its elements.** With 1 million values of 32 bytes, a prototype read 559 million values and appended 14.4 million per second from 11 goroutines. About 25 lines by hand reached 516 and 15.0 million: append under a lock, publish the array through an atomic pointer when it grows, and publish the length after each append. Only the slowest append was shorter, at 1.0 against 2.6 ms. A program that needs addresses that stay valid can store pointers.
