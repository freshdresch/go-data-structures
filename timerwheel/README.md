# timerwheel

`timerwheel` tracks many timers for programs that set, move, and stop them often. It has two parts:

- **`Wheel`** belongs to one goroutine, such as a packet loop. It has no lock, no goroutine, and no clock. You pass in the time and get back the timers that are due.
- **`Dispatcher`** runs one goroutine that owns a wheel, and tells any number of subscribers, each on its own goroutine, that their alarms fired.

```sh
go get github.com/freshdresch/go-data-structures/timerwheel
```

The package needs Go 1.25.5 or later.

## Examples

### A loop that owns its timers

```go
package main

import (
	"fmt"
	"time"

	"github.com/freshdresch/go-data-structures/timerwheel"
)

func main() {
	now := time.Now()
	wheel := timerwheel.New[string](now, time.Millisecond)

	var retransmit, idle timerwheel.Timer[string]
	retransmit.Value = "retransmit"
	idle.Value = "idle"
	wheel.Set(&retransmit, now.Add(20*time.Millisecond))
	wheel.Set(&idle, now.Add(30*time.Second))

	// A real loop handles other work here and reads the clock again.
	now = now.Add(25 * time.Millisecond)
	wheel.Advance(now)
	for timer := range wheel.Due() {
		fmt.Println(timer.Value)
	}
	fmt.Println(wheel.Stop(&idle), wheel.Stop(&retransmit))
}
```

Output:

```text
retransmit
true false
```

### Many goroutines that share one wheel

```go
package main

import (
	"context"
	"fmt"
	"time"

	"github.com/freshdresch/go-data-structures/timerwheel"
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	dispatcher := timerwheel.NewDispatcher[string](100 * time.Microsecond)
	stopped := make(chan error, 1)
	go func() { stopped <- dispatcher.Run(ctx) }()

	// Each subscriber usually has a goroutine of its own.
	alarms := dispatcher.Subscribe()
	retransmit := alarms.NewAlarm("retransmit")
	idle := alarms.NewAlarm("idle")
	retransmit.Set(time.Now().Add(5 * time.Millisecond))
	idle.Set(time.Now().Add(30 * time.Second))

	// A real loop also selects on ctx.Done and its other work.
	<-alarms.Ready()
	for name := range alarms.Take() {
		fmt.Println(name)
	}
	fmt.Println(idle.Stop(), retransmit.Stop())

	cancel()
	fmt.Println(<-stopped)
}
```

Output:

```text
retransmit
true false
context canceled
```

## When to use it

The figures are from the [measurements](#measurements).

- **Use `Wheel`** in a loop that already runs on every packet or event and reads the clock once per pass. Checking for due timers took 11 to 68 ns, and moving a deadline later took 17 to 65 ns, with up to 1 million timers pending. Neither figure includes the clock reading.
- **Use `Dispatcher`** when tens of thousands of timers fire per second and a delay of about 0.1 ms is acceptable. At 50,000 timers per second and a tick of 100 µs, it used 2.0 µs of CPU time for each timer, and `time.AfterFunc` used 5.2 µs. Half of the timers arrived within 76 µs of their deadline and 99% within 0.15 ms, against 7 µs and 0.04 ms.
- **Use `time.Timer`** for everything else. It has exact deadlines, and it is as fast or faster when you read the clock for every call, when few timers fire, or when timers must arrive within about 20 µs.

Both parts also promise that a stopped timer is never returned, even if it had already fired together with the one you are handling. With `time.AfterFunc`, the function can already be running when you call `Stop`. A goroutine that receives from the channel of a `time.NewTimer` already has this promise, for one timer for each channel.

## Choosing the tick

Deadlines round up to a tick, so a shorter tick means less delay. It does not always mean more CPU time. At 50,000 timers per second and above, a tick of 100 µs cost less than one of 20 µs, because goroutines wake less often, but a tick of 1 ms cost more than one of 100 µs, and the reason is not known. At 5,000 timers per second, 1 ms cost the least. Start near 100 µs, or lower if you need less delay, and measure your own load.

A program that needs both short and long ticks can run two dispatchers.

## What to know

### Both parts

- A timer never fires early. In a wheel, it is due less than one tick after its deadline, unless the wheel had already reached the deadline when you set it, and you get it at your next call to `Advance`. An alarm takes as long, plus the time to wake the goroutines, and can be up to two ticks late if you set it just before its tick. Very many timers with deadlines close together can cause longer delays, as described below.
- Compute times as `time.Now().Add(d)`. `UTC`, `Local`, `In`, `AddDate`, `Round`, `Truncate`, and parsing give a time without a monotonic reading. With such a time, timers fire early or late when the wall clock is changed.
- Timers and alarms fire once. To repeat one, set it again when it fires.
- A loop body can set and stop any timer, including one that is due but was not returned yet. If you leave the loop early, the next loop returns the rest.

### `Wheel`

- Allocate each `Timer` yourself, for example as a field of your connection struct. While it is pending, do not copy it, overwrite it, or move it. Stop the timer before you reset the struct that holds it, or the wheel loses other timers silently. `go vet` reports copies, but not resets.
- To sleep instead of polling, sleep until `Next`. Then call `Advance`, loop over `Due`, and call `Next` again, because it can return a time before the first timer is due. `Next` returns false if no timer is pending.
- One call to `Advance` can take long when very many timers have deadlines close together, because they move through the wheel as a group. With a tick of 100 µs and 1 million timers that were set in random order and due within 1 s of each other, 5 minutes away, one call took 78 ms.

### `Dispatcher`

- Use a subscriber and its alarms from one goroutine at a time.
- After a value from `Ready`, always loop over `Take`. A subscriber that polls can call `Take` on every pass and ignore `Ready`.
- Alarms fire only while `Run` runs. A subscriber must also watch the context that you gave to `Run`, because `Ready` stays silent for alarms after `Run` returns.
- A subscriber that is slow to call `Take` delays only its own alarms. Nothing is dropped.
- Very many alarms with deadlines close together, from one subscriber or from many, can delay every other alarm, because the dispatcher moves such a crowd in one call to `Advance`. With 1 million of them, another alarm was up to 0.11 to 0.16 s late in four runs. Spread that many alarms over several dispatchers.
- When you no longer need a subscriber, stop its alarms and loop over `Take` once. While the dispatcher sleeps, it can hold up to about 1,000 stopped alarms and their values in memory, until it wakes for another alarm.

## How it works

The wheel has 4 levels of 256 slots. A slot at the lowest level covers one tick, and a slot at each higher level covers 256 times as much. A timer goes into the lowest level that reaches its deadline and moves down as the deadline gets closer. Bitmaps mark the slots in use, so the wheel skips empty time. Moving a deadline later usually changes one field, and the timer moves when its old slot comes up.

The dispatcher follows the style of io_uring. Subscribers put requests in one shared queue, and each subscriber has a queue of fired alarms. The queues need no lock. The dispatcher's goroutine publishes when it will wake by itself, so moving a deadline later or stopping an alarm does not wake it, unless about 1,000 such requests are waiting. Nothing waits to build a batch.

## Measurements

- Machine: an Apple M3 Pro with 5 performance cores and 6 efficiency cores, and Go 1.27.5. Linux is not measured.
- Each figure is the median of 7 rounds. Other programs ran during some of them, so treat differences under about 20% as ties.

### One goroutine

| Load | Pending timers | `time.Timer` with `Reset` | `Wheel`, one clock reading for many calls | `Wheel`, a clock reading for each call |
|---|---|---|---|---|
| Set and stop | 100 | 29 ns | 17 ns | 48 ns |
| | 1 million | 29 ns | 18 ns | 48 ns |
| Move a deadline later | 100 | 27 ns | 17 ns | 49 ns |
| | 10,000 | 29 ns | 18 ns | 49 ns |
| | 1 million | 117 ns | 65 ns | 141 ns |

Setting and stopping a new timer from `time.AfterFunc` each time took 82 to 98 ns and one allocation. The wheel allocates nothing. Moving a deadline later puts off some work until the timer's old slot comes up, and that work is not included. The column for one clock reading includes the benchmark's own step of the time, which is several nanoseconds of each move. The checks for due timers do not include a clock reading. Firing was not compared with `time.Timer` on one goroutine, because the wheel's rows run in simulated time.

| Load on a `Wheel` | 100 pending | 10,000 pending | 1 million pending |
|---|---|---|---|
| Check for due timers again within the same tick | 12 ns | 11 ns | 12 ns |
| Check for due timers in a new tick, when none is due, on average | 41 ns | 39 ns | 68 ns |
| Fire a timer and set it again, 100 µs tick | 206 ns | 113 ns | 170 ns |
| Fire a timer and set it again, 1 ms tick | 192 ns | 91 ns | 87 ns |

### Firing to subscribers

Each cell gives the CPU time of the whole process for each timer, then the median delay from the deadline until the subscriber has it, and then the delay that 99% of the timers stay within. The timers were set before the measurement began, so the cost of setting them is not included. With `time.AfterFunc`, the function adds the timer to a list under a mutex and wakes the subscriber through a channel.

| Timers per second, subscribers | `time.AfterFunc` | 20 µs tick | 100 µs tick | 1 ms tick |
|---|---|---|---|---|
| 5,000, 8 | 28 µs, 54 µs, 0.25 ms | 31 µs, 68 µs, 0.25 ms | 28 µs, 118 µs, 0.32 ms | 10 µs, 723 µs, 1.2 ms |
| 50,000, 8 | 5.2 µs, 7 µs, 0.04 ms | 3.7 µs, 20 µs, 0.05 ms | 2.0 µs, 76 µs, 0.15 ms | 2.6 µs, 748 µs, 1.3 ms |
| 50,000, 1,000 | 5.4 µs, 7 µs, 0.04 ms | 4.0 µs, 20 µs, 0.06 ms | 2.3 µs, 76 µs, 0.15 ms | 7.6 µs, 768 µs, 1.3 ms |
| 250,000, 8 | 3.5 µs, 5 µs, 0.07 ms | 1.4 µs, 18 µs, 0.15 ms | 0.7 µs, 79 µs, 0.67 ms | 1.8 µs, 860 µs, 12 ms |

The CPU time at 5,000 timers per second varied by a factor of three between rounds, so only the 1 ms tick differs clearly there.

### Moving deadlines from 8 goroutines

Every call moves the deadline to another tick, by turns later and earlier. A move within the same tick does nothing. The clock of this computer counts in steps of about 42 ns.

| Pause between calls | Measured | `Reset` on a timer from `time.AfterFunc` | `Alarm.Set`, including `time.Now` |
|---|---|---|---|
| None | CPU time for each call, without the cost of measuring | 62 ns | 221 ns |
| | 99% of calls take at most | 0.38 µs | 2.4 µs |
| 20 µs | 99% of calls take at most | 0.29 µs | 0.25 µs |

Without a pause, the goroutines compete for the dispatcher's one queue, and its own goroutine never sleeps. The dispatcher's figures then varied from about 60 to 400 ns and from 0.2 to 3.1 µs between rounds.

While 4 other goroutines set alarms without a pause, an alarm was 0.13 ms late (0.09 to 0.60 ms between rounds). With no other work, it was 2.1 ms late (0.43 to 2.17 ms), because macOS wakes a program late after a long sleep.

## Run the benchmarks and tests

The [benchmarks](../benchmark/timerwheel) are in the benchmark module, which is a separate Go module, so run them from inside `benchmark/`. From the repository root:

```sh
(cd benchmark && go test -run '^$' -bench 'StartStop|Move$|Fire$|Poll|Crowded' -cpu 1 -benchtime 50ms -count 7 ./timerwheel)
(cd benchmark && go test -run '^$' -bench 'Firing|MoveFromOthers|FireWhileOthersSet' -benchtime 1x -count 7 ./timerwheel)
```

Run the tests from the repository root:

```sh
go test ./timerwheel
go test -race ./timerwheel
go test -run '^$' -fuzz FuzzWheelMatchesModel -fuzztime 30s ./timerwheel
```

Use Go 1.27 or later for `-race`. Older versions can crash in these tests because of a [bug in `testing/synctest`](https://github.com/golang/go/issues/76691) that Go 1.27 fixes.
