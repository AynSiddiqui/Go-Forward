# The Tee-Channel Pattern

## What Problem Does It Solve?

A channel can only be read once. If two goroutines both range over the same
channel, they **compete** for values — each value goes to whichever one receives
first. They do not share.

That is a problem when you need two separate parts of your code to each see
every value. Imagine a stream of user commands: you want to **execute** each
command and **audit-log** it at the same time. With a plain channel, you cannot
do both without reading it once and manually routing to two places — mixing
routing logic with business logic.

The tee-channel pattern solves this. It reads the source once and sends each
value to two output channels before moving on.

---

## The Core Function

```go
func tee(done <-chan any, in <-chan any) (<-chan any, <-chan any) {
    out1 := make(chan any)
    out2 := make(chan any)

    go func() {
        defer close(out1)
        defer close(out2)

        for val := range orDone(done, in) {
            var out1, out2 = out1, out2  // shadow so we can nil them below

            for i := 0; i < 2; i++ {
                select {
                case <-done:
                    return
                case out1 <- val:
                    out1 = nil  // sent; skip on next iteration
                case out2 <- val:
                    out2 = nil  // sent; skip on next iteration
                }
            }
        }
    }()

    return out1, out2
}
```

### How it works, step by step

1. Two output channels, `out1` and `out2`, are created and returned to the caller.
2. A goroutine reads from `in` (via `orDone`, so it also watches `done`).
3. For each value, it runs the inner loop **twice** — once per output channel.
4. The `select` sends to whichever channel is ready first. Once a channel
   receives the value, it is **shadowed to nil**. A send to a nil channel blocks
   forever, so the `select` will never pick it again — the other channel gets
   its turn on the next iteration.
5. After both iterations, both channels have the value, and the loop moves on.
6. `defer close(out1)` and `defer close(out2)` run on every exit, ending both
   callers' range loops cleanly.

### Why shadow out1 and out2?

If you wrote `out1 <- val` twice, the second send would block until the caller
reads again — but the caller might be waiting for `out2` first. You would have
a deadlock.

Shadowing and nilling lets the `select` skip a channel that has already been
served, so the two sends never block each other.

```
Iteration 1:  select picks whichever is ready first → nil it
Iteration 2:  select can only pick the remaining one → nil it
Both done. Move to the next value.
```

### Why use orDone for the read?

`orDone` makes the read from `in` cancellable. Without it, if `done` closes
while `in` is empty, the goroutine would sit on the read forever. See the
or-done-channel pattern for a full explanation.

---

## Before and After

### Before — manual routing, mixed concerns

```go
go func() {
    for val := range commands {
        executor <- val   // routing
        auditor  <- val   // routing
    }
}()
```

This only works if both `executor` and `auditor` are always ready to receive.
If either blocks, the whole thing stalls. There is also no cancellation.

### After — tee handles the routing

```go
execCh, auditCh := tee(done, commands)

go func() {
    for val := range orDone(done, execCh) {
        execute(val)
    }
}()

for val := range orDone(done, auditCh) {
    auditLog(val)
}
```

Each consumer is independent. Cancellation works. The routing is out of the
business logic.

---

## The Four Examples in the Code

| # | Function | What it shows |
|---|---|---|
| 1 | `exampleBasicSplit` | Both outputs receive every value in order |
| 2 | `exampleDoneFiresFirst` | Closing done stops both outputs cleanly |
| 3 | `exampleSlowConsumer` | A slow consumer holds back the fast one (tight coupling) |
| 4 | `exampleExecuteAndAudit` | Real-world: execute commands and audit-log them |

Run them with `go run tee_channel.go`.

---

### Example 1: Basic split

```go
done := make(chan any)
defer close(done)

out1, out2 := tee(done, take(done, repeat(done, 1, 2), 4))

for val1 := range out1 {
    fmt.Printf("out1: %v, out2: %v\n", val1, <-out2)
}
```

```
out1: 1, out2: 1
out1: 2, out2: 2
out1: 1, out2: 1
out1: 2, out2: 2
```

`tee` sends each value to both channels before moving on. Because of that,
`<-out2` always has a value ready by the time the caller asks for it. Reading
them together in lockstep is safe.

---

### Example 2: done fires early

```go
done := make(chan any)
out1, out2 := tee(done, take(done, repeat(done, "a", "b", "c"), 10))

go func() {
    time.Sleep(150 * time.Millisecond)
    close(done)
}()

for val1 := range out1 {
    fmt.Printf("out1: %v, out2: %v\n", val1, <-out2)
}
```

```
out1: a, out2: a
... (a few more)
both outputs closed after done fired
```

Closing `done` stops the `orDone` read inside `tee`. The goroutine returns,
`defer close(out1)` and `defer close(out2)` run, and both range loops end.
Neither consumer needs to know about `done` directly.

---

### Example 3: Slow consumer — the tight coupling trade-off

```go
start := time.Now()

out1, out2 := tee(done, take(done, repeat(done, 1, 2, 3, 4), 4))

go slowConsumer(done, out2, 100*time.Millisecond, "slow out2", start)

for val := range orDone(done, out1) {
    fmt.Printf("[fast out1] received: %v  (at %dµs)\n", val, time.Since(start).Microseconds())
}
```

```
[fast out1] received: 1  (at 35µs)
[fast out1] received: 2  (at 38µs)
[fast out1] received: 3  (at 42µs)
[slow out2] received: 1  (received at 44µs, printed at 100510µs)
[fast out1] received: 4  (at 100589µs)
[slow out2] received: 2  (received at 100580µs, printed at 200672µs)
[slow out2] received: 3  (received at 200719µs, printed at 301394µs)
[slow out2] received: 4  (received at 301457µs, printed at 402073µs)
```

#### Understanding the output

The timestamps are in **microseconds**. 100,000µs = 100ms.

out1 gets values 1, 2, 3 within ~42µs of each other — essentially instant.
Then it waits until ~100,589µs (≈100ms) to get value 4. That 100ms gap is
the tight coupling showing up.

#### Why is there a goroutine chain on the out2 side?

`slowConsumer` calls `orDone(done, out2)` internally. That spawns a goroutine.
So the full chain between `tee` and `slowConsumer` is:

```
tee → out2 channel → orDone goroutine → valStream channel → slowConsumer goroutine
```

There are two unbuffered channels and two goroutines on the out2 side. The
`orDone` goroutine is the middleman — it receives from `tee`'s `out2` and
forwards to `slowConsumer` via `valStream`.

#### Do goroutines hold values?

Yes — but not like a buffer. A goroutine has no storage slot. It holds a value
only because it is **paused mid-execution with the value sitting in a local
variable on its stack**.

Look at what orDone does:

```go
case v, ok := <-c:       // v is received here — lives in local variable v
    ...
    case valStream <- v: // blocked here — v is still in local variable v
```

When orDone receives from `out2` but cannot yet send to `valStream` (because
slowConsumer is sleeping), it is stuck on the `valStream <- v` line. The value
`v` is just a local variable on that goroutine's paused stack. It is not in any
channel buffer — it is in the goroutine's own memory.

This is why a blocked goroutine effectively acts like a one-slot holder:

| Where a value lives | What it means |
|---|---|
| Inside a channel buffer | Channel has capacity > 0, sender already moved on |
| In a goroutine's local variable | Goroutine received it, is blocked trying to forward it |
| Nowhere — just transferred | Both sender and receiver were ready, handoff was instant |

In this example every channel is unbuffered (capacity 0), so values only ever
live in the third case (instant handoff) or the second case (goroutine's local
variable while blocked). Never in a channel buffer.

#### Value by value — what actually happens and where each value lives

**Value 1 (t ≈ 0µs)**
```
tee sends 1 → out1 chan (instant handoff) → out1's orDone receives it
  value lives in: out1's orDone local variable v
  out1's orDone sends to valStream1 (instant handoff) → main loop receives it
  value lives in: main loop's local variable val → PRINTS "1 at 35µs" → gone

tee sends 1 → out2 chan (instant handoff) → out2's orDone receives it
  value lives in: out2's orDone local variable v
  out2's orDone sends to valStream2 (instant handoff) → slowConsumer receives it
  value lives in: slowConsumer's local variable val → starts sleeping 100ms

tee: both done → moves to value 2
```

**State after value 1:**
```
out1 chain:    all channels empty, main loop waiting
out2 chain:    all channels empty, value 1 lives in slowConsumer's local variable (sleeping)
```

---

**Value 2 (t ≈ 38µs)**
```
tee sends 2 → out1 chan (instant handoff) → out1's orDone receives it
  value lives in: out1's orDone local variable v
  out1's orDone sends to valStream1 (instant handoff) → main loop receives it → PRINTS "2 at 38µs"

tee sends 2 → out2 chan (instant handoff) → out2's orDone receives it
  value lives in: out2's orDone local variable v
  out2's orDone tries valStream2 → slowConsumer is SLEEPING → BLOCKS
  value is stuck in: out2's orDone local variable v on its paused stack

tee: out1 took 2, out2's orDone took 2 from out2 chan → tee moves to value 3
(tee does not know orDone is internally stuck — it only cares that out2 chan is empty)
```

**State after value 2:**
```
out1 chain:    all channels empty, main loop waiting
out2 chain:    out2 chan = empty
               out2's orDone = PAUSED, value 2 in its local variable v
               valStream2 = empty (send pending but receiver not ready)
               slowConsumer = sleeping, value 1 in its local variable val
```

---

**Value 3 (t ≈ 42µs)**
```
tee sends 3 → out1 chan (instant handoff) → out1's orDone receives it → PRINTS "3 at 42µs"

tee tries to send 3 → out2 chan → out2's orDone is PAUSED (cannot receive from out2 chan)
  out2 chan is now blocked — tee goroutine is stuck here
  value 3 is in transit: tee goroutine is trying to push it into out2 chan but nobody is taking it

out1 printed 3 before tee blocked because select picked out1 first (it was ready).
Then tee tried out2 and got stuck.
```

**State after value 3 (tee is blocked):**
```
out1 chain:    all channels empty, main loop waiting for value 4
out2 chain:    out2 chan = BLOCKED (tee trying to send 3, orDone cannot receive)
               out2's orDone = PAUSED, value 2 in its local variable v
               valStream2 = empty (blocked send pending)
               slowConsumer = sleeping, value 1 in its local variable val
tee goroutine: PAUSED, trying to push value 3 into out2 chan
```

---

**t ≈ 100ms — the chain clears**
```
slowConsumer wakes up
  value 1 is processed → PRINTS "1 at 100510µs" → local variable val is gone
  slowConsumer loops back to range → ready to receive from valStream2

valStream2 unblocks → out2's orDone sends value 2 to slowConsumer
  value 2 moves from: out2's orDone local variable v → slowConsumer's local variable val
  out2's orDone is now free → loops back → ready to receive from out2 chan
  slowConsumer starts sleeping 100ms with value 2

out2 chan unblocks → out2's orDone takes value 3 from tee
  value 3 moves from: tee's blocked send → out2's orDone local variable v
  tee goroutine unblocks → moves to value 4

out2's orDone tries valStream2 with value 3 → slowConsumer is SLEEPING → BLOCKS again
  value 3 is stuck in: out2's orDone local variable v on its paused stack

tee sends 4 → out1 chan (instant handoff) → out1's orDone → main loop → PRINTS "4 at 100589µs"
tee sends 4 → out2 chan (instant handoff) → out2's orDone cannot receive (paused on value 3)
  tee blocks again on out2 chan with value 4
```

**Value 4 is the proof of tight coupling.** out1 had to wait the full 100ms —
not because it was slow, but because tee could not advance until out2's entire
pipeline cleared. The value was not stuck in any channel buffer — it was stuck
in goroutine local variables on paused stacks.

---

#### Summary table — where each value sits at each moment

```
┌────────────────────┬──────────────┬─────────────────────┬────────────┬──────────────────────────────┐
│        Time        │  out2 chan   │ out2's orDone holds │ valStream2 │         slowConsumer         │
├────────────────────┼──────────────┼─────────────────────┼────────────┼──────────────────────────────┤
│ 0µs (after val 1)  │ empty        │ nothing             │ empty      │ sleeping, has val 1          │
├────────────────────┼──────────────┼─────────────────────┼────────────┼──────────────────────────────┤
│ 38µs (after val 2) │ empty        │ val 2 (blocked)     │ empty      │ sleeping, has val 1          │
├────────────────────┼──────────────┼─────────────────────┼────────────┼──────────────────────────────┤
│ 42µs (after val 3) │ FULL (val 3) │ val 2 (blocked)     │ empty      │ sleeping, has val 1          │
├────────────────────┼──────────────┼─────────────────────┼────────────┼──────────────────────────────┤
│ 100ms              │ empties      │ takes val 3         │ empties    │ wakes, prints 1, takes val 2 │
├────────────────────┼──────────────┼─────────────────────┼────────────┼──────────────────────────────┤
│ 100ms+             │ empty        │ val 3 (blocked)     │ empty      │ sleeping, has val 2          │
└────────────────────┴──────────────┴─────────────────────┴────────────┴──────────────────────────────┘
```

The `out2 chan` column shows when tee is blocked (FULL) vs free (empty).
The `out2's orDone holds` column shows the value sitting in the goroutine's
local variable on its paused stack — not in any channel buffer.
The `valStream2` column is always empty because handoffs through it are instant
— it only blocks when slowConsumer is not ready, which shows up in orDone being
blocked, not in valStream2 holding a value.

---

#### The receive vs print distinction

`slowConsumer` sleeps **after** receiving, not before. So receiving is instant;
printing is delayed. The timestamps show this clearly:

| Event | Time |
|---|---|
| slowConsumer receives value 1 | 44µs |
| slowConsumer prints value 1 | 100,510µs |
| slowConsumer receives value 2 | 100,580µs |
| slowConsumer prints value 2 | 200,672µs |
| slowConsumer receives value 3 | 200,719µs |
| slowConsumer prints value 3 | 301,394µs |
| slowConsumer receives value 4 | 301,457µs |
| slowConsumer prints value 4 | 402,073µs |

Each receive happens right after the previous print — because `slowConsumer`
only loops back to receive after it finishes sleeping and printing. That 100ms
gap between each receive is what paces the entire pipeline.

**This is the main trade-off of the tee pattern.** Both outputs are tightly
coupled in throughput. A slow consumer on one side holds back the other side.
The bottleneck is not a channel buffer — it is a goroutine paused mid-execution
with a value stuck in its local variable. If you need them to run at different
speeds, add a buffer or a goroutine in front of the slow consumer.

---

### Example 4: Execute and audit-log

```go
execCh, auditCh := tee(done, commands)

go func() {
    for val := range orDone(done, execCh) {
        c := val.(command)
        fmt.Printf("[executor] running %q for user %q\n", c.action, c.user)
    }
}()

for val := range orDone(done, auditCh) {
    c := val.(command)
    fmt.Printf("[auditor]  logging %q by user %q\n", c.action, c.user)
}
```

```
[auditor]  logging  "deploy" by user "alice"
[executor] running  "deploy" for user "alice"
[auditor]  logging  "restart" by user "bob"
...
```

The executor and auditor are completely independent. Neither knows about the
other. `tee` is the only place that knows there are two consumers.

---

## How This Differs From Similar Patterns

| Pattern | What it does |
|---|---|
| `tee-channel` | Splits **one source** into two outputs that each receive every value |
| `fan-out` | Splits **one source** into N outputs that **compete** for values (each value goes to one worker) |
| `or-done-channel` | Wraps one channel read so it can be cancelled by a `done` channel |
| `pipeline` | Chains stages where each stage transforms values; no duplication |

`tee` is not fan-out. Fan-out distributes work — each value goes to one worker.
`tee` duplicates — each value goes to **all** outputs.

---

## Real-World Use Cases

### 1. Execute and audit-log user commands

```go
execCh, auditCh := tee(done, commandStream)

go executor(execCh)   // carries out each command
go auditor(auditCh)   // writes each command to the audit log
```

**Why tee:** compliance requires a record of every command. The executor should
not be responsible for logging, and the auditor should not be responsible for
execution. `tee` keeps them separate.

---

### 2. Metrics and business logic from the same event stream

```go
metricsCh, businessCh := tee(done, eventStream)

go metricsCollector(metricsCh)  // counts events, measures latency
go businessProcessor(businessCh) // applies business rules
```

**Why tee:** the metrics pipeline and the business pipeline have different
concerns and different failure modes. Splitting them means a metrics bug cannot
affect business processing, and vice versa.

---

### 3. Live display and persistent storage

```go
displayCh, storageCh := tee(done, sensorReadings)

go liveDisplay(displayCh)  // updates a dashboard in real time
go storeToDatabase(storageCh) // writes readings to a time-series DB
```

**Why tee:** the display can afford to drop frames; the database cannot. You
can buffer `storageCh` to decouple their speeds while still feeding both from
the same source.

---

### 4. Testing: capture what a stage produces

```go
realCh, captureCh := tee(done, stageOutput)

go realConsumer(realCh)

// In a test, read captureCh to assert what the stage produced.
var captured []any
for val := range orDone(done, captureCh) {
    captured = append(captured, val)
}
```

**Why tee:** you can observe what a pipeline stage produces without interrupting
the real consumer. No mocking, no test-only code paths.

---

## Common Mistakes

### 1. Expecting independent speeds

Both outputs are coupled. `tee` does not move on until both have accepted the
current value. If you need one consumer to be faster, buffer its channel:

```go
out1, out2 := tee(done, in)
buffered := make(chan any, 100)
go func() {
    defer close(buffered)
    for v := range orDone(done, out2) {
        buffered <- v
    }
}()
go slowConsumer(done, buffered)
```

Now `tee` can hand values to `out2` quickly (up to the buffer size), and the
slow consumer drains the buffer at its own pace.

### 2. Reading both outputs in the same goroutine without care

```go
for val1 := range out1 {
    val2 := <-out2  // safe: tee already sent to out2 before out1
    use(val1, val2)
}
```

This works because `tee` guarantees both channels have the value before the
loop moves on. But if you read `out1` and `out2` in separate goroutines without
synchronisation, the order of processing may differ even though the values are
the same.

### 3. Forgetting that tee needs orDone internally

`tee` uses `orDone` to read from `in`. If you write your own version without
it, closing `done` while `in` is empty will leave the goroutine stuck on the
read forever.

### 4. Using tee when you want fan-out

If you want to distribute work across N workers (each item processed once),
use fan-out. `tee` is for when you need every item processed by every consumer.
Using `tee` for fan-out means every worker does the same work — wasted effort.

---

## Summary

| Piece | What it does |
|---|---|
| `tee(done, in)` | Returns two channels that each receive every value from `in` |
| Shadowed `out1`, `out2` | Lets us nil a channel after sending, so the select skips it |
| Two-iteration inner loop | Ensures both channels receive the value before moving on |
| `out = nil` after send | Blocks that case in the select; the other channel gets its turn |
| `defer close(out1/out2)` | Ends both callers' range loops on every exit path |

### Rules to remember

1. Use `tee` when **every consumer needs every value**. For distributing work,
   use fan-out instead.
2. Both outputs are **tightly coupled in throughput**. A slow consumer holds
   back the other. The bottleneck is not a channel buffer — it is a goroutine
   paused mid-execution with a value stuck in its local variable. Each orDone
   goroutine can hold at most one value in flight this way. Once it is full,
   tee blocks. Buffer the slow channel if you need independence.
3. `tee` depends on `orDone` internally. The read from `in` is cancellable;
   the sends to `out1` and `out2` are also guarded by `done`.
4. Reading both outputs in the same goroutine is safe because `tee` guarantees
   both have the value before moving on.
5. `tee` closes both output channels when it stops. You do not need to close
   them yourself.
6. Like `orDone`, each call to `tee` starts a goroutine. Do not call it in a
   hot loop.
