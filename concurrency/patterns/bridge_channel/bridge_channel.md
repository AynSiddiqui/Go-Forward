# The Bridge-Channel Pattern

## What Problem Does It Solve?

Sometimes values do not arrive on a single channel. They arrive on a
**sequence of channels** — a `<-chan <-chan any`. Each inner channel is owned
by a different goroutine or pipeline stage, and they arrive one after another
on an outer channel.

A concrete example: a pipeline stage that restarts. Every time it restarts in
a new goroutine, it creates a new channel (because the goroutine that owns the
channel is new). Over time you end up with a sequence of channels, not one
continuous channel.

The naive approach is nested loops:

```go
for innerCh := range chanStream {
    for val := range innerCh {
        process(val)
    }
}
```

This works, but it forces the consumer to know about the outer structure. It
also has no cancellation. The moment you add `done` checks, error handling, and
`orDone` wrappers, the code becomes hard to read.

The bridge-channel pattern solves this. It reads each inner channel to
completion in order and forwards every value onto a single flat output channel.
The consumer sees one unbroken stream and never has to deal with the outer
channel at all.

---

## The Core Function

```go
func bridge(done <-chan any, chanStream <-chan (<-chan any)) <-chan any {
    valStream := make(chan any)

    go func() {
        defer close(valStream)

        for {
            var stream <-chan any

            // Pull the next inner channel off chanStream.
            select {
            case maybeStream, ok := <-chanStream:
                if !ok {
                    return // chanStream exhausted
                }
                stream = maybeStream
            case <-done:
                return
            }

            // Drain the inner channel completely before moving to the next.
            for val := range orDone(done, stream) {
                select {
                case valStream <- val:
                case <-done:
                    return
                }
            }
        }
    }()

    return valStream
}
```

### How it works, step by step

1. One output channel, `valStream`, is created and returned to the caller.
   This is the single flat stream the caller ranges over.
2. A goroutine runs two nested loops.
3. The **outer loop** pulls inner channels off `chanStream` one at a time using
   a `select`. If `chanStream` is closed (`ok == false`), all inner channels
   have been sent — return. If `done` fires, stop immediately.
4. The **inner loop** drains the current inner channel completely using
   `orDone(done, stream)`. Every value is forwarded to `valStream` via another
   `select` that also watches `done`.
5. When the inner channel closes, the inner loop ends and the outer loop pulls
   the next inner channel.
6. `defer close(valStream)` runs on every exit, ending the caller's range loop
   cleanly.

### Why two nested loops?

The outer loop handles the sequence — which inner channel to read next.
The inner loop handles the values — draining one inner channel completely.
Separating them keeps each loop focused on one job.

### Why orDone for the inner drain?

`orDone(done, stream)` makes the inner drain cancellable. Without it, if
`done` fires while the inner channel is still open, the inner loop would sit
waiting for the next value forever. `orDone` gives it a way out.

### Why a select on the send to valStream?

`valStream <- val` blocks until the caller is ready to receive. If `done`
fires while waiting, the goroutine would be stuck on that send. The `select`
gives it a second exit.

---

## Before and After

### Before — nested loops, mixed concerns

```go
for innerCh := range chanStream {
    for val := range innerCh {
        process(val)
    }
}
```

No cancellation. The consumer has to know about the outer structure. Adding
`done` checks makes it significantly more complex.

### After — bridge handles the structure

```go
for val := range bridge(done, chanStream) {
    process(val)
}
```

The consumer sees one flat stream. Cancellation works at every level. The
outer structure is completely hidden.

---

## The Four Examples in the Code

| # | Function | What it shows |
|---|---|---|
| 1 | `exampleBasicBridge` | 10 channels, each with one value, flattened to `0..9` |
| 2 | `exampleDoneFiresFirst` | Closing done stops bridge cleanly mid-stream |
| 3 | `exampleVariableLength` | Inner channels with different numbers of values, each drained fully |
| 4 | `exampleRestartingStages` | Real-world: restarting pipeline stages, each producing a new channel |

Run them with `go run bridge_channel.go`.

---

### Example 1: Basic bridge

```go
for val := range bridge(done, genChannels(done, 10)) {
    fmt.Printf("%v ", val)
}
```

```
0  1  2  3  4  5  6  7  8  9
```

`genChannels` produces 10 inner channels, each carrying one integer. `bridge`
reads them in order and forwards every value. The caller sees a flat stream of
integers with no knowledge of the outer channel.

This is the exact example from the book. The key point: the caller's loop is
a plain `for range`. It does not know or care that the values came from 10
separate channels.

---

### Example 2: done fires early

```go
// chanStream produces inner channels indefinitely, 30ms apart.
go func() {
    for i := 0; ; i++ {
        stream := make(chan any, 1)
        stream <- i
        close(stream)
        select {
        case chanStream <- stream:
            time.Sleep(30 * time.Millisecond)
        case <-done:
            return
        }
    }
}()

go func() {
    time.Sleep(150 * time.Millisecond)
    close(done)
}()

for val := range bridge(done, chanStream) {
    fmt.Printf("received: %v\n", val)
}
```

```
received: 0
received: 1
received: 2
received: 3
received: 4
closing done
bridge stopped cleanly after done fired
```

Closing `done` stops bridge at any point — between inner channels (outer
select) or mid-drain (inner orDone loop). Neither loop leaks. The caller's
range loop ends because `valStream` is closed by `defer close(valStream)`.

---

### Example 3: Variable-length inner channels

```go
chanStream <- streamOf("a")
chanStream <- streamOf("b", "c")
chanStream <- streamOf("d", "e", "f")
chanStream <- streamOf("g")
close(chanStream)

for val := range bridge(done, chanStream) {
    fmt.Printf("%v ", val)
}
```

```
a  b  c  d  e  f  g
```

Inner channels do not have to carry the same number of values. `bridge` drains
each one completely before moving to the next. The caller sees one ordered
stream regardless of how the values were distributed across inner channels.

This shows the key property: **bridge preserves order within and across inner
channels**. Values from the first inner channel always come before values from
the second, and so on.

---

### Example 4: Restarting pipeline stages

```go
// Supervisor sends a new channel each time a stage restarts.
go func() {
    defer close(chanStream)
    for _, s := range stages {
        ch := stageResult(s.label, s.count, 20*time.Millisecond)
        chanStream <- ch  // send the new channel into the stream
    }
}()

// Consumer sees one flat stream, does not know about restarts.
for val := range bridge(done, chanStream) {
    fmt.Printf("received: %v\n", val)
}
```

```
received: batch-A-1
received: batch-A-2
received: batch-A-3
received: batch-B-1
received: batch-B-2
received: batch-C-1
received: batch-C-2
received: batch-C-3
received: batch-C-4
```

Each batch is a separate goroutine with its own channel. The supervisor sends
each new channel into `chanStream` as the stage restarts. The consumer sees
one unbroken stream of values across all three batches.

**This is the primary real-world use case for bridge.** When a pipeline stage
is intermittent — it runs, finishes, and is restarted — each run produces a
new channel. Bridge hides that complexity from the consumer entirely.

---

## How the Two Loops Work Together

```
chanStream:  [ch1] → [ch2] → [ch3] → closed
                │        │        │
                ▼        ▼        ▼
outer loop:  pulls ch1  pulls ch2  pulls ch3  → chanStream closed → return
inner loop:  drains ch1 drains ch2 drains ch3
                │        │        │
                ▼        ▼        ▼
valStream:   v1 v2 v3   v4 v5    v6 v7 v8 v9  → closed
```

The outer loop controls **which** inner channel is being drained.
The inner loop controls **draining** that channel completely.
`valStream` is the single output the caller sees.

When `done` fires:
- If between inner channels: the outer `select` catches it.
- If mid-drain: `orDone` inside the inner loop catches it, the inner loop
  ends, and the outer loop's next `select` also catches `done` and returns.

---

## How This Differs From Similar Patterns

| Pattern | What it does |
|---|---|
| `bridge-channel` | Flattens a **sequence** of channels into one stream, in order |
| `fan-in` | Merges multiple channels **concurrently** — order is not preserved |
| `or-channel` | Combines multiple `done` signals into one |
| `or-done-channel` | Makes a single channel read cancellable |
| `pipeline` | Chains stages that transform values; no channel-of-channels |

**Bridge vs fan-in:** fan-in reads from all input channels concurrently —
whichever has a value first wins. Bridge reads from one inner channel at a
time, in order. Use bridge when order matters and channels arrive sequentially.
Use fan-in when you want maximum throughput and order does not matter.

**Bridge vs nested loops:** nested loops work but force the consumer to know
about the outer structure and add cancellation boilerplate at every level.
Bridge encapsulates both concerns in one place.

---

## Real-World Use Cases

### 1. Healing unhealthy goroutines

The supervisor needs to know when a stage run is finished so it can restart it.
The naive approach is `<-ch` — wait for the data channel to close. But this
does not work here because **bridge is already draining `ch`**. Both the
supervisor and bridge would be reading from the same channel, racing each other
for values.

The fix is a **separate signal channel**. The stage goroutine owns two channels:
- `dataCh` — carries values, handed to bridge for draining
- `signalCh` — carries nothing, just closed when the stage is done

The supervisor waits on `signalCh`. Bridge drains `dataCh`. They never touch
the same channel.

```go
// startStage returns a data channel for bridge and a signal channel for the
// supervisor. The signal channel is closed when the stage finishes.
func startStage(done <-chan any) (data <-chan any, signal <-chan any) {
    dataCh   := make(chan any)
    signalCh := make(chan any)
    go func() {
        defer close(signalCh) // fires when goroutine returns — unblocks supervisor
        defer close(dataCh)   // fires when goroutine returns — tells bridge no more values
        // do work, send results on dataCh
    }()
    return dataCh, signalCh
}

func supervisor(done <-chan any) <-chan (<-chan any) {
    chanStream := make(chan (<-chan any))
    go func() {
        defer close(chanStream)
        for {
            dataCh, signalCh := startStage(done) // new goroutine, two new channels

            select {
            case chanStream <- dataCh: // hand data channel to bridge
            case <-done:
                return
            }

            <-signalCh // wait for THIS channel to close — supervisor only, not bridge
        }
    }()
    return chanStream
}

for val := range bridge(done, supervisor(done)) {
    process(val)
}
```

**Why two channels:**

```
dataCh   → bridge drains it → consumer receives values
signalCh → supervisor waits on it → knows when to restart
```

Both close when the stage goroutine returns (`defer close`). They close at the
same time, but each is read by a different goroutine. No race.

**Why bridge:** the consumer does not need to know the stage restarts. It just
processes values. The supervisor handles the lifecycle; bridge handles the
channel-of-channels.

---

### 2. Paginated API responses

```go
// Each page of results arrives on its own channel.
func fetchPages(done <-chan any, query string) <-chan (<-chan any) {
    chanStream := make(chan (<-chan any))
    go func() {
        defer close(chanStream)
        for page := 1; ; page++ {
            ch := fetchPage(done, query, page)
            chanStream <- ch
            if isLastPage(page) {
                return
            }
        }
    }()
    return chanStream
}

for result := range bridge(done, fetchPages(done, "go concurrency")) {
    fmt.Println(result)
}
```

**Why bridge:** each page is fetched independently and arrives on its own
channel. Bridge presents all pages as one flat stream. The consumer iterates
results without caring about pagination.

---

### 3. Log rotation — reading across rolled-over files

```go
// Each log file is opened as a channel of lines. When a file is rotated,
// a new channel is created for the new file.
func logLines(done <-chan any, files <-chan string) <-chan (<-chan any) {
    chanStream := make(chan (<-chan any))
    go func() {
        defer close(chanStream)
        for path := range orDone(done, files) {
            chanStream <- readLines(done, path)
        }
    }()
    return chanStream
}

for line := range bridge(done, logLines(done, filePaths)) {
    parseLine(line)
}
```

**Why bridge:** log rotation creates a new file (and a new channel) without
interrupting the stream of log lines. Bridge makes the rotation invisible to
the parser.

---

### 4. Batched work with per-batch channels

```go
// Each batch of jobs is processed by a separate worker goroutine that owns
// its own result channel. Results from all batches are consumed in order.
func processBatches(done <-chan any, batches <-chan []Job) <-chan (<-chan any) {
    chanStream := make(chan (<-chan any))
    go func() {
        defer close(chanStream)
        for batch := range orDone(done, batches) {
            chanStream <- processBatch(done, batch)
        }
    }()
    return chanStream
}

for result := range bridge(done, processBatches(done, batchStream)) {
    collect(result)
}
```

**Why bridge:** each batch produces its own result channel. Bridge flattens
them so the collector sees one ordered stream of results.

---

## Common Mistakes

### 1. Confusing bridge with fan-in

Fan-in reads from all channels concurrently. Bridge reads from one at a time,
in order. If you use bridge when you want concurrent merging, you will get
sequential throughput. If you use fan-in when you need ordered output, you
will get interleaved values.

### 2. Sending a nil inner channel into chanStream

If `chanStream` sends a `nil` channel, `orDone(done, nil)` will block forever
on the receive (a receive from a nil channel blocks forever). Always ensure
inner channels are non-nil before sending them into `chanStream`.

```go
// Wrong
chanStream <- nil  // bridge will hang on this forever

// Right — only send real channels
if ch != nil {
    chanStream <- ch
}
```

### 3. Not closing chanStream

Bridge's outer loop ends when `chanStream` is closed (`ok == false`). If you
never close it, bridge waits forever for the next inner channel even after all
work is done. Always `defer close(chanStream)` in the goroutine that writes to
it.

### 4. Expecting bridge to parallelise the inner channels

Bridge drains each inner channel **sequentially**. It does not start reading
the next inner channel until the current one is fully drained. If you need
parallel processing, use fan-in instead, or add a worker pool between bridge
and the consumer.

---

## Summary

| Piece | What it does |
|---|---|
| `bridge(done, chanStream)` | Returns one flat channel with all values from all inner channels, in order |
| Outer loop + select | Pulls inner channels off `chanStream` one at a time; stops on `done` or closed `chanStream` |
| Inner loop + orDone | Drains each inner channel completely; cancellable via `done` |
| Send select in inner loop | Prevents the forward to `valStream` from blocking forever if `done` fires |
| `defer close(valStream)` | Ends the caller's range loop on every exit path |

### Rules to remember

1. Use `bridge` when values arrive on a **sequence of channels** and the
   consumer should see one flat stream.
2. Bridge preserves **order**: values from inner channel N always come before
   values from inner channel N+1.
3. Bridge is **sequential**: it drains one inner channel completely before
   starting the next. For concurrent merging, use fan-in.
4. Always **close `chanStream`** when done sending inner channels, or bridge
   will wait forever.
5. Never send a **nil channel** into `chanStream` — a receive from nil blocks
   forever.
6. Cancellation works at **both levels**: between inner channels (outer select)
   and mid-drain (orDone in the inner loop).
7. Like `orDone` and `tee`, each call to `bridge` starts a goroutine. Do not
   call it in a hot loop.
