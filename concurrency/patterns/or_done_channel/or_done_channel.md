# The Or-Done Channel Pattern

## What Problem Does It Solve?

When you build a pipeline yourself, you control every channel in it, so you can make
sure they all get closed when the work is cancelled. But channels often come from
**code you did not write** — a library, another service, someone else's goroutine.
Those channels do not know about your `done` channel. Closing `done` will not close
them.

That is a problem for the simple `for range` loop:

```go
for val := range myChan {
    // Do something with val
}
```

This loop ends when `myChan` is closed. That is the *only* way it ends. So if the
writer never closes `myChan`, the loop **waits forever** and its goroutine leaks.

The fix is to watch two things at once, using `select`:

```go
loop:
for {
    select {
    case <-done:
        break loop
    case val, ok := <-myChan:
        if !ok {
            break loop
        }
        // Do something with val
    }
}
```

Now the loop can end for either reason. But look at how much room it takes up, and
how little of it is the actual work. Nest two of these and it gets hard to read.

The or-done pattern writes this once, in a helper, so every loop can go back to
looking like a plain `for range`.

---

## The Core Function

```go
func orDone(done, c <-chan any) <-chan any {
    valStream := make(chan any)

    go func() {
        defer close(valStream)

        for {
            select {
            case <-done:
                return

            case v, ok := <-c:
                if !ok {
                    return
                }

                select {
                case valStream <- v:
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

1. It makes a new channel, `valStream`. This is what the caller will range over.
2. It starts a goroutine that loops forever, copying values from `c` to `valStream`.
3. The outer `select` waits for whichever comes first:
   - `case <-done` — the caller cancelled, so stop.
   - `case v, ok := <-c` — a value arrived.
4. If `ok` is false, `c` was closed and there is nothing left to read, so stop.
5. If a real value arrived, the **inner `select`** passes it on:
   - `case valStream <- v` — hand the value to the caller.
   - `case <-done` — cancelled while waiting to hand it over, so stop.
6. `defer close(valStream)` runs on every one of those exits. Closing `valStream` is
   what ends the caller's `for range` loop.

### Why is there a second select?

Sending is not instant. `valStream <- v` waits until the caller is ready to receive.
If the caller has stopped reading, that send waits forever.

So if you wrote a plain `valStream <- v`, the goroutine would be stuck on that line
and could not notice `done` closing. The inner `select` gives it a second way out.

```
Outer select:                    Inner select:
  <-done  ──► stop               valStream <- v  ──► hand over the value
  <-c     ──► got a value        <-done          ──► stop instead of waiting
```

The rule: **every channel operation needs a `done` case, sends included.**

---

## Before and After

### Before

```go
loop:
for {
    select {
    case <-done:
        break loop
    case val, ok := <-myChan:
        if !ok {
            break loop
        }
        // Do something with val
    }
}
```

### After

```go
for val := range orDone(done, myChan) {
    // Do something with val
}
```

Both behave the same. The range loop ends when `orDone` closes `valStream`, which
happens when `done` closes or `myChan` closes, whichever comes first.

---

## The Four Examples in the Code

Each one is a function in `or_done_channel.go`. They build on each other:

| # | Function | What it shows |
|---|---|---|
| 1 | `exampleSourceCloses` | The source closes on its own, so the loop ends normally |
| 2 | `exampleDoneFiresFirst` | `done` closes first, and the loop still ends |
| 3 | `exampleBreakLeaks` | **The trap:** `break` leaks a goroutine and loses a value |
| 4 | `exampleBreakDoneRight` | The same loop, fixed |

Run them with `go run or_done_channel.go`.

---

### Example 1: The source closes on its own

```go
done := make(chan any)
defer close(done)

for val := range orDone(done, producer(50*time.Millisecond, "a", "b", "c")) {
    fmt.Println("  received:", val)
}
```

```
producer sends a, b, c   →  closes its channel
orDone sees ok == false  →  returns, and closes valStream
the range loop ends      →  clean shutdown
```

`done` is never closed while the loop runs. The loop ends for the other reason: the
source finished. Notice that the caller's code does not change either way. `orDone`
handles both endings, and the caller just writes a range loop.

---

### Example 2: done closes before the source does

```go
slow := neverClosingProducer() // one value every 10s, never closes

go func() {
    time.Sleep(200 * time.Millisecond)
    close(done) // cancel after 200ms
}()

for val := range orDone(done, slow) {
    // never runs, because done closes before any value arrives
}
// the loop ends after about 200ms
```

```
neverClosingProducer is asleep for 10s
done closes at 200ms
orDone's outer select takes case <-done  →  returns
defer close(valStream) runs
the range loop ends
```

Without `orDone`, ranging over `slow` directly would wait 10 seconds for the first
value, and then wait forever, because the channel is never closed. `orDone` makes
the read cancellable even though the source knows nothing about `done`.

One thing `orDone` does **not** do: the producer goroutine keeps running after the
loop ends. `orDone` protects the reader, never the writer.

---

### Example 3: The trap — using `break` in an orDone loop

`orDone` lets you cancel a read. It does **not** make `break` safe. The nested loop
below looks fine and is wrong in two ways:

```go
for valA := range orDone(done, chanA) {
    for valB := range orDone(done, chanB) {
        fmt.Printf("A=%v B=%v\n", valA, valB)
        break // walks away while the wrapper is mid-send
    }
}
```

You would expect three tidy pairs. You get this instead:

```
A=1 B=x
A=2 B=z        ← "y" is missing
               ← A=3 prints nothing at all
leaked goroutines while done is open: 1
```

Here is why. `chanB` is created **once**, but `orDone(done, chanB)` is called **again
on every pass of the outer loop**. So each pass starts a new wrapper goroutine reading
from the same source channel:

1. `A=1` starts wrapper #1. It hands over `x`, the body prints, then `break` leaves.
2. Wrapper #1 is still running. It loops around, reads `y` from `chanB`, and gets stuck
   on `valStream <- y`, because nobody is reading that channel any more.
   **`y` is silently lost.**
3. `A=2` starts wrapper #2. It reads whatever is next in `chanB`, which is `z`, not `y`.
4. `A=3` starts wrapper #3, but `chanB` is now empty and closed, so `valStream` closes
   right away and the loop body never runs.

Two real bugs:

- **Lost data, with no error.** Each `break` can strand one already-read value inside
  the abandoned wrapper.
- **A leaked goroutine, until cancellation.** The stuck wrapper stays stuck until
  `done` closes — here, the end of the program. In a long-running service with a busy
  loop, one wrapper gets stuck per pass and the count keeps climbing.

---

### Example 4: The fix — give the early-exiting loop its own done

Give the inner loop its **own** `done` channel, and close it before leaving. Its
wrapper is freed right away instead of getting stuck on a send:

```go
for valA := range orDone(done, chanA) {
    inner := make(chan any)
    for valB := range orDone(inner, chanB) {
        fmt.Printf("A=%v B=%v\n", valA, valB)
        close(inner) // stop this wrapper before leaving the loop
        break
    }
}
```

```
A=1 B=x
A=2 B=y
A=3 B=z
every value delivered in order, leaked goroutines: 0
```

Two other ways to fix it:

- **Read the inner loop to the end** instead of breaking. No extra channel needed, and
  it is the simplest choice when you can afford to read everything.
- **Create `chanB` inside the outer loop**, if each outer value should get its own
  fresh stream. `orDone` only passes along what it reads. It cannot rewind a channel
  or hand the same values to two loops.

---

## How This Differs From Similar Patterns

| Pattern | What it does |
|---|---|
| `or-channel` | Joins several `done` channels into one that closes when **any** of them closes |
| `or-done-channel` | Wraps **one channel read** so it can be cancelled by a `done` channel |
| `for-select loop` | The raw building block. `orDone` is a reusable wrapper around it |

`orDone` is not a replacement for `or`. They solve different problems. `or` combines
several cancellation signals. `orDone` makes a single channel read cancellable.

---

## Real-World Use Cases

### 1. Reading from a third-party library's channel

The library gives you a channel of events, but takes no `done` channel:

```go
// Library API: no done channel, no way to stop it from outside
events := thirdPartyLib.Subscribe()

// Without orDone, this loop leaks when your service shuts down.
// With orDone, your done channel controls how long the loop lives.
for event := range orDone(done, events) {
    handleEvent(event)
}
```

**Why orDone:** you cannot change the library. `orDone` adds cancellation from the
outside, without touching the source.

---

### 2. A worker reading from a shared job channel

In a fan-out, several workers read from one input channel. When the job is finished
(say, enough results have come back), `done` is closed. Every worker has to stop, even
if there are still jobs sitting in the channel:

```go
func worker(done <-chan any, jobs <-chan Job, results chan<- Result) {
    for job := range orDone(done, jobs) {
        results <- process(job)
    }
}
```

**Why orDone:** `jobs` is shared, so it will not be closed just because `done` fired.
`orDone` makes sure the worker exits either way.

---

### 3. Reading a Kafka topic with a clean shutdown

```go
func consumeTopic(done <-chan any, consumer *kafka.Consumer) <-chan Message {
    out := make(chan Message)
    go func() {
        defer close(out)
        raw := consumer.Messages() // a <-chan Message that never closes on its own

        for msg := range orDone(done, raw) {
            out <- msg
        }
    }()
    return out
}

// In main, or wherever you handle shutdown:
done := make(chan any)
defer close(done) // fires on SIGTERM, and stops the consumer goroutine cleanly

for msg := range consumeTopic(done, consumer) {
    process(msg)
}
```

**Why orDone:** the Kafka consumer's channel does not close when your service shuts
down. `orDone` connects the library's lifetime to your service's shutdown signal.

---

### 4. Putting a time limit on a slow channel

```go
timeout := time.After(5 * time.Second)
done := make(chan any)

go func() {
    <-timeout
    close(done) // turn the timeout into a done signal
}()

for val := range orDone(done, upstreamChan) {
    process(val)
}
fmt.Println("done — either upstream closed or 5s passed")
```

**Why orDone:** `upstreamChan` might be slow, or might stall completely. This puts a
deadline on the loop without rewriting it as a `select` block.

---

### 5. Nested stages from different subsystems

```go
// chanA comes from the auth subsystem.
// chanB comes from the billing subsystem.
// Neither one knows about the other's done channel.

for userEvent := range orDone(done, chanA) {
    // The inner loop leaves early, so it gets its own cancellation signal.
    // Closing it stops the wrapper instead of stranding a value inside it.
    inner := make(chan any)
    for billingEvent := range orDone(inner, chanB) {
        reconcile(userEvent, billingEvent)
        close(inner)
        break
    }
}
```

**Why orDone:** without it, each loop needs its own `select` and `break label`
boilerplate. With it, both loops stay readable and both respond to cancellation.
Closing the outer `done` stops the whole thing.

**Why the separate `inner` channel:** the inner loop leaves early with `break`. If it
used the outer `done`, the abandoned wrapper would sit blocked on its send until the
outer `done` closed, leaking a goroutine and swallowing one billing event per user
event. A per-pass `done` closes that gap. See Example 3.

---

## Common Mistakes

### 1. Leaving out the inner select

The most common one. Passing the value on with a plain send:

```go
case v, ok := <-c:
    if !ok {
        return
    }
    valStream <- v // BUG: waits here, and cannot see done close
```

If the caller has stopped reading `valStream` — say it broke out of its loop after
`done` fired — this send waits forever and the goroutine leaks. Always guard the send
with the inner `select`.

### 2. Closing `done` twice

Closing an already-closed channel panics. Give `done` a single owner, or guard it with
`sync.Once`. Prefer `chan struct{}`, which makes it clear the channel carries a signal
and not data.

### 3. Expecting `orDone` to close the source

`orDone` closes only the channel it *returns*. It never closes `c`. Closing `done`
stops *your* reading. Whatever writes into `c` keeps going unless it watches for
cancellation too. If the writer leaks, that is a separate problem, and `orDone`
cannot fix it.

### 4. Using `break` inside an orDone loop

`break` leaves the wrapper goroutine behind. If it has already read a value and is
waiting to hand it over, that value is **lost**, and the goroutine stays stuck until
`done` closes:

```go
for v := range orDone(done, c) {
    if isWhatIWanted(v) {
        break // leaks the wrapper, and may swallow the next value from c
    }
}
```

Either read the loop to the end, or give that loop its own `done` channel and close it
on the way out. Example 3 shows the bug; Example 4 shows the fix.

### 5. Reusing a channel that is already drained

A closed or fully-read channel has nothing left to give. Wrapping it again just gives
you a `valStream` that closes immediately, so the loop body never runs. Create a fresh
source if you need more data.

---

## Summary

| Piece | What it does |
|---|---|
| `orDone(done, c)` | Returns a channel with the same values as `c`, that also closes when `done` closes |
| Outer `select` | Waits for `done` and a read from `c` at the same time |
| `ok == false` check | Tells you `c` was closed |
| Inner `select` | Keeps the send from blocking forever, so `done` still works |
| `defer close(valStream)` | Ends the caller's range loop on every exit path |

### Rules to remember

1. Use `orDone` whenever you range over a channel you **do not fully control**.
2. The inner `select` is not optional. Without it, the goroutine can get stuck on the
   send to `valStream`.
3. `orDone` stops for **either** reason: the source closed, or `done` closed.
4. In nested loops, wrap **each** channel. Sharing one `done` is fine when every loop
   runs to the end. If an inner loop breaks early, give it its own `done` and close it
   on the way out, or you leak a goroutine and lose a value every pass.
5. `orDone` makes a read cancellable. It does **not** make `break` safe. Reading the
   loop to the end is the safer habit.
6. Each call to `orDone` starts **a new goroutine**. Move it out of hot loops when the
   source is shared.
7. `orDone` is there for readability. Reach for it before writing raw `select` blocks
   with `break label`. If you later find a spot that truly needs a hand-written loop,
   write it then — but start with the readable version.
