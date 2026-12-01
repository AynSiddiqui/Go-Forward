# The For-Select Loop

## What is a For-Select Loop?

It is the most common shape in concurrent Go: a loop wrapping a `select` statement.

```go
for { // or: range over something
    select {
    // channel operations
    }
}
```

The loop keeps the goroutine alive and doing work. The `select` lets that work be **interrupted** — usually by a `done` channel telling the goroutine to stop.

Without the `select`, a loop that sends on a channel can block forever and leak the goroutine. The for-select loop is how you make a loop cancellable.

---

## Pattern 1: Sending Iteration Variables Out on a Channel

Convert an in-memory collection into a cancellable stream of values:

```go
func streamStringsFromSlice(done <-chan struct{}) <-chan string {
    stream := make(chan string)
    go func() {
        defer close(stream)
        for _, s := range []string{"a", "b", "c"} {
            select {
            case <-done:
                return
            case stream <- s:
            }
        }
    }()
    return stream
}
```

**What happens inside:**
1. Creates the output channel `stream`
2. Starts a goroutine that ranges over the slice
3. For each value, the `select` races two things: the caller cancelling (`<-done`) or the value being sent (`stream <- s`) — whichever is ready first wins
4. When the slice is exhausted the goroutine returns and `defer close(stream)` fires, ending the consumer's `range` loop

**The key detail:** the send lives *inside* the `select`, as its own `case`. That is what makes this version leak-free — even if the consumer stops reading, `<-done` can still unblock the goroutine.

---

## Pattern 2: Checking for Cancellation, Then Doing Work

Here the `select` is not used to send — it is used only to **poll** whether cancellation has been requested. The `default` case makes the `select` non-blocking: if `done` isn't closed, it falls through immediately instead of waiting.

Two stylistic variations follow. In the example code they are named `doubleValuesWithExternalWork` and `tripleValuesWithInternalWork`.

### Variation 2A — Work outside the select block

```go
func doubleValuesWithExternalWork(done <-chan struct{}, items []int) <-chan int {
    results := make(chan int)
    go func() {
        defer close(results)
        for i := 0; i < len(items); i++ {
            // cancellation check only
            select {
            case <-done:
                return
            default:
            }

            results <- items[i] * 2 // the real work
        }
    }()
    return results
}
```

The `select` is kept **minimal** — it only checks `done`. The empty `default` exits the `select` immediately, and the real work sits **after** it in the loop body.

### Variation 2B — Work inside the default clause

```go
func tripleValuesWithInternalWork(done <-chan struct{}, items []int) <-chan int {
    results := make(chan int)
    go func() {
        defer close(results)
        for i := 0; i < len(items); i++ {
            select {
            case <-done:
                return
            default:
                results <- items[i] * 3 // the real work
            }
        }
    }()
    return results
}
```

The work is embedded **inside** the `default` clause, so the entire loop body is just the `select`.

---

## Difference Between 2A and 2B

| Aspect | 2A — Work outside select | 2B — Work inside default |
|---|---|---|
| Structure | `select` + empty `default`, then work in loop body | Work lives inside the `default:` clause |
| Select purpose | Cancellation check only; `default` is a no-op skip | Holds both the cancel check and the work |
| Readability | Separates "should I stop?" from "what I do" | Compact; one block contains everything |
| Preemptability | Checked once per iteration, **before** work | Same — once per iteration, before work |

Both check `done` exactly once per iteration, so they behave the same. **The choice is purely stylistic.**

---

## Important Caveat: `default` Does Not Guard the Send

In both 2A and 2B, the send `results <- ...` is a **plain blocking send**, not a `select` case. That is a meaningful difference from Pattern 1.

If the consumer stops reading before draining the channel, the goroutine blocks on that send forever — and closing `done` will **not** rescue it, because the goroutine is stuck on the send and never loops back around to re-check `done`:

```text
consumer reads 1 value, then walks away
        |
worker blocks on  results <- items[i] * 2
        |
close(done)  →  never observed  →  goroutine leaks
```

Pattern 1 does not have this problem, because there the send is one of the `select` cases:

```go
select {
case <-done:
    return
case stream <- s:   // send is guarded — done can always win
}
```

**Rule of thumb:** use the `select`-with-`default` form (2A/2B) when the loop body is CPU work that always completes. The moment the loop body **sends on a channel**, prefer Pattern 1's shape and put the send inside the `select`.

---

## Running the Example

```text
=== Pattern 1: Sending Iteration Variables on a Channel ===
  received: a
  received: b
  received: c

=== Pattern 2A: Infinite Loop — Work Outside Select ===
  doubled: 2
  doubled: 4
  doubled: 6

=== Pattern 2B: Infinite Loop — Work Inside Default Clause ===
  tripled: 3
  tripled: 6
  tripled: 9
```

Each `main` block creates its own `done` channel with `defer close(done)`, so every stream is cancellable even though these runs all complete naturally.

---

## Real-World Use Cases

### 1. Streaming events from a message queue (Pattern 1)

Reading messages from Kafka/RabbitMQ and forwarding them downstream:

```go
func consumeQueue(done <-chan struct{}, consumer *mq.Consumer) <-chan Message {
    out := make(chan Message)
    go func() {
        defer close(out)
        for {
            msg, err := consumer.Poll(100 * time.Millisecond)
            if err != nil {
                continue
            }
            select {
            case <-done:
                return
            case out <- msg: // guarded send — done can always win
            }
        }
    }()
    return out
}
```

**Why Pattern 1 here:** The send is inside the `select`, so if the downstream processor stops reading (e.g. it's full), closing `done` still unblocks the goroutine. A bare `out <- msg` would leak.

---

### 2. Background metrics collector (Pattern 2A)

Periodically collecting CPU/memory stats and writing to a time-series DB:

```go
func collectMetrics(done <-chan struct{}) {
    go func() {
        for {
            // Check for cancellation first (non-blocking)
            select {
            case <-done:
                return
            default:
            }

            // Do the actual work — this always completes
            stats := runtime.MemStats{}
            runtime.ReadMemStats(&stats)
            metricsDB.Write(stats)

            time.Sleep(10 * time.Second)
        }
    }()
}
```

**Why Pattern 2A here:** `ReadMemStats` and `metricsDB.Write` always complete — they don't block on a channel. The `select`+`default` is just a clean exit point at the top of each iteration.

---

### 3. Worker that processes a job queue (Pattern 2B)

A worker pool where each worker pulls jobs and processes them:

```go
func worker(done <-chan struct{}, jobs <-chan Job, results chan<- Result) {
    go func() {
        for {
            select {
            case <-done:
                return
            default:
                job, ok := <-jobs
                if !ok {
                    return // channel closed, no more jobs
                }
                results <- process(job)
            }
        }
    }()
}
```

**Why Pattern 2B here:** The entire loop body — pulling a job and processing it — lives inside `default`. The `done` check at the top of each iteration ensures the worker exits cleanly when the pool shuts down.

---

### 4. Ticker-based heartbeat sender (Pattern 1)

Sending periodic heartbeats to a health-check endpoint:

```go
func heartbeat(done <-chan struct{}, interval time.Duration) <-chan time.Time {
    out := make(chan time.Time)
    go func() {
        defer close(out)
        ticker := time.NewTicker(interval)
        defer ticker.Stop()
        for {
            select {
            case <-done:
                return
            case t := <-ticker.C:
                select {
                case out <- t:   // send tick downstream
                case <-done:
                    return
                }
            }
        }
    }()
    return out
}

// Usage
for tick := range heartbeat(done, 5*time.Second) {
    sendPing(tick)
}
```

**Why for-select here:** The ticker fires forever. The for-select loop keeps the goroutine alive between ticks while staying responsive to cancellation. Without `done`, the goroutine would run until the process exits.

---

## Summary

| Concept | Meaning |
|---|---|
| `for` + `select` | Keeps a goroutine working while staying interruptible |
| `case <-done` | The cancellation signal — always the first case |
| `case ch <- v` | A **guarded** send; `done` can win the race, so no leak |
| `default:` | Makes the `select` non-blocking — poll and fall through |
| `defer close(ch)` | Tells the consumer's `range` loop that no more values are coming |

### Rules to remember

1. Every goroutine that loops should have a way to be told to stop — normally a `done` channel.
2. If the loop **sends on a channel**, put the send inside the `select` (Pattern 1). A bare send can block forever and leak.
3. Use `default` only to poll for cancellation without blocking, around work that always completes.
4. `default` makes cancellation *checked*, not *guaranteed* — it can't interrupt a blocked operation.
5. Always `defer close()` the output channel so the consumer's `range` terminates.
6. 2A vs 2B is a style choice: work outside the `select` reads better when the body is large.
