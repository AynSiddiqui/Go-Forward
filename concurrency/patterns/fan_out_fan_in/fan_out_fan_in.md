# Fan-Out, Fan-In in Go

## What is Fan-Out, Fan-In?

Fan-out, fan-in is a concurrency pattern used with pipelines.

A normal pipeline has data flowing through stages one after another:

```text
Generator  →  Stage 1  →  Stage 2  →  Consumer
```

This works well until one stage becomes slow. If a stage takes a long time, every stage before it can get blocked waiting for it to finish.

Fan-out, fan-in solves this by running multiple copies of the slow stage in parallel.

```text
                         →  Worker 1  →
Generator  →  input ch   →  Worker 2  →  fanIn  →  Consumer
                         →  Worker 3  →
                         →  Worker 4  →
```

- **Fan-out** means starting multiple goroutines to read from the same input channel.
- **Fan-in** means combining the output of those goroutines back into one channel.

---

## Purpose

Use fan-out, fan-in when a pipeline stage is:

1. **Slow or computationally expensive**
2. **Order-independent**

Order-independent means the output does not depend on previous values.

Prime checking is a good example:

```text
Is 17 prime?  → independent
Is 29 prime?  → independent
Is 44 prime?  → independent
```

Each number can be checked separately. It does not matter which goroutine checks which number.

---

## The Pipeline in This Code

This example finds prime numbers from a stream of random integers.

```text
repeatFn  →  toInt  →  primeFinder workers  →  fanIn  →  take  →  print
```

| Stage | Function | Purpose |
|---|---|---|
| 1 | `repeatFn` | Generates an endless stream of random numbers |
| 2 | `toInt` | Converts `any` values into `int` values |
| 3 | `primeFinder` | Slow worker stage that checks if numbers are prime |
| 4 | `fanIn` | Combines all worker outputs into one stream |
| 5 | `take` | Takes only the first 10 primes |
| 6 | `main` loop | Prints the primes |

---

## Stage 1: Generator

```go
func repeatFn(done <-chan any, fn func() any) <-chan any {
    valueStream := make(chan any)

    go func() {
        defer close(valueStream)

        for {
            select {
            case <-done:
                return
            case valueStream <- fn():
            }
        }
    }()

    return valueStream
}
```

`repeatFn` is the generator. It creates an infinite stream of values by repeatedly calling `fn()`.

**What happens inside:**
1. Creates a new channel `valueStream`
2. Starts a goroutine that loops forever
3. On each iteration, it either sends `fn()` downstream OR exits if `done` is closed

In this code, `fn()` generates a random number:

```go
randomNumber := func() any {
    return rand.Intn(50_000_000)
}
```

So `repeatFn` continuously sends random numbers downstream, forever, until `done` is closed.

---

## Stage 2: Convert to Integers

```go
func toInt(done <-chan any, valueStream <-chan any) <-chan int {
    intStream := make(chan int)

    go func() {
        defer close(intStream)

        for value := range valueStream {
            select {
            case <-done:
                return
            case intStream <- value.(int):
            }
        }
    }()

    return intStream
}
```

`repeatFn` returns `<-chan any`, but `primeFinder` needs `<-chan int`. `toInt` is an adapter stage that bridges the two:

```text
<-chan any  →  <-chan int
```

**What happens inside:** it ranges over `valueStream`, type-asserts each value to `int`, and sends it downstream — exiting early if `done` is closed.

---

## Stage 3: The Slow Stage

```go
func primeFinder(done <-chan any, intStream <-chan int) <-chan int {
    primeStream := make(chan int)

    go func() {
        defer close(primeStream)

        for n := range intStream {
            if isPrime(n) {
                select {
                case <-done:
                    return
                case primeStream <- n:
                }
            }
        }
    }()

    return primeStream
}
```

`primeFinder` is the expensive pipeline stage.

**What happens inside:**
1. Reads a number from `intStream`
2. Checks whether it is prime with `isPrime`
3. Sends the number downstream only if it is prime

Prime checking is expensive compared with generating a random number, so this is the stage we fan out.

---

## The Prime Check

```go
func isPrime(n int) bool {
    if n < 2 {
        return false
    }

    for i := 2; i*i <= n; i++ {
        if n%i == 0 {
            return false
        }
    }

    return true
}
```

This function checks whether `n` has any divisor from `2` up to `sqrt(n)`. If it finds one, `n` is not prime; otherwise it is. This is plain CPU-bound work with no channels involved — it's the "expensive" part that fan-out parallelizes.

---

## Fan-Out: Start Multiple Workers

```go
numFinders := runtime.NumCPU()
finders := make([]<-chan int, numFinders)

for i := 0; i < numFinders; i++ {
    finders[i] = primeFinder(done, randIntStream)
}
```

This is the **fan-out** part.

Instead of starting one `primeFinder`, the code starts one worker per CPU.

If your machine has 8 CPUs, this creates 8 `primeFinder` goroutines:

```text
                        →  primeFinder 1  →  finder[0]
                        →  primeFinder 2  →  finder[1]
randIntStream  shared   →  primeFinder 3  →  finder[2]
                        →  primeFinder 4  →  finder[3]
                        →  ...
```

All workers read from the same `randIntStream`.

Important point: each value from `randIntStream` is received by only one worker. The values are distributed across the workers based on which goroutine is ready first.

---

## Fan-In: Combine Worker Outputs

After fan-out, we have many output channels, but the next stage (`take`) expects a single input channel:

```text
finder[0]  →
finder[1]  →
finder[2]  →  fanIn  →  multiplexedStream
finder[3]  →
```

That is what `fanIn` does:

```go
func fanIn(done <-chan any, channels ...<-chan int) <-chan int {
    var wg sync.WaitGroup
    multiplexedStream := make(chan int)

    multiplex := func(c <-chan int) {
        defer wg.Done()

        for value := range c {
            select {
            case <-done:
                return
            case multiplexedStream <- value:
            }
        }
    }

    wg.Add(len(channels))
    for _, c := range channels {
        go multiplex(c)
    }

    go func() {
        wg.Wait()
        close(multiplexedStream)
    }()

    return multiplexedStream
}
```

**What happens inside:**
1. Creates one shared output channel, `multiplexedStream` — every worker result ends up here
2. Starts one `multiplex` goroutine per input channel; each goroutine reads from a single worker channel and forwards values onto `multiplexedStream`
3. A `sync.WaitGroup` tracks all `multiplex` goroutines (`wg.Add(len(channels))`). Each one calls `wg.Done()` (via `defer`) when its input channel closes
4. A final goroutine calls `wg.Wait()` and then closes `multiplexedStream` once every input has drained

Closing `multiplexedStream` only after **all** inputs are drained matters because the next stage (`take`) reads from it with `range`/receive — if it closed too early, results still in flight from slower workers would be lost.

---

## Stage 5: Take Only 10 Values

```go
func take(done <-chan any, valueStream <-chan int, num int) <-chan int {
    takeStream := make(chan int)

    go func() {
        defer close(takeStream)

        for i := 0; i < num; i++ {
            select {
            case <-done:
                return
            case takeStream <- <-valueStream:
            }
        }
    }()

    return takeStream
}
```

`take` limits an infinite stream.

Without `take`, the pipeline would keep searching forever because `repeatFn` generates values forever.

This line means: give me only the first 10 primes.

```go
for prime := range take(done, fanIn(done, finders...), 10) {
    fmt.Printf("\t%d\n", prime)
}
```

After 10 values are received, `take` closes its output channel and the `for range` loop exits.

Then `main` returns, and this line closes `done`:

```go
defer close(done)
```

That cancellation signal tells the remaining goroutines to stop.

---

## Complete Flow

```text
1. repeatFn keeps generating random numbers
2. toInt converts those values to ints
3. multiple primeFinder workers pull from the same int stream
4. each worker checks numbers independently
5. each worker sends found primes to its own output channel
6. fanIn merges all worker channels into one channel
7. take reads only 10 primes
8. main prints those 10 primes
9. done closes and the pipeline shuts down
```

---

## Why This is Faster

With one worker:

```text
number 1 → check prime → number 2 → check prime → number 3 → check prime
```

Only one number is checked at a time.

With fan-out:

```text
worker 1 → checking number A
worker 2 → checking number B
worker 3 → checking number C
worker 4 → checking number D
```

Many numbers are checked at the same time.

The expensive stage gets parallelized without changing the overall pipeline structure.

---

## Important Warning: Order is Not Preserved

Fan-out, fan-in does not guarantee output order.

If the input stream is:

```text
1, 2, 3, 4, 5
```

The output might arrive as:

```text
3, 1, 5, 2, 4
```

That happens because workers finish at different times.

Use this pattern only when order does not matter, or add extra ordering logic after fan-in.

---

## Real-World Use Cases

### 1. Parallel HTTP requests

You have 1000 URLs to fetch. Fetching them one by one is slow. Fan-out runs multiple fetchers in parallel:

```go
urls := generateURLStream(done, urlList)

numWorkers := runtime.NumCPU() * 4 // I/O-bound: more workers than CPUs
fetchers := make([]<-chan Result, numWorkers)

for i := 0; i < numWorkers; i++ {
    fetchers[i] = httpFetcher(done, urls) // each worker pulls from the same url stream
}

for result := range fanIn(done, fetchers...) {
    fmt.Println(result.URL, result.StatusCode)
}
```

**Why fan-out here:** HTTP fetches are I/O-bound and order-independent. Each URL can be fetched independently. Without fan-out, one slow server stalls the entire queue.

---

### 2. Parallel file hashing

Computing SHA-256 of thousands of files for a backup or deduplication system:

```go
filePaths := walkDirectory(done, rootDir)

numWorkers := runtime.NumCPU()
hashers := make([]<-chan FileHash, numWorkers)

for i := 0; i < numWorkers; i++ {
    hashers[i] = hashFile(done, filePaths)
}

for result := range fanIn(done, hashers...) {
    index[result.Path] = result.Hash
}
```

**Why fan-out here:** Hashing is CPU-bound. Running one hasher per CPU core saturates all cores. A single goroutine would leave N-1 cores idle.

---

### 3. Parallel database queries across shards

Your database is sharded across 8 nodes. You need to query all shards and merge results:

```go
shards := []string{"shard1", "shard2", "shard3", "shard4",
                   "shard5", "shard6", "shard7", "shard8"}

queriers := make([]<-chan Record, len(shards))
for i, shard := range shards {
    queriers[i] = queryShardWorker(done, shard, searchTerm)
}

// Merge all shard results into one stream
for record := range fanIn(done, queriers...) {
    results = append(results, record)
}
```

**Why fan-out here:** Each shard query is independent and involves network I/O. Querying shards sequentially means total time = sum of all shard latencies. In parallel, total time ≈ slowest shard latency.

---

### 4. Parallel data transformation (e.g. JSON → Protobuf)

Converting a large dataset from one format to another:

```go
jsonRecords := streamJSONFile(done, inputFile)

numWorkers := runtime.NumCPU()
converters := make([]<-chan []byte, numWorkers)

for i := 0; i < numWorkers; i++ {
    converters[i] = convertToProto(done, jsonRecords)
}

for protoBytes := range fanIn(done, converters...) {
    outputFile.Write(protoBytes)
}
```

**Why fan-out here:** JSON parsing and protobuf encoding are CPU-bound and each record is independent. This is the same shape as the prime-finder example — replace "is this prime?" with "convert this record".

---

## Summary

| Concept | Meaning |
|---|---|
| Fan-out | Start multiple goroutines to process one input stream |
| Fan-in | Merge many output streams into one stream |
| Worker | One goroutine running a copy of the slow stage |
| `runtime.NumCPU()` | Uses CPU count to choose worker count |
| `sync.WaitGroup` | Waits for all fan-in goroutines to finish |
| `done` channel | Cancels the whole pipeline cleanly |
| `take` | Stops an infinite stream after enough values |

### Rules to remember

1. Fan out only stages that are slow and order-independent.
2. Each worker can read from the same input channel.
3. Each worker returns its own output channel.
4. Use fan-in to merge all worker outputs into one channel.
5. Use `sync.WaitGroup` so the merged output channel closes only after all inputs are drained.
6. Always include a `done` channel so goroutines can stop cleanly.
7. Do not expect fan-out, fan-in to preserve order.
