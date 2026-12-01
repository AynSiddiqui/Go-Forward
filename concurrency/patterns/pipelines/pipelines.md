# Pipelines in Go

## What is a Pipeline?

A pipeline is a series of stages connected together, where:
- Each stage **receives** data from the previous stage
- Each stage **transforms** that data in some way
- Each stage **sends** the result to the next stage

Think of it like an assembly line in a factory:

```
Raw material --> Station 1 --> Station 2 --> Station 3 --> Finished product
```

In Go, each "station" is a goroutine, and the conveyor belt between them is a **channel**.

---

## Why Use Channels for Pipelines?

Channels are the perfect fit for pipelines because:

1. They **carry data** from one stage to the next
2. They are **safe to use concurrently** — no locks needed
3. You can use `range` over them — the loop exits automatically when the channel closes
4. Each stage runs **independently and concurrently** — stage 2 can process value 1 while stage 3 is still waiting

---

## The Pipeline in This Code

The pipeline performs this transformation on each number:

```
Input  →  ×2  →  +1  →  ×2  →  Output

  1    →   2  →   3  →   6
  2    →   4  →   5  →  10
  3    →   6  →   7  →  14
  4    →   8  →   9  →  18
```

There are 4 stages:

| Stage | Function | What it does |
|---|---|---|
| 1 | `generator` | Converts a list of integers into a channel stream |
| 2 | `multiply(×2)` | Reads from stream, multiplies each value by 2 |
| 3 | `add(+1)` | Reads from stream, adds 1 to each value |
| 4 | `multiply(×2)` | Reads from stream, multiplies each value by 2 |

---

## Stage 1: The Generator

```go
func generator(done <-chan any, integers ...int) <-chan int {
    intStream := make(chan int)
    go func() {
        defer close(intStream)
        for _, i := range integers {
            select {
            case <-done:
                return
            case intStream <- i:
            }
        }
    }()
    return intStream
}
```

The generator is always the **first stage** of any pipeline. Its job is to convert a static list of values into a live channel stream.

**What happens inside:**
1. Creates a new channel `intStream`
2. Starts a goroutine that loops over the input integers
3. For each integer, it either sends it onto `intStream` OR exits if `done` is closed
4. When all integers are sent, the goroutine exits and `defer close(intStream)` fires
5. Closing `intStream` tells the next stage "no more values are coming"

**Why `defer close(intStream)`?**
The next stage uses `for i := range intStream`. A `range` on a channel only stops when the channel is **closed**. If we never close it, the next stage blocks forever waiting for more values.

---

## Stage 2 & 3: The Middle Stages (multiply and add)

```go
func multiply(done <-chan any, intStream <-chan int, multiplier int) <-chan int {
    multipliedStream := make(chan int)
    go func() {
        defer close(multipliedStream)
        for i := range intStream {   // wait for next value from previous stage
            select {
            case <-done:
                return               // cancellation — stop immediately
            case multipliedStream <- i * multiplier:
                // send result to next stage
            }
        }
    }()
    return multipliedStream
}
```

`add` is structurally identical — only the operation (`i + additive`) differs.

**What happens inside:**
1. Creates a new output channel `multipliedStream`
2. Starts a goroutine that ranges over the **input** channel
3. For each value received, it either sends the transformed result downstream OR exits if `done` is closed
4. When the input channel closes (previous stage is done), `range` exits naturally
5. `defer close(multipliedStream)` fires, signalling the next stage

**The key insight:** Each middle stage is both a **consumer** (reads from previous stage) and a **producer** (writes to next stage). It sits in the middle of the chain.

---

## Connecting the Stages

```go
intStream := generator(done, 1, 2, 3, 4)

pipeline := multiply(done,
    add(done,
        multiply(done, intStream, 2),
        1),
    2)
```

Read this from the **inside out**:

```
multiply(done, intStream, 2)          -- stage 2: intStream × 2
add(done, <stage2 output>, 1)         -- stage 3: stage2 result + 1
multiply(done, <stage3 output>, 2)    -- stage 4: stage3 result × 2
```

Each function receives the **output channel** of the previous function as its input. The stages are chained together like links in a chain.

---

## The Final Stage: Ranging Over the Pipeline

```go
for v := range pipeline {
    fmt.Println(v)
}
```

This is the **consumer** — the last stage. It reads values from the final channel one by one and prints them. When the last `multiply` stage closes its channel (because it ran out of input), `range` exits and the program ends.

---

## How Cancellation Works (The `done` Channel)

Every stage receives the same `done` channel:

```go
done := make(chan any)
defer close(done)
```

If `close(done)` is called at any point, the cancellation **cascades through the entire pipeline**:

```
close(done)
    |
    +--> generator sees <-done  --> exits --> closes intStream
                                                    |
                                        multiply sees intStream closed
                                        (range exits) --> closes multipliedStream
                                                                |
                                                    add sees multipliedStream closed
                                                    (range exits) --> closes addedStream
                                                                            |
                                                                final multiply exits
                                                                --> closes pipeline
                                                                        |
                                                            for range pipeline exits
```

Each stage is protected in two ways:
1. **`for i := range intStream`** — if the input channel closes, the range exits automatically
2. **`select { case <-done: return ... }`** — if the stage is blocked trying to send, it can still be cancelled

This means no matter what state a stage is in — waiting to receive OR waiting to send — closing `done` will always unblock it and cause it to exit cleanly.

---

## How Values Flow Through (Step by Step)

| Iteration | Generator | ×2 | +1 | ×2 | Output |
|---|---|---|---|---|---|
| 0 | sends 1 | 1×2 = 2 | 2+1 = 3 | 3×2 = 6 | **6** |
| 1 | sends 2 | 2×2 = 4 | 4+1 = 5 | 5×2 = 10 | **10** |
| 2 | sends 3 | 3×2 = 6 | 6+1 = 7 | 7×2 = 14 | **14** |
| 3 | sends 4 | 4×2 = 8 | 8+1 = 9 | 9×2 = 18 | **18** |
| 4 | (closed) | (closed) | (closed) | (closed) | (range exits) |

---

## Real-World Use Cases

### 1. ETL (Extract, Transform, Load) pipeline

Reading records from a CSV, cleaning them, and writing to a database:

```go
// Stage 1: read raw CSV lines
rawLines := readCSV(done, file)

// Stage 2: parse each line into a struct
parsed := parseRecords(done, rawLines)

// Stage 3: validate and sanitize fields
validated := validateRecords(done, parsed)

// Stage 4: write to database
for record := range writeToDatabase(done, validated) {
    fmt.Println("Inserted:", record.ID)
}
```

Each stage is a goroutine. While stage 3 is validating record N, stage 2 is already parsing record N+1 and stage 1 is reading record N+2 — all in parallel. This is the same shape as the `multiply → add → multiply` chain in the code.

---

### 2. Image processing pipeline

```go
// Stage 1: load images from disk
images := loadImages(done, filePaths)

// Stage 2: resize to thumbnail
resized := resize(done, images, 128, 128)

// Stage 3: convert to grayscale
gray := toGrayscale(done, resized)

// Stage 4: save to output directory
for result := range save(done, gray, outputDir) {
    fmt.Println("Saved:", result)
}
```

**Why pipelines shine here:** Each transformation (resize, grayscale, save) is independent and can be pipelined. While one image is being saved, the next is being converted, and the one after that is being resized.

---

### 3. Log processing

```go
// Stage 1: tail a log file (generator)
lines := tailFile(done, "/var/log/app.log")

// Stage 2: parse JSON log entries
entries := parseJSON(done, lines)

// Stage 3: filter for errors only
errors := filterLevel(done, entries, "ERROR")

// Stage 4: send alerts
for entry := range alerting(done, errors) {
    fmt.Println("Alert sent for:", entry.Message)
}
```

**Why `done` matters here:** Log tailing is infinite. The `done` channel lets you shut down the entire pipeline cleanly when the monitoring service stops — no goroutine is left hanging.

---

### 4. API request enrichment

```go
// Stage 1: stream incoming user IDs
userIDs := streamIDs(done, requestQueue)

// Stage 2: fetch user profile from cache/DB
profiles := fetchProfiles(done, userIDs)

// Stage 3: enrich with subscription data
enriched := attachSubscriptions(done, profiles)

// Stage 4: serialize and respond
for response := range serialize(done, enriched) {
    writer.Write(response)
}
```

**Why this is better than sequential:** In a sequential approach, fetching a profile blocks until the DB responds before moving to the next user. In a pipeline, the serialization stage is already working on user N while the DB fetch is in progress for user N+1.

---

## Summary

| Concept | What it means |
|---|---|
| Generator | First stage — converts a list into a channel stream |
| Middle stage | Reads from one channel, transforms, writes to another |
| `defer close(ch)` | Signals the next stage that no more values are coming |
| `for i := range ch` | Reads values until the channel is closed |
| `done` channel | Shared cancellation signal — closing it stops the entire pipeline |
| Concurrent stages | Each stage runs in its own goroutine — they all run at the same time |

### Rules to remember

1. Every stage takes a `done <-chan any` as its first parameter.
2. Every stage creates its own output channel and returns it.
3. Every stage closes its output channel with `defer close(...)` when it exits.
4. Middle stages use `for i := range inputChannel` to read from the previous stage.
5. Every send is inside a `select` with a `case <-done` so it can always be cancelled.
6. The final stage uses `for v := range pipeline` to consume results.
