# Handy Generators for Pipelines

## What is a Generator?

In the context of Go pipelines, a **generator** is any function that:
- Takes some input (a list of values, a function, etc.)
- Returns a **channel** that streams those values one by one

Generators are always the **first stage** of a pipeline. They convert a static set of data (or a dynamic source like a function) into a live channel stream that downstream stages can read from.

```
Static data / function call
        |
    generator()
        |
    <-chan any   <-- downstream stages read from this
```

---

## Generator 1: `repeat`

### What it does

`repeat` takes a list of values and sends them onto a channel **forever**, cycling through the list in a loop.

```
repeat(done, 1, 2, 3)  →  1, 2, 3, 1, 2, 3, 1, 2, 3, ...  (never stops)
repeat(done, 1)         →  1, 1, 1, 1, 1, 1, 1, ...         (never stops)
```

### The Code

```go
func repeat(done <-chan any, values ...any) <-chan any {
    valueStream := make(chan any)
    go func() {
        defer close(valueStream)
        for {                          // outer loop: runs forever
            for _, v := range values { // inner loop: cycles through values
                select {
                case <-done:
                    return             // stop if cancelled
                case valueStream <- v: // send value downstream
                }
            }
        }
    }()
    return valueStream
}
```

### How it works

1. Creates a channel `valueStream`
2. Starts a goroutine with two nested loops:
   - **Outer loop** (`for {}`) — runs forever
   - **Inner loop** (`for _, v := range values`) — cycles through the values list
3. For each value, the `select` either sends it downstream or exits if `done` is closed
4. Returns `valueStream` immediately — the goroutine runs in the background

**Important:** `repeat` never stops on its own. It relies on the `done` channel or a downstream stage (like `take`) to stop it. If neither exists, it leaks.

---

## Generator 2: `repeatFn`

### What it does

`repeatFn` is like `repeat`, but instead of cycling through a fixed list, it **calls a function** on every iteration and sends the result. This is useful for generating dynamic values like random numbers, timestamps, or database reads.

```
repeatFn(done, rand.Int)  →  5577006791947779410, 8674665223082153551, ...  (new value each time)
```

### The Code

```go
func repeatFn(done <-chan any, fn func() any) <-chan any {
    valueStream := make(chan any)
    go func() {
        defer close(valueStream)
        for { // infinite loop
            select {
            case <-done:
                return              // stop if cancelled
            case valueStream <- fn(): // call fn() and send its result
            }
        }
    }()
    return valueStream
}
```

### How it works

Same structure as `repeat`, but simpler — only one loop. On every iteration, `fn()` is called fresh and its return value is sent onto the channel. The caller decides what `fn` does.

---

## Pipeline Stage: `take`

### What it does

`take` reads exactly `num` values from an incoming channel and then **stops**. It is the natural partner to `repeat` and `repeatFn` — it puts a limit on an otherwise infinite stream.

```
repeat(done, 1)  →  1, 1, 1, 1, 1, ...  (infinite)
take(..., 5)     →  1, 1, 1, 1, 1        (stops after 5)
```

### The Code

```go
func take(done <-chan any, valueStream <-chan any, num int) <-chan any {
    takeStream := make(chan any)
    go func() {
        defer close(takeStream)
        for i := 0; i < num; i++ { // loop exactly num times
            select {
            case <-done:
                return                        // stop if cancelled
            case takeStream <- <-valueStream: // read from input, forward to output
            }
        }
    }()
    return takeStream
}
```

### The double arrow: `takeStream <- <-valueStream`

This single line does two things at once:
- `<-valueStream` — **reads** one value from the input channel (blocks until one arrives)
- `takeStream <- ...` — **sends** that value to the output channel

It is shorthand for:
```go
v := <-valueStream   // read
takeStream <- v      // forward
```

### Why `repeat` + `take` is efficient

You might worry that `repeat` generates millions of values before `take` stops it. It does not. The channel is **unbuffered**, so `repeat` blocks on every send until `take` actually receives it — only one value is ever in flight, and the two goroutines advance in lockstep.

So how many values does `repeat` actually produce? Exactly `num`. After `take` receives its `num`-th value it exits its loop, `main`'s `for range` ends, and `done` is closed. By then `repeat` has looped around and is blocked on its *next* send inside the `select`; when `done` closes, the `case <-done` wins and it returns **without** completing that send. No extra value is generated, and nothing is left buffered (an unbuffered channel can't buffer anything).

---

## Pipeline Stage: `toString`

### What it does

`repeat`, `repeatFn`, and `take` all work with `any` (the empty interface). This makes them reusable for any type. But at some point you need to work with a **specific type**. `toString` is a stage that converts `any` values back to `string` using a type assertion.

```
<-chan any  →  toString()  →  <-chan string
```

### The Code

```go
func toString(done <-chan any, valueStream <-chan any) <-chan string {
    stringStream := make(chan string)
    go func() {
        defer close(stringStream)
        for v := range valueStream { // range exits when valueStream closes
            select {
            case <-done:
                return
            case stringStream <- v.(string): // type assert: any → string
            }
        }
    }()
    return stringStream
}
```

`v.(string)` is a **type assertion** — it tells Go "I know this `any` value is actually a `string`, give it to me as one". If the value is not a string, this panics. Use it only when you are certain of the type.

---

## Putting It All Together

### Example 1: repeat + take

```go
for num := range take(done, repeat(done, 1), 10) {
    fmt.Printf("%v ", num)
}
// Output: 1 1 1 1 1 1 1 1 1 1
```

```
repeat(done, 1)  →  1, 1, 1, 1, 1, 1, 1, 1, 1, 1, ...
take(..., 10)    →  1, 1, 1, 1, 1, 1, 1, 1, 1, 1   (stops here)
for range        →  prints each value
```

---

### Example 2: repeatFn + take (random numbers)

```go
randFn := func() any { return rand.Int() }
for num := range take(done, repeatFn(done, randFn), 5) {
    fmt.Println(num)
}
// Output: 5 different random integers
```

```
repeatFn(done, randFn)  →  rand.Int(), rand.Int(), rand.Int(), ...  (infinite, dynamic)
take(..., 5)            →  first 5 results only
for range               →  prints each one
```

---

### Example 3: repeat + take + toString

```go
var message string
for token := range toString(done, take(done, repeat(done, "I", "am."), 5)) {
    message += token
}
fmt.Printf("message: %s\n", message)
// Output: message: Iam.Iam.I
```

Read the pipeline from the **inside out**:

```
repeat(done, "I", "am.")          →  "I", "am.", "I", "am.", "I", "am.", ...
take(..., 5)                       →  "I", "am.", "I", "am.", "I"
toString(...)                      →  same 5 values, now typed as string
for token := range toString(...)   →  concatenates: "I" + "am." + "I" + "am." + "I"
```

---

## Why `done` Is Essential Here (Not Just a Safety Net)

In an ordinary finite pipeline, stages shut down on their own: the generator runs out of input, closes its channel, and that `close` cascades downstream. Nobody needs `done` in the happy path.

Infinite generators are different. `repeat` and `repeatFn` **never run out of input** — they have no natural stopping point. When `take` reaches its limit and closes its output, the `for range` in `main` unblocks and moves on... but the generator upstream is still alive, now blocked forever on its next send because nobody is reading anymore:

```
Ex1: repeat (infinite) ──▶ take(10) ──▶ main range
        still blocked         closes         unblocks and moves on
        (orphaned!)           after 10
```

After all three examples, there are **three orphaned generator goroutines** parked on a send. They only get cleaned up at the very end:

```go
done := make(chan any)
defer close(done)   // fires when main() returns
```

When `main` returns, `close(done)` fires. Each orphaned generator is sitting in a `select` on `case valueStream <- v` — now `case <-done` becomes ready, so it returns, its `defer close(valueStream)` runs, and the goroutine exits. Without this, those generators would **leak for the lifetime of the program**.

**Takeaway:** with infinite generators, `done` is the *only* thing that stops them. Always pair an infinite generator with both a bound (`take`) and a cancellation path (`done`).

---

## Why Use `any` in Generators?

You might wonder why `repeat`, `repeatFn`, and `take` use `any` instead of a specific type like `int` or `string`.

The answer is **reusability**. These stages do not care what type they carry — they only care about the *shape* of the operation:
- `repeat` — cycle through values
- `take` — limit to N values

By using `any`, the same functions work for integers, strings, structs, or anything else. When you need a specific type, add a type-assertion stage like `toString` at the end.

**Performance note:** Using `any` does add some overhead versus a typed channel — values may be boxed into an interface, and each consumer pays for a type assertion. But this cost is tiny (nanoseconds per value) and almost never matters: the bottleneck in a real pipeline is I/O (disk, network) or an expensive computation stage, not the channel's element type. Reach for typed channels only if profiling actually points here.

> Since Go 1.18 you can also make these generators type-safe with **generics** — e.g. `func repeat[T any](done <-chan any, values ...T) <-chan T`. That removes both the boxing and the type-assertion stage. This example sticks with `any` to match the classic pipeline pattern, but generics are the modern alternative.

---

## Real-World Use Cases

### 1. Streaming database rows

Instead of loading all rows into memory at once, a generator streams them one by one:

```go
func rowsFromDB(done <-chan any, db *sql.DB, query string) <-chan Row {
    out := make(chan Row)
    go func() {
        defer close(out)
        rows, _ := db.Query(query)
        defer rows.Close()
        for rows.Next() {
            var r Row
            rows.Scan(&r.ID, &r.Name)
            select {
            case <-done:
                return
            case out <- r:
            }
        }
    }()
    return out
}

// Usage: process only the first 100 rows
for row := range take(done, rowsFromDB(done, db, "SELECT ..."), 100) {
    process(row)
}
```

**Why `repeat`/`repeatFn` shape matters here:** The generator produces values lazily — the database cursor only advances when the downstream stage is ready. No memory spike from loading everything upfront.

---

### 2. Generating test data

```go
// Generate 1000 random user structs for a load test
randUser := func() any {
    return User{
        ID:    rand.Intn(100000),
        Email: fmt.Sprintf("user%d@test.com", rand.Intn(9999)),
    }
}

for user := range take(done, repeatFn(done, randUser), 1000) {
    sendToAPI(user.(User))
}
```

**Why `repeatFn` + `take`:** You describe *what* to generate (the function) and *how many* you need (take), keeping the two concerns separate.

---

### 3. Polling an external API

```go
// Poll a health-check endpoint every second, take 10 readings
poll := func() any {
    resp, _ := http.Get("https://api.example.com/health")
    return resp.StatusCode
}

for code := range take(done, repeatFn(done, poll), 10) {
    fmt.Println("Status:", code)
    time.Sleep(time.Second)
}
```

**Why `done` is essential:** If the API goes down and you want to abort early, closing `done` stops the polling goroutine immediately — no extra cancellation logic needed.

---

### 4. Infinite retry with backoff

```go
attempt := 0
retry := func() any {
    attempt++
    err := doWork()
    if err != nil {
        time.Sleep(time.Duration(attempt) * 100 * time.Millisecond)
    }
    return err
}

// Keep retrying until success (nil error), max 5 attempts
for result := range take(done, repeatFn(done, retry), 5) {
    if result == nil {
        fmt.Println("Success!")
        break
    }
}
```

**Why this pattern:** `repeatFn` handles the infinite retry loop; `take` enforces the max-attempt limit. The logic for *what* to retry and *how many times* stays cleanly separated.

---

## Summary

| Function | Type | What it does |
|---|---|---|
| `repeat` | Generator | Cycles through a fixed list of values infinitely |
| `repeatFn` | Generator | Calls a function infinitely, streams each result |
| `take` | Stage | Limits an infinite stream to exactly N values |
| `toString` | Stage | Converts `any` values to `string` via type assertion |

### Rules to remember

1. Generators return a channel — they are always the **first stage**.
2. `repeat` and `repeatFn` are **infinite** — always pair them with `take` (to bound output) **and** `done` (to stop the generator itself).
3. `take` uses `takeStream <- <-valueStream` to read and forward in one line.
4. Unbuffered channels create backpressure: `repeat` produces exactly `num` values, never more — it can't run ahead of `take`.
5. Use `any` in reusable stages and add a type-assertion stage when you need a specific type — or use generics (Go 1.18+) for type safety without the assertion.
6. Every stage closes its output channel with `defer close(...)` so the next stage's `range` exits naturally.
