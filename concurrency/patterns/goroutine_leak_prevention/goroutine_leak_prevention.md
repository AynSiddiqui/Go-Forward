# Preventing Goroutine Leaks

## What is a Goroutine Leak?

A goroutine leak happens when a goroutine starts but **never exits**. It just sits there, stuck, consuming memory for the entire lifetime of the program.

Unlike regular variables, **goroutines are NOT garbage collected**. If you forget to stop one, it stays alive forever — or until the program exits.

---

## How Does a Goroutine Stop?

There are only 3 ways a goroutine can stop:

1. It **finishes its work** naturally.
2. It hits an **error** it cannot recover from.
3. It is **told to stop** by someone else.

The first two happen on their own. The third one — **we have to build ourselves**. This is what this pattern is about.

---

## The Golden Rule

> If you start a goroutine, you are responsible for being able to stop it.

---

## The Fix: The `done` Channel

The standard way to stop a goroutine is to pass it a **`done` channel**. When the parent wants to cancel the goroutine, it simply **closes** the `done` channel. The goroutine listens for this signal and exits cleanly.

```
Parent goroutine
    |
    |--- creates done channel
    |--- passes done to child goroutine
    |
    |--- later: close(done)  <-- signals the child to stop
                    |
                Child goroutine
                    |--- sees done is closed
                    |--- cleans up and exits
```

---

## Case 1: Leaky Reader

A **reader goroutine** reads values from a channel in a loop. The problem happens when the channel it reads from is `nil` or never gets any values — the goroutine blocks forever.

> A receive on a `nil` channel blocks **forever** — it is never ready. And a receive on an open channel that never gets a value also blocks. Either way, the reader is stuck with no way out.

### The Leak

```go
func leakyReader(strings <-chan string) <-chan any {
    completed := make(chan any)
    go func() {
        defer fmt.Println("leakyReader: doWork exited.") // never prints
        defer close(completed)
        for s := range strings { // blocks here forever if strings is nil
            fmt.Println(s)
        }
    }()
    return completed
}
```

**What happens in `main`:**
```go
leakyReader(nil) // pass nil — the goroutine starts but blocks forever
fmt.Println("Done (but goroutine is leaking).")
```

`range strings` on a nil channel **blocks forever**. The goroutine never exits. The `defer` never runs. Memory is wasted.

---

### The Fix

```go
func safeReader(done <-chan any, strings <-chan string) <-chan any {
    terminated := make(chan any)
    go func() {
        defer fmt.Println("safeReader: doWork exited.") // now this prints
        defer close(terminated)
        for {
            select {
            case s := <-strings:   // read a value if available
                fmt.Println(s)
            case <-done:           // exit if parent signals cancellation
                return
            }
        }
    }()
    return terminated
}
```

**What happens in `main`:**
```go
done1 := make(chan any)
terminated := safeReader(done1, nil)

go func() {
    time.Sleep(10 * time.Millisecond)
    fmt.Println("Canceling safeReader goroutine...")
    close(done1) // signal the goroutine to stop
}()

<-terminated // wait for the goroutine to fully exit
fmt.Println("Done.")
```

The `select` statement now listens on **two channels at once**:
- `strings` — do work if there's something to read
- `done` — exit immediately if the parent closes this

When `close(done1)` is called, the `case <-done` fires, `return` runs, and both `defer` statements execute — the goroutine exits cleanly.

**Output:**
```
Canceling safeReader goroutine...
safeReader: doWork exited.
Done.
```

---

## Case 2: Leaky Writer

A **writer goroutine** produces values and sends them into a channel. The problem happens when the consumer (the reader) stops reading — the goroutine blocks trying to send the next value with nobody to receive it.

> This is the mirror image of Case 1. There the goroutine was stuck **receiving**; here it is stuck **sending**. The `select` fix is the same shape either way — the only difference is which side of the `<-` the channel sits on.

### The Leak

```go
func leakyWriter() <-chan int {
    randStream := make(chan int)
    go func() {
        defer fmt.Println("leakyWriter: closure exited.") // never prints
        defer close(randStream)
        for {
            randStream <- rand.Int() // blocks here after consumer stops reading
        }
    }()
    return randStream
}
```

**What happens in `main`:**
```go
randStream1 := leakyWriter()
for i := 1; i <= 3; i++ {
    fmt.Printf("%d: %d\n", i, <-randStream1) // read only 3 values
}
// loop ends — nobody reads from randStream1 anymore
// the goroutine is now stuck trying to send the 4th value
fmt.Println("Done (but writer goroutine is leaking).")
```

After 3 reads, the consumer stops. The goroutine tries to send a 4th value but nobody is receiving — it blocks forever. The `defer` never runs.

---

### The Fix

```go
func safeWriter(done <-chan any) <-chan int {
    randStream := make(chan int)
    go func() {
        defer fmt.Println("safeWriter: closure exited.") // now this prints
        defer close(randStream)
        for {
            select {
            case randStream <- rand.Int(): // send a value if consumer is ready
            case <-done:                   // exit if parent signals cancellation
                return
            }
        }
    }()
    return randStream
}
```

**What happens in `main`:**
```go
done2 := make(chan any)
randStream2 := safeWriter(done2)

for i := 1; i <= 3; i++ {
    fmt.Printf("%d: %d\n", i, <-randStream2) // read 3 values
}
close(done2)                        // tell the goroutine to stop
time.Sleep(10 * time.Millisecond)   // give it time to clean up
fmt.Println("Done.")
```

Same `select` trick — the goroutine either sends a value OR exits when `done` is closed. After `close(done2)`, the goroutine exits and the `defer` prints the exit message.

**Output:**
```
1: 939709013072372380
2: 6690091173210638882
3: 6733938056844407299
safeWriter: closure exited.
Done.
```

---

## How `defer` Helps

Both fixed functions register two `defer`s for cleanup:

```go
defer fmt.Println("... exited.")  // registered FIRST — runs LAST
defer close(terminated)           // registered SECOND — runs FIRST
```

`defer` runs in **LIFO order** (last registered, first run), so when the goroutine returns, `close(terminated)` fires first and the print fires second.

Why the order matters: closing the return channel is what lets a caller blocked on `<-terminated` wake up. Doing it via `defer` guarantees the channel is closed **no matter how** the goroutine exits — whether it returns from the `done` case, finishes a `range`, or unwinds. You can never forget to signal completion.

---

## How to Spot a Leak

The `defer fmt.Println("... exited.")` lines in the examples are a deliberate trick: they only print when the goroutine actually exits. In the leaky versions that message **never appears** in the output — that missing line is your evidence the goroutine is still stuck.

For a hard number, `runtime.NumGoroutine()` reports how many goroutines are currently alive. A count that keeps climbing (or never returns to its baseline after work is "done") is the classic signature of a leak:

```go
leakyReader(nil)
fmt.Println(runtime.NumGoroutine()) // > 1 — the leaked goroutine is still counted
```

---

## Real-World Use Cases

### 1. HTTP handler with a background DB query (leaky writer scenario)

A handler starts a goroutine to query the DB, but the client disconnects before the result arrives:

```go
// LEAKY version
func handler(w http.ResponseWriter, r *http.Request) {
    results := make(chan Result)
    go func() {
        defer close(results)
        row := db.QueryRow("SELECT ...") // slow query
        var res Result
        row.Scan(&res)
        results <- res // BLOCKS if handler already returned
    }()

    select {
    case res := <-results:
        json.NewEncoder(w).Encode(res)
    case <-time.After(2 * time.Second):
        http.Error(w, "timeout", 504)
        // handler returns — goroutine is now stuck on results <- res forever
    }
}

// SAFE version
func handler(w http.ResponseWriter, r *http.Request) {
    done := make(chan struct{})
    defer close(done) // always fires when handler returns

    results := make(chan Result, 1) // buffered: goroutine never blocks on send
    go func() {
        row := db.QueryRow("SELECT ...")
        var res Result
        row.Scan(&res)
        select {
        case results <- res:
        case <-done: // handler already returned — exit cleanly
        }
    }()

    select {
    case res := <-results:
        json.NewEncoder(w).Encode(res)
    case <-time.After(2 * time.Second):
        http.Error(w, "timeout", 504)
    }
}
```

**Why this matters:** In a high-traffic server, each timed-out request leaks one goroutine. Under load, this can exhaust memory in minutes.

---

### 2. WebSocket message broadcaster (leaky reader scenario)

A goroutine reads from a WebSocket and forwards messages to a channel. If the channel consumer exits (e.g. the session ends), the reader goroutine blocks forever:

```go
// SAFE version
func readWebSocket(done <-chan any, conn *websocket.Conn) <-chan Message {
    out := make(chan Message)
    go func() {
        defer close(out)
        for {
            _, msg, err := conn.ReadMessage()
            if err != nil {
                return // connection closed
            }
            select {
            case out <- Message{Data: msg}:
            case <-done: // session ended — stop reading
                return
            }
        }
    }()
    return out
}

// In the session handler:
done := make(chan any)
defer close(done) // fires when session ends, stops the reader goroutine
messages := readWebSocket(done, conn)
```

**Why this matters:** A chat server with 10,000 connections that leaks one goroutine per disconnected session will accumulate thousands of stuck goroutines over time.

---

### 3. Background cache warmer (leaky writer scenario)

A goroutine continuously pre-fetches data into a cache. If the cache is shut down, the goroutine must stop:

```go
func cacheWarmer(done <-chan any, cache *Cache) {
    go func() {
        for {
            data := fetchFromDB() // always completes
            select {
            case <-done:
                fmt.Println("Cache warmer stopped.")
                return
            default:
                cache.Set(data.Key, data.Value)
            }
        }
    }()
}

// In main / service startup:
done := make(chan any)
cacheWarmer(done, myCache)

// On shutdown:
close(done) // stops the warmer goroutine cleanly
```

**Why this matters:** Without `done`, the warmer goroutine keeps running even after the cache is shut down — writing to a closed or nil cache and potentially panicking.

---

### 4. Detecting leaks in tests

Use `runtime.NumGoroutine()` before and after a test to catch leaks:

```go
func TestNoLeak(t *testing.T) {
    before := runtime.NumGoroutine()

    done := make(chan any)
    _ = safeWriter(done)
    close(done)
    time.Sleep(10 * time.Millisecond) // let goroutine exit

    after := runtime.NumGoroutine()
    if after > before {
        t.Errorf("goroutine leak: started with %d, ended with %d", before, after)
    }
}
```

**Why this matters:** Goroutine leaks are invisible in normal test output. This pattern makes them a hard test failure, catching them before they reach production.

---

## Summary

| Situation | Problem | Fix |
|---|---|---|
| Reader goroutine | Blocks on `range ch` when `ch` is nil or empty | Use `select` with `case <-done: return` |
| Writer goroutine | Blocks on `ch <- value` when nobody reads | Use `select` with `case <-done: return` |

### Rules to remember

1. Always pass a `done <-chan any` as the **first parameter** to any function that starts a goroutine.
2. Inside the goroutine, use a **`for { select { ... } }`** loop.
3. Always have a **`case <-done: return`** branch in the select.
4. The **parent closes `done`** — never the child.
5. Use **`defer close(returnChannel)`** so callers waiting on the return channel unblock automatically.
