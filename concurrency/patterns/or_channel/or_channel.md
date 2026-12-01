# The Or-Channel Pattern

## What Problem Does It Solve?

Imagine you have multiple signals that can cancel a goroutine:
- A timeout fires
- A user presses cancel
- A parent goroutine shuts down

Each of these is a separate `done` channel. You want your goroutine to stop when **any one of them** fires — not all of them.

The naive approach is to write a `select` with one case per channel:

```go
select {
case <-timeout:
case <-userCancel:
case <-parentShutdown:
}
```

This works fine when you know the number of channels at compile time. But what if you don't know how many channels you'll have until the program is running? You can't write a `select` with a dynamic number of cases.

The **or-channel pattern** solves this. It takes **any number of channels** and combines them into **one single channel** that closes as soon as the first input channel closes.

```
channel A --|
channel B --|---> or() ---> one combined channel
channel C --|
```

---

## How It Works — Step by Step

The `or` function is recursive. Here is how it handles different inputs:

### Step 1: Base Cases (no recursion needed)

```
0 channels passed in  →  return nil  (nothing to combine)
1 channel passed in   →  return it directly  (no work needed)
```

### Step 2: Two Channels

For exactly 2 channels, a goroutine runs a plain `select` waiting for either to close. Whichever closes first, the goroutine returns and `defer close(orDone)` fires.

```
channels[0] --|
              |--> select --> goroutine exits --> close(orDone)
channels[1] --|
```

No recursion needed — a 2-case select is enough. This is a small optimisation that avoids one extra recursive call.

### Step 3: Three or More Channels (Recursion)

For 3+ channels, a `select` with N cases would be impossible to write generically. Instead the function:

1. Selects directly on the **first 3 channels**
2. Bundles the **remaining channels plus `orDone`** into a recursive `or()` call
3. Uses that recursive call's result as the **4th case** in the select

This gives a fixed 4-case `select` no matter how many channels were passed in. Under the hood it builds a **tree of goroutines**:

```
or(A, B, C, D, E, F, G)
    |
    select on A, B, C, or(D, E, F, G, orDone₁)
                              |
                              select on D, E, F, or(G, orDone₁, orDone₂)
                                                      |
                                                      select on G, orDone₁, orDone₂
```

Each recursive call appends its parent's `orDone` to the list. Deeper levels therefore see one `orDone` per ancestor — but that's fine, because closing **any** of them makes the level exit.

When any leaf channel (A through G) closes, the signal bubbles up the tree. Each goroutine exits, closes its own `orDone`, which unblocks the parent, all the way to the top.

### Why is `orDone` passed into the recursive call?

When a channel at the top of the tree fires (say channel A), the top goroutine returns and its `orDone` closes. But the deeper goroutines are still blocked on their own `select` — they have no idea the top already won.

By passing `orDone` down, those deeper goroutines gain an extra `case <-orDone` to unblock on. When the top fires, the closure cascades **downward** through the tree via `orDone`, so no goroutine is left hanging. This is what prevents leaks inside the recursion itself.

---

## The Code

```go
var or func(channels ...<-chan any) <-chan any

func init() {
    or = func(channels ...<-chan any) <-chan any {
        if len(channels) == 0 {
            return nil
        }
        if len(channels) == 1 {
            return channels[0]
        }

        orDone := make(chan any)
        go func() {
            defer close(orDone)

            if len(channels) == 2 {
                select {
                case <-channels[0]:
                case <-channels[1]:
                }
                return
            }

            select {
            case <-channels[0]:
            case <-channels[1]:
            case <-channels[2]:
            case <-or(append(channels[3:], orDone)...):
            }
        }()

        return orDone
    }
}
```

**Why `var` + `init()`?** Go doesn't allow a plain assignment like `or = func(...){...}` at the package level — only declarations. But `or` needs to call itself, so the variable must exist *before* the function body is written. Declaring it with `var` and assigning inside `init()` is the standard workaround for a recursive package-level function value.

**What each block does:**

1. **Base cases** (`len == 0` / `== 1`) — no goroutine, no channel to create. Return `nil` or the single channel unchanged.
2. **`orDone := make(chan any)`** — the composite channel returned to the caller. It closes exactly when the goroutine returns, via `defer close(orDone)`.
3. **2-channel fast path** — a plain 2-case `select` inside the goroutine. Skips the recursive call.
4. **General case (3+)** — `select` on the first 3 channels directly, plus a 4th case that receives from the recursive call on `channels[3:]` + `orDone`. This keeps the `select` at a fixed 4 cases regardless of input size.

---

## The `sig` Helper

```go
func sig(after time.Duration) <-chan any {
    c := make(chan any)
    go func() {
        defer close(c) // closing = the signal firing
        time.Sleep(after)
    }()
    return c
}
```

`sig` simulates a real-world cancellation signal. It returns a channel that **closes automatically** after the given duration. Closing a channel is how Go signals "this event happened": any `<-` receive on that channel unblocks and returns the zero value. `or` uses exactly this — it doesn't care about the values a channel might carry, only about the close.

---

## The Main Example

```go
<-or(
    sig(2*time.Hour),   // would fire after 2 hours
    sig(5*time.Minute), // would fire after 5 minutes
    sig(1*time.Second), // fires after 1 second  <-- wins
    sig(1*time.Hour),   // would fire after 1 hour
    sig(1*time.Minute), // would fire after 1 minute
)
```

Five channels are passed in. `or()` builds a tree of goroutines watching all of them. The `1*time.Second` channel closes first. Its signal bubbles up the tree, closing the composite channel returned by `or()`. The `<-or(...)` unblocks and the program continues.

**Output:**
```
=== Or-Channel Example ===
Waiting for the first channel to close out of 5...
done after 1.001s
```

Two kinds of goroutines are still alive at that point:

- **The `sig` goroutines** for the 4 slower channels — each is blocked on `time.Sleep`. They aren't in the `or` tree, so `orDone` can't touch them. They only stop when the program exits (or their `Sleep` returns naturally).
- **The recursive `or` goroutines** deeper in the tree — these *do* get cleaned up by the `orDone` cascade described above, so no leak inside the pattern itself.

If you needed the `sig` producers to shut down too, you would add your own `done` channel inside `sig` — the or-channel pattern only manages the *combining* layer.

---

## Goroutine Cost

For `N` input channels, the `or` tree creates roughly `N/2` goroutines. Empirically: `N=2` → 1, `N=3` → 1, `N=4` → 2, `N=5` → 2, `N=6` → 3, `N=7` → 3. Each recursion level peels off up to 3 channels and adds at most one goroutine, so growth is linear and bounded.

This is negligible in practice — goroutines are cheap (a few KB of stack each). Only worry about the count if you're combining thousands of channels, in which case `context` is almost certainly the better tool.

---

## Real-World Use Cases

### 1. Request timeout + user cancellation

An HTTP handler should stop work if either the request times out OR the client disconnects:

```go
func handleRequest(w http.ResponseWriter, r *http.Request) {
    timeout := sig(5 * time.Second)       // hard deadline
    clientGone := r.Context().Done()      // client disconnected

    // Convert context Done (chan struct{}) to chan any for or()
    clientGoneAny := make(chan any)
    go func() { <-clientGone; close(clientGoneAny) }()

    cancel := or(timeout, clientGoneAny)

    result := doExpensiveWork(cancel)
    if result == nil {
        http.Error(w, "cancelled", 499)
        return
    }
    w.Write(result)
}
```

**Why or-channel:** The work should stop on *either* condition. Without `or`, you'd need a nested `select` or a `context` — `or` lets you combine arbitrary `done` channels from different sources.

---

### 2. First-response-wins across multiple services

Query three data sources (cache, primary DB, replica DB) and use whichever responds first:

```go
cacheReady    := queryCache(done, key)
primaryReady  := queryPrimary(done, key)
replicaReady  := queryReplica(done, key)

firstDone := or(cacheReady, primaryReady, replicaReady)
<-firstDone
// use whichever result arrived first
```

**Why or-channel:** This is the "hedged request" pattern — fire multiple requests and take the fastest. `or` gives you a single channel that fires the moment any one of them completes.

---

### 3. Microservice shutdown coordination

A service has multiple subsystems (HTTP server, gRPC server, background worker). You want to shut down when *any* of them signals it's done:

```go
httpDone    := startHTTPServer(done)
grpcDone    := startGRPCServer(done)
workerDone  := startBackgroundWorker(done)

// If any subsystem exits (crash or clean shutdown), stop everything
<-or(httpDone, grpcDone, workerDone)
close(done) // cascade shutdown to all remaining subsystems
fmt.Println("Service shutting down")
```

**Why or-channel:** You don't know which subsystem will exit first. `or` lets you react to whichever one does, without polling or a separate goroutine per subsystem.

---

### 4. Combining multiple rate-limit signals

A worker should pause when *any* rate limiter says to stop:

```go
globalLimit  := globalRateLimiter.Done()   // global API quota
perUserLimit := userRateLimiter.Done()     // per-user quota
burstLimit   := burstLimiter.Done()        // burst protection

// Stop processing when any limit is hit
<-or(globalLimit, perUserLimit, burstLimit)
fmt.Println("Rate limit hit, backing off...")
time.Sleep(backoffDuration)
```

**Why or-channel:** Each limiter is an independent signal. `or` collapses them into one channel — the caller doesn't need to know which limit fired, only that *some* limit fired.

---

## Summary

| Input | What `or()` does |
|---|---|
| 0 channels | Returns `nil` |
| 1 channel | Returns it directly |
| 2 channels | 1 goroutine, plain `select` |
| 3+ channels | Recursive tree of goroutines, ~N/2 total |

### Rules to remember

1. `or()` returns a channel that closes when **any** input channel closes.
2. It works for **any number** of channels — even unknown at compile time.
3. `orDone` is passed into recursive calls so the **entire tree cleans up** when the first signal fires.
4. Use this pattern at **module boundaries** where multiple cancellation sources exist.
5. For simpler cases, the `context` package (`context.WithCancel`, `context.WithTimeout`) is an alternative.
