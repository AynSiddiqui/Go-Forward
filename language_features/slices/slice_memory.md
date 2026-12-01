# Slice Memory in Go — `slice_memory.go`

## Overview

In Go, a **slice is not an array**. It is a lightweight descriptor that points to an underlying array. Understanding this distinction is critical because it determines whether mutations to a slice affect the original array or a completely new one.

A slice has three components:
- **Pointer** — points to the first element of the slice in the underlying array
- **Length** — number of elements the slice currently holds
- **Capacity** — number of elements from the slice's start to the end of the underlying array

```
Underlying Array:  [ 1 | 2 | 3 | 4 | 5 ]
                         ^
                         |
Slice s:           ptr --+   len=1   cap=4
```

When you `append` to a slice:
- If the new length **fits within capacity** → elements are written into the **original backing array**
- If the new length **exceeds capacity** → Go allocates a **new backing array**, copies existing data, and appends there

---

## Block 1 — Exceeding Capacity (New Backing Array)

```go
arr1 := [5]int{1, 2, 3, 4, 5}
s1 := arr1[1:2] // length=1, capacity=4
```

### What is happening?

`arr1` is a fixed-size array of 5 integers.
`s1` is a slice that starts at index 1 of `arr1` and ends at index 2 (exclusive).

```
arr1:  [ 1 | 2 | 3 | 4 | 5 ]
              ^   ^
              |   end of slice
              start of s1

s1:    ptr → arr1[1]   len=1   cap=4
```

- **Length = 1** → only `arr1[1]` (value `2`) is visible through `s1`
- **Capacity = 4** → from index 1 to the end of `arr1` (indices 1, 2, 3, 4)

### The Append

```go
s1 = append(s1, 99, 98, 97, 96)
```

We are appending **4 elements** to a slice of length 1 and capacity 4.
New required length = 1 + 4 = **5**, which **exceeds capacity (4)**.

### Why a new backing array is created

Go cannot fit 5 elements starting at `arr1[1]` because the array only has 4 slots from that point. So Go:
1. Allocates a **brand new array** (typically with doubled capacity)
2. Copies the existing element (`2`) into it
3. Appends `99, 98, 97, 96` into the new array
4. Returns a new slice header pointing to this new array

### The Proof

```go
if &s1[4] == &arr1[4] {
    fmt.Println("96 is stored in the original array")
} else {
    fmt.Println("96 is stored in a new backing array (not the original)")
}
```

`&s1[4]` is the memory address of the 5th element of `s1`.
`&arr1[4]` is the memory address of the last element of `arr1`.

Since they are **different addresses**, `96` lives in the new backing array, not in `arr1`.

### Key Takeaway

> When `append` exceeds capacity, the original array is **not fully modified**. The slice silently moves to a new memory location. The original array may be partially updated (elements within the old capacity range), but the overflow elements go elsewhere.

---

## Block 2 — Within Capacity (Original Array Modified)

```go
arr2 := [5]int{1, 2, 3, 4, 5}
s2 := arr2[1:4] // length=3, capacity=4
```

### What is happening?

`s2` is a slice starting at index 1 and ending at index 4 (exclusive).

```
arr2:  [ 1 | 2 | 3 | 4 | 5 ]
              ^           ^
              |           end of capacity
              start of s2

s2:    ptr → arr2[1]   len=3   cap=4
```

- **Length = 3** → `arr2[1]`, `arr2[2]`, `arr2[3]` (values `2, 3, 4`) are visible
- **Capacity = 4** → from index 1 to the end of `arr2` (indices 1, 2, 3, 4)

There is **1 unused slot** within the capacity: `arr2[4]`.

### The Append

```go
s2 = append(s2, 96)
```

We are appending **1 element** to a slice of length 3 and capacity 4.
New required length = 3 + 1 = **4**, which **fits within capacity (4)**.

### Why the original array is modified

Since there is room in the existing backing array, Go simply writes `96` directly into `arr2[4]` — the next available slot. No new allocation happens.

```
arr2 before:  [ 1 | 2 | 3 | 4 | 5 ]
arr2 after:   [ 1 | 2 | 3 | 4 | 96 ]  ← arr2[4] is overwritten!
```

### The Proof

```go
if &s2[3] == &arr2[4] {
    fmt.Println("96 is stored in the original array")
} else {
    fmt.Println("96 is stored in a new backing array (not the original)")
}
```

`&s2[3]` is the address of the 4th element of `s2` (the newly appended `96`).
`&arr2[4]` is the address of the last element of `arr2`.

Since they are the **same address**, `96` was written directly into `arr2`. The original array was silently mutated.

### Key Takeaway

> When `append` stays within capacity, Go writes directly into the original backing array. This can cause **unexpected mutations** if multiple slices share the same underlying array.

---

## Side-by-Side Comparison

| | Block 1 | Block 2 |
|---|---|---|
| Array | `arr1 := [5]int{1,2,3,4,5}` | `arr2 := [5]int{1,2,3,4,5}` |
| Slice | `arr1[1:2]` | `arr2[1:4]` |
| Length | 1 | 3 |
| Capacity | 4 | 4 |
| Elements appended | 4 (`99, 98, 97, 96`) | 1 (`96`) |
| New length after append | 5 | 4 |
| Exceeds capacity? | Yes (5 > 4) | No (4 == 4) |
| New backing array? | Yes | No |
| Original array mutated? | Partially | Yes (fully) |

---

## The Golden Rule

```
new_length = len(slice) + number_of_appended_elements

if new_length > cap(slice):
    → Go allocates a NEW backing array
    → Original array is NOT fully affected
    → The slice now points to a different memory location

if new_length <= cap(slice):
    → Go writes into the EXISTING backing array
    → Original array IS modified
    → All slices sharing this array see the change
```

---

## Real-World Use Cases

### 1. Parsing a network packet buffer

You receive a raw byte buffer from a TCP connection and slice it into header and body:

```go
buf := make([]byte, 1024) // full packet buffer
n, _ := conn.Read(buf)

header := buf[:20]       // first 20 bytes — the header
body   := buf[20:n]      // rest — the body

// DANGER: if you append to body and stay within cap(buf),
// you will overwrite bytes still in the original buffer.
// Use 3-index slice to prevent this:
body = buf[20:n:n]       // cap == len, any append forces a new allocation
```

**Why it matters:** In network code, the same buffer is often reused across reads. Accidentally sharing memory between a parsed packet and the next read causes silent data corruption.

---

### 2. Building a response in a web server

```go
func buildResponse(base []byte) []byte {
    // base comes from a pool — shared memory
    response := base[:0]                    // reuse the backing array
    response = append(response, header...) // safe: within cap
    response = append(response, body...)   // may or may not reallocate

    // If you return response and also return base to the pool,
    // the pool might hand base to another goroutine — now two goroutines
    // share the same backing array. Use copy() instead:
    out := make([]byte, len(response))
    copy(out, response)
    return out
}
```

**Why it matters:** Returning a slice that still points into a pooled buffer is a classic race condition in HTTP servers.

---

### 3. Sliding window over a data stream

```go
data := []int{10, 20, 30, 40, 50, 60}

// Process data in windows of 3
for i := 0; i+3 <= len(data); i++ {
    window := data[i : i+3 : i+3] // 3-index: cap == len
    process(window)
    // process() can safely append to window without touching data
}
```

**Why it matters:** Algorithms like moving averages, rolling checksums, or sliding-window compression all slice into a larger dataset. Capping the slice prevents the processing function from accidentally writing past the window boundary.

---

### 4. Reusing a buffer for encoding (within-capacity append)

```go
var buf []byte

for _, record := range records {
    buf = buf[:0]                    // reset length, keep capacity
    buf = appendRecord(buf, record)  // appends within existing cap (usually)
    writer.Write(buf)
}
```

**Why it matters:** This is the standard pattern for zero-allocation encoding loops (used in `encoding/json`, `encoding/binary`, etc.). The key insight is that `buf[:0]` keeps the backing array — so the first few appends stay within capacity and avoid allocation. Once you understand the capacity rule, you can write tight inner loops that never allocate.

---

## Why This Matters

This behavior is a common source of bugs in Go:

1. **Unintended sharing** — Two slices from the same array can overwrite each other's data if appends stay within capacity.
2. **Silent reallocation** — After a capacity-exceeding append, the slice no longer shares memory with the original array. Changes to one won't reflect in the other.
3. **Defensive slicing** — Use the 3-index slice `a[low:high:max]` to limit capacity and force a new allocation on the first append, preventing accidental mutation of the original array.

```go
// 3-index slice: limits capacity to prevent sharing
s := arr[1:2:2] // len=1, cap=1 — any append will allocate new memory
```
