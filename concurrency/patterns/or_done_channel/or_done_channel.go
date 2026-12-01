// The or-done channel pattern: how to read from a channel that someone else
// owns, without leaking a goroutine when your work is cancelled.
//
// The problem: "for v := range c" has no way out. It ends only when c is
// closed. If c belongs to code that never closes it, the loop waits forever.
//
// The fix: wrap c with orDone. The wrapper watches c and a done channel at the
// same time, so the loop always has a way to stop.
//
// Run it:
//
//	go run or_done_channel.go
//
// The four examples build on each other:
//
//  1. the source closes on its own   → loop ends normally
//  2. done is closed first           → loop still ends
//  3. break inside an orDone loop    → leaks a goroutine and loses a value
//  4. the same loop, fixed           → nothing leaked, nothing lost
package main

import (
	"fmt"
	"runtime"
	"time"
)

// -----------------------------------------------------------------------------
// The pattern
// -----------------------------------------------------------------------------

// orDone copies values from c into a new channel that also listens to done.
//
// You can write this by hand at every read, with a for loop, a select, and a
// labelled break. It works, but it is a lot of noise, and it gets worse inside
// nested loops. orDone writes it once so the caller does not have to.
//
// The returned channel gives you the same values as c, and closes when EITHER
// c closes OR done closes. So the caller gets a plain range loop back:
//
//	for v := range orDone(done, c) { ... }
//
// Three things to remember:
//   - orDone closes only the channel it returns. It never closes c.
//   - It stops YOUR reading. Whatever writes into c keeps running.
//   - Every call starts a goroutine, so do not call it inside a hot loop.
func orDone(done, c <-chan any) <-chan any {
	valStream := make(chan any)

	go func() {
		// This runs on every return below, and closing valStream is what ends
		// the caller's range loop. Without it the caller waits forever.
		defer close(valStream)

		for {
			// Wait for whichever happens first: cancellation, or a value.
			select {
			case <-done:
				// Cancelled, so stop reading.
				return

			case v, ok := <-c:
				if !ok {
					// c is closed, so there is nothing left to pass on.
					return
				}

				// Passing the value on can block, because the caller may be
				// slow or may have stopped reading. So this send needs the
				// same done check as the receive above. Writing a plain
				// "valStream <- v" here is the classic bug: this goroutine
				// would sit on that send forever once the caller walks away.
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

// -----------------------------------------------------------------------------
// Helpers standing in for channels owned by other parts of a system
// -----------------------------------------------------------------------------

// producer waits interval, sends a value, and repeats, then closes the channel.
// It knows nothing about any done channel, so stopping early is up to the caller.
func producer(interval time.Duration, values ...any) <-chan any {
	out := make(chan any)
	go func() {
		defer close(out)
		for _, v := range values {
			time.Sleep(interval)
			out <- v
		}
	}()
	return out
}

// neverClosingProducer is the worst case orDone was built for: a source that is
// slow and never closes, like a subscription from a third-party library.
// Ranging over it directly would wait 10s for each value, and then wait forever.
//
// Its goroutine is left running on purpose when main returns. That is the point
// of example 2: orDone protects the reader, not the writer.
func neverClosingProducer() <-chan any {
	out := make(chan any)
	go func() {
		for i := 0; ; i++ {
			time.Sleep(10 * time.Second)
			out <- i
		}
	}()
	return out
}

// countGoroutines pauses briefly, so goroutines that are about to finish get the
// chance to, then counts what is still running. Examples 3 and 4 use it to show
// the leak as a number instead of just claiming it exists.
func countGoroutines() int {
	time.Sleep(50 * time.Millisecond)
	return runtime.NumGoroutine()
}

// -----------------------------------------------------------------------------
// Example 1: the source closes on its own
// -----------------------------------------------------------------------------

// The normal case. done is never closed here, so the loop ends for the other
// reason: producer closes its channel, orDone sees ok == false, returns, and
// closes valStream.
//
// Look at how little the caller has to do. It reads like an everyday range
// loop, and it can already be cancelled the moment anyone closes done.
func exampleSourceCloses() {
	fmt.Println("=== 1. Source channel closes by itself ===")

	done := make(chan any)
	defer close(done) // frees the wrapper goroutine when we return

	for val := range orDone(done, producer(50*time.Millisecond, "a", "b", "c")) {
		fmt.Println("  received:", val)
	}

	fmt.Println("  loop ended because the source closed")
}

// -----------------------------------------------------------------------------
// Example 2: done fires before the source closes
// -----------------------------------------------------------------------------

// This is why the pattern exists. The source is slow and never closes, so a
// plain range loop would wait forever. Closing done lets us walk away from the
// read, and the loop ends quickly even though the source never finds out.
func exampleDoneFiresFirst() {
	fmt.Println("=== 2. Cancelled before the source produces anything ===")

	done := make(chan any)
	slow := neverClosingProducer()

	// Cancel at 200ms, long before the source's first value at 10s.
	go func() {
		time.Sleep(200 * time.Millisecond)
		fmt.Println("  closing done to cancel the read")
		close(done)
	}()

	start := time.Now()
	for val := range orDone(done, slow) {
		fmt.Println("  received:", val) // never reached
	}

	fmt.Printf("  loop ended after %v, source still open\n",
		time.Since(start).Round(10*time.Millisecond))
}

// -----------------------------------------------------------------------------
// Example 3: the trap — breaking out of an orDone loop
// -----------------------------------------------------------------------------

// orDone lets you cancel a read. It does NOT make break safe. The nested loop
// below looks fine and is wrong in two ways.
//
// chanB is created once, but orDone(done, chanB) is called again on every pass
// of the outer loop. So each pass starts a new wrapper reading the same source:
//
//	A=1  wrapper #1 passes on "x", the body prints, then break walks away.
//	     #1 keeps going, reads "y", and sits on its send forever. "y" is lost.
//	A=2  wrapper #2 reads what is next, which is "z", not "y".
//	A=3  wrapper #3 finds chanB empty and closed, so the body never runs.
//
// That is why the output shows A=1/x and A=2/z, "y" never appears, and A=3
// prints nothing at all. Wrapper #1 stays stuck until done closes, which here
// means the end of the program. In a long-running service, one wrapper gets
// stuck on every pass and the count keeps climbing.
func exampleBreakLeaks() {
	fmt.Println("=== 3. ANTI-PATTERN: break inside an orDone loop ===")

	before := countGoroutines()

	done := make(chan any)
	chanA := producer(30*time.Millisecond, 1, 2, 3)
	chanB := producer(30*time.Millisecond, "x", "y", "z")

	for valA := range orDone(done, chanA) {
		for valB := range orDone(done, chanB) {
			fmt.Printf("  A=%v B=%v\n", valA, valB)
			break // walks away while the wrapper is mid-send
		}
	}

	fmt.Printf("  note: \"y\" never appeared, and A=3 printed nothing\n")
	fmt.Printf("  leaked goroutines while done is open: %d\n", countGoroutines()-before)

	// Closing done is what finally frees the stuck wrapper. The value it was
	// holding is still lost.
	close(done)
	fmt.Printf("  leaked goroutines after close(done): %d\n", countGoroutines()-before)
}

// -----------------------------------------------------------------------------
// Example 4: the fix — give the loop that leaves early its own done channel
// -----------------------------------------------------------------------------

// Same loop as example 3, with one change: the inner loop gets its own done
// channel and closes it before leaving. That frees its wrapper straight away,
// instead of leaving it stuck on a send until the outer done closes.
//
// Now every value arrives, in order, and nothing leaks.
//
// Two other ways to fix it:
//   - Read the inner loop to the end instead of breaking. No extra channel.
//   - Create chanB inside the outer loop, if each outer value should get its
//     own fresh stream. orDone only passes along what it reads; it cannot
//     rewind a channel or hand the same values to two loops.
func exampleBreakDoneRight() {
	fmt.Println("=== 4. FIXED: give the early-exiting loop its own done ===")

	before := countGoroutines()

	done := make(chan any)
	defer close(done)

	chanA := producer(30*time.Millisecond, 1, 2, 3)
	chanB := producer(30*time.Millisecond, "x", "y", "z")

	for valA := range orDone(done, chanA) {
		inner := make(chan any)
		for valB := range orDone(inner, chanB) {
			fmt.Printf("  A=%v B=%v\n", valA, valB)
			close(inner) // stop this wrapper before leaving the loop
			break
		}
	}

	fmt.Printf("  every value delivered in order, leaked goroutines: %d\n",
		countGoroutines()-before)
}

func main() {
	exampleSourceCloses()
	fmt.Println()

	exampleDoneFiresFirst()
	fmt.Println()

	exampleBreakLeaks()
	fmt.Println()

	exampleBreakDoneRight()
}
