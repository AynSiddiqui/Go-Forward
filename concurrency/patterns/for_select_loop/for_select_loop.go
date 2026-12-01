package main

import (
	"fmt"
	"time"
)

// -----------------------------------------------------------------------
// Pattern 1: Sending Iteration Variables Out on a Channel
//
// Converts a slice into a stream of values sent over a channel.
// The done channel allows the caller to cancel the stream at any time.
// The goroutine exits cleanly when done is closed, and defers close(stream)
// so the consumer's range loop terminates naturally.
// -----------------------------------------------------------------------
func streamStringsFromSlice(done <-chan struct{}) <-chan string {
	stream := make(chan string)
	go func() {
		defer close(stream)
		for _, s := range []string{"a", "b", "c"} {
			select {
			case <-done:
				// Caller signalled cancellation — stop sending
				return
			case stream <- s:
				// Send the current value to the consumer
			}
		}
	}()
	return stream
}

// -----------------------------------------------------------------------
// Pattern 2A: Infinite Loop — Work Outside the Select (Variation A)
//
// The select is kept minimal: it only checks the done channel.
// If done is not closed, the empty default case exits the select immediately
// and the actual work happens in the loop body below the select.
// This makes it clear that the select is purely a cancellation check.
// -----------------------------------------------------------------------
func doubleValuesWithExternalWork(done <-chan struct{}, items []int) <-chan int {
	results := make(chan int)
	go func() {
		defer close(results)
		for i := 0; i < len(items); i++ {
			// Check for cancellation before doing any work
			select {
			case <-done:
				return
			default:
				// done is not closed — proceed to work below
			}

			// Work lives outside the select for clarity
			results <- items[i] * 2
		}
	}()
	return results
}

// -----------------------------------------------------------------------
// Pattern 2B: Infinite Loop — Work Inside the Default Clause (Variation B)
//
// The work is embedded directly inside the default clause of the select.
// When done is not closed, the default clause runs immediately.
// This is functionally identical to Pattern 2A — the difference is purely
// stylistic: all logic is contained within the select block.
// -----------------------------------------------------------------------
func tripleValuesWithInternalWork(done <-chan struct{}, items []int) <-chan int {
	results := make(chan int)
	go func() {
		defer close(results)
		for i := 0; i < len(items); i++ {
			select {
			case <-done:
				// Caller signalled cancellation — stop working
				return
			default:
				// Work lives inside the default clause
				results <- items[i] * 3
			}
		}
	}()
	return results
}

func main() {
	// -------------------------------------------------------------------
	// Demonstrate Pattern 1: Stream strings from a slice via a channel
	// -------------------------------------------------------------------
	fmt.Println("=== Pattern 1: Sending Iteration Variables on a Channel ===")

	done1 := make(chan struct{})
	defer close(done1) // ensure cleanup if main exits early

	stream := streamStringsFromSlice(done1)
	for s := range stream {
		fmt.Println("  received:", s)
	}

	// -------------------------------------------------------------------
	// Demonstrate Pattern 2A: Work outside the select block
	// -------------------------------------------------------------------
	fmt.Println("\n=== Pattern 2A: Infinite Loop — Work Outside Select ===")

	done2 := make(chan struct{})
	defer close(done2)

	for result := range doubleValuesWithExternalWork(done2, []int{1, 2, 3}) {
		fmt.Println("  doubled:", result)
	}

	// -------------------------------------------------------------------
	// Demonstrate Pattern 2B: Work inside the default clause
	// -------------------------------------------------------------------
	fmt.Println("\n=== Pattern 2B: Infinite Loop — Work Inside Default Clause ===")

	done3 := make(chan struct{})
	defer close(done3)

	for result := range tripleValuesWithInternalWork(done3, []int{1, 2, 3}) {
		fmt.Println("  tripled:", result)
	}

	// Allow deferred closes to propagate before exit
	time.Sleep(10 * time.Millisecond)
}
