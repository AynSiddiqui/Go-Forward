package main

import (
	"fmt"
	"math/rand"
)

// ---------------------------------------------------------------------------
// GENERATOR 1: repeat
//
// repeat sends the given values onto a channel in an infinite loop.
// It keeps cycling through the values forever until done is closed.
//
// Example: repeat(done, 1, 2) sends: 1, 2, 1, 2, 1, 2, ...
// ---------------------------------------------------------------------------
func repeat(done <-chan any, values ...any) <-chan any {
	valueStream := make(chan any)

	go func() {
		defer close(valueStream) // close stream when this goroutine exits

		for { // infinite outer loop — keeps cycling through values forever
			for _, v := range values {
				select {
				case <-done:
					return // cancellation received — stop immediately
				case valueStream <- v:
					// value sent — move to the next one
				}
			}
		}
	}()

	return valueStream
}

// ---------------------------------------------------------------------------
// GENERATOR 2: repeatFn
//
// repeatFn calls the given function fn infinitely and sends each result
// onto a channel. Useful for generating dynamic values like random numbers.
//
// Example: repeatFn(done, rand.Int) sends a new random int on every read.
// ---------------------------------------------------------------------------
func repeatFn(done <-chan any, fn func() any) <-chan any {
	valueStream := make(chan any)

	go func() {
		defer close(valueStream) // close stream when this goroutine exits

		for { // infinite loop — calls fn() and sends the result each iteration
			select {
			case <-done:
				return // cancellation received — stop immediately
			case valueStream <- fn():
				// fn() result sent — call fn() again on next iteration
			}
		}
	}()

	return valueStream
}

// ---------------------------------------------------------------------------
// PIPELINE STAGE: take
//
// take reads exactly num values from valueStream and then stops.
// It is used to limit an infinite generator to a finite number of values.
//
// Without take, repeat/repeatFn would run forever.
// With take, we get exactly the number of values we need.
// ---------------------------------------------------------------------------
func take(done <-chan any, valueStream <-chan any, num int) <-chan any {
	takeStream := make(chan any)

	go func() {
		defer close(takeStream) // close stream when this goroutine exits

		for i := 0; i < num; i++ { // loop exactly num times then stop
			select {
			case <-done:
				return // cancellation received — stop immediately
			case takeStream <- <-valueStream:
				// read one value from valueStream and forward it downstream
				// <-valueStream reads from the input
				// takeStream <- sends it to the output
			}
		}
	}()

	return takeStream
}

// ---------------------------------------------------------------------------
// PIPELINE STAGE: toString
//
// toString performs a type assertion on each value coming from valueStream,
// converting it from `any` to `string`.
//
// This is how you move from a generic pipeline (any) back to a typed one.
// Place this stage wherever you need to work with a specific type.
// ---------------------------------------------------------------------------
func toString(done <-chan any, valueStream <-chan any) <-chan string {
	stringStream := make(chan string)

	go func() {
		defer close(stringStream) // close stream when this goroutine exits

		for v := range valueStream { // range exits when valueStream is closed
			select {
			case <-done:
				return // cancellation received — stop immediately
			case stringStream <- v.(string):
				// assert the value is a string and send it downstream
			}
		}
	}()

	return stringStream
}

func main() {
	done := make(chan any)
	defer close(done) // always close done on exit to clean up all goroutines

	// -----------------------------------------------------------------------
	// Example 1: repeat + take
	//
	// repeat(done, 1) generates: 1, 1, 1, 1, 1, ... (infinite)
	// take(..., 10)   limits it to exactly 10 values
	//
	// Because repeat blocks on each send until take reads it,
	// only 10 values are ever actually generated — very efficient.
	// -----------------------------------------------------------------------
	fmt.Println("=== Example 1: repeat + take ===")
	for num := range take(done, repeat(done, 1), 10) {
		fmt.Printf("%v ", num)
	}
	fmt.Println()

	// -----------------------------------------------------------------------
	// Example 2: repeatFn + take
	//
	// repeatFn calls rand.Int() on every read — generates a new random
	// integer each time. take limits it to 5 values.
	// -----------------------------------------------------------------------
	fmt.Println("\n=== Example 2: repeatFn + take (random ints) ===")
	randFn := func() any { return rand.Int() }
	for num := range take(done, repeatFn(done, randFn), 5) {
		fmt.Println(num)
	}

	// -----------------------------------------------------------------------
	// Example 3: repeat + take + toString
	//
	// repeat cycles through "I" and "am." infinitely.
	// take limits it to 5 values: "I", "am.", "I", "am.", "I"
	// toString converts each any value to a typed string.
	// We then concatenate them into a message.
	// -----------------------------------------------------------------------
	fmt.Println("\n=== Example 3: repeat + take + toString ===")
	var message string
	for token := range toString(done, take(done, repeat(done, "I", "am."), 5)) {
		message += token
	}
	fmt.Printf("message: %s\n", message)
}
