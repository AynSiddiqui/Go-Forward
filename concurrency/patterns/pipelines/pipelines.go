package main

import "fmt"

// generator converts a static list of integers into a stream of values
// flowing through a channel. This is always the FIRST stage of a pipeline —
// it turns a batch of data into a channel that downstream stages can range over.
//
// How it works:
//   - Creates an unbuffered int channel (intStream)
//   - Starts a goroutine that sends each integer onto intStream one by one
//   - Returns intStream so the caller can read from it
//
// The select inside the goroutine has two cases:
//   - case <-done      : parent signalled cancellation — exit immediately
//   - case intStream<-i: send the value downstream — continue the loop
func generator(done <-chan any, integers ...int) <-chan int {
	intStream := make(chan int)

	go func() {
		defer close(intStream) // when this goroutine exits, close the channel
		// so the next stage's range loop terminates naturally

		for _, i := range integers {
			select {
			case <-done:
				return // cancellation signal received — stop sending
			case intStream <- i:
				// value sent successfully — move to the next one
			}
		}
	}()

	return intStream
}

// multiply reads integers from intStream, multiplies each by multiplier,
// and sends the results onto a new channel.
//
// This is a MIDDLE stage of the pipeline. It:
//   - Ranges over the incoming channel (intStream)
//   - For each value, either sends the result downstream or exits on done
//   - Closes its output channel when the input channel is exhausted or done fires
func multiply(done <-chan any, intStream <-chan int, multiplier int) <-chan int {
	multipliedStream := make(chan int)

	go func() {
		defer close(multipliedStream) // signal to the next stage that we are done

		for i := range intStream { // blocks here waiting for the next value
			select {
			case <-done:
				return // cancellation — stop processing
			case multipliedStream <- i * multiplier:
				// result sent downstream — wait for the next input
			}
		}
	}()

	return multipliedStream
}

// add reads integers from intStream, adds additive to each, and sends
// the results onto a new channel.
//
// Structurally identical to multiply — it is also a MIDDLE stage.
// The only difference is the operation performed on each value.
func add(done <-chan any, intStream <-chan int, additive int) <-chan int {
	addedStream := make(chan int)

	go func() {
		defer close(addedStream) // signal to the next stage that we are done

		for i := range intStream { // blocks here waiting for the next value
			select {
			case <-done:
				return // cancellation — stop processing
			case addedStream <- i + additive:
				// result sent downstream — wait for the next input
			}
		}
	}()

	return addedStream
}

func main() {
	// done is the cancellation channel shared by every stage.
	// Closing it at any point will cause all stages to exit cleanly.
	// defer close(done) ensures cleanup even if main exits early.
	done := make(chan any)
	defer close(done)

	// Stage 1 — generator: turns the list [1, 2, 3, 4] into a channel stream.
	intStream := generator(done, 1, 2, 3, 4)

	// Stages 2, 3, 4 — chained together:
	//
	//   intStream  →  multiply(×2)  →  add(+1)  →  multiply(×2)  →  pipeline
	//
	//   Input:  1   2   3   4
	//   ×2:     2   4   6   8
	//   +1:     3   5   7   9
	//   ×2:     6  10  14  18
	//
	// Each function call wraps the previous stage's output channel as its input.
	// All stages run concurrently — each one only waits for its own input/output.
	pipeline := multiply(done,
		add(done,
			multiply(done, intStream, 2), // stage 2: multiply by 2
			1),                           // stage 3: add 1
		2) // stage 4: multiply by 2

	// Final stage — range over the pipeline channel.
	// This blocks until each value arrives, then prints it.
	// When the last stage closes its channel, range exits automatically.
	for v := range pipeline {
		fmt.Println(v)
	}
}
