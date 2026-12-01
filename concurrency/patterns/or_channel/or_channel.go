package main

import (
	"fmt"
	"time"
)

// or takes any number of channels and returns a single new channel.
// The returned channel closes as soon as ANY of the input channels close.
//
// Why var + init()?
// Go does not allow a plain assignment (or = func(...){...}) at the package
// level — only declarations are allowed there. But we need or to call itself
// recursively, which means the variable must already exist before the function
// body is defined. The solution is:
//   1. Declare the variable at package level with var.
//   2. Assign the function body inside init(), which runs once at startup.
var or func(channels ...<-chan any) <-chan any

func init() {
	or = func(channels ...<-chan any) <-chan any {

		// Base case 1: no channels passed in — nothing to combine, return nil.
		if len(channels) == 0 {
			return nil
		}

		// Base case 2: only one channel — no need to combine, return it directly.
		if len(channels) == 1 {
			return channels[0]
		}

		// For 2 or more channels we create a new "composite" channel called orDone.
		// We start a goroutine that waits for ANY of the input channels to close.
		// When one closes, the goroutine exits and defer close(orDone) fires,
		// which closes the composite channel and notifies the caller.
		orDone := make(chan any)

		go func() {
			// When this goroutine exits (for any reason), close orDone.
			// This is what signals the caller that one of the channels fired.
			defer close(orDone)

			// Optimisation for exactly 2 channels:
			// A simple select is enough — no recursion needed.
			if len(channels) == 2 {
				select {
				case <-channels[0]: // channel 0 closed first
				case <-channels[1]: // channel 1 closed first
				}
				return
			}

			// For 3 or more channels:
			// We select on the first 3 channels directly, and for the rest
			// we call or() recursively. The recursive call bundles channels[3:]
			// into another composite channel, so we only ever need 4 cases in
			// this select — no matter how many channels were passed in.
			//
			// We also pass orDone into the recursive call. This is important:
			// if THIS goroutine exits first (because channels[0..2] fired),
			// the recursive goroutines down the tree also need to know to stop.
			// Passing orDone lets them detect that and exit cleanly.
			select {
			case <-channels[0]:
			case <-channels[1]:
			case <-channels[2]:
			case <-or(append(channels[3:], orDone)...): // recursive: rest of the channels
			}
		}()

		return orDone
	}
}

// sig creates a channel that closes automatically after the given duration.
// It simulates a real-world event like a timeout or a cancellation signal.
func sig(after time.Duration) <-chan any {
	c := make(chan any)
	go func() {
		defer close(c) // closing the channel is the "signal"
		time.Sleep(after)
	}()
	return c
}

func main() {
	fmt.Println("=== Or-Channel Example ===")
	fmt.Println("Waiting for the first channel to close out of 5...")

	start := time.Now()

	// We pass 5 channels with different timeouts.
	// or() will return a single channel that closes as soon as the
	// shortest one (1 second) closes — the rest are ignored.
	<-or(
		sig(2*time.Hour),  // would fire after 2 hours
		sig(5*time.Minute), // would fire after 5 minutes
		sig(1*time.Hour),  // would fire after 1 hour
		sig(1*time.Minute), // would fire after 1 minute
		sig(1*time.Second), // fires after 1 second  <-- wins
	)

	fmt.Printf("done after %v\n", time.Since(start))
	// Output: done after ~1s
}
