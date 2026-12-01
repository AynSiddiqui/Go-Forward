// The tee-channel pattern: split one channel into two so that two separate
// parts of your code each receive every value.
//
// Named after the Unix tee command, which reads from stdin and writes to both
// stdout and a file at the same time.
//
// The problem: a channel can only be read once. If two goroutines both range
// over the same channel, each value goes to whichever one happens to receive
// first — they compete, they do not share.
//
// The fix: wrap the source with tee. It reads each value once and sends it to
// both output channels before moving on.
//
// Run it:
//
//	go run tee_channel.go
//
// The four examples build on each other:
//
//  1. basic split          → both outputs receive every value
//  2. done fires early     → both outputs stop cleanly
//  3. slow consumer        → the fast one is held back (tight coupling)
//  4. real-world use case  → execute a command and audit-log it at the same time
package main

import (
	"fmt"
	"time"
)

// -----------------------------------------------------------------------------
// The pattern
// -----------------------------------------------------------------------------

// orDone is copied here so this file runs standalone.
// See the or_done_channel pattern for a full explanation.
func orDone(done, c <-chan any) <-chan any {
	valStream := make(chan any)
	go func() {
		defer close(valStream)
		for {
			select {
			case <-done:
				return
			case v, ok := <-c:
				if !ok {
					return
				}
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

// tee reads every value from in and sends it to both returned channels.
//
// Both outputs receive the same values in the same order. Neither output can
// skip ahead: tee does not move to the next value until both channels have
// accepted the current one.
//
// That tight coupling is intentional. If one consumer is slow, the other
// waits. If you need them to run at different speeds, add a buffer or a
// goroutine between tee and the slow consumer.
//
// Closing done stops the loop and closes both output channels.
func tee(done <-chan any, in <-chan any) (<-chan any, <-chan any) {
	out1 := make(chan any)
	out2 := make(chan any)

	go func() {
		defer close(out1)
		defer close(out2)

		for val := range orDone(done, in) {
			// Shadow out1 and out2 so we can nil them inside the loop
			// without affecting the outer variables.
			var out1, out2 = out1, out2

			// Send val to both channels. We use two iterations of the same
			// select so that neither send blocks the other: once a channel
			// has received the value, we nil it so the select skips it on
			// the next iteration.
			for i := 0; i < 2; i++ {
				select {
				case <-done:
					return
				case out1 <- val:
					out1 = nil // already sent; skip on next iteration
				case out2 <- val:
					out2 = nil // already sent; skip on next iteration
				}
			}
		}
	}()

	return out1, out2
}

// -----------------------------------------------------------------------------
// Helpers
// -----------------------------------------------------------------------------

// repeat sends values in a round-robin loop until done closes.
func repeat(done <-chan any, values ...any) <-chan any {
	out := make(chan any)
	go func() {
		defer close(out)
		for {
			for _, v := range values {
				select {
				case <-done:
					return
				case out <- v:
				}
			}
		}
	}()
	return out
}

// take reads at most n values from in, then closes its output channel.
func take(done <-chan any, in <-chan any, n int) <-chan any {
	out := make(chan any)
	go func() {
		defer close(out)
		for i := 0; i < n; i++ {
			select {
			case <-done:
				return
			case v, ok := <-in:
				if !ok {
					return
				}
				select {
				case out <- v:
				case <-done:
					return
				}
			}
		}
	}()
	return out
}

// slowConsumer reads from c with a delay, simulating a slow downstream stage.
// start is the reference time used to print elapsed milliseconds.
func slowConsumer(done <-chan any, c <-chan any, delay time.Duration, label string, start time.Time) {
	for val := range orDone(done, c) {
		receivedAt := time.Since(start).Microseconds() // record when value was received
		time.Sleep(delay)
		printedAt := time.Since(start).Microseconds() // record when we actually print
		fmt.Printf("  [%s] received: %v  (received at %dµs, printed at %dµs)\n", label, val, receivedAt, printedAt)
	}
}

// -----------------------------------------------------------------------------
// Example 1: basic split — both outputs receive every value
// -----------------------------------------------------------------------------

// The straightforward case. tee reads 1, 2, 1, 2 from the source and sends
// each value to both out1 and out2. The caller reads them in lockstep.
func exampleBasicSplit() {
	fmt.Println("=== 1. Basic split: both outputs receive every value ===")

	done := make(chan any)
	defer close(done)

	// repeat(done, 1, 2) → 1, 2, 1, 2, ...
	// take(..., 4)       → 1, 2, 1, 2  (then closes)
	out1, out2 := tee(done, take(done, repeat(done, 1, 2), 4))

	// Read out1 and out2 together. Because tee sends to both before moving on,
	// <-out2 always has a value ready by the time we ask for it here.
	for val1 := range out1 {
		fmt.Printf("  out1: %v, out2: %v\n", val1, <-out2)
	}
}

// -----------------------------------------------------------------------------
// Example 2: done fires early — both outputs stop cleanly
// -----------------------------------------------------------------------------

// The source never closes on its own. Closing done after 150ms stops tee,
// which closes both out1 and out2, which ends both range loops.
func exampleDoneFiresFirst() {
	fmt.Println("=== 2. Cancelled early: both outputs stop cleanly ===")

	done := make(chan any)

	// repeat sends forever; take limits to 10, but done will fire first.
	out1, out2 := tee(done, take(done, repeat(done, "a", "b", "c"), 10))

	go func() {
		time.Sleep(150 * time.Millisecond)
		fmt.Println("  closing done")
		close(done)
	}()

	// Drain both channels together. The loop ends when out1 closes.
	for val1 := range out1 {
		fmt.Printf("  out1: %v, out2: %v\n", val1, <-out2)
	}

	fmt.Println("  both outputs closed after done fired")
}

// -----------------------------------------------------------------------------
// Example 3: slow consumer — the fast one is held back
// -----------------------------------------------------------------------------

// tee sends to both channels before moving on. If one consumer is slow, the
// other has to wait. This example makes that visible with microsecond timestamps.
//
// With 4 values and a 100ms sleep in out2's consumer, the output shows:
//   - out1 receives values 1, 2, 3 almost instantly (within microseconds)
//   - out1 receives value 4 only at ~100ms — held back waiting for out2
//   - out2 receives each value 100ms apart, paced by its own sleep
//
// Why does out1 get 1, 2, 3 instantly but then wait for 4?
//   - out2's orDone goroutine absorbs values from tee instantly and queues them
//     internally. It can hold at most one value at a time (unbuffered valStream).
//   - For value 1: orDone forwards to slowConsumer instantly (it is ready). Done.
//   - For value 2: orDone takes it from tee, tries to forward, but slowConsumer
//     is sleeping. orDone blocks. tee is unblocked (out2 took the value).
//   - For value 3: same — orDone is still blocked on value 2. tee tries to send
//     value 3 to out2 but orDone cannot take it. tee blocks here.
//   - out1 already printed 3 before tee blocked, because select picked out1 first.
//   - At ~100ms: slowConsumer wakes, takes value 1, orDone unblocks and forwards
//     value 2, tee unblocks and sends value 3 to orDone, then sends value 4.
//   - out1 receives value 4 at ~100ms — that is the tight coupling showing up.
//
// This is the main trade-off of the tee pattern. If you need independent
// speeds, buffer the slow channel or add a goroutine in front of it.
func exampleSlowConsumer() {
	fmt.Println("=== 3. Slow consumer: the fast one is held back ===")

	done := make(chan any)
	defer close(done)

	start := time.Now() // reference point for all elapsed time prints

	out1, out2 := tee(done, take(done, repeat(done, 1, 2, 3, 4), 4))

	// out2 is slow. out1 will be held back to the same pace.
	go slowConsumer(done, out2, 100*time.Millisecond, "slow out2", start)

	// out1 would be instant, but it can only go as fast as out2.
	for val := range orDone(done, out1) {
		fmt.Printf("  [fast out1] received: %v  (at %dµs)\n", val, time.Since(start).Microseconds())
	}

	// Give the slow consumer time to finish printing.
	time.Sleep(400 * time.Millisecond)
}

// -----------------------------------------------------------------------------
// Example 4: real-world use case — execute and audit-log at the same time
// -----------------------------------------------------------------------------

// A stream of user commands arrives on one channel. We want to:
//   - execute each command (out1 → executor)
//   - log each command for auditing (out2 → auditor)
//
// Without tee, we would have to read the channel once and manually send to
// both places, mixing routing logic with business logic. tee keeps them apart.
type command struct {
	user   string
	action string
}

func exampleExecuteAndAudit() {
	fmt.Println("=== 4. Real-world: execute commands and audit-log them ===")

	done := make(chan any)
	defer close(done)

	// Simulate a stream of incoming user commands.
	commands := make(chan any)
	go func() {
		defer close(commands)
		cmds := []command{
			{"alice", "deploy"},
			{"bob", "restart"},
			{"alice", "rollback"},
		}
		for _, c := range cmds {
			commands <- c
		}
	}()

	execCh, auditCh := tee(done, commands)

	// Executor: carries out the command.
	go func() {
		for val := range orDone(done, execCh) {
			c := val.(command)
			fmt.Printf("  [executor] running  %q for user %q\n", c.action, c.user)
		}
	}()

	// Auditor: records the command for compliance.
	for val := range orDone(done, auditCh) {
		c := val.(command)
		fmt.Printf("  [auditor]  logging  %q by user %q\n", c.action, c.user)
	}

	// Let the executor goroutine finish printing before we return.
	time.Sleep(50 * time.Millisecond)
}

func main() {
	exampleBasicSplit()
	fmt.Println()

	exampleDoneFiresFirst()
	fmt.Println()

	exampleSlowConsumer()
	fmt.Println()

	exampleExecuteAndAudit()
}
