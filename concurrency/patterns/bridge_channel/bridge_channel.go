// The bridge-channel pattern: consume a sequence of channels as if they were
// one unbroken stream of values.
//
// The problem: sometimes values arrive on a <-chan <-chan any — a channel of
// channels. Each inner channel is owned by a different goroutine or pipeline
// stage. Reading them one at a time with nested loops is cumbersome, and the
// caller has to know about the outer structure even though it only cares about
// the values inside.
//
// The fix: bridge reads each inner channel to completion in order, and forwards
// every value onto a single output channel. The caller sees one flat stream and
// never has to deal with the outer channel at all.
//
// Named after the idea of bridging a sequence of separate channels into one
// continuous flow — like connecting a series of pipes end to end.
//
// Run it:
//
//	go run bridge_channel.go
//
// The four examples build on each other:
//
//  1. basic bridge         → 10 channels, each with one value, flattened to 0..9
//  2. done fires early     → bridge stops cleanly mid-stream
//  3. variable-length      → inner channels carry different numbers of values
//  4. real-world use case  → restarting pipeline stages, each producing a new channel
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

// bridge destructures a channel of channels into a single flat channel.
//
// It reads inner channels off chanStream one at a time, drains each one
// completely, then moves on to the next. Values from all inner channels
// arrive on the returned channel in order, with no gaps.
//
// The caller never sees the outer structure — it just ranges over one channel.
//
// Closing done stops bridge at any point: between inner channels, or mid-drain.
func bridge(done <-chan any, chanStream <-chan (<-chan any)) <-chan any {
	valStream := make(chan any) // the single output channel the caller ranges over

	go func() {
		defer close(valStream)

		for {
			var stream <-chan any

			// Pull the next inner channel off chanStream.
			// If chanStream is closed or done fires, stop.
			select {
			case maybeStream, ok := <-chanStream:
				if !ok {
					return // chanStream exhausted, no more inner channels
				}
				stream = maybeStream
			case <-done:
				return
			}

			// Drain the inner channel completely before moving to the next one.
			// orDone makes this loop cancellable: if done fires mid-drain, the
			// loop ends and the outer loop will also exit on the next iteration.
			for val := range orDone(done, stream) {
				select {
				case valStream <- val: // forward each value to the caller
				case <-done:
					return
				}
			}
		}
	}()

	return valStream
}

// -----------------------------------------------------------------------------
// Helpers
// -----------------------------------------------------------------------------

// streamOf creates a channel, sends the given values into it, closes it, and
// returns it. Used to simulate a pipeline stage that produces a finite stream.
func streamOf(values ...any) <-chan any {
	out := make(chan any, len(values)) // buffered so the sender does not block
	for _, v := range values {
		out <- v
	}
	close(out)
	return out
}

// genChannels creates a chanStream that emits n inner channels, each carrying
// one integer value (0 through n-1), then closes.
func genChannels(done <-chan any, n int) <-chan (<-chan any) {
	chanStream := make(chan (<-chan any))
	go func() {
		defer close(chanStream)
		for i := 0; i < n; i++ {
			stream := make(chan any, 1)
			stream <- i
			close(stream)
			select {
			case chanStream <- stream:
			case <-done:
				return
			}
		}
	}()
	return chanStream
}

// -----------------------------------------------------------------------------
// Example 1: basic bridge — 10 channels, each with one value
// -----------------------------------------------------------------------------

// The straightforward case from the book. genChannels produces 10 inner
// channels, each carrying one integer. bridge flattens them into a single
// stream. The caller sees 0 1 2 3 4 5 6 7 8 9 with no knowledge of the
// outer channel structure.
func exampleBasicBridge() {
	fmt.Println("=== 1. Basic bridge: 10 channels flattened into one stream ===")

	done := make(chan any)
	defer close(done)

	for val := range bridge(done, genChannels(done, 10)) {
		fmt.Printf("  %v ", val)
	}
	fmt.Println()
}

// -----------------------------------------------------------------------------
// Example 2: done fires early — bridge stops cleanly mid-stream
// -----------------------------------------------------------------------------

// The outer chanStream produces channels forever. Closing done after 150ms
// stops bridge mid-stream. Neither the outer loop nor the inner drain leaks.
func exampleDoneFiresFirst() {
	fmt.Println("=== 2. Cancelled early: bridge stops cleanly mid-stream ===")

	done := make(chan any)

	// Produce inner channels indefinitely, each with a 30ms delay between them.
	chanStream := make(chan (<-chan any))
	go func() {
		defer close(chanStream)
		for i := 0; ; i++ {
			stream := make(chan any, 1)
			stream <- i
			close(stream)
			select {
			case chanStream <- stream:
				time.Sleep(30 * time.Millisecond) // pace the outer stream
			case <-done:
				return
			}
		}
	}()

	// Cancel after 150ms — bridge should stop cleanly.
	go func() {
		time.Sleep(150 * time.Millisecond)
		fmt.Println("  closing done")
		close(done)
	}()

	for val := range bridge(done, chanStream) {
		fmt.Printf("  received: %v\n", val)
	}

	fmt.Println("  bridge stopped cleanly after done fired")
}

// -----------------------------------------------------------------------------
// Example 3: variable-length inner channels
// -----------------------------------------------------------------------------

// Inner channels do not have to carry the same number of values. bridge drains
// each one completely before moving on, regardless of how many values it holds.
// The caller still sees one flat stream in order.
func exampleVariableLength() {
	fmt.Println("=== 3. Variable-length inner channels: each drained fully ===")

	done := make(chan any)
	defer close(done)

	// Build a chanStream manually with inner channels of different lengths.
	chanStream := make(chan (<-chan any), 4)
	chanStream <- streamOf("a")
	chanStream <- streamOf("b", "c")
	chanStream <- streamOf("d", "e", "f")
	chanStream <- streamOf("g")
	close(chanStream)

	for val := range bridge(done, chanStream) {
		fmt.Printf("  %v ", val)
	}
	fmt.Println()
}

// -----------------------------------------------------------------------------
// Example 4: real-world use case — restarting pipeline stages
// -----------------------------------------------------------------------------

// A pipeline stage is intermittent: it runs, produces some values, then stops.
// Each time it restarts, it creates a new channel (because the goroutine that
// owns the channel is new). The result is a sequence of channels over time.
//
// Without bridge, the supervisor would have to manage the outer channel and
// the inner channels separately. With bridge, it just sends each new channel
// into chanStream, and the consumer sees one unbroken stream.
//
// This mirrors the "Healing Unhealthy Goroutines" pattern described in the book.

// stageResult simulates one run of a pipeline stage. It produces `count`
// values with a small delay, then closes its channel — as if the stage
// completed one unit of work and will be restarted for the next.
func stageResult(label string, count int, delay time.Duration) <-chan any {
	out := make(chan any)
	go func() {
		defer close(out)
		for i := 0; i < count; i++ {
			time.Sleep(delay)
			out <- fmt.Sprintf("%s-%d", label, i+1)
		}
	}()
	return out
}

func exampleRestartingStages() {
	fmt.Println("=== 4. Real-world: restarting pipeline stages ===")

	done := make(chan any)
	defer close(done)

	// Supervisor: each time a stage finishes, it restarts it and sends the new
	// channel into chanStream. The consumer never sees the restarts.
	chanStream := make(chan (<-chan any))
	go func() {
		defer close(chanStream)
		stages := []struct {
			label string
			count int
		}{
			{"batch-A", 3},
			{"batch-B", 2},
			{"batch-C", 4},
		}
		for _, s := range stages {
			ch := stageResult(s.label, s.count, 20*time.Millisecond)
			select {
			case chanStream <- ch:
			case <-done:
				return
			}
		}
	}()

	// Consumer: sees one flat stream, does not know or care about restarts.
	for val := range bridge(done, chanStream) {
		fmt.Printf("  received: %v\n", val)
	}
}

// -----------------------------------------------------------------------------
// Example 5: supervisor demo — showing exactly when <-ch unblocks
// -----------------------------------------------------------------------------

// This demo makes the timing of <-ch visible. Each stage run prints when it
// starts, sends its values, then closes its channel. The supervisor prints
// when <-ch unblocks (i.e. when the run is done) and when it restarts.
//
// The stage returns two channels:
//   - ch:   the data channel handed to bridge for draining
//   - done: a separate signal channel the supervisor waits on
//
// This separation is important: bridge owns ch (reads values from it).
// The supervisor owns the signal channel (waits for close). Both can proceed
// independently without racing on the same channel.
//
// This shows that:
//   - <-signal blocks until the stage goroutine calls close(signal)
//   - the supervisor does not start the next run until the signal fires
//   - bridge and the consumer are completely unaware of the restarts
func exampleSupervisorDemo() {
	fmt.Println("=== 5. Supervisor demo: how <-ch waits for a run to finish ===")

	done := make(chan any)
	defer close(done)

	start := time.Now()
	elapsed := func() string {
		return fmt.Sprintf("%4dms", time.Since(start).Milliseconds())
	}

	// startTrackedStage returns a data channel for bridge and a separate signal
	// channel for the supervisor. The signal channel closes when the stage is done.
	startTrackedStage := func(label string, values []any, delay time.Duration) (data <-chan any, signal <-chan any) {
		dataCh := make(chan any)
		signalCh := make(chan any)
		go func() {
			defer func() {
				fmt.Printf("  [%s] [%s] stage done — closing signal, unblocks supervisor\n", elapsed(), label)
				close(signalCh) // signals the supervisor that this run is finished
			}()
			defer close(dataCh) // signals bridge that this run's values are exhausted
			fmt.Printf("  [%s] [%s] stage started\n", elapsed(), label)
			for _, v := range values {
				time.Sleep(delay)
				dataCh <- v
				fmt.Printf("  [%s] [%s] sent: %v\n", elapsed(), label, v)
			}
		}()
		return dataCh, signalCh
	}

	runs := []struct {
		label  string
		values []any
	}{
		{"run-1", []any{"a", "b"}},
		{"run-2", []any{"c"}},
		{"run-3", []any{"d", "e", "f"}},
	}

	chanStream := make(chan (<-chan any))
	go func() {
		defer close(chanStream)
		for _, r := range runs {
			dataCh, signalCh := startTrackedStage(r.label, r.values, 40*time.Millisecond)

			// hand the data channel to bridge
			select {
			case chanStream <- dataCh:
			case <-done:
				return
			}

			// wait for this run to finish before starting the next one
			fmt.Printf("  [%s] [supervisor] waiting for %s to finish\n", elapsed(), r.label)
			<-signalCh // blocks here until the stage goroutine closes signalCh
			fmt.Printf("  [%s] [supervisor] %s finished, starting next run\n", elapsed(), r.label)
		}
	}()

	// Consumer sees one flat stream — no knowledge of runs or restarts.
	for val := range bridge(done, chanStream) {
		fmt.Printf("  [%s] [consumer]   received: %v\n", elapsed(), val)
	}
}

func main() {
	exampleBasicBridge()
	fmt.Println()

	exampleDoneFiresFirst()
	fmt.Println()

	exampleVariableLength()
	fmt.Println()

	exampleRestartingStages()
	fmt.Println()

	exampleSupervisorDemo()
}
