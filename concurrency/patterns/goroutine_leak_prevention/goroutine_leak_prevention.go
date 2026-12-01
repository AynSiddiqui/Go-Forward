package main

import (
	"fmt"
	"math/rand"
	"time"
)

// leakyReader starts a goroutine that reads from strings and will leak if
// strings is nil or never receives values.
func leakyReader(strings <-chan string) <-chan any {
	completed := make(chan any)
	go func() {
		defer fmt.Println("leakyReader: doWork exited.")
		defer close(completed)
		for s := range strings {
			fmt.Println(s)
		}
	}()
	return completed
}

// safeReader starts a goroutine that reads from strings but can be cancelled
// via the done channel.
func safeReader(done <-chan any, strings <-chan string) <-chan any {
	terminated := make(chan any)
	go func() {
		defer fmt.Println("safeReader: doWork exited.")
		defer close(terminated)
		for {
			select {
			case s := <-strings:
				fmt.Println(s)
			case <-done:
				return
			}
		}
	}()
	return terminated
}

// leakyWriter starts a goroutine that writes random ints to the returned
// channel. If the consumer stops reading, the goroutine blocks forever.
func leakyWriter() <-chan int {
	randStream := make(chan int)
	go func() {
		defer fmt.Println("leakyWriter: closure exited.")
		defer close(randStream)
		for {
			randStream <- rand.Int()
		}
	}()
	return randStream
}

// safeWriter starts a goroutine that writes random ints to the returned
// channel but can be cancelled via the done channel.
func safeWriter(done <-chan any) <-chan int {
	randStream := make(chan int)
	go func() {
		defer fmt.Println("safeWriter: closure exited.")
		defer close(randStream)
		for {
			select {
			case randStream <- rand.Int():
			case <-done:
				return
			}
		}
	}()
	return randStream
}

func main() {
	fmt.Println("=== Reader Leak (blocking) ===")
	leakyReader(nil)
	fmt.Println("Done (but goroutine is leaking).")

	fmt.Println("\n=== Reader Fixed ===")
	done1 := make(chan any)
	terminated := safeReader(done1, nil)

	go func() {
		time.Sleep(10 * time.Millisecond)
		fmt.Println("Canceling safeReader goroutine...")
		close(done1)
	}()

	<-terminated
	fmt.Println("Done.")

	fmt.Println("=== Writer Leak (blocking) ===")
	randStream1 := leakyWriter()
	for i := 1; i <= 3; i++ {
		fmt.Printf("%d: %d\n", i, <-randStream1)
	}
	fmt.Println("Done (but writer goroutine is leaking).")

	fmt.Println("\n=== Writer Fixed ===")
	done2 := make(chan any)
	randStream2 := safeWriter(done2)

	for i := 1; i <= 3; i++ {
		fmt.Printf("%d: %d\n", i, <-randStream2)
	}
	close(done2)
	time.Sleep(10 * time.Millisecond)
	fmt.Println("Done.")
}
