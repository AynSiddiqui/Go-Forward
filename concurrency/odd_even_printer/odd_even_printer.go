package main

import (
	"fmt"
	"sync"
)

func main() {
	fmt.Println("=== Using Channels ===")
	usingChannels()

	fmt.Println("\n=== Using sync.Cond ===")
	usingCond()
}

func usingChannels() {
	var wg sync.WaitGroup
	oddCh := make(chan bool)
	evenCh := make(chan bool)

	n := 10

	wg.Add(2)

	// Odd goroutine
	go func() {
		defer wg.Done()
		for i := 1; i <= n; i += 2 {
			<-oddCh
			fmt.Printf("Odd: %d\n", i)
			evenCh <- true
		}
	}()

	// Even goroutine
	go func() {
		defer wg.Done()
		for i := 2; i <= n; i += 2 {
			<-evenCh
			fmt.Printf("Even: %d\n", i)
			if i < n {
				oddCh <- true
			}
		}
	}()

	// Start the sequence
	oddCh <- true
	wg.Wait()
}

func usingCond() {
	var mu sync.Mutex
	cond := sync.NewCond(&mu)
	var turn int // 0 for odd, 1 for even
	var wg sync.WaitGroup

	n := 10

	wg.Add(2)

	// Odd goroutine
	go func() {
		defer wg.Done()
		for i := 1; i <= n; i += 2 {
			mu.Lock()
			for turn != 0 {
				cond.Wait()
			}
			fmt.Printf("Odd: %d\n", i)
			turn = 1
			cond.Broadcast()
			mu.Unlock()
		}
	}()

	// Even goroutine
	go func() {
		defer wg.Done()
		for i := 2; i <= n; i += 2 {
			mu.Lock()
			for turn != 1 {
				cond.Wait()
			}
			fmt.Printf("Even: %d\n", i)
			turn = 0
			cond.Broadcast()
			mu.Unlock()
		}
	}()

	wg.Wait()
}