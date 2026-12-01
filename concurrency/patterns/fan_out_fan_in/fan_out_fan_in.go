package main

import (
	"fmt"
	"math/rand"
	"runtime"
	"sync"
	"time"
)

// repeatFn repeatedly calls fn and sends each returned value downstream.
// This is the generator stage of the pipeline.
func repeatFn(done <-chan any, fn func() any) <-chan any {
	valueStream := make(chan any)

	go func() {
		defer close(valueStream)

		for {
			select {
			case <-done:
				return
			case valueStream <- fn():
			}
		}
	}()

	return valueStream
}

// toInt converts a stream of any values into a stream of ints.
func toInt(done <-chan any, valueStream <-chan any) <-chan int {
	intStream := make(chan int)

	go func() {
		defer close(intStream)

		for value := range valueStream {
			select {
			case <-done:
				return
			case intStream <- value.(int):
			}
		}
	}()

	return intStream
}

// take reads only num values from valueStream and then stops.
func take(done <-chan any, valueStream <-chan int, num int) <-chan int {
	takeStream := make(chan int)

	go func() {
		defer close(takeStream)

		for i := 0; i < num; i++ {
			select {
			case <-done:
				return
			case takeStream <- <-valueStream:
			}
		}
	}()

	return takeStream
}

// primeFinder is the expensive stage.
// It reads numbers, checks whether each number is prime, and sends primes downstream.
func primeFinder(done <-chan any, intStream <-chan int) <-chan int {
	primeStream := make(chan int)

	go func() {
		defer close(primeStream)

		for n := range intStream {
			if isPrime(n) {
				select {
				case <-done:
					return
				case primeStream <- n:
				}
			}
		}
	}()

	return primeStream
}

// fanIn combines many input streams into one output stream.
func fanIn(done <-chan any, channels ...<-chan int) <-chan int {
	var wg sync.WaitGroup
	multiplexedStream := make(chan int)

	multiplex := func(c <-chan int) {
		defer wg.Done()

		for value := range c {
			select {
			case <-done:
				return
			case multiplexedStream <- value:
			}
		}
	}

	wg.Add(len(channels))
	for _, c := range channels {
		go multiplex(c)
	}

	go func() {
		wg.Wait()
		close(multiplexedStream)
	}()

	return multiplexedStream
}

func isPrime(n int) bool {
	if n < 2 {
		return false
	}

	for i := 2; i*i <= n; i++ {
		if n%i == 0 {
			return false
		}
	}

	return true
}

func main() {
	done := make(chan any)
	defer close(done)

	start := time.Now()

	randomNumber := func() any {
		return rand.Intn(50_000_000)
	}

	randIntStream := toInt(done, repeatFn(done, randomNumber))

	numFinders := runtime.NumCPU()
	fmt.Printf("Spinning up %d prime finders.\n", numFinders)

	finders := make([]<-chan int, numFinders)
	for i := 0; i < numFinders; i++ {
		finders[i] = primeFinder(done, randIntStream)
	}

	fmt.Println("Primes:")
	for prime := range take(done, fanIn(done, finders...), 10) {
		fmt.Printf("\t%d\n", prime)
	}

	fmt.Printf("Search took: %v\n", time.Since(start))
}
