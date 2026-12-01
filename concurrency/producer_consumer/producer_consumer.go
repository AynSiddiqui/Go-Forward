package main

import (
	"fmt"
	"sync"
)

var (
	queue    = make([]int, 0, 10)
	mu       sync.Mutex
	cond     = sync.NewCond(&mu)
	capacity = 10
)

func enqueue(item int) {
	mu.Lock()
	defer mu.Unlock()

	for len(queue) >= capacity {
		cond.Wait()
	}

	queue = append(queue, item)
	fmt.Printf("Enqueued: %d, Queue: %v\n", item, queue)

	cond.Broadcast()
}

func dequeue() int {
	mu.Lock()
	defer mu.Unlock()

	for len(queue) == 0 {
		cond.Wait()
	}

	item := queue[0]
	queue = queue[1:]
	fmt.Printf("Dequeued: %d, Queue: %v\n", item, queue)

	cond.Broadcast()

	return item
}

func main() {
	var wg sync.WaitGroup

	// Producer
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 1; i <= 20; i++ {
			enqueue(i)
		}
	}()

	// Consumer
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 1; i <= 20; i++ {
			dequeue()
		}
	}()

	wg.Wait()
	fmt.Println("Done!")
}
