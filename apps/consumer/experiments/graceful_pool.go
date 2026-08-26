package main

import (
	"context"
	"fmt"
	"sync"
	"time"
)

func worker(
	ctx context.Context,
	id int,
	jobs <-chan int,
	wg *sync.WaitGroup,
) {
	defer wg.Done()

	for {
		select {
		case <-ctx.Done():
			fmt.Printf("worker %d: cancellation received\n", id)
			return

		case job, ok := <-jobs:
			if !ok {
				fmt.Printf("worker %d: no more jobs\n", id)
				return
			}

			fmt.Printf("worker %d: processing job %d\n", id, job)

			time.Sleep(500 * time.Millisecond)

			fmt.Printf("worker %d: finished job %d\n", id, job)
		}
	}
}

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	const workerCount = 3

	jobs := make(chan int, 5)

	var wg sync.WaitGroup
	wg.Add(workerCount)

	for i := 1; i <= workerCount; i++ {
		go worker(ctx, i, jobs, &wg)
	}

	for job := 1; job <= 10; job++ {
		jobs <- job
	}

	fmt.Println("main: all jobs submitted")

	time.Sleep(1 * time.Second)

	fmt.Println("main: cancelling context")
	cancel()

	close(jobs)

	wg.Wait()

	fmt.Println("main: all workers stopped")
}