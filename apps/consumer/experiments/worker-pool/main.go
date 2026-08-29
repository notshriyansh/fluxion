package main

import (
	"context"
	"fmt"
	"sync"
	"time"
)

func worker(
	ctx context.Context,
	jobs <-chan int,
	wg *sync.WaitGroup,
) {
	defer wg.Done()

	for {
		select {
		case <-ctx.Done():
			return

		case job, ok := <-jobs:
			if !ok {
				return
			}

			time.Sleep(100 * time.Millisecond)

			fmt.Printf("processed job %d\n", job)
		}
	}
}

func run(
	ctx context.Context,
	workerCount int,
	jobCount int,
	bufferSize int,
) (time.Duration, time.Duration) {
	jobs := make(chan int, bufferSize)
	var wg sync.WaitGroup

	wg.Add(workerCount)

	for i := 0; i < workerCount; i++ {
		go worker(ctx, jobs, &wg)
	}

	start := time.Now()
	var blocked time.Duration

	for job := 0; job < jobCount; job++ {
		sendStart := time.Now()

		select {
		case <-ctx.Done():
			close(jobs)
			wg.Wait()
			return time.Since(start), blocked

		case jobs <- job:
			blocked += time.Since(sendStart)
		}
	}

	close(jobs)

	wg.Wait()

	return time.Since(start), blocked
}

func main() {
	const jobCount = 100
	const workerCount = 2

	ctx := context.Background()

	for _, bufferSize := range []int{0, 5, 50} {
		elapsed, blocked := run(
			ctx,
			workerCount,
			jobCount,
			bufferSize,
		)

		fmt.Printf(
			"Workers: %2d | Buffer: %2d | Jobs: %3d | Time: %v | Producer blocked: %v | Throughput: %.2f jobs/sec\n",
			workerCount,
			bufferSize,
			jobCount,
			elapsed,
			blocked,
			float64(jobCount)/elapsed.Seconds(),
		)
	}
}