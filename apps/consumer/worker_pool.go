package main

import (
	"fmt"
	"sync"
	"time"
)

func worker(id int, jobs <-chan int, wg *sync.WaitGroup) {
	defer wg.Done()

	for job := range jobs {
		fmt.Printf("worker %d processing job %d\n", id, job)

		time.Sleep(100 * time.Millisecond)

		fmt.Printf("worker %d finished job %d\n", id, job)
	}
}

func main() {
	const workerCount = 10
	const jobCount = 100

	jobs := make(chan int)
	var wg sync.WaitGroup

	wg.Add(workerCount)

	for i := 1; i <= workerCount; i++ {
		go worker(i, jobs, &wg)
	}

	start := time.Now()

	for job := 1; job <= jobCount; job++ {
		jobs <- job
	}

	close(jobs)

	wg.Wait()

	elapsed := time.Since(start)

	fmt.Printf("\nProcessed %d jobs in %v\n", jobCount, elapsed)
}