package main

import (
	"context"
	"fmt"
	"time"
)

func worker(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			fmt.Println("worker received cancellation")
			return

		default:
			fmt.Println("worker doing work")
			time.Sleep(500 * time.Millisecond)
		}
	}
}

func main() {
	ctx, cancel := context.WithCancel(context.Background())

	go worker(ctx)

	time.Sleep(2 * time.Second)

	fmt.Println("main: cancelling context")
	cancel()

	time.Sleep(500 * time.Millisecond)

	fmt.Println("main: exiting")
}