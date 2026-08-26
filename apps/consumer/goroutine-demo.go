package main

import (
	"fmt"
	"time"
)

func work(id int) {
	fmt.Printf("worker %d started\n", id)

	time.Sleep(1 * time.Second)

	fmt.Printf("worker %d finished\n", id)
}

func main() {
	go work(1)
	go work(2)
	go work(3)

	time.Sleep(2 * time.Second)	
}