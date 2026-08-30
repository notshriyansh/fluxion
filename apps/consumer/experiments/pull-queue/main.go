package main

import (
	"context"
	"fmt"
	"log"
	"os"

	"github.com/notshriyansh/fluxion/consumer/queue"
)

func main() {
	accountID := os.Getenv("CLOUDFLARE_ACCOUNT_ID")
	queueID := os.Getenv("CLOUDFLARE_QUEUE_ID")
	token := os.Getenv("CLOUDFLARE_API_TOKEN")

	if accountID == "" || queueID == "" || token == "" {
		log.Fatal("missing Cloudflare environment variables")
	}

	client := queue.NewClient(
		accountID,
		queueID,
		token,
	)

	messages, backlog, err := client.Pull(
		context.Background(),
		10,
		30_000,
	)
	if err != nil {
		log.Fatal(err)
	}

	fmt.Printf("Backlog: %d\n", backlog)
	fmt.Printf("Messages received: %d\n", len(messages))

	for _, message := range messages {
		fmt.Printf(
			"ID: %s | Attempts: %d | Lease: %s\n",
			message.ID,
			message.Attempts,
			message.LeaseID,
		)

		fmt.Printf("Body: %s\n\n", message.Body)
	}

	var leaseIDs []string

	for _, message := range messages {
		leaseIDs = append(leaseIDs, message.LeaseID)
	}

	if len(leaseIDs) > 0 {
		if err := client.Ack(context.Background(), leaseIDs); err != nil {
			log.Fatal(err)
		}

		fmt.Printf("ACKed %d message(s)\n", len(leaseIDs))
	}
}