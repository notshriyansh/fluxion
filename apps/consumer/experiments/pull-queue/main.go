package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"strings"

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

	var ackLeaseIDs []string
	var retries []queue.Retry

	for _, message := range messages {
		// Simulate processing:
		//
		// ack.test succeeds
		// everything else is deliberately retried.
		if message.Body == "" {
			continue
		}

		if messageBodyContainsAckTest(message.Body) {
			ackLeaseIDs = append(ackLeaseIDs, message.LeaseID)
		} else {
			retries = append(retries, queue.Retry{
				LeaseID:      message.LeaseID,
				DelaySeconds: 1,
			})
		}
	}

	if len(ackLeaseIDs) > 0 || len(retries) > 0 {
		if err := client.Resolve(
			context.Background(),
			ackLeaseIDs,
			retries,
		); err != nil {
			log.Fatal(err)
		}
	}

	fmt.Printf(
		"Resolved: %d ACKed, %d retried\n",
		len(ackLeaseIDs),
		len(retries),
	)
}

func messageBodyContainsAckTest(body string) bool {
	return strings.Contains(body, `"event":"ack.test"`)
}
