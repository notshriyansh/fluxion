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
	dlqID := os.Getenv("CLOUDFLARE_DLQ_ID")
	token := os.Getenv("CLOUDFLARE_API_TOKEN")

	if accountID == "" || queueID == "" || dlqID == "" || token == "" {
		log.Fatal("missing Cloudflare environment variables")
	}

	client := queue.NewClient(
		accountID,
		queueID,
		dlqID,
		token,
	)

	message := queue.Message{
		Body: `{"event":"dlq.test","userId":"dlq-experiment"}`,
	}

	if err := client.SendToDLQ(
		context.Background(),
		message,
	); err != nil {
		log.Fatal(err)
	}

	fmt.Println("message published to DLQ")
}
