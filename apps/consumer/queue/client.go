package queue

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
)

type Message struct {
	ID          string `json:"id"`
	Body        string `json:"body"`
	TimestampMs int64  `json:"timestamp_ms"`
	Attempts    int    `json:"attempts"`
	LeaseID     string `json:"lease_id"`
}

type PullResponse struct {
	Success bool `json:"success"`
	Errors  []any `json:"errors"`
	Result  struct {
		MessageBacklogCount int       `json:"message_backlog_count"`
		Messages            []Message `json:"messages"`
	} `json:"result"`
}

type Client struct {
	accountID string
	queueID   string
	token     string
	http      *http.Client
}

func NewClient(accountID, queueID, token string) *Client {
	return &Client{
		accountID: accountID,
		queueID:   queueID,
		token:     token,
		http:      &http.Client{},
	}
}

func (c *Client) Pull(
	ctx context.Context,
	batchSize int,
	visibilityTimeoutMs int,
) ([]Message, int, error) {
	url := fmt.Sprintf(
		"https://api.cloudflare.com/client/v4/accounts/%s/queues/%s/messages/pull",
		c.accountID,
		c.queueID,
	)

	body := fmt.Sprintf(
		`{"batch_size":%d,"visibility_timeout_ms":%d}`,
		batchSize,
		visibilityTimeoutMs,
	)

	req, err := http.NewRequestWithContext(
		ctx,
		http.MethodPost,
		url,
		bytes.NewReader([]byte(body)),
	)
	if err != nil {
		return nil, 0, err
	}

	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.http.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, 0, fmt.Errorf(
			"queue pull returned status %d",
			resp.StatusCode,
		)
	}

	var result PullResponse

	_ = result

	return nil, 0, nil
}