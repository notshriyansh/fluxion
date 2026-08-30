package queue

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
)

type Message struct {
	ID          string `json:"id"`
	Body        string `json:"body"`
	TimestampMs int64  `json:"timestamp_ms"`
	Attempts    int     `json:"attempts"`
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

	payload := struct {
		BatchSize           int `json:"batch_size"`
		VisibilityTimeoutMs int `json:"visibility_timeout_ms"`
	}{
		BatchSize:           batchSize,
		VisibilityTimeoutMs: visibilityTimeoutMs,
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return nil, 0, fmt.Errorf("marshal pull request: %w", err)
	}

	req, err := http.NewRequestWithContext(
		ctx,
		http.MethodPost,
		url,
		bytes.NewReader(body),
	)
	if err != nil {
		return nil, 0, fmt.Errorf("create pull request: %w", err)
	}

	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.http.Do(req)
	if err != nil {
		return nil, 0, fmt.Errorf("send pull request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, 0, fmt.Errorf(
			"queue pull returned status %d",
			resp.StatusCode,
		)
	}

	var result PullResponse

	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, 0, fmt.Errorf("decode pull response: %w", err)
	}

	if !result.Success {
		return nil, 0, fmt.Errorf(
			"queue pull failed: %v",
			result.Errors,
		)
	}

	return result.Result.Messages, result.Result.MessageBacklogCount, nil
}

func (c *Client) Ack(
	ctx context.Context,
	leaseIDs []string,
) error {
	url := fmt.Sprintf(
		"https://api.cloudflare.com/client/v4/accounts/%s/queues/%s/messages/ack",
		c.accountID,
		c.queueID,
	)

	type ackMessage struct {
		LeaseID string `json:"lease_id"`
	}

	payload := struct {
		Acks    []ackMessage `json:"acks"`
		Retries []ackMessage `json:"retries"`
	}{
		Acks:    make([]ackMessage, 0, len(leaseIDs)),
		Retries: []ackMessage{},
	}

	for _, leaseID := range leaseIDs {
		payload.Acks = append(payload.Acks, ackMessage{
			LeaseID: leaseID,
		})
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal ack request: %w", err)
	}

	req, err := http.NewRequestWithContext(
		ctx,
		http.MethodPost,
		url,
		bytes.NewReader(body),
	)
	if err != nil {
		return fmt.Errorf("create ack request: %w", err)
	}

	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("send ack request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var errorBody struct {
			Success bool  `json:"success"`
			Errors  []any `json:"errors"`
		}

		if err := json.NewDecoder(resp.Body).Decode(&errorBody); err != nil {
			return fmt.Errorf(
				"queue ack returned status %d",
				resp.StatusCode,
			)
		}

		return fmt.Errorf(
			"queue ack returned status %d: %v",
			resp.StatusCode,
			errorBody.Errors,
		)
	}

	var result struct {
		Success bool  `json:"success"`
		Errors  []any `json:"errors"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return fmt.Errorf("decode ack response: %w", err)
	}

	if !result.Success {
		return fmt.Errorf(
			"queue ack failed: %v",
			result.Errors,
		)
	}

	return nil
}