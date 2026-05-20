package agent

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"net/http"

	"transport/internal/models"
)

// Client — HTTP-клиент к агентному уровню.
type Client struct {
	agentURL string
}

func NewClient(agentURL string) *Client {
	return &Client{agentURL: agentURL}
}

// InitiateSegmentation отправляет задачу агенту по HTTP POST.
func (c *Client) InitiateSegmentation(task models.AudiobookStreamTask) error {
	url := c.agentURL + "/api/v1/agent/initiate-segmentation"

	body, err := json.Marshal(task)
	if err != nil {
		return fmt.Errorf("marshal task: %w", err)
	}

	resp, err := http.Post(url, "application/json", bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("POST to agent: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		return fmt.Errorf("book not found: %s", task.AudiobookTitle)
	}
	if resp.StatusCode != http.StatusAccepted {
		return fmt.Errorf("agent returned %d", resp.StatusCode)
	}

	log.Printf("agent accepted task for request %d (%s)", task.AudiobookRequestTimestamp, task.AudiobookTitle)
	return nil
}
