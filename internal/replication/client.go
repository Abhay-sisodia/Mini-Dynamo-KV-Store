package replication

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"strings"
	"time"

	"mini-dynamo-kv/pkg/api"
)

// Client performs node-to-node HTTP requests.
type Client struct {
	httpClient *http.Client
}

func New(timeout time.Duration) *Client {
	return &Client{
		httpClient: &http.Client{Timeout: timeout},
	}
}

// Replicate sends a write to a peer's internal endpoint.
func (c *Client) Replicate(ctx context.Context, peer string, req api.ReplicateRequest) error {
	if peer == "" {
		return errors.New("peer required")
	}
	endpoint, err := buildURL(peer, "/internal/replicate")
	if err != nil {
		return err
	}

	body, err := json.Marshal(req)
	if err != nil {
		return err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	return fmt.Errorf("replicate failed: %s", resp.Status)
}

// Handoff sends a batch of writes to a peer's internal endpoint.
func (c *Client) Handoff(ctx context.Context, peer string, req api.HandoffRequest) error {
	if peer == "" {
		return errors.New("peer required")
	}
	endpoint, err := buildURL(peer, "/internal/handoff")
	if err != nil {
		return err
	}

	body, err := json.Marshal(req)
	if err != nil {
		return err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	return fmt.Errorf("handoff failed: %s", resp.Status)
}

// Fetch reads a key from a peer's client API.
func (c *Client) Fetch(ctx context.Context, peer string, key string) (api.ValuePayload, bool, error) {
	if peer == "" {
		return api.ValuePayload{}, false, errors.New("peer required")
	}
	if key == "" {
		return api.ValuePayload{}, false, errors.New("key required")
	}

	endpoint, err := buildURL(peer, path.Join("/v1/kv", key))
	if err != nil {
		return api.ValuePayload{}, false, err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return api.ValuePayload{}, false, err
	}
	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return api.ValuePayload{}, false, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		return api.ValuePayload{}, false, nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return api.ValuePayload{}, false, fmt.Errorf("fetch failed: %s", resp.Status)
	}
	var payload api.ValuePayload
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return api.ValuePayload{}, false, err
	}
	return payload, true, nil
}

// Keys lists keys from a peer for anti-entropy.
func (c *Client) Keys(ctx context.Context, peer string, start string, limit int) ([]string, string, error) {
	if peer == "" {
		return nil, "", errors.New("peer required")
	}
	endpoint, err := buildURL(peer, "/internal/keys")
	if err != nil {
		return nil, "", err
	}
	query := ""
	if start != "" {
		query += "start=" + url.QueryEscape(start)
	}
	if limit > 0 {
		if query != "" {
			query += "&"
		}
		query += fmt.Sprintf("limit=%d", limit)
	}
	if query != "" {
		endpoint = endpoint + "?" + query
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, "", err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, "", fmt.Errorf("keys failed: %s", resp.Status)
	}
	var out api.KeysResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, "", err
	}
	return out.Keys, out.Next, nil
}

func buildURL(peer string, p string) (string, error) {
	if !strings.Contains(peer, "://") {
		peer = "http://" + peer
	}
	u, err := url.Parse(peer)
	if err != nil {
		return "", err
	}
	u.Path = p
	return u.String(), nil
}
