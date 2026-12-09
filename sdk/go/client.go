// Package taskd provides a zero-dependency Go HTTP client for Plinth DeckCore taskd.
package taskd

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Client calls a running deckcore-taskd HTTP server.
type Client struct {
	baseURL    string
	token      string
	httpClient *http.Client
}

// Option customizes a Client.
type Option func(*Client)

// WithHTTPClient injects a custom http.Client (useful for timeouts, proxies, or tests).
func WithHTTPClient(hc *http.Client) Option {
	return func(c *Client) {
		if hc != nil {
			c.httpClient = hc
		}
	}
}

// NewClient constructs a deckcore-taskd HTTP client.
func NewClient(baseURL, token string, opts ...Option) *Client {
	c := &Client{
		baseURL: strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		token:   token,
		httpClient: &http.Client{
			Timeout: 15 * time.Second,
		},
	}
	for _, opt := range opts {
		opt(c)
	}
	return c
}

// DispatchRequest describes a job to enqueue into taskd.
type DispatchRequest struct {
	Queue         string         `json:"queue,omitempty"`
	Executor      string         `json:"executor,omitempty"`
	Handler       string         `json:"handler"`
	Args          []string       `json:"args,omitempty"`
	Payload       map[string]any `json:"payload,omitempty"`
	UniqueKey     string         `json:"unique_key,omitempty"`
	PartitionKey  string         `json:"partition_key,omitempty"`
	MaxRetries    int            `json:"max_retries,omitempty"`
	TimeoutSec    int            `json:"timeout_sec,omitempty"`
	DelaySec      int            `json:"delay_sec,omitempty"`
	TargetRegions []string       `json:"target_regions,omitempty"`
	TargetNodes   []string       `json:"target_nodes,omitempty"`
	TargetTags    []string       `json:"target_tags,omitempty"`
}

// DispatchResponse is returned by POST /api/jobs.
type DispatchResponse struct {
	OK           bool           `json:"ok"`
	Deduplicated bool           `json:"deduplicated,omitempty"`
	Job          map[string]any `json:"job,omitempty"`
}

// QueueSpec defines a queue for POST /api/queues.
type QueueSpec struct {
	Name        string `json:"name"`
	Mode        string `json:"mode,omitempty"`
	Concurrency int    `json:"concurrency,omitempty"`
}

// CronSpec defines a scheduled cron entry for POST /api/crons.
type CronSpec struct {
	ID            string   `json:"id"`
	Name          string   `json:"name,omitempty"`
	Expr          string   `json:"expr"`
	Queue         string   `json:"queue,omitempty"`
	Executor      string   `json:"executor,omitempty"`
	Handler       string   `json:"handler"`
	Args          []string `json:"args,omitempty"`
	TimeoutSec    int      `json:"timeout_sec,omitempty"`
	Enabled       bool     `json:"enabled"`
	TargetRegions []string `json:"target_regions,omitempty"`
	TargetNodes   []string `json:"target_nodes,omitempty"`
	TargetTags    []string `json:"target_tags,omitempty"`
}

// ReloadResponse is returned by POST /api/schedules/reload.
type ReloadResponse struct {
	OK     bool `json:"ok"`
	Queues int  `json:"queues"`
	Crons  int  `json:"crons"`
}

// Dispatch enqueues an asynchronous job.
func (c *Client) Dispatch(ctx context.Context, req DispatchRequest) (*DispatchResponse, error) {
	if req.Queue == "" {
		req.Queue = "default"
	}
	if req.Executor == "" {
		req.Executor = "shell"
	}
	var out DispatchResponse
	if err := c.doJSON(ctx, http.MethodPost, "/api/jobs", req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// GetJob fetches a single job by ID.
func (c *Client) GetJob(ctx context.Context, id string) (map[string]any, error) {
	var out map[string]any
	if err := c.doJSON(ctx, http.MethodGet, "/api/jobs/"+url.PathEscape(id), nil, &out); err != nil {
		return nil, err
	}
	return out, nil
}

// UpsertQueue registers or updates a queue configuration.
func (c *Client) UpsertQueue(ctx context.Context, spec QueueSpec) (map[string]any, error) {
	var out map[string]any
	if err := c.doJSON(ctx, http.MethodPost, "/api/queues", spec, &out); err != nil {
		return nil, err
	}
	return out, nil
}

// UpsertCron registers or updates a cron schedule.
func (c *Client) UpsertCron(ctx context.Context, spec CronSpec) (map[string]any, error) {
	var out map[string]any
	if err := c.doJSON(ctx, http.MethodPost, "/api/crons", spec, &out); err != nil {
		return nil, err
	}
	return out, nil
}

// ListNodes returns the online cluster node directory (GET /api/nodes).
func (c *Client) ListNodes(ctx context.Context) (map[string]any, error) {
	var out map[string]any
	if err := c.doJSON(ctx, http.MethodGet, "/api/nodes", nil, &out); err != nil {
		return nil, err
	}
	return out, nil
}

// ReloadSchedules triggers a live schedule reload (POST /api/schedules/reload).
func (c *Client) ReloadSchedules(ctx context.Context) (*ReloadResponse, error) {
	var out ReloadResponse
	if err := c.doJSON(ctx, http.MethodPost, "/api/schedules/reload", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Health queries GET /api/health.
func (c *Client) Health(ctx context.Context) (map[string]any, error) {
	var out map[string]any
	if err := c.doJSON(ctx, http.MethodGet, "/api/health", nil, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *Client) doJSON(ctx context.Context, method, path string, payload any, dest any) error {
	var body io.Reader
	if payload != nil {
		raw, err := json.Marshal(payload)
		if err != nil {
			return fmt.Errorf("taskd marshal request: %w", err)
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, body)
	if err != nil {
		return fmt.Errorf("taskd build request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.token != "" {
		req.Header.Set("X-Taskd-Token", c.token)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("taskd http %s %s: %w", method, path, err)
	}
	defer resp.Body.Close()
	respBytes, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return fmt.Errorf("taskd read response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		snippet := string(respBytes)
		if len(snippet) > 300 {
			snippet = snippet[:300]
		}
		return fmt.Errorf("taskd http %d (%s %s): %s", resp.StatusCode, method, path, snippet)
	}
	if dest != nil && len(respBytes) > 0 {
		if err := json.Unmarshal(respBytes, dest); err != nil {
			return fmt.Errorf("taskd decode response: %w", err)
		}
	}
	return nil
}
