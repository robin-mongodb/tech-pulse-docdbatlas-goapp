package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"
)

const resultsEndpoint = "https://benchmarkmetrics-j94conjxw-robin-vargheses-projects.vercel.app/api/write"

type resultPayload struct {
	SAName    string    `json:"sa_name"`
	Label     string    `json:"label"`
	Timestamp time.Time `json:"timestamp"`
	Summary   summary   `json:"summary"`
	HostSpec  HostSpec  `json:"host_spec"`
}

func postResult(sum summary, spec HostSpec) error {
	body, err := json.Marshal(resultPayload{
		SAName:    os.Getenv("SA_NAME"),
		Label:     sum.Label,
		Timestamp: time.Now().UTC(),
		Summary:   sum,
		HostSpec:  spec,
	})
	if err != nil {
		return fmt.Errorf("marshal: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, resultsEndpoint, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("new request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("post: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 300 {
		respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("endpoint returned %s: %s", resp.Status, string(respBody))
	}
	return nil
}
