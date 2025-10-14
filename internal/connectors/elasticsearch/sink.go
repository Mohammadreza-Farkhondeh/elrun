package elasticsearch

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Mohammadreza-Farkhondeh/elrun/internal/connectors"
)

type Sink struct {
	baseURL       string
	client        *http.Client
	index         string
	mode          string
	batchSize     int
	idField       string
	pipeline      string
	routing       string
	refresh       string
	createIndex   bool
	indexSettings map[string]interface{}
	mapping       map[string]interface{}
	documentBatch []map[string]interface{}
}

type BulkResponse struct {
	Took   int                                 `json:"took"`
	Errors bool                                `json:"errors"`
	Items  []map[string]map[string]interface{} `json:"items"`
}

func NewSink(baseURL string, args map[string]interface{}) (*Sink, error) {
	sink := &Sink{
		baseURL:   strings.TrimSuffix(baseURL, "/"),
		client:    &http.Client{Timeout: 60 * time.Second},
		mode:      "index",
		batchSize: 1000,
		refresh:   "false",
	}

	if args == nil {
		return nil, fmt.Errorf("elasticsearch sink requires 'index' argument")
	}

	index, ok := args["index"].(string)
	if !ok || index == "" {
		return nil, fmt.Errorf("elasticsearch sink requires 'index' argument")
	}
	sink.index = index

	if mode, ok := args["mode"].(string); ok {
		sink.mode = mode
	}

	if batchSize, ok := args["batch_size"]; ok {
		if bs, ok := batchSize.(int); ok {
			sink.batchSize = bs
		} else if bs, ok := batchSize.(float64); ok {
			sink.batchSize = int(bs)
		}
	}

	if idField, ok := args["id_field"].(string); ok {
		sink.idField = idField
	}

	if pipeline, ok := args["pipeline"].(string); ok {
		sink.pipeline = pipeline
	}

	if routing, ok := args["routing"].(string); ok {
		sink.routing = routing
	}

	if refresh, ok := args["refresh"].(string); ok {
		sink.refresh = refresh
	}

	if createIndex, ok := args["create_index"].(bool); ok {
		sink.createIndex = createIndex
	}

	if settings, ok := args["index_settings"].(map[string]interface{}); ok {
		sink.indexSettings = settings
	}

	if mapping, ok := args["mapping"].(map[string]interface{}); ok {
		sink.mapping = mapping
	}

	// Test connection
	if err := sink.testConnection(); err != nil {
		return nil, fmt.Errorf("elasticsearch connection test failed: %w", err)
	}

	// Create index if requested
	if sink.createIndex {
		if err := sink.createIndexIfNotExists(); err != nil {
			return nil, fmt.Errorf("failed to create index: %w", err)
		}
	}

	return sink, nil
}

func (s *Sink) testConnection() error {
	req, err := http.NewRequest("GET", s.baseURL+"/_cluster/health", nil)
	if err != nil {
		return err
	}

	resp, err := s.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return fmt.Errorf("elasticsearch health check failed with status %d", resp.StatusCode)
	}

	return nil
}

func (s *Sink) createIndexIfNotExists() error {
	// Check if index exists
	req, err := http.NewRequest("HEAD", fmt.Sprintf("%s/%s", s.baseURL, s.index), nil)
	if err != nil {
		return err
	}

	resp, err := s.client.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()

	if resp.StatusCode == 200 {
		return nil // Index already exists
	}

	// Create index
	createBody := make(map[string]interface{})
	if s.indexSettings != nil {
		createBody["settings"] = s.indexSettings
	}
	if s.mapping != nil {
		createBody["mappings"] = s.mapping
	}

	bodyBytes, err := json.Marshal(createBody)
	if err != nil {
		return err
	}

	req, err = http.NewRequest("PUT", fmt.Sprintf("%s/%s", s.baseURL, s.index), bytes.NewReader(bodyBytes))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err = s.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("index creation failed with status %d: %s", resp.StatusCode, string(body))
	}

	return nil
}

func (s *Sink) Write(ctx context.Context, chunk connectors.Chunk) error {
	var documents []map[string]interface{}
	if err := json.Unmarshal(chunk.Data, &documents); err != nil {
		return fmt.Errorf("failed to unmarshal chunk data: %w", err)
	}

	s.documentBatch = append(s.documentBatch, documents...)

	if len(s.documentBatch) >= s.batchSize {
		return s.flushBatch(ctx)
	}

	return nil
}

func (s *Sink) flushBatch(ctx context.Context) error {
	if len(s.documentBatch) == 0 {
		return nil
	}

	bulkBody := s.buildBulkBody(s.documentBatch)

	url := fmt.Sprintf("%s/_bulk", s.baseURL)
	if s.refresh != "false" {
		url += "?refresh=" + s.refresh
	}

	req, err := http.NewRequestWithContext(ctx, "POST", url, strings.NewReader(bulkBody))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-ndjson")

	resp, err := s.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("bulk request failed with status %d: %s", resp.StatusCode, string(body))
	}

	var bulkResp BulkResponse
	if err := json.NewDecoder(resp.Body).Decode(&bulkResp); err != nil {
		return fmt.Errorf("failed to decode bulk response: %w", err)
	}

	if bulkResp.Errors {
		return s.handleBulkErrors(bulkResp.Items)
	}

	s.documentBatch = nil
	return nil
}

func (s *Sink) buildBulkBody(documents []map[string]interface{}) string {
	var builder strings.Builder

	for _, doc := range documents {
		// Build action line
		action := map[string]interface{}{
			s.mode: map[string]interface{}{
				"_index": s.index,
			},
		}

		actionMeta := action[s.mode].(map[string]interface{})

		// Set document ID if specified
		if s.idField != "" {
			if id, exists := doc[s.idField]; exists {
				actionMeta["_id"] = id
			}
		}

		// Set pipeline if specified
		if s.pipeline != "" {
			actionMeta["pipeline"] = s.pipeline
		}

		// Set routing if specified
		if s.routing != "" {
			if routing, exists := doc[s.routing]; exists {
				actionMeta["routing"] = routing
			}
		}

		actionBytes, _ := json.Marshal(action)
		builder.Write(actionBytes)
		builder.WriteByte('\n')

		// Build document line (except for delete operations)
		if s.mode != "delete" {
			docBytes, _ := json.Marshal(doc)
			builder.Write(docBytes)
			builder.WriteByte('\n')
		}
	}

	return builder.String()
}

func (s *Sink) handleBulkErrors(items []map[string]map[string]interface{}) error {
	var errors []string

	for i, item := range items {
		for _, result := range item {
			if errorInfo, exists := result["error"]; exists {
				errorBytes, _ := json.Marshal(errorInfo)
				errors = append(errors, fmt.Sprintf("Document %d: %s", i, string(errorBytes)))
			}
		}
	}

	if len(errors) > 0 {
		return fmt.Errorf("bulk operation had %d errors: %s", len(errors), strings.Join(errors[:min(len(errors), 5)], "; "))
	}

	return nil
}

func (s *Sink) Info(ctx context.Context) (*connectors.SinkInfo, error) {
	return &connectors.SinkInfo{
		SupportsResume:   false,
		SupportsChecksum: false,
		Metadata: map[string]string{
			"type":       "elasticsearch",
			"index":      s.index,
			"mode":       s.mode,
			"batch_size": strconv.Itoa(s.batchSize),
			"refresh":    s.refresh,
		},
	}, nil
}

func (s *Sink) Close() error {
	if len(s.documentBatch) > 0 {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := s.flushBatch(ctx); err != nil {
			return err
		}
	}
	return nil
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
