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

type Source struct {
	baseURL        string
	client         *http.Client
	index          string
	query          map[string]interface{}
	scrollSize     int
	scrollTimeout  string
	sort           []map[string]interface{}
	sourceIncludes []string
	sourceExcludes []string
}

type ScrollResponse struct {
	ScrollID string `json:"_scroll_id"`
	Hits     struct {
		Total struct {
			Value int64 `json:"value"`
		} `json:"total"`
		Hits []struct {
			ID     string                 `json:"_id"`
			Source map[string]interface{} `json:"_source"`
			Index  string                 `json:"_index"`
			Type   string                 `json:"_type"`
		} `json:"hits"`
	} `json:"hits"`
}

func NewSource(baseURL string, args map[string]interface{}) (*Source, error) {
	source := &Source{
		baseURL:       strings.TrimSuffix(baseURL, "/"),
		client:        &http.Client{Timeout: 30 * time.Second},
		scrollSize:    1000,
		scrollTimeout: "5m",
		query:         map[string]interface{}{"match_all": map[string]interface{}{}},
	}

	if args == nil {
		return nil, fmt.Errorf("elasticsearch source requires 'index' argument")
	}

	index, ok := args["index"].(string)
	if !ok || index == "" {
		return nil, fmt.Errorf("elasticsearch source requires 'index' argument")
	}
	source.index = index

	if query, ok := args["query"].(map[string]interface{}); ok {
		source.query = query
	}

	if scrollSize, ok := args["scroll_size"]; ok {
		if ss, ok := scrollSize.(int); ok {
			source.scrollSize = ss
		} else if ss, ok := scrollSize.(float64); ok {
			source.scrollSize = int(ss)
		}
	}

	if scrollTimeout, ok := args["scroll_timeout"].(string); ok {
		source.scrollTimeout = scrollTimeout
	}

	if sort, ok := args["sort"].([]interface{}); ok {
		for _, s := range sort {
			if sortMap, ok := s.(map[string]interface{}); ok {
				source.sort = append(source.sort, sortMap)
			}
		}
	}

	if includes, ok := args["source_includes"].([]interface{}); ok {
		for _, inc := range includes {
			if incStr, ok := inc.(string); ok {
				source.sourceIncludes = append(source.sourceIncludes, incStr)
			}
		}
	}

	if excludes, ok := args["source_excludes"].([]interface{}); ok {
		for _, exc := range excludes {
			if excStr, ok := exc.(string); ok {
				source.sourceExcludes = append(source.sourceExcludes, excStr)
			}
		}
	}

	// Test connection
	if err := source.testConnection(); err != nil {
		return nil, fmt.Errorf("elasticsearch connection test failed: %w", err)
	}

	return source, nil
}

func (s *Source) testConnection() error {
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

func (s *Source) Read(ctx context.Context, chunkSize int64) (<-chan connectors.Chunk, <-chan error) {
	chunkCh := make(chan connectors.Chunk, 10)
	errCh := make(chan error, 1)

	go func() {
		defer close(chunkCh)
		defer close(errCh)

		scrollID, err := s.initializeScroll(ctx)
		if err != nil {
			errCh <- fmt.Errorf("failed to initialize scroll: %w", err)
			return
		}

		defer s.clearScroll(scrollID)

		chunkID := 0
		for {
			select {
			case <-ctx.Done():
				errCh <- ctx.Err()
				return
			default:
			}

			documents, newScrollID, err := s.scroll(ctx, scrollID)
			if err != nil {
				errCh <- fmt.Errorf("scroll failed: %w", err)
				return
			}

			if len(documents) == 0 {
				return // No more documents
			}

			scrollID = newScrollID

			chunk, err := s.createChunk(documents, chunkID)
			if err != nil {
				errCh <- fmt.Errorf("failed to create chunk: %w", err)
				return
			}

			select {
			case chunkCh <- chunk:
				chunkID++
			case <-ctx.Done():
				errCh <- ctx.Err()
				return
			}
		}
	}()

	return chunkCh, errCh
}

func (s *Source) initializeScroll(ctx context.Context) (string, error) {
	searchBody := map[string]interface{}{
		"query": s.query,
		"size":  s.scrollSize,
	}

	if len(s.sort) > 0 {
		searchBody["sort"] = s.sort
	}

	if len(s.sourceIncludes) > 0 || len(s.sourceExcludes) > 0 {
		source := make(map[string]interface{})
		if len(s.sourceIncludes) > 0 {
			source["includes"] = s.sourceIncludes
		}
		if len(s.sourceExcludes) > 0 {
			source["excludes"] = s.sourceExcludes
		}
		searchBody["_source"] = source
	}

	bodyBytes, err := json.Marshal(searchBody)
	if err != nil {
		return "", err
	}

	url := fmt.Sprintf("%s/%s/_search?scroll=%s", s.baseURL, s.index, s.scrollTimeout)
	req, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewReader(bodyBytes))
	if err != nil {
		return "", err
	}

	req.Header.Set("Content-Type", "application/json")

	resp, err := s.client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		body, _ := io.ReadAll(resp.Body)
		return "", fmt.Errorf("elasticsearch search failed with status %d: %s", resp.StatusCode, string(body))
	}

	var scrollResp ScrollResponse
	if err := json.NewDecoder(resp.Body).Decode(&scrollResp); err != nil {
		return "", err
	}

	return scrollResp.ScrollID, nil
}

func (s *Source) scroll(ctx context.Context, scrollID string) ([]map[string]interface{}, string, error) {
	scrollBody := map[string]interface{}{
		"scroll":    s.scrollTimeout,
		"scroll_id": scrollID,
	}

	bodyBytes, err := json.Marshal(scrollBody)
	if err != nil {
		return nil, "", err
	}

	url := fmt.Sprintf("%s/_search/scroll", s.baseURL)
	req, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, "", err
	}

	req.Header.Set("Content-Type", "application/json")

	resp, err := s.client.Do(req)
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		body, _ := io.ReadAll(resp.Body)
		return nil, "", fmt.Errorf("elasticsearch scroll failed with status %d: %s", resp.StatusCode, string(body))
	}

	var scrollResp ScrollResponse
	if err := json.NewDecoder(resp.Body).Decode(&scrollResp); err != nil {
		return nil, "", err
	}

	documents := make([]map[string]interface{}, len(scrollResp.Hits.Hits))
	for i, hit := range scrollResp.Hits.Hits {
		doc := make(map[string]interface{})
		doc["_id"] = hit.ID
		doc["_index"] = hit.Index
		for k, v := range hit.Source {
			doc[k] = v
		}
		documents[i] = doc
	}

	return documents, scrollResp.ScrollID, nil
}

func (s *Source) clearScroll(scrollID string) {
	if scrollID == "" {
		return
	}

	clearBody := map[string]interface{}{
		"scroll_id": scrollID,
	}

	bodyBytes, _ := json.Marshal(clearBody)
	url := fmt.Sprintf("%s/_search/scroll", s.baseURL)
	req, _ := http.NewRequest("DELETE", url, bytes.NewReader(bodyBytes))
	req.Header.Set("Content-Type", "application/json")

	s.client.Do(req) // Best effort cleanup
}

func (s *Source) createChunk(documents []map[string]interface{}, chunkID int) (connectors.Chunk, error) {
	data, err := json.Marshal(documents)
	if err != nil {
		return connectors.Chunk{}, err
	}

	return connectors.Chunk{
		ID:     fmt.Sprintf("elasticsearch-chunk-%d", chunkID),
		Data:   data,
		Offset: int64(chunkID),
		Size:   int64(len(data)),
		Metadata: map[string]string{
			"source":       "elasticsearch",
			"index":        s.index,
			"record_count": strconv.Itoa(len(documents)),
		},
	}, nil
}

func (s *Source) Size() int64 {
	// Elasticsearch size is dynamic and expensive to compute accurately
	return -1
}

func (s *Source) Info(ctx context.Context) (*connectors.SourceInfo, error) {
	return &connectors.SourceInfo{
		Size: -1,
		Metadata: map[string]string{
			"type":           "elasticsearch",
			"index":          s.index,
			"scroll_size":    strconv.Itoa(s.scrollSize),
			"scroll_timeout": s.scrollTimeout,
		},
	}, nil
}

func (s *Source) Close() error {
	// HTTP client doesn't need explicit closing
	return nil
}
