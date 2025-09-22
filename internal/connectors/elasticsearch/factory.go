package elasticsearch

import (
	"fmt"
	"net/url"
	"strings"

	"github.com/Mohammadreza-Farkhondeh/elrun/internal/config"
	"github.com/Mohammadreza-Farkhondeh/elrun/internal/connectors"
)

type Factory struct{}

func (f *Factory) Type() string {
	return "elasticsearch"
}

func (f *Factory) CreateSource(cfg config.SourceConfig) (connectors.Source, error) {
	if cfg.URI == "" {
		return nil, fmt.Errorf("elasticsearch source URI is required")
	}
	return NewSource(cfg.URI, cfg.Args)
}

func (f *Factory) CreateSink(cfg config.SinkConfig) (connectors.Sink, error) {
	if cfg.URI == "" {
		return nil, fmt.Errorf("elasticsearch sink URI is required")
	}
	return NewSink(cfg.URI, cfg.Args)
}

func (f *Factory) ValidateSource(cfg config.SourceConfig) error {
	if cfg.URI == "" {
		return fmt.Errorf("elasticsearch source URI is required")
	}

	parsedURL, err := url.Parse(cfg.URI)
	if err != nil {
		return fmt.Errorf("invalid elasticsearch URI: %w", err)
	}

	if parsedURL.Scheme != "http" && parsedURL.Scheme != "https" {
		return fmt.Errorf("elasticsearch URI must use http:// or https:// scheme")
	}

	if parsedURL.Host == "" {
		return fmt.Errorf("elasticsearch URI must specify host")
	}

	// Validate required args
	if cfg.Args != nil {
		if index, ok := cfg.Args["index"].(string); ok && strings.TrimSpace(index) == "" {
			return fmt.Errorf("elasticsearch index cannot be empty")
		}
	}

	return nil
}

func (f *Factory) ValidateSink(cfg config.SinkConfig) error {
	if cfg.URI == "" {
		return fmt.Errorf("elasticsearch sink URI is required")
	}

	parsedURL, err := url.Parse(cfg.URI)
	if err != nil {
		return fmt.Errorf("invalid elasticsearch URI: %w", err)
	}

	if parsedURL.Scheme != "http" && parsedURL.Scheme != "https" {
		return fmt.Errorf("elasticsearch URI must use http:// or https:// scheme")
	}

	if parsedURL.Host == "" {
		return fmt.Errorf("elasticsearch URI must specify host")
	}

	// Validate required args
	if cfg.Args != nil {
		if index, ok := cfg.Args["index"].(string); ok && strings.TrimSpace(index) == "" {
			return fmt.Errorf("elasticsearch index cannot be empty")
		}
	}

	return nil
}

func (f *Factory) SourceSchema() map[string]interface{} {
	return map[string]interface{}{
		"type": "object",
		"properties": map[string]interface{}{
			"uri": map[string]interface{}{
				"type":        "string",
				"description": "Elasticsearch cluster URI",
				"examples":    []string{"http://localhost:9200", "https://elastic:password@cluster.elastic.co:9243"},
			},
			"args": map[string]interface{}{
				"type": "object",
				"properties": map[string]interface{}{
					"index": map[string]interface{}{
						"type":        "string",
						"description": "Elasticsearch index name",
						"examples":    []string{"logs-2024", "users"},
					},
					"query": map[string]interface{}{
						"type":        "object",
						"description": "Elasticsearch query DSL",
						"default":     map[string]interface{}{"match_all": map[string]interface{}{}},
					},
					"scroll_size": map[string]interface{}{
						"type":        "integer",
						"description": "Number of documents per scroll request",
						"default":     1000,
						"minimum":     1,
						"maximum":     10000,
					},
					"scroll_timeout": map[string]interface{}{
						"type":        "string",
						"description": "Scroll context timeout",
						"default":     "5m",
					},
					"sort": map[string]interface{}{
						"type":        "array",
						"items":       map[string]interface{}{"type": "object"},
						"description": "Sort criteria for consistent ordering",
					},
					"source_includes": map[string]interface{}{
						"type":        "array",
						"items":       map[string]interface{}{"type": "string"},
						"description": "Fields to include in source",
					},
					"source_excludes": map[string]interface{}{
						"type":        "array",
						"items":       map[string]interface{}{"type": "string"},
						"description": "Fields to exclude from source",
					},
				},
				"required": []string{"index"},
			},
		},
		"required": []string{"uri", "args"},
	}
}

func (f *Factory) SinkSchema() map[string]interface{} {
	return map[string]interface{}{
		"type": "object",
		"properties": map[string]interface{}{
			"uri": map[string]interface{}{
				"type":        "string",
				"description": "Elasticsearch cluster URI",
				"examples":    []string{"http://localhost:9200", "https://elastic:password@cluster.elastic.co:9243"},
			},
			"args": map[string]interface{}{
				"type": "object",
				"properties": map[string]interface{}{
					"index": map[string]interface{}{
						"type":        "string",
						"description": "Target index name",
					},
					"mode": map[string]interface{}{
						"type":        "string",
						"description": "Index mode",
						"enum":        []string{"create", "index", "update", "upsert"},
						"default":     "index",
					},
					"batch_size": map[string]interface{}{
						"type":        "integer",
						"description": "Number of documents per bulk request",
						"default":     1000,
						"minimum":     1,
						"maximum":     10000,
					},
					"id_field": map[string]interface{}{
						"type":        "string",
						"description": "Document field to use as _id",
					},
					"pipeline": map[string]interface{}{
						"type":        "string",
						"description": "Ingest pipeline to use",
					},
					"routing": map[string]interface{}{
						"type":        "string",
						"description": "Document routing field",
					},
					"refresh": map[string]interface{}{
						"type":        "string",
						"description": "Refresh policy",
						"enum":        []string{"true", "false", "wait_for"},
						"default":     "false",
					},
					"create_index": map[string]interface{}{
						"type":        "boolean",
						"description": "Create index if it doesn't exist",
						"default":     false,
					},
					"index_settings": map[string]interface{}{
						"type":        "object",
						"description": "Index settings for creation",
					},
					"mapping": map[string]interface{}{
						"type":        "object",
						"description": "Index mapping for creation",
					},
				},
				"required": []string{"index"},
			},
		},
		"required": []string{"uri", "args"},
	}
}

func (f *Factory) GetExamples() map[string]interface{} {
	return map[string]interface{}{
		"basic_source": map[string]interface{}{
			"type": "elasticsearch",
			"uri":  "http://localhost:9200",
			"args": map[string]interface{}{
				"index":       "logs-2024-01",
				"scroll_size": 5000,
				"query": map[string]interface{}{
					"range": map[string]interface{}{
						"@timestamp": map[string]interface{}{
							"gte": "2024-01-01",
							"lt":  "2024-02-01",
						},
					},
				},
			},
		},
		"filtered_source": map[string]interface{}{
			"type": "elasticsearch",
			"uri":  "https://elastic:password@cluster.elastic.co:9243",
			"args": map[string]interface{}{
				"index":           "users",
				"scroll_size":     1000,
				"source_includes": []string{"name", "email", "created_at"},
				"sort": []map[string]interface{}{
					{"created_at": map[string]interface{}{"order": "asc"}},
				},
			},
		},
		"bulk_sink": map[string]interface{}{
			"type": "elasticsearch",
			"uri":  "http://localhost:9200",
			"args": map[string]interface{}{
				"index":        "imported_data",
				"mode":         "index",
				"batch_size":   2000,
				"create_index": true,
				"refresh":      "wait_for",
			},
		},
		"upsert_sink": map[string]interface{}{
			"type": "elasticsearch",
			"uri":  "http://localhost:9200",
			"args": map[string]interface{}{
				"index":    "users",
				"mode":     "upsert",
				"id_field": "user_id",
				"routing":  "tenant_id",
			},
		},
	}
}
