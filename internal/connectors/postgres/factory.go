package postgres

import (
	"fmt"
	"net/url"
	"strings"

	"github.com/Mohammadreza-Farkhondeh/elrun/internal/config"
	"github.com/Mohammadreza-Farkhondeh/elrun/internal/connectors"
)

type Factory struct{}

func (f *Factory) Type() string {
	return "postgres"
}

func (f *Factory) CreateSource(cfg config.SourceConfig) (connectors.Source, error) {
	if cfg.URI == "" {
		return nil, fmt.Errorf("postgres source URI is required")
	}
	return NewSource(cfg.URI, cfg.Args)
}

func (f *Factory) CreateSink(cfg config.SinkConfig) (connectors.Sink, error) {
	if cfg.URI == "" {
		return nil, fmt.Errorf("postgres sink URI is required")
	}
	return NewSink(cfg.URI, cfg.Args)
}

func (f *Factory) ValidateSource(cfg config.SourceConfig) error {
	if cfg.URI == "" {
		return fmt.Errorf("postgres source URI is required")
	}

	parsedURL, err := url.Parse(cfg.URI)
	if err != nil {
		return fmt.Errorf("invalid postgres URI: %w", err)
	}

	if parsedURL.Scheme != "postgres" && parsedURL.Scheme != "postgresql" {
		return fmt.Errorf("postgres URI must use postgres:// or postgresql:// scheme")
	}

	if parsedURL.Host == "" {
		return fmt.Errorf("postgres URI must specify host")
	}

	if cfg.Args != nil {
		if query, ok := cfg.Args["query"].(string); ok && strings.TrimSpace(query) == "" {
			return fmt.Errorf("postgres query cannot be empty")
		}
	}

	return nil
}

func (f *Factory) ValidateSink(cfg config.SinkConfig) error {
	if cfg.URI == "" {
		return fmt.Errorf("postgres sink URI is required")
	}

	parsedURL, err := url.Parse(cfg.URI)
	if err != nil {
		return fmt.Errorf("invalid postgres URI: %w", err)
	}

	if parsedURL.Scheme != "postgres" && parsedURL.Scheme != "postgresql" {
		return fmt.Errorf("postgres URI must use postgres:// or postgresql:// scheme")
	}

	if parsedURL.Host == "" {
		return fmt.Errorf("postgres URI must specify host")
	}

	if cfg.Args != nil {
		if table, ok := cfg.Args["table"].(string); ok && strings.TrimSpace(table) == "" {
			return fmt.Errorf("postgres table cannot be empty")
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
				"description": "PostgreSQL connection URI (postgres://user:pass@host:port/database)",
				"examples":    []string{"postgres://user:password@localhost:5432/mydb"},
			},
			"args": map[string]interface{}{
				"type": "object",
				"properties": map[string]interface{}{
					"query": map[string]interface{}{
						"type":        "string",
						"description": "SQL query to execute",
						"examples":    []string{"SELECT * FROM users WHERE created_at > '2023-01-01'"},
					},
					"table": map[string]interface{}{
						"type":        "string",
						"description": "Table name (alternative to query)",
					},
					"batch_size": map[string]interface{}{
						"type":        "integer",
						"description": "Number of rows to fetch per batch",
						"default":     1000,
						"minimum":     1,
						"maximum":     100000,
					},
					"timeout": map[string]interface{}{
						"type":        "integer",
						"description": "Query timeout in seconds",
						"default":     300,
					},
				},
				"oneOf": []map[string]interface{}{
					{"required": []string{"query"}},
					{"required": []string{"table"}},
				},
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
				"description": "PostgreSQL connection URI (postgres://user:pass@host:port/database)",
				"examples":    []string{"postgres://user:password@localhost:5432/mydb"},
			},
			"args": map[string]interface{}{
				"type": "object",
				"properties": map[string]interface{}{
					"table": map[string]interface{}{
						"type":        "string",
						"description": "Target table name",
					},
					"mode": map[string]interface{}{
						"type":        "string",
						"description": "Insert mode",
						"enum":        []string{"insert", "upsert", "replace"},
						"default":     "insert",
					},
					"batch_size": map[string]interface{}{
						"type":        "integer",
						"description": "Number of rows to insert per batch",
						"default":     1000,
						"minimum":     1,
						"maximum":     10000,
					},
					"create_table": map[string]interface{}{
						"type":        "boolean",
						"description": "Create table if it doesn't exist",
						"default":     false,
					},
					"truncate": map[string]interface{}{
						"type":        "boolean",
						"description": "Truncate table before inserting",
						"default":     false,
					},
					"conflict_columns": map[string]interface{}{
						"type":        "array",
						"items":       map[string]interface{}{"type": "string"},
						"description": "Columns to use for conflict resolution in upsert mode",
					},
				},
				"required": []string{"table"},
			},
		},
		"required": []string{"uri", "args"},
	}
}

func (f *Factory) GetExamples() map[string]interface{} {
	return map[string]interface{}{
		"query_source": map[string]interface{}{
			"type": "postgres",
			"uri":  "postgres://user:pass@localhost:5432/mydb",
			"args": map[string]interface{}{
				"query":      "SELECT id, name, email FROM users ORDER BY id",
				"batch_size": 5000,
				"timeout":    600,
			},
		},
		"table_source": map[string]interface{}{
			"type": "postgres",
			"uri":  "postgres://user:pass@localhost:5432/mydb",
			"args": map[string]interface{}{
				"table":      "orders",
				"batch_size": 1000,
			},
		},
		"insert_sink": map[string]interface{}{
			"type": "postgres",
			"uri":  "postgres://user:pass@localhost:5432/target_db",
			"args": map[string]interface{}{
				"table":        "imported_data",
				"mode":         "insert",
				"batch_size":   2000,
				"create_table": true,
			},
		},
		"upsert_sink": map[string]interface{}{
			"type": "postgres",
			"uri":  "postgres://user:pass@localhost:5432/target_db",
			"args": map[string]interface{}{
				"table":            "users",
				"mode":             "upsert",
				"conflict_columns": []string{"email"},
				"batch_size":       1000,
			},
		},
	}
}
