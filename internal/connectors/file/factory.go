package file

import (
	"fmt"
	"github.com/Mohammadreza-Farkhondeh/elrun/internal/config"
	"github.com/Mohammadreza-Farkhondeh/elrun/internal/connectors"
	"github.com/Mohammadreza-Farkhondeh/elrun/internal/connectors/file/formats"
	"os"
	"path/filepath"
)

type Factory struct{}

func (f *Factory) Type() string {
	return "file"
}

func (f *Factory) CreateSource(cfg config.SourceConfig) (connectors.Source, error) {
	if cfg.URI == "" {
		return nil, fmt.Errorf("source URI is required")
	}
	return NewSource(cfg.URI, cfg.Args)
}

func (f *Factory) CreateSink(cfg config.SinkConfig) (connectors.Sink, error) {
	if cfg.URI == "" {
		return nil, fmt.Errorf("sink URI is required")
	}
	return NewSink(cfg.URI, cfg.Args)
}

func (f *Factory) ValidateSource(cfg config.SourceConfig) error {
	if cfg.URI == "" {
		return fmt.Errorf("source URI is required")
	}

	info, err := os.Stat(cfg.URI)
	if err != nil {
		if os.IsNotExist(err) {
			return fmt.Errorf("source file does not exist: %s", cfg.URI)
		}
		return fmt.Errorf("cannot access source file: %w", err)
	}

	if info.IsDir() {
		return fmt.Errorf("source path is a directory: %s", cfg.URI)
	}

	file, err := os.Open(cfg.URI)
	if err != nil {
		return fmt.Errorf("cannot open source file: %w", err)
	}
	defer file.Close()

	return f.validateFormatConfig(cfg.Args, cfg.URI, "source")
}

func (f *Factory) ValidateSink(cfg config.SinkConfig) error {
	if cfg.URI == "" {
		return fmt.Errorf("sink URI is required")
	}

	dir := filepath.Dir(cfg.URI)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return fmt.Errorf("cannot create sink directory: %w", err)
	}

	if _, err := os.Stat(cfg.URI); err == nil {
		file, err := os.OpenFile(cfg.URI, os.O_WRONLY, 0)
		if err != nil {
			return fmt.Errorf("sink file exists but not writable: %w", err)
		}
		file.Close()
	} else {
		file, err := os.Create(cfg.URI)
		if err != nil {
			return fmt.Errorf("cannot create sink file: %w", err)
		}
		file.Close()
		os.Remove(cfg.URI)
	}

	return f.validateFormatConfig(cfg.Args, cfg.URI, "sink")
}

func (f *Factory) validateFormatConfig(args map[string]interface{}, path, connectorType string) error {
	if args == nil {
		return nil
	}

	var format string
	if fmt, ok := args["format"].(string); ok {
		format = fmt
	} else {
		format = formats.DetectFormat(path)
	}

	if format == "raw" {
		return nil
	}

	registry := formats.GetRegistry()
	factory, err := registry.GetFactory(format)
	if err != nil {
		return fmt.Errorf("unsupported format %s: %w", format, err)
	}

	if formatArgs, ok := args["format_args"].(map[string]interface{}); ok {
		if err := factory.ValidateConfig(formatArgs); err != nil {
			return fmt.Errorf("invalid format configuration for %s: %w", format, err)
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
				"description": "Path to source file",
			},
			"args": map[string]interface{}{
				"type": "object",
				"properties": map[string]interface{}{
					"format": map[string]interface{}{
						"type":        "string",
						"description": "File format (auto-detected if not specified)",
						"enum":        []string{"raw", "csv", "json", "xml", "parquet"},
					},
					"format_args": map[string]interface{}{
						"type":        "object",
						"description": "Format-specific arguments",
						"properties": map[string]interface{}{
							// CSV options
							"delimiter": map[string]interface{}{
								"type":        "string",
								"description": "CSV delimiter (default: ',')",
								"default":     ",",
							},
							"has_header": map[string]interface{}{
								"type":        "boolean",
								"description": "CSV has header row (default: true)",
								"default":     true,
							},
							// JSON options
							"is_array": map[string]interface{}{
								"type":        "boolean",
								"description": "JSON is array format vs JSON lines (default: false)",
								"default":     false,
							},
						},
					},
				},
				"additionalProperties": true,
			},
		},
		"required": []string{"uri"},
	}
}

func (f *Factory) SinkSchema() map[string]interface{} {
	return map[string]interface{}{
		"type": "object",
		"properties": map[string]interface{}{
			"uri": map[string]interface{}{
				"type":        "string",
				"description": "Path to destination file",
			},
			"args": map[string]interface{}{
				"type": "object",
				"properties": map[string]interface{}{
					"sync": map[string]interface{}{
						"type":        "boolean",
						"description": "Sync after each write (raw mode only)",
						"default":     true,
					},
					"create_dirs": map[string]interface{}{
						"type":        "boolean",
						"description": "Create parent directories",
						"default":     true,
					},
					"format": map[string]interface{}{
						"type":        "string",
						"description": "File format (auto-detected if not specified)",
						"enum":        []string{"raw", "csv", "json", "xml", "parquet"},
					},
					"format_args": map[string]interface{}{
						"type":        "object",
						"description": "Format-specific arguments",
						"properties": map[string]interface{}{
							// CSV options
							"delimiter": map[string]interface{}{
								"type":        "string",
								"description": "CSV delimiter (default: ',')",
								"default":     ",",
							},
							"write_header": map[string]interface{}{
								"type":        "boolean",
								"description": "Write CSV header row (default: true)",
								"default":     true,
							},
							// JSON options
							"as_array": map[string]interface{}{
								"type":        "boolean",
								"description": "Write as JSON array vs JSON lines (default: false)",
								"default":     false,
							},
						},
					},
				},
			},
		},
		"required": []string{"uri"},
	}
}

func (f *Factory) GetExamples() map[string]interface{} {
	return map[string]interface{}{
		"csv_source": map[string]interface{}{
			"type": "file",
			"uri":  "/path/to/data.csv",
			"args": map[string]interface{}{
				"format": "csv",
				"format_args": map[string]interface{}{
					"delimiter":  ",",
					"has_header": true,
				},
			},
		},
		"json_sink": map[string]interface{}{
			"type": "file",
			"uri":  "/path/to/output.json",
			"args": map[string]interface{}{
				"format": "json",
				"format_args": map[string]interface{}{
					"as_array": true,
				},
			},
		},
		"raw_file": map[string]interface{}{
			"type": "file",
			"uri":  "/path/to/binary.dat",
			"args": map[string]interface{}{
				"sync": true,
			},
		},
	}
}
