package config

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/spf13/viper"
	"gopkg.in/yaml.v3"
)

type Config struct {
	Version  string         `yaml:"config_version" mapstructure:"config_version"`
	Source   SourceConfig   `yaml:"source" mapstructure:"source"`
	Sink     SinkConfig     `yaml:"sink" mapstructure:"sink"`
	Pipeline PipelineConfig `yaml:"pipeline" mapstructure:"pipeline"`
	Resume   ResumeConfig   `yaml:"resume" mapstructure:"resume"`
	Logger   LoggerConfig   `yaml:"logger" mapstructure:"logger"`
	Metrics  MetricsConfig  `yaml:"metrics" mapstructure:"metrics"`
}

type SourceConfig struct {
	Type string                 `yaml:"type" mapstructure:"type"`
	URI  string                 `yaml:"uri" mapstructure:"uri"`
	Args map[string]interface{} `yaml:"args" mapstructure:"args"`
}

type SinkConfig struct {
	Type string                 `yaml:"type" mapstructure:"type"`
	URI  string                 `yaml:"uri" mapstructure:"uri"`
	Args map[string]interface{} `yaml:"args" mapstructure:"args"`
}

type PipelineConfig struct {
	ChunkSize   int64  `yaml:"chunk_size" mapstructure:"chunk_size"`
	Compression string `yaml:"compression" mapstructure:"compression"`
	Checksum    bool   `yaml:"checksum" mapstructure:"checksum"`
	Workers     int    `yaml:"workers" mapstructure:"workers"`
}

type ResumeConfig struct {
	Enabled bool   `yaml:"enabled" mapstructure:"enabled"`
	File    string `yaml:"file" mapstructure:"file"`
}

type LoggerConfig struct {
	Level  string `yaml:"level" mapstructure:"level"`
	Format string `yaml:"format" mapstructure:"format"`
}

type MetricsConfig struct {
	Enabled       bool   `yaml:"enabled" mapstructure:"enabled"`
	ListenAddress string `yaml:"listen_address" mapstructure:"listen_address"`
}

func Default() *Config {
	home, _ := os.UserHomeDir()
	defaultResume := "./elrun.resume"
	if home != "" {
		defaultResume = filepath.Join(home, ".config", "elrun", "elrun.resume")
	}

	return &Config{
		Version: "1",
		Source: SourceConfig{
			Type: "file",
			Args: make(map[string]interface{}),
		},
		Sink: SinkConfig{
			Type: "file",
			Args: make(map[string]interface{}),
		},
		Pipeline: PipelineConfig{
			ChunkSize:   16 * 1024 * 1024,
			Compression: "none",
			Checksum:    true,
			Workers:     runtime.NumCPU(),
		},
		Resume: ResumeConfig{
			Enabled: false,
			File:    defaultResume,
		},
		Logger: LoggerConfig{
			Level:  "info",
			Format: "console",
		},
		Metrics: MetricsConfig{
			Enabled:       false,
			ListenAddress: ":9090",
		},
	}
}

func Load(configFile string, overrides map[string]interface{}) (*Config, error) {
	cfg := Default()

	v := viper.New()
	v.SetEnvPrefix("ELRUN")
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	v.AutomaticEnv()

	v.SetDefault("source.type", cfg.Source.Type)
	v.SetDefault("sink.type", cfg.Sink.Type)
	v.SetDefault("pipeline.chunk_size", cfg.Pipeline.ChunkSize)
	v.SetDefault("pipeline.workers", cfg.Pipeline.Workers)
	v.SetDefault("resume.enabled", cfg.Resume.Enabled)
	v.SetDefault("resume.file", cfg.Resume.File)
	v.SetDefault("logger.level", cfg.Logger.Level)
	v.SetDefault("logger.format", cfg.Logger.Format)
	v.SetDefault("metrics.enabled", cfg.Metrics.Enabled)
	v.SetDefault("metrics.listen_address", cfg.Metrics.ListenAddress)

	if configFile != "" {
		v.SetConfigFile(configFile)
	} else {
		v.SetConfigName("elrun")
		v.SetConfigType("yaml")
		v.AddConfigPath(".")
		home, _ := os.UserHomeDir()
		if home != "" {
			v.AddConfigPath(filepath.Join(home, ".config", "elrun"))
		}
		v.AddConfigPath("/etc/elrun")
	}

	if err := v.ReadInConfig(); err != nil {
		var configFileNotFoundError viper.ConfigFileNotFoundError
		if !errors.As(err, &configFileNotFoundError) || configFile != "" {
			return nil, fmt.Errorf("failed to read config file: %w", err)
		}
	}

	for k, val := range overrides {
		v.Set(k, val)
	}

	if err := v.UnmarshalExact(cfg); err != nil {
		return nil, fmt.Errorf("failed to unmarshal config: %w", err)
	}

	cfg.normalize()
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid configuration:\n%w", err)
	}

	return cfg, nil
}

func (c *Config) normalize() {
	if c.Pipeline.Workers <= 0 {
		c.Pipeline.Workers = runtime.NumCPU()
	}
	if c.Pipeline.ChunkSize <= 0 {
		c.Pipeline.ChunkSize = 16 * 1024 * 1024
	}
	if c.Source.Args == nil {
		c.Source.Args = make(map[string]interface{})
	}
	if c.Sink.Args == nil {
		c.Sink.Args = make(map[string]interface{})
	}
}

func (c *Config) Validate() error {
	var errs []error

	if strings.TrimSpace(c.Source.Type) == "" {
		errs = append(errs, errors.New("  - source.type is required"))
	}
	if strings.TrimSpace(c.Sink.Type) == "" {
		errs = append(errs, errors.New("  - sink.type is required"))
	}
	if c.Pipeline.ChunkSize < 1024 {
		errs = append(errs, fmt.Errorf("  - pipeline.chunk_size must be >= 1024 bytes, got %d", c.Pipeline.ChunkSize))
	}
	if c.Pipeline.Workers <= 0 {
		errs = append(errs, fmt.Errorf("  - pipeline.workers must be positive, got %d", c.Pipeline.Workers))
	}

	validCompressions := map[string]bool{"none": true, "gzip": true, "zstd": true, "snappy": true}
	if !validCompressions[strings.ToLower(c.Pipeline.Compression)] {
		errs = append(errs, fmt.Errorf("  - pipeline.compression must be one of: none, gzip, zstd, snappy, got '%s'", c.Pipeline.Compression))
	}

	if c.Resume.Enabled && strings.TrimSpace(c.Resume.File) == "" {
		errs = append(errs, errors.New("  - resume.file required when resume.enabled = true"))
	}

	validLogLevels := map[string]bool{"debug": true, "info": true, "warn": true, "error": true}
	if !validLogLevels[strings.ToLower(c.Logger.Level)] {
		errs = append(errs, fmt.Errorf("  - logger.level must be one of: debug, info, warn, error, got '%s'", c.Logger.Level))
	}

	if c.Metrics.Enabled {
		if _, _, err := net.SplitHostPort(c.Metrics.ListenAddress); err != nil {
			errs = append(errs, fmt.Errorf("  - metrics.listen_address invalid: %w", err))
		}
	}

	return errors.Join(errs...)
}

func (c *Config) ToYAML() (string, error) {
	redacted := *c
	redacted.Source.Args = redactMap(c.Source.Args)
	redacted.Sink.Args = redactMap(c.Sink.Args)

	out, err := yaml.Marshal(redacted)
	if err != nil {
		return "", err
	}
	return string(out), nil
}

func redactMap(m map[string]interface{}) map[string]interface{} {
	if m == nil {
		return nil
	}
	cp := make(map[string]interface{}, len(m))
	for k, v := range m {
		cp[k] = v
	}
	for k := range cp {
		lk := strings.ToLower(k)
		if strings.Contains(lk, "pass") || strings.Contains(lk, "secret") ||
			strings.Contains(lk, "key") || strings.Contains(lk, "token") ||
			strings.Contains(lk, "credential") {
			cp[k] = "<redacted>"
		}
	}
	return cp
}
