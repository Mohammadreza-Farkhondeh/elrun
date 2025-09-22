package config

import (
	"fmt"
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
			Workers:     1,
		},
		Resume: ResumeConfig{
			Enabled: true,
			File:    defaultResume,
		},
		Logger: LoggerConfig{
			Level:  "info",
			Format: "console",
		},
	}
}

func Load(configFile string, overrides map[string]interface{}) (*Config, error) {
	cfg := Default()

	v := viper.New()
	v.SetEnvPrefix("ELRUN")
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	v.AutomaticEnv()

	v.SetDefault("config_version", cfg.Version)

	v.SetDefault("source.type", cfg.Source.Type)
	v.SetDefault("source.args", cfg.Source.Args)

	v.SetDefault("sink.type", cfg.Sink.Type)
	v.SetDefault("sink.args", cfg.Sink.Args)

	v.SetDefault("pipeline.chunk_size", cfg.Pipeline.ChunkSize)
	v.SetDefault("pipeline.compression", cfg.Pipeline.Compression)
	v.SetDefault("pipeline.checksum", cfg.Pipeline.Checksum)
	v.SetDefault("pipeline.workers", cfg.Pipeline.Workers)

	v.SetDefault("resume.enabled", cfg.Resume.Enabled)
	v.SetDefault("resume.file", cfg.Resume.File)

	v.SetDefault("logger.level", cfg.Logger.Level)
	v.SetDefault("logger.format", cfg.Logger.Format)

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
		if configFile != "" {
			return nil, fmt.Errorf("failed to read config file %s: %w", configFile, err)
		}
	}

	for key, value := range overrides {
		v.Set(key, value)
	}

	if err := v.UnmarshalExact(cfg); err != nil {
		return nil, fmt.Errorf("failed to unmarshal config: %w", err)
	}

	cfg.normalize()
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid configuration: %w", err)
	}

	return cfg, nil
}

func (c *Config) normalize() {
	maxWorkers := runtime.NumCPU() * 2
	if c.Pipeline.Workers <= 0 {
		c.Pipeline.Workers = 1
	}
	if c.Pipeline.Workers > maxWorkers {
		c.Pipeline.Workers = maxWorkers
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
	if strings.TrimSpace(c.Source.Type) == "" {
		return fmt.Errorf("source.type is required")
	}
	if strings.TrimSpace(c.Sink.Type) == "" {
		return fmt.Errorf("sink.type is required")
	}
	if c.Pipeline.ChunkSize < 1024 {
		return fmt.Errorf("pipeline.chunk_size must be >= 1024 bytes")
	}
	if c.Pipeline.Workers <= 0 {
		return fmt.Errorf("pipeline.workers must be positive")
	}
	switch strings.ToLower(c.Pipeline.Compression) {
	case "none", "gzip", "zstd", "snappy":
	default:
		return fmt.Errorf("pipeline.compression must be one of: none,gzip,zstd,snappy")
	}
	if c.Resume.Enabled && strings.TrimSpace(c.Resume.File) == "" {
		return fmt.Errorf("resume.file is required when resume.enabled is true")
	}
	switch strings.ToLower(c.Logger.Level) {
	case "debug", "info", "warn", "error":
	default:
		return fmt.Errorf("logger.level must be one of: debug,info,warn,error")
	}

	return nil
}

func (c *Config) ToYAML() (string, error) {
	type redactable struct {
		Version  string         `yaml:"config_version"`
		Source   SourceConfig   `yaml:"source"`
		Sink     SinkConfig     `yaml:"sink"`
		Pipeline PipelineConfig `yaml:"pipeline"`
		Resume   ResumeConfig   `yaml:"resume"`
		Logger   LoggerConfig   `yaml:"logger"`
	}
	r := redactable{
		Version:  c.Version,
		Source:   c.Source,
		Sink:     c.Sink,
		Pipeline: c.Pipeline,
		Resume:   c.Resume,
		Logger:   c.Logger,
	}

	redactMap := func(m map[string]interface{}) {
		if m == nil {
			return
		}
		for k := range m {
			lk := strings.ToLower(k)
			if strings.Contains(lk, "pass") || strings.Contains(lk, "secret") || strings.Contains(lk, "key") || strings.Contains(lk, "token") || strings.Contains(lk, "credential") {
				m[k] = "<redacted>"
			}
		}
	}

	redactMap(r.Source.Args)
	redactMap(r.Sink.Args)

	out, err := yaml.Marshal(r)
	if err != nil {
		return "", err
	}
	return string(out), nil
}
