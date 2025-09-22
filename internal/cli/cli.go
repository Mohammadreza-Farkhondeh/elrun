package cli

import (
	"context"
	"fmt"
	"os"

	"github.com/spf13/cobra"
	"go.uber.org/zap"

	"github.com/Mohammadreza-Farkhondeh/elrun/internal/config"
	"github.com/Mohammadreza-Farkhondeh/elrun/internal/connectors"
	"github.com/Mohammadreza-Farkhondeh/elrun/internal/pipeline"
)

type Command string

const (
	CommandRun            Command = "run"
	CommandDumpConfig     Command = "dump-config"
	CommandGenerateConfig Command = "generate-config"
	CommandVersion        Command = "version"
)

const Version = "0.2.0-dev"

func ParseAndLoad(args []string) (*config.Config, Command, error) {
	var (
		configFile string
		sourceURI  string
		sourceType string
		sinkURI    string
		sinkType   string
		chunkSize  int64
		resume     string
		dumpConfig bool
		generate   bool
		version    bool
		verbose    bool
		workers    int
	)

	rootCmd := &cobra.Command{
		Use:   "elrun",
		Short: "A portable data extract & load CLI tool",
		Long: `ELRun is a lightweight, single-binary tool for high-performance
data extraction and loading between heterogeneous systems.`,
		SilenceUsage: true,
	}

	rootCmd.PersistentFlags().StringVarP(&configFile, "config", "c", "", "config file path")
	rootCmd.PersistentFlags().BoolVarP(&verbose, "verbose", "v", false, "verbose output")

	rootCmd.Flags().StringVar(&sourceURI, "source", "", "source URI")
	rootCmd.Flags().StringVar(&sourceType, "source-type", "file", "source type (file, postgres, etc.)")

	rootCmd.Flags().StringVar(&sinkURI, "sink", "", "sink URI")
	rootCmd.Flags().StringVar(&sinkType, "sink-type", "file", "sink type (file, s3, etc.)")

	rootCmd.Flags().Int64Var(&chunkSize, "chunk-size", 16*1024*1024, "chunk size in bytes")
	rootCmd.Flags().IntVar(&workers, "workers", 0, "number of worker goroutines (0 = auto)")
	rootCmd.Flags().StringVar(&resume, "resume", "", "resume file path")

	rootCmd.Flags().BoolVar(&dumpConfig, "dump-config", false, "dump effective configuration")
	rootCmd.Flags().BoolVar(&generate, "generate-config", false, "generate configuration template")
	rootCmd.Flags().BoolVar(&version, "version", false, "show version")

	rootCmd.SetArgs(args)
	if err := rootCmd.ParseFlags(args); err != nil {
		return nil, "", err
	}

	overrides := make(map[string]interface{})
	if sourceURI != "" {
		overrides["source.uri"] = sourceURI
	}
	if sourceType != "" {
		overrides["source.type"] = sourceType
	}
	if sinkURI != "" {
		overrides["sink.uri"] = sinkURI
	}
	if sinkType != "" {
		overrides["sink.type"] = sinkType
	}
	if chunkSize != 16*1024*1024 {
		overrides["pipeline.chunk_size"] = chunkSize
	}
	if workers > 0 {
		overrides["pipeline.workers"] = workers
	}
	if resume != "" {
		overrides["resume.file"] = resume
	}
	if verbose {
		overrides["logger.level"] = "debug"
	}

	cmd := CommandRun
	if version {
		cmd = CommandVersion
	} else if dumpConfig {
		cmd = CommandDumpConfig
	} else if generate {
		cmd = CommandGenerateConfig
	}

	cfg, err := config.Load(configFile, overrides)
	if err != nil {
		return nil, "", err
	}

	return cfg, cmd, nil
}

type Executor struct {
	log *zap.Logger
}

func NewExecutor(log *zap.Logger) *Executor {
	return &Executor{log: log}
}

func (e *Executor) Execute(ctx context.Context, cmd Command, cfg *config.Config) error {
	switch cmd {
	case CommandRun:
		return e.runPipeline(ctx, cfg)
	case CommandDumpConfig:
		return e.dumpConfig(cfg)
	case CommandGenerateConfig:
		return e.generateConfig()
	case CommandVersion:
		return e.showVersion()
	default:
		return fmt.Errorf("unknown command: %s", cmd)
	}
}

func (e *Executor) runPipeline(ctx context.Context, cfg *config.Config) error {
	e.log.Info("Starting pipeline",
		zap.String("source_type", cfg.Source.Type),
		zap.String("sink_type", cfg.Sink.Type),
		zap.Int("workers", cfg.Pipeline.Workers),
	)

	source, err := connectors.NewSource(cfg.Source)
	if err != nil {
		return fmt.Errorf("failed to create source: %w", err)
	}
	defer func() {
		_ = source.Close()
	}()

	sink, err := connectors.NewSink(cfg.Sink)
	if err != nil {
		return fmt.Errorf("failed to create sink: %w", err)
	}
	defer func() {
		_ = sink.Close()
	}()

	p := pipeline.New(source, sink, cfg.Pipeline, cfg.Resume, e.log)
	return p.Run(ctx)
}

func (e *Executor) dumpConfig(cfg *config.Config) error {
	yaml, err := cfg.ToYAML()
	if err != nil {
		return err
	}
	fmt.Print(yaml)
	return nil
}

func (e *Executor) generateConfig() error {
	cfg := config.Default()
	yaml, err := cfg.ToYAML()
	if err != nil {
		return err
	}
	fmt.Print(yaml)
	return nil
}

func (e *Executor) showVersion() error {
	fmt.Fprintln(os.Stdout, "elrun version", Version)
	return nil
}
