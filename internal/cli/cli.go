package cli

import (
	"context"
	"fmt"
	"go.uber.org/zap"
	"strings"

	"github.com/Mohammadreza-Farkhondeh/elrun/internal/config"
	"github.com/Mohammadreza-Farkhondeh/elrun/internal/connectors"
	"github.com/Mohammadreza-Farkhondeh/elrun/internal/pipeline"

	"github.com/spf13/cobra"
	"gopkg.in/yaml.v3"
)

const Version = "0.3.0-dev"

func NewRootCmd() *cobra.Command {
	var (
		configFile string
		verbose    bool
		cfg        *config.Config
	)

	rootCmd := &cobra.Command{
		Use:           "elrun",
		Short:         "A portable data extract & load CLI tool",
		Long:          `ELRun is a lightweight, single-binary tool for high-performance data extraction and loading between heterogeneous systems.`,
		SilenceUsage:  true,
		SilenceErrors: true,
		PersistentPreRunE: func(cmd *cobra.Command, args []string) error {
			if cmd.Name() == "version" || cmd.Name() == "init" {
				return nil
			}

			overrides := make(map[string]interface{})
			if cmd.Name() == "run" {
				if cmd.Flags().Changed("source") {
					val, _ := cmd.Flags().GetString("source")
					overrides["source.uri"] = val
				}
				if cmd.Flags().Changed("source-type") {
					val, _ := cmd.Flags().GetString("source-type")
					overrides["source.type"] = val
				}
				if cmd.Flags().Changed("sink") {
					val, _ := cmd.Flags().GetString("sink")
					overrides["sink.uri"] = val
				}
				if cmd.Flags().Changed("sink-type") {
					val, _ := cmd.Flags().GetString("sink-type")
					overrides["sink.type"] = val
				}
				if cmd.Flags().Changed("chunk-size") {
					val, _ := cmd.Flags().GetInt64("chunk-size")
					overrides["pipeline.chunk_size"] = val
				}
				if cmd.Flags().Changed("workers") {
					val, _ := cmd.Flags().GetInt("workers")
					overrides["pipeline.workers"] = val
				}
				if cmd.Flags().Changed("resume") {
					val, _ := cmd.Flags().GetString("resume")
					overrides["resume.file"] = val
					overrides["resume.enabled"] = true
				}
			}
			if verbose {
				overrides["logger.level"] = "debug"
			}

			var err error
			cfg, err = config.Load(configFile, overrides)
			return err
		},
	}

	rootCmd.PersistentFlags().StringVarP(&configFile, "config", "c", "", "config file path (e.g., ./elrun.yml)")
	rootCmd.PersistentFlags().BoolVarP(&verbose, "verbose", "v", false, "verbose output (sets log level to debug)")

	rootCmd.AddCommand(createRunCmd(&cfg))
	rootCmd.AddCommand(createValidateCmd(&cfg))
	rootCmd.AddCommand(createExplainCmd())
	rootCmd.AddCommand(createInitCmd())
	rootCmd.AddCommand(createDumpConfigCmd(&cfg))
	rootCmd.AddCommand(createGenerateConfigCmd())
	rootCmd.AddCommand(createVersionCmd())

	return rootCmd
}

func createRunCmd(cfg **config.Config) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "run",
		Short: "Run a data transfer pipeline",
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := cmd.Context()

			log, err := zap.NewProduction()
			if err != nil {
				return fmt.Errorf("failed to init logger: %w", err)
			}
			defer log.Sync()

			reg := connectors.GetRegistry()

			srcFactory, err := reg.GetFactory((*cfg).Source.Type)
			if err != nil {
				return fmt.Errorf("invalid source type: %w", err)
			}
			source, err := srcFactory.CreateSource((*cfg).Source)
			if err != nil {
				return fmt.Errorf("failed to create source: %w", err)
			}

			sinkFactory, err := reg.GetFactory((*cfg).Sink.Type)
			if err != nil {
				return fmt.Errorf("invalid sink type: %w", err)
			}
			sink, err := sinkFactory.CreateSink((*cfg).Sink)
			if err != nil {
				return fmt.Errorf("failed to create sink: %w", err)
			}

			p := pipeline.New(source, sink, (*cfg).Pipeline, (*cfg).Resume, log)

			if err := p.Run(ctx); err != nil {
				return fmt.Errorf("pipeline failed: %w", err)
			}

			return nil
		},
	}

	cmd.Flags().String("source", "", "source URI")
	cmd.Flags().String("source-type", "", "source type (e.g., file, postgres)")
	cmd.Flags().String("sink", "", "sink URI")
	cmd.Flags().String("sink-type", "", "sink type (e.g., file, s3)")
	cmd.Flags().Int64("chunk-size", 0, "chunk size in bytes")
	cmd.Flags().Int("workers", 0, "number of worker goroutines")
	cmd.Flags().String("resume", "", "resume file path (enables resume mode)")
	return cmd
}

func createValidateCmd(cfg **config.Config) *cobra.Command {
	return &cobra.Command{
		Use:   "validate",
		Short: "Validate configuration and test connections",
		RunE: func(cmd *cobra.Command, args []string) error {
			reg := connectors.GetRegistry()

			srcFactory, err := reg.GetFactory((*cfg).Source.Type)
			if err != nil {
				return fmt.Errorf("invalid source: %w", err)
			}
			if err := srcFactory.ValidateSource((*cfg).Source); err != nil {
				return fmt.Errorf("source validation failed: %w", err)
			}

			sinkFactory, err := reg.GetFactory((*cfg).Sink.Type)
			if err != nil {
				return fmt.Errorf("invalid sink: %w", err)
			}
			if err := sinkFactory.ValidateSink((*cfg).Sink); err != nil {
				return fmt.Errorf("sink validation failed: %w", err)
			}

			fmt.Println("Configuration validated successfully ✅")
			return nil
		},
	}
}

func createExplainCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "explain [connector_type]",
		Args:  cobra.ExactArgs(1),
		Short: "Explain connector configuration options",
		RunE: func(cmd *cobra.Command, args []string) error {
			parts := strings.Split(args[0], ".")
			if len(parts) != 2 {
				return fmt.Errorf("expected format <type>.<source|sink>")
			}
			factory, err := connectors.GetRegistry().GetFactory(parts[0])
			if err != nil {
				return err
			}
			var schema map[string]interface{}
			if parts[1] == "source" {
				schema = factory.SourceSchema()
			} else {
				schema = factory.SinkSchema()
			}
			out, _ := yaml.Marshal(schema)
			fmt.Print(string(out))
			return nil
		},
	}
}

func createInitCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "init",
		Short: "Interactive configuration wizard",
		RunE: func(cmd *cobra.Command, args []string) error {
			return RunInteractiveInit(context.Background())
		},
	}
}

func createDumpConfigCmd(cfg **config.Config) *cobra.Command {
	return &cobra.Command{
		Use:   "dump-config",
		Short: "Dump effective configuration",
		RunE: func(cmd *cobra.Command, args []string) error {
			out, err := (*cfg).ToYAML()
			if err != nil {
				return err
			}
			fmt.Println(out)
			return nil
		},
	}
}

func createGenerateConfigCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "generate-config",
		Short: "Generate default config template",
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg := config.Default()
			out, _ := cfg.ToYAML()
			fmt.Println(out)
			return nil
		},
	}
}

func createVersionCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "version",
		Short: "Show version",
		RunE: func(cmd *cobra.Command, args []string) error {
			fmt.Println("elrun", Version)
			return nil
		},
	}
}
