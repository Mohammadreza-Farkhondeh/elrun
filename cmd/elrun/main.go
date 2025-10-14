package main

import (
	"context"
	"fmt"
	"go.uber.org/zap"
	"os"
	"os/signal"
	"syscall"

	"github.com/Mohammadreza-Farkhondeh/elrun/internal/cli"
	"github.com/Mohammadreza-Farkhondeh/elrun/internal/logger"
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigChan
		cancel()
	}()

	if err := run(ctx, os.Args[1:]); err != nil {
		_, err := fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		if err != nil {
			return
		}
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	cfg, cmd, err := cli.ParseAndLoad(args)
	if err != nil {
		return err
	}

	log, err := logger.New(cfg.Logger)
	if err != nil {
		return fmt.Errorf("failed to initialize logger: %w", err)
	}
	defer func(log *zap.Logger) {
		err := log.Sync()
		if err != nil {

		}
	}(log)

	executor := cli.NewExecutor(log)
	return executor.Execute(ctx, cmd, cfg)
}
