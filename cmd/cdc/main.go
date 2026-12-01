// Package main implements the cdc command-line entry point.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"DbzGO/internal/app"
	"DbzGO/internal/config"
)

func main() {
	if err := run(); err != nil {
		slog.Error("fatal", "error", err)
		os.Exit(1)
	}
}

// run executes the application lifecycle: load config, init, run, and shut down gracefully.
func run() error {
	var cfg config.AppConfig
	var err error
	if len(os.Args) > 1 && os.Args[1] != "" {
		cfg, err = config.LoadFile(os.Args[1])
		if err != nil {
			return fmt.Errorf("load config file: %w", err)
		}
	} else {
		cfg, err = config.Load("")
		if err != nil {
			return fmt.Errorf("load config: %w", err)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	runner, err := app.New(ctx, cfg)
	if err != nil {
		return fmt.Errorf("init app: %w", err)
	}

	// The library connector handles OS signals internally; we also listen
	// here so we can log and trigger a graceful shutdown with a timeout.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	defer signal.Stop(sigCh)

	runErr := make(chan error, 1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				slog.Error("connector goroutine panicked", "recover", r)
				runErr <- fmt.Errorf("panic: %v", r)
			}
		}()
		runErr <- runner.Run(ctx)
	}()

	select {
	case err := <-runErr:
		if err != nil {
			return fmt.Errorf("run: %w", err)
		}
	case sig := <-sigCh:
		slog.Info("shutdown signal received", "signal", sig.String())
		cancel()
	}

	// Ensure the connector has stopped.
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer shutdownCancel()
	runner.Shutdown(shutdownCtx)
	return nil
}
