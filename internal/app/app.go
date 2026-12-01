// Package app wires configuration to the CDC connector and manages lifecycle.
package app

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"DbzGO/internal/config"
	"DbzGO/internal/handler"
	"DbzGO/internal/health"

	cdc "github.com/Trendyol/go-pq-cdc"
	kafkacdc "github.com/Trendyol/go-pq-cdc-kafka"
)

// Runner wraps either a CDC or Kafka connector plus a health server.
type Runner struct {
	cdcConnector   cdc.Connector
	kafkaConnector kafkacdc.Connector
	useKafka       bool
	health         *health.Server
	readyWG        sync.WaitGroup
}

// New builds a connector from config.
func New(ctx context.Context, cfg config.AppConfig) (*Runner, error) {
	h := health.New(cfg.HealthPort)
	r := &Runner{health: h}
	if len(cfg.Kafka.Brokers) > 0 {
		kh := handler.KafkaHandler{}
		conn, err := kafkacdc.NewConnector(ctx, cfg.ToKafkaConnector(), kh.Handle)
		if err != nil {
			return nil, fmt.Errorf("new kafka connector: %w", err)
		}
		r.kafkaConnector = conn
		r.useKafka = true
	} else {
		conn, err := cdc.NewConnector(ctx, cfg.CDC, handler.ConsoleListener)
		if err != nil {
			return nil, fmt.Errorf("new cdc connector: %w", err)
		}
		r.cdcConnector = conn
	}
	return r, nil
}

// Run starts the connector and blocks until the context is done.
func (r *Runner) Run(ctx context.Context) error {
	r.health.Start()
	// Mark ready asynchronously once the connector signals readiness.
	r.readyWG.Add(1)
	go func() {
		defer r.readyWG.Done()
		defer func() {
			if rec := recover(); rec != nil {
				slog.Error("connector readiness goroutine panicked", "recover", rec)
			}
		}()
		var err error
		if r.useKafka {
			err = r.kafkaConnector.WaitUntilReady(ctx)
		} else if r.cdcConnector != nil {
			err = r.cdcConnector.WaitUntilReady(ctx)
		}
		if err == nil {
			r.health.SetReady(true)
		} else {
			slog.Error("connector not ready", "error", err)
		}
	}()
	if r.useKafka {
		r.kafkaConnector.Start(ctx)
	} else if r.cdcConnector != nil {
		r.cdcConnector.Start(ctx)
	}
	return nil
}

// Shutdown closes the connector and health server gracefully.
func (r *Runner) Shutdown(ctx context.Context) {
	r.health.SetReady(false)
	r.readyWG.Wait()
	shutdownCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	r.health.Shutdown(shutdownCtx)
	if r.useKafka {
		r.kafkaConnector.Close()
	} else if r.cdcConnector != nil {
		r.cdcConnector.Close()
	}
}
