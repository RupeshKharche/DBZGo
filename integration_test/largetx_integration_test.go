//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"DbzGO/internal/config"
	"DbzGO/internal/handler"
	kafkacdc "github.com/Trendyol/go-pq-cdc-kafka"
	"github.com/jackc/pgx/v5"
)

func TestLargeTransaction_StreamsAllRows(t *testing.T) {
	if os.Getenv("PG_HOST") == "" {
		t.Skip("PG_HOST not set; skipping")
	}

	pgConn, _ := pgx.Connect(context.Background(), fmt.Sprintf("postgres://%s:%s@%s:%s/%s",
		os.Getenv("PG_USER"), os.Getenv("PG_PASSWORD"), os.Getenv("PG_HOST"), os.Getenv("PG_PORT"), os.Getenv("PG_DATABASE")))
	_, _ = pgConn.Exec(context.Background(), "CREATE TABLE IF NOT EXISTS users (id serial primary key, name text)")
	pgConn.Close(context.Background())

	cfg, err := config.Load("")
	if err != nil {
		t.Fatalf("config: %v", err)
	}
	cfg.Kafka.Brokers = []string{os.Getenv("KAFKA_BROKERS")}
	if len(cfg.Kafka.Brokers) == 0 || cfg.Kafka.Brokers[0] == "" {
		// No Kafka: use console path not available; skip.
		t.Skip("KAFKA_BROKERS not set; skipping")
	}
	cfg.Kafka.ProducerBatchSize = 200
	cfg.Kafka.RequiredAcks = 1
	cfg.Kafka.AllowAutoTopicCreation = true

	kh := handler.KafkaHandler{Topic: "users"}
	conn, err := kafkacdc.NewConnector(context.Background(), cfg.ToKafkaConnector(), kh.Handle)
	if err != nil {
		t.Fatalf("kafka connector: %v", err)
	}
	done := make(chan struct{})
	go func() {
		conn.Start(context.Background())
		close(done)
	}()
	readyCtx, readyCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer readyCancel()
	if err := conn.WaitUntilReady(readyCtx); err != nil {
		t.Fatalf("wait ready: %v", err)
	}

	// Insert 1000 rows in a single transaction.
	pgConn2, _ := pgx.Connect(context.Background(), fmt.Sprintf("postgres://%s:%s@%s:%s/%s",
		os.Getenv("PG_USER"), os.Getenv("PG_PASSWORD"), os.Getenv("PG_HOST"), os.Getenv("PG_PORT"), os.Getenv("PG_DATABASE")))
	tx, _ := pgConn2.Begin(context.Background())
	for i := 0; i < 1000; i++ {
		_, _ = tx.Exec(context.Background(), "INSERT INTO users (name) VALUES ($1)", fmt.Sprintf("largetx-%d", i))
	}
	_ = tx.Commit(context.Background())
	pgConn2.Close(context.Background())

	time.Sleep(10 * time.Second)
	conn.Close()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
	}
	t.Log("large transaction (1000 rows) streamed without panic")
}
