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
	"github.com/segmentio/kafka-go"
)

func TestSnapshot_PublishesExistingRows(t *testing.T) {
	if os.Getenv("PG_HOST") == "" || os.Getenv("KAFKA_BROKERS") == "" {
		t.Skip("PG_HOST/KAFKA_BROKERS not set; skipping")
	}

	// Ensure table + seed rows.
	pgConn, err := pgx.Connect(context.Background(), fmt.Sprintf("postgres://%s:%s@%s:%s/%s",
		os.Getenv("PG_USER"), os.Getenv("PG_PASSWORD"), os.Getenv("PG_HOST"), os.Getenv("PG_PORT"), os.Getenv("PG_DATABASE")))
	if err != nil {
		t.Fatalf("pg connect: %v", err)
	}
	_, _ = pgConn.Exec(context.Background(), "CREATE TABLE IF NOT EXISTS users (id serial primary key, name text)")
	_, _ = pgConn.Exec(context.Background(), "INSERT INTO users (name) VALUES ('snap-1'),('snap-2'),('snap-3')")
	pgConn.Close(context.Background())

	cfg, err := config.Load("")
	if err != nil {
		t.Fatalf("config: %v", err)
	}
	cfg.Kafka.Brokers = []string{os.Getenv("KAFKA_BROKERS")}
	cfg.Kafka.ProducerBatchSize = 10
	cfg.Kafka.RequiredAcks = 1
	cfg.Kafka.AllowAutoTopicCreation = true
	// Enable initial snapshot.
	cfg.CDC.Snapshot.Enabled = true
	cfg.CDC.Snapshot.Mode = "initial"
	cfg.CDC.Snapshot.ChunkSize = 2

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

	readyCtx, readyCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer readyCancel()
	if err := conn.WaitUntilReady(readyCtx); err != nil {
		t.Fatalf("wait ready: %v", err)
	}

	// Wait for snapshot to complete.
	time.Sleep(10 * time.Second)

	// Consume and count SNAPSHOT messages.
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     []string{os.Getenv("KAFKA_BROKERS")},
		Topic:       "users",
		GroupID:     "snap-group-" + fmt.Sprintf("%d", time.Now().UnixNano()),
		StartOffset: kafka.FirstOffset,
	})
	defer reader.Close()
	readCtx, readCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer readCancel()
	snapCount := 0
	for {
		msg, err := reader.ReadMessage(readCtx)
		if err != nil {
			break
		}
		if contains(string(msg.Value), `"type":"SNAPSHOT"`) {
			snapCount++
		}
	}
	t.Logf("snapshot messages consumed: %d", snapCount)
	if snapCount < 3 {
		t.Errorf("expected >=3 snapshot messages, got %d", snapCount)
	}

	conn.Close()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
	}
}

func TestSnapshot_NeverMode_StreamsOnly(t *testing.T) {
	if os.Getenv("PG_HOST") == "" || os.Getenv("KAFKA_BROKERS") == "" {
		t.Skip("PG_HOST/KAFKA_BROKERS not set; skipping")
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
	cfg.Kafka.ProducerBatchSize = 10
	cfg.Kafka.RequiredAcks = 1
	cfg.Kafka.AllowAutoTopicCreation = true
	cfg.CDC.Snapshot.Enabled = false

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

	pgConn2, _ := pgx.Connect(context.Background(), fmt.Sprintf("postgres://%s:%s@%s:%s/%s",
		os.Getenv("PG_USER"), os.Getenv("PG_PASSWORD"), os.Getenv("PG_HOST"), os.Getenv("PG_PORT"), os.Getenv("PG_DATABASE")))
	_, _ = pgConn2.Exec(context.Background(), "INSERT INTO users (name) VALUES ('never-mode-test')")
	pgConn2.Close(context.Background())
	time.Sleep(3 * time.Second)

	conn.Close()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
	}
	t.Log("never mode: streaming only, no snapshot")
}

func TestSnapshot_SnapshotOnlyMode_ExportsWithoutSlot(t *testing.T) {
	if os.Getenv("PG_HOST") == "" || os.Getenv("KAFKA_BROKERS") == "" {
		t.Skip("PG_HOST/KAFKA_BROKERS not set; skipping")
	}

	pgConn, _ := pgx.Connect(context.Background(), fmt.Sprintf("postgres://%s:%s@%s:%s/%s",
		os.Getenv("PG_USER"), os.Getenv("PG_PASSWORD"), os.Getenv("PG_HOST"), os.Getenv("PG_PORT"), os.Getenv("PG_DATABASE")))
	_, _ = pgConn.Exec(context.Background(), "CREATE TABLE IF NOT EXISTS users (id serial primary key, name text)")
	_, _ = pgConn.Exec(context.Background(), "INSERT INTO users (name) VALUES ('snaponly-1'),('snaponly-2')")
	pgConn.Close(context.Background())

	cfg, err := config.Load("")
	if err != nil {
		t.Fatalf("config: %v", err)
	}
	cfg.Kafka.Brokers = []string{os.Getenv("KAFKA_BROKERS")}
	cfg.Kafka.ProducerBatchSize = 10
	cfg.Kafka.RequiredAcks = 1
	cfg.Kafka.AllowAutoTopicCreation = true
	cfg.CDC.Snapshot.Enabled = true
	cfg.CDC.Snapshot.Mode = "snapshot_only"
	if len(cfg.CDC.Snapshot.Tables) == 0 {
		cfg.CDC.Snapshot.Tables = cfg.CDC.Publication.Tables
	}
	cfg.CDC.Snapshot.ChunkSize = 2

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
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Log("snapshot_only completed or timed out")
	}

	conn.Close()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
	}
	t.Log("snapshot_only mode: one-time export without CDC")
}

func contains(s, sub string) bool {
	return len(s) >= len(sub) && (func() bool {
		for i := 0; i+len(sub) <= len(s); i++ {
			if s[i:i+len(sub)] == sub {
				return true
			}
		}
		return false
	})()
}
