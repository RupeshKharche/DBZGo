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

func TestKafka_PublishesChanges(t *testing.T) {
	if os.Getenv("PG_HOST") == "" || os.Getenv("KAFKA_BROKERS") == "" {
		t.Skip("PG_HOST/KAFKA_BROKERS not set; skipping")
	}

	// Ensure table.
	pgConn, err := pgx.Connect(context.Background(), fmt.Sprintf("postgres://%s:%s@%s:%s/%s",
		os.Getenv("PG_USER"), os.Getenv("PG_PASSWORD"), os.Getenv("PG_HOST"), os.Getenv("PG_PORT"), os.Getenv("PG_DATABASE")))
	if err != nil {
		t.Fatalf("pg connect: %v", err)
	}
	_, err = pgConn.Exec(context.Background(), "CREATE TABLE IF NOT EXISTS users (id serial primary key, name text)")
	if err != nil {
		t.Fatalf("create table: %v", err)
	}
	pgConn.Close(context.Background())

	cfg, err := config.Load("")
	if err != nil {
		t.Fatalf("config: %v", err)
	}
	// Configure kafka.
	cfg.Kafka.Brokers = []string{os.Getenv("KAFKA_BROKERS")}
	cfg.Kafka.ProducerBatchSize = 10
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

	// Insert a row.
	pgConn2, _ := pgx.Connect(context.Background(), fmt.Sprintf("postgres://%s:%s@%s:%s/%s",
		os.Getenv("PG_USER"), os.Getenv("PG_PASSWORD"), os.Getenv("PG_HOST"), os.Getenv("PG_PORT"), os.Getenv("PG_DATABASE")))
	_, _ = pgConn2.Exec(context.Background(), "INSERT INTO users (name) VALUES ('kafka-test')")
	pgConn2.Close(context.Background())

	// Consume from Kafka.
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     []string{os.Getenv("KAFKA_BROKERS")},
		Topic:       "users",
		GroupID:     "test-group-" + fmt.Sprintf("%d", time.Now().UnixNano()),
		StartOffset: kafka.LastOffset,
	})
	defer reader.Close()
	readCtx, readCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer readCancel()
	msg, err := reader.ReadMessage(readCtx)
	if err != nil {
		t.Fatalf("read kafka: %v", err)
	}
	t.Logf("kafka message: %s", string(msg.Value))

	conn.Close()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
	}
}
