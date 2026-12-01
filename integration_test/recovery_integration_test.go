//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"DbzGO/internal/config"
	"DbzGO/internal/handler"
	kafkacdc "github.com/Trendyol/go-pq-cdc-kafka"
	"github.com/jackc/pgx/v5"
	"github.com/segmentio/kafka-go"
)

func runConnector(t *testing.T) (kafkacdc.Connector, func()) {
	cfg, err := config.Load("")
	if err != nil {
		t.Fatalf("config: %v", err)
	}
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
	cleanup := func() {
		conn.Close()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
		}
	}
	return conn, cleanup
}

func countKafkaMessages(t *testing.T, marker string) int {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     []string{os.Getenv("KAFKA_BROKERS")},
		Topic:       "users",
		GroupID:     "recovery-group-" + fmt.Sprintf("%d", time.Now().UnixNano()),
		StartOffset: kafka.FirstOffset,
	})
	defer reader.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	count := 0
	for {
		msg, err := reader.ReadMessage(ctx)
		if err != nil {
			break
		}
		if strings.Contains(string(msg.Value), marker) {
			count++
		}
	}
	return count
}

func TestRecovery_NoLossAcrossRestart(t *testing.T) {
	if os.Getenv("PG_HOST") == "" || os.Getenv("KAFKA_BROKERS") == "" {
		t.Skip("PG_HOST/KAFKA_BROKERS not set; skipping")
	}

	marker := fmt.Sprintf("recovery-%d", time.Now().UnixNano())

	// Phase A.
	connA, cleanupA := runConnector(t)
	pgConn, _ := pgx.Connect(context.Background(), fmt.Sprintf("postgres://%s:%s@%s:%s/%s",
		os.Getenv("PG_USER"), os.Getenv("PG_PASSWORD"), os.Getenv("PG_HOST"), os.Getenv("PG_PORT"), os.Getenv("PG_DATABASE")))
	for i := 0; i < 5; i++ {
		_, _ = pgConn.Exec(context.Background(), "INSERT INTO users (name) VALUES ($1)", marker)
	}
	pgConn.Close(context.Background())
	time.Sleep(5 * time.Second)
	countA := countKafkaMessages(t, marker)
	cleanupA()

	// Phase B.
	connB, cleanupB := runConnector(t)
	defer cleanupB()
	pgConn2, _ := pgx.Connect(context.Background(), fmt.Sprintf("postgres://%s:%s@%s:%s/%s",
		os.Getenv("PG_USER"), os.Getenv("PG_PASSWORD"), os.Getenv("PG_HOST"), os.Getenv("PG_PORT"), os.Getenv("PG_DATABASE")))
	for i := 0; i < 5; i++ {
		_, _ = pgConn2.Exec(context.Background(), "INSERT INTO users (name) VALUES ($1)", marker+"-b")
	}
	pgConn2.Close(context.Background())
	time.Sleep(5 * time.Second)

	countB := countKafkaMessages(t, marker)
	countB2 := countKafkaMessages(t, marker+"-b")

	t.Logf("phase A count=%d, phase B (marker) count=%d, phase B2 count=%d", countA, countB, countB2)

	if countA < 5 {
		t.Errorf("phase A: got %d, want >=5 (possible loss)", countA)
	}
	if countB2 < 5 {
		t.Errorf("phase B2: got %d, want >=5 (possible loss)", countB2)
	}
	// Duplicates bounded: phase A marker should not exceed 10 (5 + one batch).
	if countB > 10 {
		t.Errorf("phase A duplicates: got %d, want <=10", countB)
	}
	_ = connA
	_ = connB
}
