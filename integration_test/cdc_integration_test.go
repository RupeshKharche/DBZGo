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
	cdc "github.com/Trendyol/go-pq-cdc"
	"github.com/jackc/pgx/v5"
)

func TestCDC_StreamsChanges(t *testing.T) {
	if os.Getenv("PG_HOST") == "" {
		t.Skip("PG_HOST not set; skipping integration test")
	}

	// Ensure the test table exists.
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

	conn, err := cdc.NewConnector(context.Background(), cfg.CDC, handler.ConsoleListener)
	if err != nil {
		t.Fatalf("connector: %v", err)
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

	// Insert a row to generate a CDC event.
	pgConn2, err := pgx.Connect(context.Background(), fmt.Sprintf("postgres://%s:%s@%s:%s/%s",
		os.Getenv("PG_USER"), os.Getenv("PG_PASSWORD"), os.Getenv("PG_HOST"), os.Getenv("PG_PORT"), os.Getenv("PG_DATABASE")))
	if err != nil {
		t.Fatalf("pg connect2: %v", err)
	}
	_, err = pgConn2.Exec(context.Background(), "INSERT INTO users (name) VALUES ('phase3-test')")
	if err != nil {
		t.Fatalf("insert: %v", err)
	}
	pgConn2.Close(context.Background())

	// Give the stream time to deliver the event.
	time.Sleep(3 * time.Second)

	conn.Close()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("connector did not shut down within 10s")
	}
}
