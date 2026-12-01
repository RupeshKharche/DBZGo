package handler

import (
	"testing"

	"github.com/Trendyol/go-pq-cdc/pq/replication"
)

func TestConsoleListener_DoesNotPanic(t *testing.T) {
	ctx := &replication.ListenerContext{
		Message: "test message",
		Ack:     func() error { return nil },
	}
	// Should not panic.
	ConsoleListener(ctx)
}
