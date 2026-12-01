// Package handler contains CDC event handlers and message shapers.
package handler

import (
	"encoding/json"
	"log/slog"

	"github.com/Trendyol/go-pq-cdc/pq/replication"
)

// ConsoleListener prints CDC events to stdout for Phase 1 prototyping.
func ConsoleListener(ctx *replication.ListenerContext) {
	if ctx == nil {
		slog.Error("nil listener context")
		return
	}
	msg := ctx.Message
	b, err := json.Marshal(msg)
	if err != nil {
		slog.Error("marshal cdc event failed", "error", err)
		return
	}
	slog.Info("cdc event", "message", string(b))
	if err := ctx.Ack(); err != nil {
		slog.Error("ack failed", "error", err)
	}
}
