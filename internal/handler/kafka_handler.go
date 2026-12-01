package handler

import (
	"encoding/json"
	"log/slog"

	kafkacdc "github.com/Trendyol/go-pq-cdc-kafka"
	kafkago "github.com/segmentio/kafka-go"
)

// eventPayload is the JSON shape emitted to Kafka. Using a struct (not a map)
// avoids per-event map allocation and lets json.Marshal use its internal buffer pool.
type eventPayload struct {
	Type    string         `json:"type"`
	Table   string         `json:"table"`
	LSN     uint64         `json:"lsn"`
	TxID    uint32         `json:"txId"`
	OldData map[string]any `json:"oldData"`
	NewData map[string]any `json:"newData"`
}

// KafkaHandler maps CDC events to Kafka messages (JSON value, key by table).
type KafkaHandler struct {
	Topic string
}

// Handle implements the kafka connector's Handler signature.
func (h KafkaHandler) Handle(event *kafkacdc.Message) []kafkago.Message {
	if event == nil {
		slog.Error("nil cdc event")
		return nil
	}
	table := event.TableNamespace + "." + event.TableName
	value, err := json.Marshal(eventPayload{
		Type:    string(event.Type),
		Table:   table,
		LSN:     uint64(event.LSN),
		TxID:    event.TransactionID,
		OldData: event.OldData,
		NewData: event.NewData,
	})
	if err != nil {
		slog.Error("marshal cdc event failed", "error", err, "table", table)
		return nil
	}
	topic := h.Topic
	if topic == "" {
		topic = table
	}
	return []kafkago.Message{{
		Topic: topic,
		Key:   []byte(table),
		Value: value,
	}}
}
