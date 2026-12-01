package handler

import (
	"testing"

	kafkacdc "github.com/Trendyol/go-pq-cdc-kafka"
)

func BenchmarkKafkaHandler_Handle(b *testing.B) {
	h := KafkaHandler{Topic: "users"}
	event := &kafkacdc.Message{
		TableName:      "users",
		TableNamespace: "public",
		Type:           "INSERT",
		LSN:            12345,
		TransactionID:  99,
		NewData:        map[string]any{"id": 1, "name": "bench"},
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = h.Handle(event)
	}
}

func TestKafkaHandler_Handle_Shape(t *testing.T) {
	h := KafkaHandler{}
	event := &kafkacdc.Message{
		TableName:      "users",
		TableNamespace: "public",
		Type:           "INSERT",
		LSN:            42,
		NewData:        map[string]any{"id": 1},
	}
	msgs := h.Handle(event)
	if len(msgs) != 1 {
		t.Fatalf("got %d messages, want 1", len(msgs))
	}
	if msgs[0].Topic != "public.users" {
		t.Errorf("topic = %q, want public.users", msgs[0].Topic)
	}
}
