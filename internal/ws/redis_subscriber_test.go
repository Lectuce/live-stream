package ws

import (
	"context"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestReadRoomEventsPreservesOrder(t *testing.T) {
	hub := newHub(1)
	messages := make(chan *redis.Message, 2)
	messages <- &redis.Message{Payload: `{"type":"danma","room_id":9,"message_id":"first"}`}
	messages <- &redis.Message{Payload: `{"type":"danma","room_id":9,"message_id":"second"}`}
	close(messages)
	out := make(chan roomEvent, 2)
	queue := &subscriberQueue{freed: make(chan struct{}, 1), limit: 1024}
	err := readRoomEvents(context.Background(), messages, out, queue, hub)
	if err == nil {
		t.Fatal("expected the closed Redis channel to be reported")
	}
	first, ok := <-out
	if !ok {
		t.Fatal("missing first event")
	}
	second := <-out
	if first.message.MessageID != "first" || second.message.MessageID != "second" {
		t.Fatalf("events reordered: %q, %q", first.message.MessageID, second.message.MessageID)
	}
}

func TestReadRoomEventsCancelsWhileQueueIsFull(t *testing.T) {
	hub := newHub(1)
	messages := make(chan *redis.Message, 1)
	messages <- &redis.Message{Payload: `{"type":"danma","room_id":9,"message_id":"blocked"}`}
	out := make(chan roomEvent)
	queue := &subscriberQueue{freed: make(chan struct{}, 1), limit: 1024}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- readRoomEvents(ctx, messages, out, queue, hub) }()

	deadline := time.Now().Add(time.Second)
	for hub.metrics.subscriberQueueDepth.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("cancel returned an error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("reader did not stop after cancellation")
	}
	if depth := hub.metrics.subscriberQueueDepth.Load(); depth != 0 {
		t.Fatalf("queue depth leaked after cancellation: %d", depth)
	}
	if bytes := hub.metrics.subscriberQueueBytes.Load(); bytes != 0 {
		t.Fatalf("queue bytes leaked after cancellation: %d", bytes)
	}
	if oldest := hub.metrics.subscriberOldestReadAt.Load(); oldest != 0 {
		t.Fatalf("oldest queue timestamp leaked after cancellation: %d", oldest)
	}
}
