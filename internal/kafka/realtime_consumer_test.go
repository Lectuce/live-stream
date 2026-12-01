package kafka

import (
	"context"
	"encoding/json"
	"live-stream/internal/model"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"
)

func makeDanmaFetchResult(seq int64, msgType string) fetchResult {
	payload, _ := json.Marshal(model.Message{
		RoomID:    10,
		MessageID: "id-" + string(rune('a'+seq)),
		Type:      msgType,
		Content:   "hi",
	})
	return fetchResult{
		message: kafkago.Message{
			Partition: 0,
			Offset:    seq,
			Value:     payload,
		},
		fetchedAt: time.Now(),
	}
}

func testDecodeFetchResult(result fetchResult, _ time.Time) (model.Message, bool) {
	var event model.Message
	if err := json.Unmarshal(result.message.Value, &event); err != nil {
		return event, false
	}
	enrichMessageFromKafka(&event, result.message)
	return event, true
}

func TestDrainReadyDanmaBatchDoesNotWaitOnLowTraffic(t *testing.T) {
	fetched := make(chan fetchResult, realtimeRedisBatchLimit)
	first := makeDanmaFetchResult(0, model.MsgTypeDanma)
	event, _ := testDecodeFetchResult(first, time.Now())

	start := time.Now()
	batch, _, _, _, hasTrailing, closed, canceled := drainReadyDanmaBatch(
		context.Background(),
		fetched,
		[]pendingDanmaEvent{{event: event, message: first.message}},
		realtimeRedisBatchLimit,
		testDecodeFetchResult,
	)
	if elapsed := time.Since(start); elapsed > 20*time.Millisecond {
		t.Fatalf("drain waited unexpectedly: %s", elapsed)
	}
	if len(batch) != 1 || hasTrailing || closed || canceled {
		t.Fatalf("unexpected batch=%d trailing=%v closed=%v canceled=%v", len(batch), hasTrailing, closed, canceled)
	}
}

func TestDrainReadyDanmaBatchCapsAtSixteenInOrder(t *testing.T) {
	fetched := make(chan fetchResult, 20)
	first := makeDanmaFetchResult(0, model.MsgTypeDanma)
	event, _ := testDecodeFetchResult(first, time.Now())
	for i := int64(1); i <= 19; i++ {
		fetched <- makeDanmaFetchResult(i, model.MsgTypeDanma)
	}

	batch, _, _, _, hasTrailing, closed, canceled := drainReadyDanmaBatch(
		context.Background(),
		fetched,
		[]pendingDanmaEvent{{event: event, message: first.message}},
		realtimeRedisBatchLimit,
		testDecodeFetchResult,
	)
	if len(batch) != realtimeRedisBatchLimit || hasTrailing || closed || canceled {
		t.Fatalf("unexpected batch=%d trailing=%v closed=%v canceled=%v", len(batch), hasTrailing, closed, canceled)
	}
	for i := range batch {
		if want := uint64(i + 1); batch[i].event.RoomSeq != want {
			t.Fatalf("index %d room_seq=%d, want %d", i, batch[i].event.RoomSeq, want)
		}
	}
	if len(fetched) != 4 {
		t.Fatalf("remaining buffered=%d, want 4", len(fetched))
	}
}

func TestDrainReadyDanmaBatchStopsAtNonDanmaBoundary(t *testing.T) {
	fetched := make(chan fetchResult, 8)
	first := makeDanmaFetchResult(0, model.MsgTypeDanma)
	event, _ := testDecodeFetchResult(first, time.Now())
	fetched <- makeDanmaFetchResult(1, model.MsgTypeDanma)
	fetched <- makeDanmaFetchResult(2, model.MsgTypeLike)
	fetched <- makeDanmaFetchResult(3, model.MsgTypeDanma)

	batch, _, trailingEvent, trailingValid, hasTrailing, closed, canceled := drainReadyDanmaBatch(
		context.Background(),
		fetched,
		[]pendingDanmaEvent{{event: event, message: first.message}},
		realtimeRedisBatchLimit,
		testDecodeFetchResult,
	)
	if len(batch) != 2 || !hasTrailing || !trailingValid || trailingEvent.Type != model.MsgTypeLike || trailingEvent.RoomSeq != 3 || closed || canceled {
		t.Fatalf("unexpected split: batch=%d trailing=%+v valid=%v", len(batch), trailingEvent, trailingValid)
	}
	if len(fetched) != 1 {
		t.Fatalf("remaining=%d, want 1", len(fetched))
	}
}
