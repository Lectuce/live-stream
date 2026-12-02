package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/segmentio/kafka-go"
	"live-stream/internal/config"
	"live-stream/internal/model"
	"live-stream/internal/repo"
)

var (
	commentCreateMu       sync.RWMutex
	commentCreateWriter   *kafka.Writer
	commentCreateProduced atomic.Int64
	commentCreateConsumed atomic.Int64
	commentCreateBatches  atomic.Int64
)

const (
	commentCreateGroupID      = "comment-create-consumer-v1"
	commentCreateBatchSize    = 200
	commentCreateBatchTimeout = 1 * time.Millisecond
	commentCreateConsumeWait  = 25 * time.Millisecond
)

func commentCreateTopic() string {
	if value := strings.TrimSpace(os.Getenv("COMMENT_CREATE_TOPIC")); value != "" {
		return value
	}
	return "comment-create-events"
}

func InitCommentCreateProducer() error {
	if config.GlobalConfig == nil || len(config.GlobalConfig.Kafka.Brokers) == 0 {
		return fmt.Errorf("kafka brokers cannot be empty")
	}
	w := &kafka.Writer{
		Addr:                   kafka.TCP(config.GlobalConfig.Kafka.Brokers...),
		Topic:                  commentCreateTopic(),
		Balancer:               &kafka.Hash{},
		BatchSize:              commentCreateBatchSize,
		BatchTimeout:           commentCreateBatchTimeout,
		Async:                  false,
		RequiredAcks:           kafka.RequireOne,
		AllowAutoTopicCreation: true,
	}
	commentCreateMu.Lock()
	commentCreateWriter = w
	commentCreateMu.Unlock()
	return nil
}

func CommentCreateProducerReady() bool {
	commentCreateMu.RLock()
	ready := commentCreateWriter != nil
	commentCreateMu.RUnlock()
	return ready
}

func CloseCommentCreateProducer() {
	commentCreateMu.Lock()
	w := commentCreateWriter
	commentCreateWriter = nil
	commentCreateMu.Unlock()
	if w != nil {
		_ = w.Close()
	}
}

type commentCreateWireMessage struct {
	Comment   model.Comment `json:"comment"`
	RequestID string        `json:"request_id"`
}

func encodeCommentCreateWire(item model.Comment) ([]byte, error) {
	return json.Marshal(commentCreateWireMessage{
		Comment:   item,
		RequestID: item.RequestID,
	})
}

func decodeCommentCreateWire(raw []byte) (model.Comment, error) {
	var wire commentCreateWireMessage
	if err := json.Unmarshal(raw, &wire); err != nil {
		return model.Comment{}, err
	}
	wire.Comment.RequestID = wire.RequestID
	return wire.Comment, nil
}

func SendCommentCreateEvent(ctx context.Context, item model.Comment) error {
	commentCreateMu.RLock()
	w := commentCreateWriter
	commentCreateMu.RUnlock()
	if w == nil {
		return fmt.Errorf("comment create kafka writer not initialized")
	}
	payload, err := encodeCommentCreateWire(item)
	if err != nil {
		return err
	}
	if err := w.WriteMessages(ctx, kafka.Message{
		Key:   fmt.Appendf(nil, "%s:%d", item.TargetType, item.TargetID),
		Value: payload,
	}); err != nil {
		return err
	}
	commentCreateProduced.Add(1)
	return nil
}

func CommentCreateMetricsHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		produced := commentCreateProduced.Load()
		consumed := commentCreateConsumed.Load()
		pending := produced - consumed
		if pending < 0 {
			pending = 0
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"produced": produced,
			"consumed": consumed,
			"pending":  pending,
			"batches":  commentCreateBatches.Load(),
		})
	})
}

func StartCommentCreateConsumer(ctx context.Context) error {
	if config.GlobalConfig == nil || len(config.GlobalConfig.Kafka.Brokers) == 0 {
		return nil
	}
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:          config.GlobalConfig.Kafka.Brokers,
		GroupID:          commentCreateGroupID,
		Topic:            commentCreateTopic(),
		MinBytes:         1,
		MaxBytes:         10e6,
		MaxWait:          time.Second,
		ReadBatchTimeout: 5 * time.Second,
	})
	defer func() {
		_ = reader.Close()
	}()

	rawItems := make([]model.Comment, 0, commentCreateBatchSize)
	msgs := make([]kafka.Message, 0, commentCreateBatchSize)
	ticker := time.NewTicker(commentCreateConsumeWait)
	defer ticker.Stop()

	type fetchResult struct {
		msg kafka.Message
		err error
	}
	fetched := make(chan fetchResult)
	go func() {
		defer close(fetched)
		for {
			msg, err := reader.FetchMessage(ctx)
			select {
			case fetched <- fetchResult{msg: msg, err: err}:
			case <-ctx.Done():
				return
			}
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				timer := time.NewTimer(500 * time.Millisecond)
				select {
				case <-timer.C:
				case <-ctx.Done():
					timer.Stop()
					return
				}
			}
		}
	}()

	flush := func(processCtx context.Context) {
		if len(msgs) == 0 {
			return
		}
		for attempt := 1; ; attempt++ {
			if err := repo.PersistCommentCreateBatch(processCtx, rawItems); err == nil {
				break
			} else {
				log.Printf("persist comment create batch failed, attempt=%d count=%d err=%v", attempt, len(rawItems), err)
			}
			select {
			case <-processCtx.Done():
				return
			case <-time.After(time.Second):
			}
		}
		if err := commitUntilSuccess(processCtx, reader, msgs...); err == nil {
			commentCreateConsumed.Add(int64(len(msgs)))
			commentCreateBatches.Add(1)
		}
		msgs = msgs[:0]
		rawItems = rawItems[:0]
	}

	for {
		select {
		case <-ctx.Done():
			flushCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			flush(flushCtx)
			cancel()
			return nil
		case <-ticker.C:
			flush(ctx)
		case res, ok := <-fetched:
			if !ok {
				return nil
			}
			if res.err != nil {
				if ctx.Err() != nil || errors.Is(res.err, context.Canceled) || errors.Is(res.err, context.DeadlineExceeded) {
					return nil
				}
				continue
			}
			item, err := decodeCommentCreateWire(res.msg.Value)
			if err != nil {
				_ = commitUntilSuccess(ctx, reader, res.msg)
				commentCreateConsumed.Add(1)
				continue
			}
			rawItems = append(rawItems, item)
			msgs = append(msgs, res.msg)
			if len(rawItems) >= commentCreateBatchSize {
				flush(ctx)
				ticker.Reset(commentCreateConsumeWait)
			}
		}
	}
}
