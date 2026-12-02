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
	"live-stream/internal/repo"
)

var (
	commentLikeMu       sync.RWMutex
	commentLikeWriter   *kafka.Writer
	commentLikeProduced atomic.Int64
	commentLikeConsumed atomic.Int64
	commentLikeBatches  atomic.Int64
)

const (
	commentLikeGroupID      = "comment-like-consumer-v1"
	commentLikeBatchSize    = 200
	commentLikeBatchTimeout = 1 * time.Millisecond
	commentLikeConsumeWait  = 25 * time.Millisecond
)

func commentLikeTopic() string {
	if value := strings.TrimSpace(os.Getenv("COMMENT_LIKE_TOPIC")); value != "" {
		return value
	}
	return "comment-like-events"
}

func InitCommentLikeProducer() error {
	if config.GlobalConfig == nil || len(config.GlobalConfig.Kafka.Brokers) == 0 {
		return fmt.Errorf("kafka brokers cannot be empty")
	}
	w := &kafka.Writer{
		Addr:                   kafka.TCP(config.GlobalConfig.Kafka.Brokers...),
		Topic:                  commentLikeTopic(),
		Balancer:               &kafka.Hash{},
		BatchSize:              commentLikeBatchSize,
		BatchTimeout:           commentLikeBatchTimeout,
		Async:                  false,
		RequiredAcks:           kafka.RequireOne,
		AllowAutoTopicCreation: true,
	}
	commentLikeMu.Lock()
	commentLikeWriter = w
	commentLikeMu.Unlock()
	return nil
}

func CommentLikeProducerReady() bool {
	commentLikeMu.RLock()
	ready := commentLikeWriter != nil
	commentLikeMu.RUnlock()
	return ready
}

func CloseCommentLikeProducer() {
	commentLikeMu.Lock()
	w := commentLikeWriter
	commentLikeWriter = nil
	commentLikeMu.Unlock()
	if w != nil {
		_ = w.Close()
	}
}

func SendCommentLikeEvent(ctx context.Context, item repo.CommentLikeBatchItem) error {
	commentLikeMu.RLock()
	w := commentLikeWriter
	commentLikeMu.RUnlock()
	if w == nil {
		return fmt.Errorf("comment like kafka writer not initialized")
	}
	payload, err := json.Marshal(item)
	if err != nil {
		return err
	}
	if err := w.WriteMessages(ctx, kafka.Message{
		Key:   fmt.Appendf(nil, "%d", item.CommentID),
		Value: payload,
	}); err != nil {
		return err
	}
	commentLikeProduced.Add(1)
	return nil
}

func CommentLikeMetricsHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		produced := commentLikeProduced.Load()
		consumed := commentLikeConsumed.Load()
		pending := produced - consumed
		if pending < 0 {
			pending = 0
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"produced": produced,
			"consumed": consumed,
			"pending":  pending,
			"batches":  commentLikeBatches.Load(),
		})
	})
}

func StartCommentLikeConsumer(ctx context.Context) error {
	if config.GlobalConfig == nil || len(config.GlobalConfig.Kafka.Brokers) == 0 {
		return nil
	}
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:          config.GlobalConfig.Kafka.Brokers,
		GroupID:          commentLikeGroupID,
		Topic:            commentLikeTopic(),
		MinBytes:         1,
		MaxBytes:         10e6,
		MaxWait:          time.Second,
		ReadBatchTimeout: 5 * time.Second,
	})
	defer func() {
		_ = reader.Close()
	}()

	rawItems := make([]repo.CommentLikeBatchItem, 0, commentLikeBatchSize)
	msgs := make([]kafka.Message, 0, commentLikeBatchSize)
	ticker := time.NewTicker(commentLikeConsumeWait)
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
			if err := repo.PersistCommentLikeBatch(processCtx, rawItems); err == nil {
				break
			} else {
				log.Printf("persist comment like batch failed, attempt=%d count=%d err=%v", attempt, len(rawItems), err)
			}
			select {
			case <-processCtx.Done():
				return
			case <-time.After(time.Second):
			}
		}
		if err := commitUntilSuccess(processCtx, reader, msgs...); err == nil {
			commentLikeConsumed.Add(int64(len(msgs)))
			commentLikeBatches.Add(1)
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
			var item repo.CommentLikeBatchItem
			if err := json.Unmarshal(res.msg.Value, &item); err != nil {
				_ = commitUntilSuccess(ctx, reader, res.msg)
				commentLikeConsumed.Add(1)
				continue
			}
			rawItems = append(rawItems, item)
			msgs = append(msgs, res.msg)
			if len(rawItems) >= commentLikeBatchSize {
				flush(ctx)
				ticker.Reset(commentLikeConsumeWait)
			}
		}
	}
}
