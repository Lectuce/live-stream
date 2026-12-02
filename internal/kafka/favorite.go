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
	favoriteMu       sync.RWMutex
	favoriteWriter   *kafka.Writer
	favoriteProduced atomic.Int64
	favoriteConsumed atomic.Int64
	favoriteBatches  atomic.Int64
)

const (
	favoriteGroupID      = "favorite-consumer-v1"
	favoriteBatchSize    = 200
	favoriteBatchTimeout = 1 * time.Millisecond
	favoriteConsumeWait  = 25 * time.Millisecond
)

func favoriteTopic() string {
	if value := strings.TrimSpace(os.Getenv("FAVORITE_TOPIC")); value != "" {
		return value
	}
	return "favorite-events"
}

func InitFavoriteProducer() error {
	if config.GlobalConfig == nil || len(config.GlobalConfig.Kafka.Brokers) == 0 {
		return fmt.Errorf("kafka brokers cannot be empty")
	}
	w := &kafka.Writer{
		Addr:                   kafka.TCP(config.GlobalConfig.Kafka.Brokers...),
		Topic:                  favoriteTopic(),
		Balancer:               &kafka.Hash{},
		BatchSize:              favoriteBatchSize,
		BatchTimeout:           favoriteBatchTimeout,
		Async:                  false,
		RequiredAcks:           kafka.RequireOne,
		AllowAutoTopicCreation: true,
	}
	favoriteMu.Lock()
	favoriteWriter = w
	favoriteMu.Unlock()
	return nil
}

func FavoriteProducerReady() bool {
	favoriteMu.RLock()
	ready := favoriteWriter != nil
	favoriteMu.RUnlock()
	return ready
}

func CloseFavoriteProducer() {
	favoriteMu.Lock()
	w := favoriteWriter
	favoriteWriter = nil
	favoriteMu.Unlock()
	if w != nil {
		_ = w.Close()
	}
}

func SendFavoriteEvent(ctx context.Context, item repo.FavoriteBatchItem) error {
	favoriteMu.RLock()
	w := favoriteWriter
	favoriteMu.RUnlock()
	if w == nil {
		return fmt.Errorf("favorite kafka writer not initialized")
	}
	payload, err := json.Marshal(item)
	if err != nil {
		return err
	}
	if err := w.WriteMessages(ctx, kafka.Message{
		Key:   fmt.Appendf(nil, "%d", item.FolderID),
		Value: payload,
	}); err != nil {
		return err
	}
	favoriteProduced.Add(1)
	return nil
}

func FavoriteMetricsHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		produced := favoriteProduced.Load()
		consumed := favoriteConsumed.Load()
		pending := produced - consumed
		if pending < 0 {
			pending = 0
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"produced": produced,
			"consumed": consumed,
			"pending":  pending,
			"batches":  favoriteBatches.Load(),
		})
	})
}

func StartFavoriteConsumer(ctx context.Context) error {
	if config.GlobalConfig == nil || len(config.GlobalConfig.Kafka.Brokers) == 0 {
		return nil
	}
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:          config.GlobalConfig.Kafka.Brokers,
		GroupID:          favoriteGroupID,
		Topic:            favoriteTopic(),
		MinBytes:         1,
		MaxBytes:         10e6,
		MaxWait:          time.Second,
		ReadBatchTimeout: 5 * time.Second,
	})
	defer func() {
		_ = reader.Close()
	}()

	rawItems := make([]repo.FavoriteBatchItem, 0, favoriteBatchSize)
	msgs := make([]kafka.Message, 0, favoriteBatchSize)
	ticker := time.NewTicker(favoriteConsumeWait)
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
			if err := repo.PersistFavoriteBatch(processCtx, rawItems); err == nil {
				break
			} else {
				log.Printf("persist favorite batch failed, attempt=%d count=%d err=%v", attempt, len(rawItems), err)
			}
			select {
			case <-processCtx.Done():
				return
			case <-time.After(time.Second):
			}
		}
		if err := commitUntilSuccess(processCtx, reader, msgs...); err == nil {
			favoriteConsumed.Add(int64(len(msgs)))
			favoriteBatches.Add(1)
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
			var item repo.FavoriteBatchItem
			if err := json.Unmarshal(res.msg.Value, &item); err != nil {
				_ = commitUntilSuccess(ctx, reader, res.msg)
				favoriteConsumed.Add(1)
				continue
			}
			rawItems = append(rawItems, item)
			msgs = append(msgs, res.msg)
			if len(rawItems) >= favoriteBatchSize {
				flush(ctx)
				ticker.Reset(favoriteConsumeWait)
			}
		}
	}
}
