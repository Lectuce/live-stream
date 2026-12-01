package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"live-stream/internal/config"
	"live-stream/internal/dao"
	"live-stream/internal/diagnostics"
	"live-stream/internal/model"
	"live-stream/internal/repo"
	"log"
	"time"

	kafkago "github.com/segmentio/kafka-go"
)

const (
	defaultRealtimeCommitBatch = 100
	defaultRealtimeCommitWait  = 200 * time.Millisecond
	defaultLikeIdempotencyTTL  = 24 * time.Hour
	realtimeRedisBatchLimit    = 16
)

type pendingLikeEvent struct {
	event   model.Message
	message kafkago.Message
}

type pendingDanmaEvent struct {
	event   model.Message
	message kafkago.Message
}

type fetchResult struct {
	message   kafkago.Message
	fetchedAt time.Time
	err       error
}

// StartRealtimeConsumer 将 MySQL 排除在弹幕广播链路之外。点赞按房间缓冲，
// 并以聚合增量记录持久化。聚合数据和 Kafka 分区检查点先以原子方式提交，
// 随后依次推进 Redis 状态、发布/订阅，最后推进 Kafka 消费者偏移量。
func StartRealtimeConsumer(ctx context.Context) error {
	cfg := config.GlobalConfig.Kafka
	groupID := cfg.GroupID + "-realtime"
	batchSize, batchWait, idempotencyTTL := likeBatchSettings()
	reader := kafkago.NewReader(kafkago.ReaderConfig{
		Brokers:     cfg.Brokers,
		GroupID:     groupID,
		Topic:       cfg.DanmuTopic,
		StartOffset: kafkago.LastOffset,
		MinBytes:    1,
		MaxBytes:    10e6,
		// 实时消费者组针对延迟而不是批量大小优化。MaxWait=0 会使用 kafka-go
		// 默认的 10 秒等待时间，因此这里需要显式设置。
		MaxWait: 50 * time.Millisecond,
		// MaxWait controls low-latency broker responses. ReadBatchTimeout is a
		// transport deadline; one second is too aggressive during brief broker or
		// scheduler stalls and makes kafka-go retry an otherwise healthy reader.
		ReadBatchTimeout: 10 * time.Second,
		// CommitInterval 非零时，CommitMessages 会变为异步执行。
		// 所有持久化或可见的副作用仍会在提交进入队列前完成，
		// 重放则由数据库检查点消化。
		CommitInterval: batchWait,
		// Internal reader retries are intentionally quiet. FetchMessage still
		// returns terminal/read errors to the loop below, where they are logged.
	})
	defer reader.Close()
	log.Printf(
		"danmu realtime consumer started, groupId=%s, topic=%s, like_batch=%d/%s",
		groupID,
		cfg.DanmuTopic,
		batchSize,
		batchWait,
	)

	fetched := make(chan fetchResult, realtimeRedisBatchLimit)
	go func() {
		defer close(fetched)
		for {
			message, err := reader.FetchMessage(ctx)
			fetchedAt := time.Now()
			handoffStarted := time.Now()
			select {
			case fetched <- fetchResult{message: message, fetchedAt: fetchedAt, err: err}:
				realtimeMetrics.fetchHandoff.observe(time.Since(handoffStarted))
			case <-ctx.Done():
				return
			}
			if err != nil && ctx.Err() != nil {
				return
			}
		}
	}()

	ticker := time.NewTicker(batchWait)
	defer ticker.Stop()
	pendingCommits := make([]kafkago.Message, 0, batchSize)
	pendingLikes := make([]pendingLikeEvent, 0, batchSize)
	dirtyLikeCounts := make(map[uint64]int64)
	danmaBatch := make([]pendingDanmaEvent, 0, realtimeRedisBatchLimit)

	flushCommits := func(commitCtx context.Context) error {
		if len(pendingCommits) == 0 {
			return nil
		}
		startedAt := time.Now()
		if err := commitUntilSuccess(commitCtx, reader, pendingCommits...); err != nil {
			realtimeMetrics.commitEnqueue.observe(time.Since(startedAt))
			return err
		}
		realtimeMetrics.commitEnqueue.observe(time.Since(startedAt))
		realtimeMetrics.commitBatchTotal.Add(1)
		pendingCommits = pendingCommits[:0]
		return nil
	}

	flushAll := func(flushCtx context.Context) error {
		if len(pendingLikes) > 0 {
			startedAt := time.Now()
			applied, err := applyLikeBatchesUntilSuccess(
				flushCtx,
				groupID,
				cfg.DanmuTopic,
				pendingLikes,
			)
			realtimeMetrics.likeBatchPersist.observe(time.Since(startedAt))
			if err != nil {
				return err
			}
			if err := syncLikeBatchRedisUntilSuccess(
				flushCtx,
				applied.CountsByRoom,
				pendingLikes,
				idempotencyTTL,
			); err != nil {
				return err
			}
			for roomID, count := range applied.CountsByRoom {
				dirtyLikeCounts[roomID] = count
			}
			realtimeMetrics.likeBatchTotal.Add(uint64(applied.BatchCount))
			realtimeMetrics.likeEventTotal.Add(uint64(applied.EventCount))
			pendingLikes = pendingLikes[:0]
		}
		if err := flushLikeStates(flushCtx, dirtyLikeCounts); err != nil {
			return err
		}
		return flushCommits(flushCtx)
	}

	decodeResult := func(result fetchResult, consumeStarted time.Time) (model.Message, bool) {
		realtimeMetrics.fetchedTotal.Add(1)
		if !result.message.Time.IsZero() {
			realtimeMetrics.messageAge.observe(time.Since(result.message.Time))
		}
		var event model.Message
		if err := json.Unmarshal(result.message.Value, &event); err != nil {
			log.Printf(
				"invalid realtime kafka message, partition=%d offset=%d: %v",
				result.message.Partition,
				result.message.Offset,
				err,
			)
			return event, false
		}
		enrichMessageFromKafka(&event, result.message)
		if event.Type == model.MsgTypeDanma && diagnostics.ShouldTraceDanma(event.RoomID, event.MessageID) {
			fields := map[string]any{"partition": result.message.Partition, "offset": result.message.Offset}
			diagnostics.RecordDanmaStageFields(event.RoomID, event.MessageID, "fetched", result.fetchedAt, fields)
			diagnostics.RecordDanmaStageFields(event.RoomID, event.MessageID, "consume_begin", consumeStarted, fields)
		}
		return event, true
	}

	flushDanmaBatch := func() error {
		if len(danmaBatch) == 0 {
			return nil
		}
		if err := publishDanmaBatchUntilSuccess(ctx, danmaBatch); err != nil {
			return err
		}
		for _, item := range danmaBatch {
			pendingCommits = append(pendingCommits, item.message)
		}
		danmaBatch = danmaBatch[:0]
		if len(pendingCommits) >= batchSize {
			if err := flushAll(ctx); err != nil {
				return err
			}
			ticker.Reset(batchWait)
		}
		return nil
	}

	handleNonDanma := func(result fetchResult, event model.Message, valid bool) error {
		if !valid {
			pendingCommits = append(pendingCommits, result.message)
		} else if event.Type == model.MsgTypeLike {
			pendingLikes = append(pendingLikes, pendingLikeEvent{
				event:   event,
				message: result.message,
			})
			pendingCommits = append(pendingCommits, result.message)
		} else {
			pendingCommits = append(pendingCommits, result.message)
		}
		if len(pendingLikes) >= batchSize || len(pendingCommits) >= batchSize {
			if err := flushAll(ctx); err != nil {
				return err
			}
			ticker.Reset(batchWait)
		}
		return nil
	}

	for {
		select {
		case <-ctx.Done():
			flushCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			err := flushAll(flushCtx)
			cancel()
			return err
		case <-ticker.C:
			if err := flushAll(ctx); err != nil {
				return err
			}
		case result, ok := <-fetched:
			consumeStarted := time.Now()
			if !ok {
				return flushAll(ctx)
			}
			if result.err != nil {
				if ctx.Err() != nil {
					return nil
				}
				if !errors.Is(result.err, context.Canceled) && !errors.Is(result.err, context.DeadlineExceeded) {
					log.Printf("read realtime kafka message err: %v", result.err)
				}
				continue
			}

			event, valid := decodeResult(result, consumeStarted)
			if !valid || event.Type != model.MsgTypeDanma {
				if err := handleNonDanma(result, event, valid); err != nil {
					return err
				}
				continue
			}

			danmaBatch = append(danmaBatch[:0], pendingDanmaEvent{event: event, message: result.message})
			var trailingResult fetchResult
			var trailingEvent model.Message
			var trailingValid, hasTrailing, channelClosed, canceled bool
			danmaBatch, trailingResult, trailingEvent, trailingValid, hasTrailing, channelClosed, canceled = drainReadyDanmaBatch(
				ctx, fetched, danmaBatch, realtimeRedisBatchLimit, decodeResult,
			)

			if err := flushDanmaBatch(); err != nil {
				return err
			}
			if canceled {
				return nil
			}
			if hasTrailing {
				if err := handleNonDanma(trailingResult, trailingEvent, trailingValid); err != nil {
					return err
				}
			}
			if channelClosed {
				return flushAll(ctx)
			}
		}
	}
}

// drainReadyDanmaBatch collects already-buffered danmaku events up to limit
// without waiting, preserving Kafka order across non-danmaku boundaries.
func drainReadyDanmaBatch(
	ctx context.Context,
	fetched <-chan fetchResult,
	danmaBatch []pendingDanmaEvent,
	limit int,
	decodeResult func(fetchResult, time.Time) (model.Message, bool),
) (batch []pendingDanmaEvent, trailingResult fetchResult, trailingEvent model.Message, trailingValid, hasTrailing, channelClosed, canceled bool) {
	for len(danmaBatch) < limit {
		select {
		case nextResult, nextOK := <-fetched:
			if !nextOK {
				return danmaBatch, trailingResult, trailingEvent, false, false, true, false
			}
			if nextResult.err != nil {
				if ctx.Err() != nil {
					return danmaBatch, trailingResult, trailingEvent, false, false, false, true
				}
				if !errors.Is(nextResult.err, context.Canceled) && !errors.Is(nextResult.err, context.DeadlineExceeded) {
					log.Printf("read realtime kafka message err: %v", nextResult.err)
				}
				continue
			}
			nextEvent, nextValid := decodeResult(nextResult, time.Now())
			if nextValid && nextEvent.Type == model.MsgTypeDanma {
				danmaBatch = append(danmaBatch, pendingDanmaEvent{event: nextEvent, message: nextResult.message})
				continue
			}
			return danmaBatch, nextResult, nextEvent, nextValid, true, false, false
		default:
			return danmaBatch, trailingResult, trailingEvent, false, false, false, false
		}
	}
	return danmaBatch, trailingResult, trailingEvent, false, false, false, false
}

func likeBatchSettings() (batchSize int, batchWait time.Duration, idempotencyTTL time.Duration) {
	batchSize = defaultRealtimeCommitBatch
	batchWait = defaultRealtimeCommitWait
	idempotencyTTL = defaultLikeIdempotencyTTL
	if config.GlobalConfig == nil {
		return
	}
	likeConfig := config.GlobalConfig.Danmaku.Like
	if likeConfig.BatchSize > 0 {
		batchSize = likeConfig.BatchSize
	}
	if likeConfig.BatchWaitMilliseconds > 0 {
		batchWait = time.Duration(likeConfig.BatchWaitMilliseconds) * time.Millisecond
	}
	if likeConfig.IdempotencyTTLSeconds > 0 {
		idempotencyTTL = time.Duration(likeConfig.IdempotencyTTLSeconds) * time.Second
	}
	return
}

func applyLikeBatchesUntilSuccess(
	ctx context.Context,
	groupID string,
	defaultTopic string,
	pending []pendingLikeEvent,
) (repo.LikeBatchApplyResult, error) {
	events := make([]repo.LikeAggregationEvent, 0, len(pending))
	for _, item := range pending {
		topic := item.message.Topic
		if topic == "" {
			topic = defaultTopic
		}
		events = append(events, repo.LikeAggregationEvent{
			Topic:     topic,
			Partition: item.message.Partition,
			Offset:    item.message.Offset,
			RoomID:    item.event.RoomID,
		})
	}
	for attempt := 1; ; attempt++ {
		applied, err := repo.ApplyLikeBatches(ctx, groupID, events)
		if err == nil {
			return applied, nil
		}
		if attempt == 1 || attempt%10 == 0 {
			log.Printf("persist aggregate like batches failed, attempt=%d, count=%d, err=%v", attempt, len(events), err)
		}
		select {
		case <-ctx.Done():
			return repo.LikeBatchApplyResult{}, ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

func syncLikeBatchRedisUntilSuccess(
	ctx context.Context,
	counts map[uint64]int64,
	pending []pendingLikeEvent,
	idempotencyTTL time.Duration,
) error {
	for attempt := 1; ; attempt++ {
		err := dao.SetRoomLikeCounts(ctx, counts)
		if err == nil {
			break
		}
		if attempt == 1 || attempt%10 == 0 {
			log.Printf("sync aggregate room like counts failed, rooms=%d attempt=%d: %v", len(counts), attempt, err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}

	identities := make([]dao.RoomLikeIdentity, 0, len(pending))
	for _, item := range pending {
		identities = append(identities, dao.RoomLikeIdentity{
			MessageID: item.event.MessageID,
			RoomID:    item.event.RoomID,
			UserID:    item.event.UserID,
		})
	}
	for attempt := 1; ; attempt++ {
		conflicts, err := dao.ConfirmRoomLikes(ctx, identities, idempotencyTTL)
		if err == nil {
			if conflicts > 0 {
				// 聚合数据已经持久化，因此过期或冲突的 Redis 标识不能阻塞整个分区。
				// 保留 UUID 的现有归属，并继续提交 Kafka 区间。
				log.Printf("aggregate like idempotency marker conflicts, count=%d", conflicts)
			}
			return nil
		}
		if attempt == 1 || attempt%10 == 0 {
			log.Printf("confirm aggregate like idempotency markers failed, attempt=%d, count=%d: %v", attempt, len(identities), err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

func flushLikeStates(ctx context.Context, dirty map[uint64]int64) error {
	for roomID, count := range dirty {
		event := model.Message{
			Type:   model.MsgTypeSystem,
			RoomID: roomID,
			Data: map[string]any{
				"sub_type":   "like_count",
				"like_count": count,
			},
		}
		payload, err := json.Marshal(event)
		if err != nil {
			return fmt.Errorf("marshal like state for room %d: %w", roomID, err)
		}
		if err := publishRealtimeUntilSuccess(ctx, string(payload)); err != nil {
			return fmt.Errorf("publish like state for room %d: %w", roomID, err)
		}
		delete(dirty, roomID)
	}
	return nil
}

func publishRealtimeUntilSuccess(ctx context.Context, payload string) error {
	startedAt := time.Now()
	for attempt := 1; ; attempt++ {
		if err := dao.Publish(ctx, dao.DanmuChannel, payload); err == nil {
			realtimeMetrics.redisPublish.observe(time.Since(startedAt))
			realtimeMetrics.publishedTotal.Add(1)
			return nil
		} else if attempt == 1 || attempt%10 == 0 {
			log.Printf("publish realtime danmu failed, attempt=%d: %v", attempt, err)
		}

		delay := 100 * time.Millisecond
		if attempt < 7 {
			delay *= time.Duration(1 << (attempt - 1))
		} else {
			delay = 6400 * time.Millisecond
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
}

func publishDanmaBatchUntilSuccess(ctx context.Context, batch []pendingDanmaEvent) error {
	if len(batch) == 0 {
		return nil
	}
	if len(batch) == 1 {
		return publishDanmaRealtimeUntilSuccess(ctx, batch[0].event)
	}
	cfg := config.GlobalConfig.Danmaku.RecentCache
	ttl := time.Duration(cfg.TTLSeconds) * time.Second
	hotMetricTTL := time.Duration(0)
	if config.GlobalConfig.Danmaku.HotRanking.Enabled {
		hotMetricTTL = time.Duration(config.GlobalConfig.Danmaku.HotRanking.MetricBucketTTLSeconds) * time.Second
		if hotMetricTTL <= 0 {
			hotMetricTTL = 3 * time.Minute
		}
	}
	messages := make([]model.Message, len(batch))
	for i := range batch {
		messages[i] = batch[i].event
	}
	startedAt := time.Now()
	remaining := messages
	for attempt := 1; len(remaining) > 0; attempt++ {
		attemptStarted := time.Now()
		for i := range remaining {
			msg := remaining[i]
			if diagnostics.ShouldTraceDanma(msg.RoomID, msg.MessageID) {
				diagnostics.RecordDanmaStageFields(msg.RoomID, msg.MessageID, "redis_begin", attemptStarted, map[string]any{"attempt": attempt, "batch": len(remaining)})
			}
		}
		published, err := dao.CacheAndPublishRecentDanmas(
			ctx,
			dao.DanmuChannel,
			remaining,
			cfg.Size,
			ttl,
			hotMetricTTL,
		)
		now := time.Now()
		realtimeMetrics.redisAttempt.observe(now.Sub(attemptStarted))
		for i := range remaining {
			msg := remaining[i]
			if diagnostics.ShouldTraceDanma(msg.RoomID, msg.MessageID) {
				result := "ok"
				if err != nil && i >= published {
					result = fmt.Sprintf("error:%T", err)
				}
				diagnostics.RecordDanmaStageFields(msg.RoomID, msg.MessageID, "redis_end", now, map[string]any{"attempt": attempt, "result": result, "batch": len(remaining)})
			}
		}
		if published > 0 {
			realtimeMetrics.publishedTotal.Add(uint64(published))
			remaining = remaining[published:]
		}
		if err == nil && len(remaining) == 0 {
			realtimeMetrics.redisPublish.observe(time.Since(startedAt))
			return nil
		}
		realtimeMetrics.redisFailures.Add(1)
		if attempt == 1 || attempt%10 == 0 {
			log.Printf("cache and publish realtime danmu batch failed, remaining=%d attempt=%d: %v", len(remaining), attempt, err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
	return nil
}

func publishDanmaRealtimeUntilSuccess(ctx context.Context, message model.Message) error {
	cfg := config.GlobalConfig.Danmaku.RecentCache
	ttl := time.Duration(cfg.TTLSeconds) * time.Second
	hotMetricTTL := time.Duration(0)
	if config.GlobalConfig.Danmaku.HotRanking.Enabled {
		hotMetricTTL = time.Duration(config.GlobalConfig.Danmaku.HotRanking.MetricBucketTTLSeconds) * time.Second
		if hotMetricTTL <= 0 {
			hotMetricTTL = 3 * time.Minute
		}
	}
	startedAt := time.Now()
	traceDanma := diagnostics.ShouldTraceDanma(message.RoomID, message.MessageID)
	for attempt := 1; ; attempt++ {
		attemptStarted := time.Now()
		if traceDanma {
			diagnostics.RecordDanmaStageFields(message.RoomID, message.MessageID, "redis_begin", attemptStarted, map[string]any{"attempt": attempt})
		}
		err := dao.CacheAndPublishRecentDanma(
			ctx,
			dao.DanmuChannel,
			message,
			cfg.Size,
			ttl,
			hotMetricTTL,
		)
		if traceDanma {
			result := "ok"
			if err != nil {
				result = fmt.Sprintf("error:%T", err)
			}
			diagnostics.RecordDanmaStageFields(message.RoomID, message.MessageID, "redis_end", time.Now(), map[string]any{"attempt": attempt, "result": result})
		}
		realtimeMetrics.redisAttempt.observe(time.Since(attemptStarted))
		if err != nil {
			realtimeMetrics.redisFailures.Add(1)
		}
		if err == nil {
			realtimeMetrics.redisPublish.observe(time.Since(startedAt))
			realtimeMetrics.publishedTotal.Add(1)
			return nil
		}
		if attempt == 1 || attempt%10 == 0 {
			log.Printf("cache and publish realtime danmu failed, attempt=%d: %v", attempt, err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}
