package dao

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"live-stream/internal/model"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	recentDanmaKeyPrefix = "room:recent:"
	hiddenDanmaKeyPrefix = "room:hidden:"
)

var replayRoomEpochs [256]atomic.Uint64

// ReplayRoomEpoch returns the local invalidation generation for a room's recent
// replay window so new danmaku publishes or moderation edits invalidate cached
// replay pages immediately without lock contention.
func ReplayRoomEpoch(roomID uint64) uint64 {
	return replayRoomEpochs[roomID&255].Load()
}

// BumpReplayRoomEpoch advances a room's local replay cache generation.
func BumpReplayRoomEpoch(roomID uint64) {
	if roomID != 0 {
		replayRoomEpochs[roomID&255].Add(1)
	}
}

const cacheAndPublishRecentDanmaLua = `
local max_items = tonumber(ARGV[3])
local added = 1
if max_items > 0 then
  added = redis.call('ZADD', KEYS[1], 'NX', ARGV[1], ARGV[2])
  local count = redis.call('ZCARD', KEYS[1])
  if count > max_items then
    redis.call('ZREMRANGEBYRANK', KEYS[1], 0, count - max_items - 1)
  end
  redis.call('EXPIRE', KEYS[1], tonumber(ARGV[4]))
end
if tonumber(ARGV[6]) > 0 and added == 1 then
  redis.call('INCR', KEYS[2])
  redis.call('EXPIRE', KEYS[2], tonumber(ARGV[6]))
end
return redis.call('PUBLISH', ARGV[5], ARGV[2])
`

var cacheAndPublishRecentDanmaScript = redis.NewScript(cacheAndPublishRecentDanmaLua)

func recentDanmaKey(roomID uint64) string {
	return recentDanmaKeyPrefix + strconv.FormatUint(roomID, 10)
}

func hiddenDanmaKey(roomID uint64) string {
	return hiddenDanmaKeyPrefix + strconv.FormatUint(roomID, 10)
}

func prepareRecentDanmaPayload(message model.Message, maxItems int) (string, error) {
	if maxItems > 0 && message.RoomSeq == 0 {
		return "", fmt.Errorf("cache recent danmaku without room_seq")
	}
	payload, err := json.Marshal(message)
	if err != nil {
		return "", fmt.Errorf("marshal recent danmaku: %w", err)
	}
	return string(payload), nil
}

// CacheAndPublishRecentDanma 在发布前以原子方式保存最新的可恢复事件。
// 因此订阅者收到重新同步提示后可立即开始重放，无需等待 MySQL 持久化。
func CacheAndPublishRecentDanma(
	ctx context.Context,
	channel string,
	message model.Message,
	maxItems int,
	ttl time.Duration,
	hotMetricTTL time.Duration,
) error {
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	payload, err := prepareRecentDanmaPayload(message, maxItems)
	if err != nil {
		return err
	}
	err = cacheAndPublishRecentDanmaScript.Run(
		ctx,
		SC.Redis,
		[]string{
			recentDanmaKey(message.RoomID),
			hotMetricMinuteKey("danmas", message.RoomID, time.Now().Unix()/60),
		},
		message.RoomSeq,
		payload,
		maxItems,
		int64(ttl/time.Second),
		channel,
		int64(hotMetricTTL/time.Second),
	).Err()
	if err == nil {
		BumpReplayRoomEpoch(message.RoomID)
	}
	return err
}

// CacheAndPublishRecentDanmas batches multiple ordered danmaku cache/publish Lua
// calls into one Redis pipeline round-trip. It returns the contiguous prefix count
// of commands that succeeded so callers can retry only the unconfirmed tail.
func CacheAndPublishRecentDanmas(
	ctx context.Context,
	channel string,
	messages []model.Message,
	maxItems int,
	ttl time.Duration,
	hotMetricTTL time.Duration,
) (int, error) {
	if len(messages) == 0 {
		return 0, nil
	}
	if SC == nil || SC.Redis == nil {
		return 0, errors.New("redis client unavailable")
	}
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	payloads := make([]string, len(messages))
	for i, message := range messages {
		payload, err := prepareRecentDanmaPayload(message, maxItems)
		if err != nil {
			return 0, err
		}
		payloads[i] = payload
	}

	minute := time.Now().Unix() / 60
	ttlSeconds := int64(ttl / time.Second)
	hotTTLSeconds := int64(hotMetricTTL / time.Second)
	cmds := make([]*redis.Cmd, len(messages))
	_, pipeErr := SC.Redis.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		for i, message := range messages {
			cmds[i] = pipe.Eval(
				ctx,
				cacheAndPublishRecentDanmaLua,
				[]string{
					recentDanmaKey(message.RoomID),
					hotMetricMinuteKey("danmas", message.RoomID, minute),
				},
				message.RoomSeq,
				payloads[i],
				maxItems,
				ttlSeconds,
				channel,
				hotTTLSeconds,
			)
		}
		return nil
	})
	for i, cmd := range cmds {
		if err := cmd.Err(); err != nil {
			if i > 0 {
				BumpReplayRoomEpoch(messages[0].RoomID)
			}
			return i, err
		}
	}
	if pipeErr != nil {
		return 0, pipeErr
	}
	seenRooms := make(map[uint64]struct{}, 4)
	for _, msg := range messages {
		if _, ok := seenRooms[msg.RoomID]; !ok {
			seenRooms[msg.RoomID] = struct{}{}
			BumpReplayRoomEpoch(msg.RoomID)
		}
	}
	return len(messages), nil
}

// SyncRecentDanmaHiddenState mirrors danmaku moderation state in Redis so cached
// replay requests can redact hidden items without touching MySQL.
func SyncRecentDanmaHiddenState(
	ctx context.Context,
	roomID uint64,
	messageID string,
	hiddenAt *time.Time,
	ttl time.Duration,
) error {
	if SC == nil || SC.Redis == nil || roomID == 0 || messageID == "" {
		return nil
	}
	key := hiddenDanmaKey(roomID)
	if hiddenAt == nil {
		err := SC.Redis.HDel(ctx, key, messageID).Err()
		if err == nil {
			BumpReplayRoomEpoch(roomID)
		}
		return err
	}
	if ttl < 24*time.Hour {
		ttl = 24 * time.Hour
	}
	_, err := SC.Redis.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		pipe.HSet(ctx, key, messageID, hiddenAt.UTC().UnixNano())
		pipe.Expire(ctx, key, ttl)
		return nil
	})
	if err == nil {
		BumpReplayRoomEpoch(roomID)
	}
	return err
}

// RedactCachedHiddenDanmas redacts cached replay items using the Redis hidden
// marker hash without querying MySQL.
func RedactCachedHiddenDanmas(ctx context.Context, roomID uint64, items []model.Danma) error {
	if len(items) == 0 {
		return nil
	}
	if SC == nil || SC.Redis == nil {
		return errors.New("redis client unavailable")
	}
	fields := make([]string, len(items))
	for i := range items {
		fields[i] = items[i].MessageID
	}
	values, err := SC.Redis.HMGet(ctx, hiddenDanmaKey(roomID), fields...).Result()
	if err != nil {
		return err
	}
	for i, raw := range values {
		if raw == nil {
			continue
		}
		text, ok := raw.(string)
		if !ok || text == "" {
			continue
		}
		nanos, parseErr := strconv.ParseInt(text, 10, 64)
		if parseErr != nil {
			continue
		}
		hiddenAt := time.Unix(0, nanos).UTC()
		items[i].Content = "该弹幕已被隐藏"
		items[i].HiddenAt = &hiddenAt
	}
	return nil
}

// SelectRecentDanmasAfterSeq 在请求的游标早于 Redis 保留窗口时返回
// covered=false，此时调用方必须回退到数据库查询。
func SelectRecentDanmasAfterSeq(
	ctx context.Context,
	roomID uint64,
	afterSeq uint64,
	limit int,
) (messages []model.Danma, covered bool, err error) {
	if limit <= 0 {
		return nil, false, nil
	}
	key := recentDanmaKey(roomID)
	oldest, err := SC.Redis.ZRangeWithScores(ctx, key, 0, 0).Result()
	if err != nil {
		return nil, false, fmt.Errorf("read recent danmaku floor: %w", err)
	}
	if len(oldest) == 0 || afterSeq < uint64(oldest[0].Score) {
		return nil, false, nil
	}

	values, err := SC.Redis.ZRangeArgs(ctx, redis.ZRangeArgs{
		Key:     key,
		Start:   "(" + strconv.FormatUint(afterSeq, 10),
		Stop:    "+inf",
		ByScore: true,
		Offset:  0,
		Count:   int64(limit),
	}).Result()
	if err != nil {
		return nil, false, fmt.Errorf("read recent danmaku range: %w", err)
	}

	messages = make([]model.Danma, 0, len(values))
	for _, value := range values {
		var message model.Message
		if err := json.Unmarshal([]byte(value), &message); err != nil {
			return nil, false, fmt.Errorf("decode cached danmaku: %w", err)
		}
		createdAt := time.Now()
		if message.CreatedAt != nil {
			createdAt = *message.CreatedAt
		}
		messages = append(messages, model.Danma{
			MessageID: message.MessageID,
			RoomID:    message.RoomID,
			RoomSeq:   message.RoomSeq,
			UserID:    message.UserID,
			UserName:  message.UserName,
			Content:   message.Content,
			CreatedAt: createdAt,
		})
	}
	return messages, true, nil
}
