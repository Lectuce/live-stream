package dao

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"live-stream/internal/model"
)

const (
	commentEpochMS        int64 = 1735689600000 // 2025-01-01T00:00:00Z
	commentRequestTTL           = 10 * time.Minute
	commentSeqMask        int64 = (1 << 12) - 1
	commentWorkerShift          = 12
	commentTimeShift            = 22
)

var (
	snowflakeMu       sync.Mutex
	snowflakeLastMS   int64
	snowflakeSeq      int64
	snowflakeWorkerID = initCommentWorkerID()
)

func initCommentWorkerID() int64 {
	if raw := os.Getenv("COMMENT_WORKER_ID"); raw != "" {
		if n, err := strconv.ParseInt(raw, 10, 64); err == nil && n >= 0 && n < 1024 {
			return n
		}
	}
	return int64(os.Getpid()) & 1023
}

// NextCommentID generates a monotonic 63-bit Snowflake ID so async comment
// creation can return a stable primary key immediately before MySQL flush.
func NextCommentID() uint64 {
	snowflakeMu.Lock()
	defer snowflakeMu.Unlock()

	nowMS := time.Now().UnixMilli() - commentEpochMS
	if nowMS < snowflakeLastMS {
		nowMS = snowflakeLastMS
	}
	if nowMS == snowflakeLastMS {
		snowflakeSeq = (snowflakeSeq + 1) & commentSeqMask
		if snowflakeSeq == 0 {
			for nowMS <= snowflakeLastMS {
				time.Sleep(100 * time.Microsecond)
				nowMS = time.Now().UnixMilli() - commentEpochMS
			}
			snowflakeLastMS = nowMS
		}
	} else {
		snowflakeSeq = 0
		snowflakeLastMS = nowMS
	}
	id := (snowflakeLastMS << commentTimeShift) | (snowflakeWorkerID << commentWorkerShift) | snowflakeSeq
	return uint64(id)
}

var reserveCommentRequestScript = redis.NewScript(`
local existing = redis.call('GET', KEYS[1])
if existing then
  return {0, existing}
end
redis.call('SET', KEYS[1], ARGV[1], 'EX', tonumber(ARGV[2]))
return {1, ARGV[1]}
`)

func commentRequestKey(userID uint64, requestID string) string {
	return fmt.Sprintf("comment:req:%d:%s", userID, requestID)
}

type commentWirePayload struct {
	Comment   model.Comment `json:"comment"`
	RequestID string        `json:"request_id"`
}

// ReserveCommentRequest atomically claims (user_id, request_id) in Redis or
// returns the previously reserved comment payload for idempotency checks.
func ReserveCommentRequest(ctx context.Context, c model.Comment) (reserved *model.Comment, created bool, err error) {
	if SC == nil || SC.Redis == nil {
		return nil, false, fmt.Errorf("redis unavailable")
	}
	payload, err := json.Marshal(commentWirePayload{
		Comment:   c,
		RequestID: c.RequestID,
	})
	if err != nil {
		return nil, false, err
	}
	ttlSec := int64(commentRequestTTL / time.Second)
	res, err := reserveCommentRequestScript.Run(ctx, SC.Redis, []string{commentRequestKey(c.UserID, c.RequestID)}, string(payload), ttlSec).Result()
	if err != nil {
		return nil, false, err
	}
	arr, ok := res.([]any)
	if !ok || len(arr) != 2 {
		return nil, false, fmt.Errorf("unexpected redis response")
	}
	flag, ok1 := arr[0].(int64)
	rawJSON, ok2 := arr[1].(string)
	if !ok1 || !ok2 {
		return nil, false, fmt.Errorf("unexpected redis payload type")
	}
	if flag == 1 {
		cp := c
		return &cp, true, nil
	}
	var wire commentWirePayload
	if err := json.Unmarshal([]byte(rawJSON), &wire); err != nil {
		return nil, false, err
	}
	wire.Comment.RequestID = wire.RequestID
	return &wire.Comment, false, nil
}

func ReleaseCommentRequestReservation(ctx context.Context, userID uint64, requestID string) {
	if SC == nil || SC.Redis == nil {
		return
	}
	_ = SC.Redis.Del(ctx, commentRequestKey(userID, requestID)).Err()
}
