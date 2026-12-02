package dao

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

const commentLikeCacheTTL = 10 * time.Minute

var applyCommentLikeScript = redis.NewScript(`
local cur = redis.call('GET', KEYS[1])
if not cur then
  return {-1, 0}
end
local cntRaw = redis.call('GET', KEYS[2])
if not cntRaw then
  return {-1, 0}
end
local cnt = tonumber(cntRaw)
if not cnt then
  return {-1, 0}
end
local desired = ARGV[1]
local ttl = tonumber(ARGV[2])
redis.call('EXPIRE', KEYS[1], ttl)
if cur == desired then
  redis.call('EXPIRE', KEYS[2], ttl)
  return {0, cnt}
end
redis.call('SET', KEYS[1], desired, 'EX', ttl)
if desired == '1' then
  cnt = redis.call('INCR', KEYS[2])
else
  cnt = redis.call('DECR', KEYS[2])
  if cnt < 0 then
    redis.call('SET', KEYS[2], 0, 'EX', ttl)
    cnt = 0
  end
end
redis.call('EXPIRE', KEYS[2], ttl)
return {1, cnt}
`)

func commentLikeKeys(commentID, userID uint64) (string, string) {
	return fmt.Sprintf("comment:like:u:%d:%d", commentID, userID), fmt.Sprintf("comment:like:cnt:%d", commentID)
}

// ApplyCommentLikeCache atomically flips a user's comment-like state in Redis
// and maintains the live counter. Returns changed=false when the desired state
// already matches Redis so duplicate requests bypass Kafka/MySQL writes.
func ApplyCommentLikeCache(
	ctx context.Context,
	commentID, userID uint64,
	liked bool,
	warm func(context.Context) (count int64, userLiked bool, err error),
) (changed bool, newCount int64, err error) {
	if SC == nil || SC.Redis == nil {
		return false, 0, fmt.Errorf("redis unavailable")
	}
	uKey, cntKey := commentLikeKeys(commentID, userID)
	desired := "0"
	if liked {
		desired = "1"
	}
	ttlSec := int64(commentLikeCacheTTL / time.Second)
	for attempt := 0; attempt < 2; attempt++ {
		vals, runErr := applyCommentLikeScript.Run(ctx, SC.Redis, []string{uKey, cntKey}, desired, ttlSec).Int64Slice()
		if runErr != nil {
			return false, 0, runErr
		}
		if len(vals) == 2 && vals[0] >= 0 {
			return vals[0] == 1, vals[1], nil
		}
		if attempt == 1 {
			break
		}
		initCount, initLiked, warmErr := warm(ctx)
		if warmErr != nil {
			return false, 0, warmErr
		}
		initUserVal := "0"
		if initLiked {
			initUserVal = "1"
		}
		_, pipeErr := SC.Redis.Pipelined(ctx, func(pipe redis.Pipeliner) error {
			pipe.SetNX(ctx, cntKey, initCount, commentLikeCacheTTL)
			pipe.SetNX(ctx, uKey, initUserVal, commentLikeCacheTTL)
			return nil
		})
		if pipeErr != nil {
			return false, 0, pipeErr
		}
	}
	return false, 0, fmt.Errorf("comment like cache initialization failed")
}
