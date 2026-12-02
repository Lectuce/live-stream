package dao

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

const favoriteCacheTTL = 10 * time.Minute

var applyFavoriteScript = redis.NewScript(`
local cur = redis.call('GET', KEYS[1])
if not cur then
  return -1
end
local desired = ARGV[1]
local ttl = tonumber(ARGV[2])
if cur == desired then
  redis.call('EXPIRE', KEYS[1], ttl)
  return 0
end
redis.call('SET', KEYS[1], desired, 'EX', ttl)
return 1
`)

func favoriteItemKey(folderID, videoID uint64) string {
	return fmt.Sprintf("fav:item:%d:%d", folderID, videoID)
}

// ApplyFavoriteCache atomically flips a user's folder+video favorite state in
// Redis. Returns changed=false when the desired state already matches Redis so
// duplicate PUT/DELETE requests bypass Kafka and MySQL writes.
func ApplyFavoriteCache(
	ctx context.Context,
	folderID, videoID uint64,
	save bool,
	warm func(context.Context) (exists bool, err error),
) (changed bool, err error) {
	if SC == nil || SC.Redis == nil {
		return false, fmt.Errorf("redis unavailable")
	}
	key := favoriteItemKey(folderID, videoID)
	desired := "0"
	if save {
		desired = "1"
	}
	ttlSec := int64(favoriteCacheTTL / time.Second)
	for attempt := 0; attempt < 2; attempt++ {
		val, runErr := applyFavoriteScript.Run(ctx, SC.Redis, []string{key}, desired, ttlSec).Int64()
		if runErr != nil {
			return false, runErr
		}
		if val >= 0 {
			return val == 1, nil
		}
		if attempt == 1 {
			break
		}
		exists, warmErr := warm(ctx)
		if warmErr != nil {
			return false, warmErr
		}
		initVal := "0"
		if exists {
			initVal = "1"
		}
		if err := SC.Redis.SetNX(ctx, key, initVal, favoriteCacheTTL).Err(); err != nil {
			return false, err
		}
	}
	return false, fmt.Errorf("favorite cache initialization failed")
}
