package dao

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

const favoriteCacheTTL = 10 * time.Minute

const favoriteLoadedField = "__loaded"

var applyFavoriteFolderScript = redis.NewScript(`
if redis.call('HEXISTS', KEYS[1], '__loaded') == 0 then
  return -1
end
local exists = redis.call('HEXISTS', KEYS[1], ARGV[1])
local ttl = tonumber(ARGV[3])
if ARGV[2] == '1' then
  if exists == 1 then
    redis.call('EXPIRE', KEYS[1], ttl)
    return 0
  end
  redis.call('HSET', KEYS[1], ARGV[1], '1')
  redis.call('EXPIRE', KEYS[1], ttl)
  return 1
else
  if exists == 0 then
    redis.call('EXPIRE', KEYS[1], ttl)
    return 0
  end
  redis.call('HDEL', KEYS[1], ARGV[1])
  redis.call('EXPIRE', KEYS[1], ttl)
  return 1
end
`)

type favoriteWarmFlight struct {
	done chan struct{}
	err  error
}

var (
	favoriteWarmMu     sync.Mutex
	favoriteWarmClient *redis.Client
	favoriteWarmCalls  = make(map[uint64]*favoriteWarmFlight)
)

func favoriteFolderKey(folderID uint64) string {
	return fmt.Sprintf("fav:folder:%d", folderID)
}

func DeleteFavoriteFolderCache(ctx context.Context, folderID uint64) {
	if SC == nil || SC.Redis == nil || folderID == 0 {
		return
	}
	_ = SC.Redis.Del(ctx, favoriteFolderKey(folderID)).Err()
}

func warmFavoriteFolder(
	ctx context.Context,
	client *redis.Client,
	folderID uint64,
	loadFolder func(context.Context) ([]uint64, error),
) error {
	favoriteWarmMu.Lock()
	if favoriteWarmClient != client {
		favoriteWarmClient = client
		favoriteWarmCalls = make(map[uint64]*favoriteWarmFlight)
	}
	if existing, ok := favoriteWarmCalls[folderID]; ok {
		favoriteWarmMu.Unlock()
		select {
		case <-existing.done:
			return existing.err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	call := &favoriteWarmFlight{done: make(chan struct{})}
	favoriteWarmCalls[folderID] = call
	favoriteWarmMu.Unlock()

	defer func() {
		favoriteWarmMu.Lock()
		delete(favoriteWarmCalls, folderID)
		favoriteWarmMu.Unlock()
		close(call.done)
	}()

	key := favoriteFolderKey(folderID)
	loaded, err := client.HExists(ctx, key, favoriteLoadedField).Result()
	if err == nil && loaded {
		return nil
	}

	videoIDs, err := loadFolder(ctx)
	if err != nil {
		call.err = err
		return err
	}

	_, pipeErr := client.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		const chunk = 256
		for start := 0; start < len(videoIDs); start += chunk {
			end := start + chunk
			if end > len(videoIDs) {
				end = len(videoIDs)
			}
			fields := make([]any, 0, (end-start)*2)
			for _, vid := range videoIDs[start:end] {
				fields = append(fields, strconv.FormatUint(vid, 10), "1")
			}
			pipe.HSet(ctx, key, fields...)
		}
		pipe.HSet(ctx, key, favoriteLoadedField, "1")
		pipe.Expire(ctx, key, favoriteCacheTTL)
		return nil
	})
	call.err = pipeErr
	return pipeErr
}

// ApplyFavoriteCache atomically flips a user's video state inside a folder-level
// Redis Hash (`fav:folder:<folder_id>`). When cold, warmFolder loads the entire
// folder's saved video IDs in one SQL query so subsequent videos in the folder
// never fall back to MySQL lazy loading.
func ApplyFavoriteCache(
	ctx context.Context,
	folderID, videoID uint64,
	save bool,
	warmFolderItems func(context.Context) ([]uint64, error),
) (changed bool, err error) {
	if SC == nil || SC.Redis == nil {
		return false, fmt.Errorf("redis unavailable")
	}
	key := favoriteFolderKey(folderID)
	field := strconv.FormatUint(videoID, 10)
	desired := "0"
	if save {
		desired = "1"
	}
	ttlSec := int64(favoriteCacheTTL / time.Second)
	for attempt := 0; attempt < 2; attempt++ {
		val, runErr := applyFavoriteFolderScript.Run(ctx, SC.Redis, []string{key}, field, desired, ttlSec).Int64()
		if runErr != nil {
			return false, runErr
		}
		if val >= 0 {
			return val == 1, nil
		}
		if attempt == 1 {
			break
		}
		if warmErr := warmFavoriteFolder(ctx, SC.Redis, folderID, warmFolderItems); warmErr != nil {
			return false, warmErr
		}
	}
	return false, fmt.Errorf("favorite cache initialization failed")
}
