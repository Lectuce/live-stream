package dao

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

type LiveFeedSnapshot struct {
	RoomIDs []uint64 `json:"room_ids"`
}

const (
	liveFeedSnapshotPrefix    = "feed:live:hot:"
	liveFeedCurrentSnapshot   = "feed:live:hot:current"
	liveSnapshotLocalTTL      = 2 * time.Minute
	liveSnapshotLocalMaxCount = 512
)

var ErrLiveFeedSnapshotNotFound = errors.New("live feed snapshot not found")

type cachedLiveSnapshot struct {
	roomIDs   []uint64
	expiresAt time.Time
}

var (
	liveSnapCacheMu     sync.RWMutex
	liveSnapCacheClient *redis.Client
	liveSnapCache       = make(map[string]cachedLiveSnapshot)
)

func getCachedLiveSnapshot(client *redis.Client, id string) ([]uint64, bool) {
	if client == nil {
		return nil, false
	}
	now := time.Now()
	liveSnapCacheMu.RLock()
	defer liveSnapCacheMu.RUnlock()
	if liveSnapCacheClient != client {
		return nil, false
	}
	entry, ok := liveSnapCache[id]
	if !ok || now.After(entry.expiresAt) {
		return nil, false
	}
	return entry.roomIDs, true
}

func putCachedLiveSnapshot(client *redis.Client, id string, roomIDs []uint64) {
	if client == nil || id == "" {
		return
	}
	now := time.Now()
	liveSnapCacheMu.Lock()
	defer liveSnapCacheMu.Unlock()
	if liveSnapCacheClient != client {
		liveSnapCacheClient = client
		liveSnapCache = make(map[string]cachedLiveSnapshot)
	}
	if len(liveSnapCache) >= liveSnapshotLocalMaxCount {
		for k, v := range liveSnapCache {
			if now.After(v.expiresAt) {
				delete(liveSnapCache, k)
			}
		}
		if len(liveSnapCache) >= liveSnapshotLocalMaxCount {
			liveSnapCache = make(map[string]cachedLiveSnapshot)
		}
	}
	cp := append([]uint64(nil), roomIDs...)
	liveSnapCache[id] = cachedLiveSnapshot{
		roomIDs:   cp,
		expiresAt: now.Add(liveSnapshotLocalTTL),
	}
}

func ReadCurrentLiveFeedSnapshotID(ctx context.Context) (string, error) {
	id, err := SC.Redis.Get(ctx, liveFeedCurrentSnapshot).Result()
	if errors.Is(err, redis.Nil) {
		return "", nil
	}
	return id, err
}

func WriteCurrentLiveFeedSnapshotID(ctx context.Context, snapshotID string, ttl time.Duration) error {
	return SC.Redis.Set(ctx, liveFeedCurrentSnapshot, snapshotID, ttl).Err()
}

func CreateLiveFeedSnapshot(ctx context.Context, roomIDs []uint64, ttl time.Duration) (string, error) {

	snapshotID := uuid.NewString()

	payload, err := json.Marshal(roomIDs)
	if err != nil {
		return "", fmt.Errorf("marshal live feed snapshot: %w", err)
	}

	key := liveFeedSnapshotPrefix + snapshotID
	err = SC.Redis.Set(ctx, key, payload, ttl).Err()
	if err != nil {
		return "", fmt.Errorf("save live feed snapshot: %w", err)
	}
	putCachedLiveSnapshot(SC.Redis, snapshotID, roomIDs)

	return snapshotID, nil

}

func ReadLiveFeedSnapshot(ctx context.Context, snapshotID string) ([]uint64, error) {
	_, err := uuid.Parse(snapshotID)
	if err != nil {
		return nil, ErrLiveFeedSnapshotNotFound
	}
	if SC != nil && SC.Redis != nil {
		if cached, ok := getCachedLiveSnapshot(SC.Redis, snapshotID); ok {
			return cached, nil
		}
	}

	payload, err := SC.Redis.Get(
		ctx,
		liveFeedSnapshotPrefix+snapshotID,
	).Bytes()

	if errors.Is(err, redis.Nil) {
		return nil, ErrLiveFeedSnapshotNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("read live feed snapshot: %w", err)
	}

	var roomIDs []uint64
	err = json.Unmarshal(payload, &roomIDs)
	if err != nil {
		return nil, fmt.Errorf("unmarshal live feed snapshot: %w", err)
	}
	if SC != nil && SC.Redis != nil {
		putCachedLiveSnapshot(SC.Redis, snapshotID, roomIDs)
	}

	return roomIDs, nil

}
