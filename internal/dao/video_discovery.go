package dao

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

var ErrVideoSnapshotExpired = errors.New("video snapshot expired")
var ErrVideoDiscoveryUnavailable = errors.New("video discovery unavailable")

type VideoSnapshot struct {
	Mode, Category string
	IDs            []uint64
}

type cachedVideoSnapshot struct {
	snapshot  VideoSnapshot
	expiresAt time.Time
}

type videoSnapshotFlightCall struct {
	done chan struct{}
	id   string
	snap VideoSnapshot
	err  error
}

var (
	videoSnapCacheMu     sync.RWMutex
	videoSnapCacheClient *redis.Client
	videoSnapCache       = make(map[string]cachedVideoSnapshot)

	videoSnapFlightMu     sync.Mutex
	videoSnapFlightClient *redis.Client
	videoSnapFlights      = make(map[string]*videoSnapshotFlightCall)
)

const (
	videoSnapshotLocalTTL     = 2 * time.Minute
	videoSnapshotLocalMaxSize = 512
	videoDeliveryTTL          = 10 * time.Minute
)

func getCachedVideoSnapshot(client *redis.Client, id string) (VideoSnapshot, bool) {
	if client == nil {
		return VideoSnapshot{}, false
	}
	now := time.Now()
	videoSnapCacheMu.RLock()
	defer videoSnapCacheMu.RUnlock()
	if videoSnapCacheClient != client {
		return VideoSnapshot{}, false
	}
	entry, ok := videoSnapCache[id]
	if !ok || now.After(entry.expiresAt) {
		return VideoSnapshot{}, false
	}
	return entry.snapshot, true
}

func putCachedVideoSnapshot(client *redis.Client, id string, s VideoSnapshot) {
	if client == nil || id == "" {
		return
	}
	now := time.Now()
	videoSnapCacheMu.Lock()
	defer videoSnapCacheMu.Unlock()
	if videoSnapCacheClient != client {
		videoSnapCacheClient = client
		videoSnapCache = make(map[string]cachedVideoSnapshot)
	}
	if len(videoSnapCache) >= videoSnapshotLocalMaxSize {
		for k, v := range videoSnapCache {
			if now.After(v.expiresAt) {
				delete(videoSnapCache, k)
			}
		}
		if len(videoSnapCache) >= videoSnapshotLocalMaxSize {
			videoSnapCache = make(map[string]cachedVideoSnapshot)
		}
	}
	videoSnapCache[id] = cachedVideoSnapshot{
		snapshot:  s,
		expiresAt: now.Add(videoSnapshotLocalTTL),
	}
}

func VideoSnapshotRead(ctx context.Context, id string) (VideoSnapshot, error) {
	var s VideoSnapshot
	if _, err := uuid.Parse(id); err != nil {
		return s, ErrVideoSnapshotExpired
	}
	if SC == nil || SC.Redis == nil {
		return s, ErrVideoDiscoveryUnavailable
	}
	if cached, ok := getCachedVideoSnapshot(SC.Redis, id); ok {
		return cached, nil
	}
	b, err := SC.Redis.Get(ctx, "feed:video:snapshot:"+id).Bytes()
	if errors.Is(err, redis.Nil) {
		return s, ErrVideoSnapshotExpired
	}
	if err != nil {
		return s, ErrVideoDiscoveryUnavailable
	}
	if json.Unmarshal(b, &s) != nil || len(s.IDs) > 500 {
		return s, ErrVideoSnapshotExpired
	}
	putCachedVideoSnapshot(SC.Redis, id, s)
	return s, nil
}
func VideoSnapshotCurrent(ctx context.Context, mode, category string, build func() ([]uint64, error)) (string, VideoSnapshot, error) {
	var s VideoSnapshot
	if SC == nil || SC.Redis == nil {
		return "", s, ErrVideoDiscoveryUnavailable
	}
	client := SC.Redis
	key := "feed:video:current:" + mode + ":" + category
	readCtx, readCancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer readCancel()
	if id, err := client.Get(readCtx, key).Result(); err == nil {
		s, e := VideoSnapshotRead(readCtx, id)
		return id, s, e
	} else if !errors.Is(err, redis.Nil) {
		return "", s, ErrVideoDiscoveryUnavailable
	}

	// Coalesce concurrent cold builds inside this process so bursts share one Redis lock/build.
	videoSnapFlightMu.Lock()
	if videoSnapFlightClient != client {
		videoSnapFlightClient = client
		videoSnapFlights = make(map[string]*videoSnapshotFlightCall)
	}
	if existing, ok := videoSnapFlights[key]; ok {
		videoSnapFlightMu.Unlock()
		select {
		case <-existing.done:
			return existing.id, existing.snap, existing.err
		case <-ctx.Done():
			return "", s, ctx.Err()
		}
	}
	call := &videoSnapshotFlightCall{done: make(chan struct{})}
	videoSnapFlights[key] = call
	videoSnapFlightMu.Unlock()

	defer func() {
		videoSnapFlightMu.Lock()
		delete(videoSnapFlights, key)
		videoSnapFlightMu.Unlock()
		close(call.done)
	}()

	call.id, call.snap, call.err = rebuildVideoSnapshotCurrent(ctx, client, key, mode, category, build)
	return call.id, call.snap, call.err
}

func rebuildVideoSnapshotCurrent(ctx context.Context, client *redis.Client, key, mode, category string, build func() ([]uint64, error)) (string, VideoSnapshot, error) {
	var s VideoSnapshot
	readCtx, readCancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer readCancel()
	lock := key + ":lock"
	token := uuid.NewString()
	ok, err := client.SetNX(readCtx, lock, token, 10*time.Second).Result()
	if err != nil || !ok {
		return "", s, ErrVideoDiscoveryUnavailable
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		defer cancel()
		client.Eval(cleanup, `if redis.call('GET',KEYS[1])==ARGV[1] then return redis.call('DEL',KEYS[1]) end return 0`, []string{lock}, token)
	}()
	// Double check after taking the rebuild lease.
	if id, err := client.Get(readCtx, key).Result(); err == nil {
		s, e := VideoSnapshotRead(readCtx, id)
		return id, s, e
	}
	ids, err := build()
	if err != nil {
		return "", s, err
	}
	s = VideoSnapshot{Mode: mode, Category: category, IDs: ids}
	b, _ := json.Marshal(s)
	id := uuid.NewString()
	writeCtx, writeCancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer writeCancel()
	_, err = client.TxPipelined(writeCtx, func(p redis.Pipeliner) error {
		p.Set(writeCtx, "feed:video:snapshot:"+id, b, 10*time.Minute)
		p.Set(writeCtx, key, id, time.Minute)
		return nil
	})
	if err != nil {
		return "", s, ErrVideoDiscoveryUnavailable
	}
	putCachedVideoSnapshot(client, id, s)
	return id, s, nil
}

type videoDeliveryPayload struct {
	Exp int64    `json:"exp"`
	IDs []uint64 `json:"ids"`
}

func videoDeliverySecret() []byte {
	if raw := os.Getenv("VIDEO_DELIVERY_SECRET"); raw != "" {
		return []byte(raw)
	}
	return []byte("live-stream-video-delivery-hmac-v1")
}

func signVideoDelivery(encoded string) string {
	mac := hmac.New(sha256.New, videoDeliverySecret())
	_, _ = mac.Write([]byte(encoded))
	return hex.EncodeToString(mac.Sum(nil)[:16])
}

func VideoDeliveryToken(_ context.Context, ids []uint64) string {
	if len(ids) == 0 {
		return ""
	}
	b, err := json.Marshal(videoDeliveryPayload{
		Exp: time.Now().Add(videoDeliveryTTL).Unix(),
		IDs: ids,
	})
	if err != nil {
		return ""
	}
	encoded := base64.RawURLEncoding.EncodeToString(b)
	return encoded + "." + signVideoDelivery(encoded)
}

func ValidVideoDelivery(_ context.Context, token string, video uint64) bool {
	encoded, sig, ok := strings.Cut(token, ".")
	if !ok || encoded == "" || len(sig) != 32 {
		return false
	}
	gotSig, err := hex.DecodeString(sig)
	if err != nil {
		return false
	}
	mac := hmac.New(sha256.New, videoDeliverySecret())
	_, _ = mac.Write([]byte(encoded))
	if !hmac.Equal(gotSig, mac.Sum(nil)[:16]) {
		return false
	}
	raw, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		return false
	}
	var p videoDeliveryPayload
	if json.Unmarshal(raw, &p) != nil || time.Now().Unix() > p.Exp {
		return false
	}
	for _, id := range p.IDs {
		if id == video {
			return true
		}
	}
	return false
}
