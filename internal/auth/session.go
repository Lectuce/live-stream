package auth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"hash/fnv"
	"live-stream/internal/dao"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	SessionTTL           = 7 * 24 * time.Hour
	sessionLocalCacheTTL = 5 * time.Second
	sessionCacheShards   = 64
	sessionLocalPerShard = 256
)

type cachedSession struct {
	uid       uint64
	expiresAt time.Time
}

type sessionCacheShard struct {
	mu      sync.RWMutex
	client  *redis.Client
	entries map[string]cachedSession
}

var sessionShards = func() [sessionCacheShards]sessionCacheShard {
	var shards [sessionCacheShards]sessionCacheShard
	for i := range shards {
		shards[i].entries = make(map[string]cachedSession, 32)
	}
	return shards
}()

func sessionShard(key string) *sessionCacheShard {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return &sessionShards[h.Sum32()&(sessionCacheShards-1)]
}

func getCachedSession(client *redis.Client, key string) (uint64, bool) {
	if client == nil {
		return 0, false
	}
	now := time.Now()
	s := sessionShard(key)
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.client != client {
		return 0, false
	}
	entry, ok := s.entries[key]
	if !ok || now.After(entry.expiresAt) {
		return 0, false
	}
	return entry.uid, true
}

func putCachedSession(client *redis.Client, key string, uid uint64) {
	if client == nil || uid == 0 {
		return
	}
	now := time.Now()
	s := sessionShard(key)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.client != client {
		s.client = client
		s.entries = make(map[string]cachedSession, 32)
	}
	if len(s.entries) >= sessionLocalPerShard {
		for k, v := range s.entries {
			if now.After(v.expiresAt) {
				delete(s.entries, k)
			}
		}
		if len(s.entries) >= sessionLocalPerShard {
			s.entries = make(map[string]cachedSession, 32)
		}
	}
	s.entries[key] = cachedSession{
		uid:       uid,
		expiresAt: now.Add(sessionLocalCacheTTL),
	}
}

func deleteCachedSession(key string) {
	s := sessionShard(key)
	s.mu.Lock()
	delete(s.entries, key)
	s.mu.Unlock()
}

// GenSessionToken 生成随机session token（hex字符串，作为cookie里sid）
func GenSessionToken() (string, error) {
	b := make([]byte, 32)
	_, err := rand.Read(b)
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

// StoreSession 将token哈希后存入redis，绑定uid
func StoreSession(ctx context.Context, token string, uid uint64) error {
	h := sha256.Sum256([]byte(token))
	key := "session:" + hex.EncodeToString(h[:])
	if err := dao.SetSession(ctx, key, uid, SessionTTL); err != nil {
		return err
	}
	if dao.SC != nil {
		putCachedSession(dao.SC.Redis, key, uid)
	}
	return nil
}

// GetSessionByToken 根据sid校验，获取用户uid
func GetSessionByToken(ctx context.Context, token string) (uint64, error) {
	h := sha256.Sum256([]byte(token))
	key := "session:" + hex.EncodeToString(h[:])
	var client *redis.Client
	if dao.SC != nil {
		client = dao.SC.Redis
		if uid, ok := getCachedSession(client, key); ok {
			return uid, nil
		}
	}
	val, err := dao.GetSession(ctx, key)
	if err != nil {
		return 0, err
	}
	if val > 0 && client != nil {
		putCachedSession(client, key, val)
	}
	return val, nil
}

// DelSession 登出，删除redis里的会话
func DelSession(ctx context.Context, token string) error {
	h := sha256.Sum256([]byte(token))
	key := "session:" + hex.EncodeToString(h[:])
	deleteCachedSession(key)
	return dao.DelSession(ctx, key)
}
