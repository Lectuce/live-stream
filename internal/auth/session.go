package auth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"live-stream/internal/dao"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	SessionTTL            = 7 * 24 * time.Hour
	sessionLocalCacheTTL  = 5 * time.Second
	sessionLocalCacheMax  = 8192
)

type cachedSession struct {
	uid       uint64
	expiresAt time.Time
}

var (
	sessionCacheMu     sync.RWMutex
	sessionCacheClient *redis.Client
	sessionCache       = make(map[string]cachedSession)
)

func getCachedSession(client *redis.Client, key string) (uint64, bool) {
	if client == nil {
		return 0, false
	}
	now := time.Now()
	sessionCacheMu.RLock()
	defer sessionCacheMu.RUnlock()
	if sessionCacheClient != client {
		return 0, false
	}
	entry, ok := sessionCache[key]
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
	sessionCacheMu.Lock()
	defer sessionCacheMu.Unlock()
	if sessionCacheClient != client {
		sessionCacheClient = client
		sessionCache = make(map[string]cachedSession)
	}
	if len(sessionCache) >= sessionLocalCacheMax {
		for k, v := range sessionCache {
			if now.After(v.expiresAt) {
				delete(sessionCache, k)
			}
		}
		if len(sessionCache) >= sessionLocalCacheMax {
			sessionCache = make(map[string]cachedSession)
		}
	}
	sessionCache[key] = cachedSession{
		uid:       uid,
		expiresAt: now.Add(sessionLocalCacheTTL),
	}
}

func deleteCachedSession(key string) {
	sessionCacheMu.Lock()
	delete(sessionCache, key)
	sessionCacheMu.Unlock()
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
