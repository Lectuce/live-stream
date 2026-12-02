package service

import (
	"context"
	"hash/fnv"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"
)

const ttlPageCacheShards = 32

type ttlCacheEntry[T any] struct {
	value     T
	expiresAt time.Time
}

type ttlFlightCall[T any] struct {
	done  chan struct{}
	value T
	err   error
}

type ttlCacheShard[T any] struct {
	mu        sync.RWMutex
	db        *gorm.DB
	rdb       *redis.Client
	entries   map[string]ttlCacheEntry[T]
	flightMu  sync.Mutex
	flightDB  *gorm.DB
	flightRdb *redis.Client
	flights   map[string]*ttlFlightCall[T]
}

// ttlPageCache provides a sharded process-local short-TTL response cache with
// inflight request coalescing, scoped to the active (db, redis) handles so unit
// tests swapping mock handles never observe stale cross-test entries.
type ttlPageCache[T any] struct {
	ttl          time.Duration
	maxPerShard  int
	clone        func(T) T
	shards       [ttlPageCacheShards]ttlCacheShard[T]
}

func newTTLPageCache[T any](ttl time.Duration, maxSize int, clone func(T) T) *ttlPageCache[T] {
	perShard := (maxSize + ttlPageCacheShards - 1) / ttlPageCacheShards
	if perShard < 8 {
		perShard = 8
	}
	cache := &ttlPageCache[T]{
		ttl:         ttl,
		maxPerShard: perShard,
		clone:       clone,
	}
	for i := range cache.shards {
		cache.shards[i].entries = make(map[string]ttlCacheEntry[T])
		cache.shards[i].flights = make(map[string]*ttlFlightCall[T])
	}
	return cache
}

func (c *ttlPageCache[T]) shard(key string) *ttlCacheShard[T] {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return &c.shards[h.Sum32()&(ttlPageCacheShards-1)]
}

func (c *ttlPageCache[T]) getOrLoad(ctx context.Context, db *gorm.DB, rdb *redis.Client, key string, loader func() (T, error)) (T, error) {
	if db == nil && rdb == nil {
		return loader()
	}
	s := c.shard(key)
	now := time.Now()
	s.mu.RLock()
	if s.db == db && s.rdb == rdb {
		if entry, ok := s.entries[key]; ok && !now.After(entry.expiresAt) {
			s.mu.RUnlock()
			return c.clone(entry.value), nil
		}
	}
	s.mu.RUnlock()

	s.flightMu.Lock()
	if s.flightDB != db || s.flightRdb != rdb {
		s.flightDB = db
		s.flightRdb = rdb
		s.flights = make(map[string]*ttlFlightCall[T])
	}
	if existing, ok := s.flights[key]; ok {
		s.flightMu.Unlock()
		select {
		case <-existing.done:
			if existing.err != nil {
				var zero T
				return zero, existing.err
			}
			return c.clone(existing.value), nil
		case <-ctx.Done():
			var zero T
			return zero, ctx.Err()
		}
	}
	call := &ttlFlightCall[T]{done: make(chan struct{})}
	s.flights[key] = call
	s.flightMu.Unlock()

	defer func() {
		s.flightMu.Lock()
		delete(s.flights, key)
		s.flightMu.Unlock()
		close(call.done)
	}()

	call.value, call.err = loader()
	if call.err != nil {
		var zero T
		return zero, call.err
	}

	s.mu.Lock()
	if s.db != db || s.rdb != rdb {
		s.db = db
		s.rdb = rdb
		s.entries = make(map[string]ttlCacheEntry[T])
	}
	if len(s.entries) >= c.maxPerShard {
		now = time.Now()
		for k, v := range s.entries {
			if now.After(v.expiresAt) {
				delete(s.entries, k)
			}
		}
		if len(s.entries) >= c.maxPerShard {
			s.entries = make(map[string]ttlCacheEntry[T])
		}
	}
	s.entries[key] = ttlCacheEntry[T]{
		value:     c.clone(call.value),
		expiresAt: time.Now().Add(c.ttl),
	}
	s.mu.Unlock()
	return c.clone(call.value), nil
}

func (c *ttlPageCache[T]) invalidateKey(db *gorm.DB, rdb *redis.Client, key string) {
	s := c.shard(key)
	s.mu.Lock()
	if s.db == db && s.rdb == rdb {
		delete(s.entries, key)
	}
	s.mu.Unlock()
}
