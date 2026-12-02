package service

import (
	"context"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"
)

type ttlCacheEntry[T any] struct {
	value     T
	expiresAt time.Time
}

type ttlFlightCall[T any] struct {
	done  chan struct{}
	value T
	err   error
}

// ttlPageCache provides a process-local short-TTL response cache with inflight
// request coalescing, scoped to the active (db, redis) handles so unit tests
// swapping mock handles never observe stale cross-test entries.
type ttlPageCache[T any] struct {
	ttl     time.Duration
	maxSize int
	clone   func(T) T

	mu        sync.RWMutex
	db        *gorm.DB
	rdb       *redis.Client
	entries   map[string]ttlCacheEntry[T]
	flightMu  sync.Mutex
	flightDB  *gorm.DB
	flightRdb *redis.Client
	flights   map[string]*ttlFlightCall[T]
}

func newTTLPageCache[T any](ttl time.Duration, maxSize int, clone func(T) T) *ttlPageCache[T] {
	return &ttlPageCache[T]{
		ttl:     ttl,
		maxSize: maxSize,
		clone:   clone,
		entries: make(map[string]ttlCacheEntry[T]),
		flights: make(map[string]*ttlFlightCall[T]),
	}
}

func (c *ttlPageCache[T]) getOrLoad(ctx context.Context, db *gorm.DB, rdb *redis.Client, key string, loader func() (T, error)) (T, error) {
	if db == nil && rdb == nil {
		return loader()
	}
	now := time.Now()
	c.mu.RLock()
	if c.db == db && c.rdb == rdb {
		if entry, ok := c.entries[key]; ok && !now.After(entry.expiresAt) {
			c.mu.RUnlock()
			return c.clone(entry.value), nil
		}
	}
	c.mu.RUnlock()

	c.flightMu.Lock()
	if c.flightDB != db || c.flightRdb != rdb {
		c.flightDB = db
		c.flightRdb = rdb
		c.flights = make(map[string]*ttlFlightCall[T])
	}
	if existing, ok := c.flights[key]; ok {
		c.flightMu.Unlock()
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
	c.flights[key] = call
	c.flightMu.Unlock()

	defer func() {
		c.flightMu.Lock()
		delete(c.flights, key)
		c.flightMu.Unlock()
		close(call.done)
	}()

	call.value, call.err = loader()
	if call.err != nil {
		var zero T
		return zero, call.err
	}

	c.mu.Lock()
	if c.db != db || c.rdb != rdb {
		c.db = db
		c.rdb = rdb
		c.entries = make(map[string]ttlCacheEntry[T])
	}
	if len(c.entries) >= c.maxSize {
		now = time.Now()
		for k, v := range c.entries {
			if now.After(v.expiresAt) {
				delete(c.entries, k)
			}
		}
		if len(c.entries) >= c.maxSize {
			c.entries = make(map[string]ttlCacheEntry[T])
		}
	}
	c.entries[key] = ttlCacheEntry[T]{
		value:     c.clone(call.value),
		expiresAt: time.Now().Add(c.ttl),
	}
	c.mu.Unlock()
	return c.clone(call.value), nil
}

func (c *ttlPageCache[T]) invalidateKey(db *gorm.DB, rdb *redis.Client, key string) {
	c.mu.Lock()
	if c.db == db && c.rdb == rdb {
		delete(c.entries, key)
	}
	c.mu.Unlock()
}
