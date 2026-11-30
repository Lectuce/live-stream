package repo

import (
	"context"
	"errors"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"gorm.io/gorm"
	"live-stream/internal/model"
)

var ErrRoomLookupBusy = errors.New("room lookup capacity exceeded")
var errRoomLookupInvalidated = errors.New("room lookup invalidated")

// Only handshake fields are cached. Never share a mutable database model.
type HandshakeRoom struct {
	RoomID    uint64
	Status    int
	LikeCount int64
}

type roomLookupEntry struct {
	done    chan struct{}
	value   HandshakeRoom
	err     error
	expires time.Time
}

type roomLookupCache struct {
	mu                              sync.Mutex
	entries                         map[uint64]*roomLookupEntry
	slots                           chan struct{}
	limit                           int
	ttl, timeout                    time.Duration
	now                             func() time.Time
	load                            func(context.Context, uint64) (*model.Room, error)
	hits, loads, failures, rejected atomic.Uint64
	sharedWaiters, notFound         atomic.Uint64
}

func newRoomLookupCache(load func(context.Context, uint64) (*model.Room, error)) *roomLookupCache {
	return &roomLookupCache{entries: make(map[uint64]*roomLookupEntry), slots: make(chan struct{}, 16), limit: 1024,
		ttl: time.Second, timeout: time.Second, now: time.Now, load: load}
}

var handshakeRooms = newRoomLookupCache(SelectRoomByRoomID)

func SelectHandshakeRoom(ctx context.Context, id uint64) (HandshakeRoom, error) {
	return handshakeRooms.get(ctx, id)
}

// Called only after a successful transaction, so a pre-commit read cannot
// repopulate the cache after invalidation. Other processes converge via TTL.
func InvalidateHandshakeRoom(id uint64) { handshakeRooms.invalidate(id) }

func (c *roomLookupCache) invalidate(id uint64) {
	c.mu.Lock()
	delete(c.entries, id)
	c.mu.Unlock()
}

func (c *roomLookupCache) get(ctx context.Context, id uint64) (HandshakeRoom, error) {
	for {
		if err := ctx.Err(); err != nil {
			return HandshakeRoom{}, err
		}
		c.mu.Lock()
		e := c.entries[id]
		if e != nil {
			select {
			case <-e.done:
				if c.now().Before(e.expires) {
					value := e.value
					c.hits.Add(1)
					c.mu.Unlock()
					return value, nil
				}
				delete(c.entries, id)
				e = nil
			default:
				c.sharedWaiters.Add(1)
			}
		}
		if e == nil {
			if len(c.entries) >= c.limit {
				for key, entry := range c.entries {
					select {
					case <-entry.done:
						if !c.now().Before(entry.expires) {
							delete(c.entries, key)
						}
					default:
					}
				}
			}
			if len(c.entries) >= c.limit {
				c.rejected.Add(1)
				c.mu.Unlock()
				return HandshakeRoom{}, ErrRoomLookupBusy
			}
			select {
			case c.slots <- struct{}{}:
			default:
				c.rejected.Add(1)
				c.mu.Unlock()
				return HandshakeRoom{}, ErrRoomLookupBusy
			}
			e = &roomLookupEntry{done: make(chan struct{})}
			c.entries[id] = e
			go c.fill(id, e)
		}
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return HandshakeRoom{}, ctx.Err()
		case <-e.done:
			if errors.Is(e.err, errRoomLookupInvalidated) {
				continue
			}
			return e.value, e.err
		}
	}
}

func (c *roomLookupCache) fill(id uint64, e *roomLookupEntry) {
	defer func() { <-c.slots }()
	// A disconnected first waiter must not cancel all other handshakes.
	ctx, cancel := context.WithTimeout(context.Background(), c.timeout)
	defer cancel()
	c.loads.Add(1)
	r, err := c.load(ctx, id)
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		// Log once per shared query rather than once per waiting handshake.
		log.Printf("websocket room query failed room_id=%d: %v", id, err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries[id] != e {
		e.err = errRoomLookupInvalidated
	} else if err != nil || r == nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			c.notFound.Add(1)
		} else {
			c.failures.Add(1)
		}
		e.err = err
		if e.err == nil {
			e.err = ErrRoomLookupBusy
		}
		delete(c.entries, id)
	} else {
		e.value = HandshakeRoom{RoomID: r.RoomID, Status: r.Status, LikeCount: r.LikeCount}
		e.expires = c.now().Add(c.ttl)
	}
	close(e.done)
}

func HandshakeRoomMetrics() map[string]uint64 {
	return map[string]uint64{"cache_hits": handshakeRooms.hits.Load(), "database_loads": handshakeRooms.loads.Load(),
		"database_failures": handshakeRooms.failures.Load(), "rejected": handshakeRooms.rejected.Load(),
		"shared_waiters": handshakeRooms.sharedWaiters.Load(), "not_found": handshakeRooms.notFound.Load()}
}
