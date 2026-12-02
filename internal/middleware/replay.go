package middleware

import (
	"context"
	"encoding/json"
	"github.com/gin-gonic/gin"
	"live-stream/internal/config"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

var replayAccepted, replayRejected, replayBytes, replayMicros atomic.Uint64
var replayInflight atomic.Int64

func ReplayMetricsHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"accepted": replayAccepted.Load(), "rejected": replayRejected.Load(), "inflight": replayInflight.Load(), "response_bytes": replayBytes.Load(), "total_microseconds": replayMicros.Load()})
	})
}

// ReplayGate bounds both concurrent cache-miss backend work and request rate.
type ReplayGate struct {
	cfg      configReplay
	mu       sync.Mutex
	rooms    map[uint64]int
	inflight int
	tokens   float64
	previous time.Time
}

type configReplay = struct {
	MaxInflight         int
	MaxInflightPerRoom  int
	RequestsPerSecond   int
	Burst               int
	TimeoutMilliseconds int
}

// NewReplayGate constructs a stateful replay concurrency and rate gate.
func NewReplayGate() *ReplayGate {
	cfg := config.ReplaySettings()
	return &ReplayGate{
		cfg: configReplay{
			MaxInflight:         cfg.MaxInflight,
			MaxInflightPerRoom:  cfg.MaxInflightPerRoom,
			RequestsPerSecond:   cfg.RequestsPerSecond,
			Burst:               cfg.Burst,
			TimeoutMilliseconds: cfg.TimeoutMilliseconds,
		},
		rooms:    make(map[uint64]int),
		tokens:   float64(cfg.Burst),
		previous: time.Now(),
	}
}

// Timeout returns the configured backend replay execution budget.
func (g *ReplayGate) Timeout() time.Duration {
	if g == nil || g.cfg.TimeoutMilliseconds <= 0 {
		return time.Second
	}
	return time.Duration(g.cfg.TimeoutMilliseconds) * time.Millisecond
}

// TryAcquire reserves one replay concurrency/rate slot for a room on cache miss.
func (g *ReplayGate) TryAcquire(room uint64) (func(responseBytes int), bool) {
	if g == nil {
		return func(int) {}, true
	}
	g.mu.Lock()
	now := time.Now()
	g.tokens += now.Sub(g.previous).Seconds() * float64(g.cfg.RequestsPerSecond)
	g.previous = now
	if g.tokens > float64(g.cfg.Burst) {
		g.tokens = float64(g.cfg.Burst)
	}
	allowed := g.inflight < g.cfg.MaxInflight &&
		g.rooms[room] < g.cfg.MaxInflightPerRoom &&
		(len(g.rooms) < 1024 || g.rooms[room] > 0) &&
		g.tokens >= 1
	if allowed {
		g.tokens--
		g.inflight++
		g.rooms[room]++
	}
	g.mu.Unlock()
	if !allowed {
		replayRejected.Add(1)
		return nil, false
	}
	replayAccepted.Add(1)
	replayInflight.Add(1)
	started := time.Now()
	var once sync.Once
	return func(responseBytes int) {
		once.Do(func() {
			replayInflight.Add(-1)
			replayMicros.Add(uint64(time.Since(started).Microseconds()))
			if responseBytes > 0 {
				replayBytes.Add(uint64(responseBytes))
			}
			g.mu.Lock()
			g.inflight--
			g.rooms[room]--
			if g.rooms[room] == 0 {
				delete(g.rooms, room)
			}
			g.mu.Unlock()
		})
	}, true
}

// RecordReplayFastHit records metrics for zero-copy in-process replay cache hits.
func RecordReplayFastHit(responseBytes int, elapsed time.Duration) {
	replayAccepted.Add(1)
	replayMicros.Add(uint64(elapsed.Microseconds()))
	if responseBytes > 0 {
		replayBytes.Add(uint64(responseBytes))
	}
}

// Middleware returns a Gin middleware enforcing this gate.
func (g *ReplayGate) Middleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		room, err := strconv.ParseUint(c.Param("room_id"), 10, 64)
		if err != nil {
			c.AbortWithStatusJSON(400, gin.H{"message": "room id格式错误"})
			return
		}
		release, allowed := g.TryAcquire(room)
		if !allowed {
			c.Header("Retry-After", "1")
			c.AbortWithStatusJSON(429, gin.H{"message": "消息同步繁忙，请稍后重试", "code": "replay_busy"})
			return
		}
		defer func() {
			release(c.Writer.Size())
		}()
		ctx, cancel := context.WithTimeout(c.Request.Context(), g.Timeout())
		defer cancel()
		c.Request = c.Request.WithContext(ctx)
		c.Next()
	}
}

// ReplayLimit bounds both concurrent work and the rate of fast requests.
// Construct once per router, not once per request. No Redis work on rejection.
func ReplayLimit() gin.HandlerFunc {
	return NewReplayGate().Middleware()
}
