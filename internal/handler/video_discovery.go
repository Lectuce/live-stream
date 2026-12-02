package handler

import (
	"context"
	"errors"
	"hash/fnv"
	"log"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"live-stream/internal/dao"
	"live-stream/internal/model"
	"live-stream/internal/repo"
	"live-stream/internal/service"
)

func discoveryError(c *gin.Context, err error) {
	switch {
	case errors.Is(err, service.ErrInvalidFeedCursor):
		c.JSON(400, gin.H{"message": "排序、分区、搜索词或游标无效"})
	case errors.Is(err, dao.ErrVideoSnapshotExpired):
		c.JSON(410, gin.H{"message": "列表已过期，请刷新重新加载"})
	case errors.Is(err, dao.ErrVideoDiscoveryUnavailable):
		c.JSON(503, gin.H{"message": "推荐服务暂不可用，请稍后重试或切换最新"})
	default:
		log.Printf("video discovery: %v", err)
		c.JSON(503, gin.H{"message": "内容暂时无法加载，请稍后重试"})
	}
}

type discoveryIPWindow struct {
	window int64
	count  int
}

type discoveryIPShard struct {
	mu      sync.Mutex
	entries map[string]discoveryIPWindow
}

var discoveryIPLimiter = func() [64]discoveryIPShard {
	var shards [64]discoveryIPShard
	for i := range shards {
		shards[i].entries = make(map[string]discoveryIPWindow, 64)
	}
	return shards
}()

func allowLocalDiscoveryIP(ip string, now time.Time) bool {
	h := fnv.New32a()
	_, _ = h.Write([]byte(ip))
	shard := &discoveryIPLimiter[h.Sum32()&63]
	win := now.Unix() / 60

	shard.mu.Lock()
	defer shard.mu.Unlock()
	if len(shard.entries) > 1024 {
		for k, v := range shard.entries {
			if v.window != win {
				delete(shard.entries, k)
			}
		}
		if len(shard.entries) > 2048 {
			shard.entries = make(map[string]discoveryIPWindow, 64)
		}
	}
	cur := shard.entries[ip]
	if cur.window != win {
		cur = discoveryIPWindow{window: win, count: 1}
		shard.entries[ip] = cur
		return true
	}
	cur.count++
	shard.entries[ip] = cur
	return cur.count <= 120
}

// Read requests are IP-limited with an in-process sharded 60s fixed window so
// hot feed reads do not pay a per-request Redis Lua RTT. Optional distributed
// Redis mode remains available when VIDEO_DISCOVERY_REDIS_RATE_LIMIT=1.
func discoveryReadAllowed(c *gin.Context) bool {
	c.Header("Cache-Control", "private, no-store")
	if os.Getenv("VIDEO_DISCOVERY_REDIS_RATE_LIMIT") == "1" && dao.SC != nil && dao.SC.Redis != nil {
		ctx, cancel := context.WithTimeout(c.Request.Context(), 150*time.Millisecond)
		defer cancel()
		h := fnv.New64a()
		_, _ = h.Write([]byte(c.ClientIP()))
		key := "discovery:read:" + strconv.FormatUint(h.Sum64(), 16)
		n, e := dao.SC.Redis.Eval(ctx, `local n=redis.call('INCR',KEYS[1]);if n==1 then redis.call('EXPIRE',KEYS[1],60) end;return n`, []string{key}).Int()
		if e == nil && n > 120 {
			c.Header("Retry-After", "60")
			c.JSON(429, gin.H{"message": "浏览请求过于频繁，请稍后重试"})
			return false
		}
		return true
	}
	if !allowLocalDiscoveryIP(c.ClientIP(), time.Now()) {
		c.Header("Retry-After", "60")
		c.JSON(429, gin.H{"message": "浏览请求过于频繁，请稍后重试"})
		return false
	}
	return true
}
func VideoDiscovery(c *gin.Context) {
	if !discoveryReadAllowed(c) {
		return
	}
	limit, e := strconv.Atoi(c.DefaultQuery("limit", "20"))
	if e != nil {
		discoveryError(c, service.ErrInvalidFeedCursor)
		return
	}
	rawJSON, p, e := service.GetVideoDiscoveryResponse(c.Request.Context(), c.DefaultQuery("sort", "recommended"), c.Query("category"), c.Query("cursor"), limit)
	if e != nil {
		discoveryError(c, e)
		return
	}
	if len(rawJSON) > 0 {
		c.Data(200, "application/json; charset=utf-8", rawJSON)
		return
	}
	c.JSON(200, gin.H{"data": p})
}
func VideoCategories(c *gin.Context) { c.JSON(200, gin.H{"data": model.VideoCategories}) }
func SearchDiscovery(c *gin.Context) {
	if !discoveryReadAllowed(c) {
		return
	}
	limit, e := strconv.Atoi(c.DefaultQuery("limit", "20"))
	if e != nil {
		discoveryError(c, service.ErrInvalidFeedCursor)
		return
	}
	p, e := service.SearchDiscovery(c.Request.Context(), c.DefaultQuery("type", "video"), strings.TrimSpace(c.Query("q")), c.Query("cursor"), limit)
	if e != nil {
		discoveryError(c, e)
		return
	}
	c.JSON(200, gin.H{"data": p})
}
func VideoBehavior(c *gin.Context) {
	actor, ok := commentActor(c)
	if !ok {
		return
	}
	id, ok := positiveID(c, "video_id")
	if !ok {
		return
	}
	var req struct {
		Kind          string `json:"kind"`
		DeliveryToken string `json:"delivery_token"`
	}
	if !commentBody(c, &req) {
		return
	}
	if req.Kind != "impression" && req.Kind != "click" {
		watchError(c, repo.ErrWatchInput)
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 2*time.Second)
	defer cancel()
	if !dao.ValidVideoDelivery(ctx, req.DeliveryToken, id) {
		c.JSON(400, gin.H{"message": "内容来源已过期，请刷新列表"})
		return
	}
	if e := repo.RecordVideoBehavior(ctx, actor, id, req.Kind); e != nil {
		watchError(c, e)
		return
	}
	c.JSON(200, gin.H{"message": "已记录"})
}
func VideoPlaySession(c *gin.Context) {
	actor, ok := commentActor(c)
	if !ok {
		return
	}
	video, ok := positiveID(c, "video_id")
	if !ok {
		return
	}
	if c.Request.Method == "POST" {
		s, e := repo.StartVideoPlay(c.Request.Context(), actor, video)
		if e != nil {
			watchError(c, e)
			return
		}
		c.JSON(200, gin.H{"data": gin.H{"session_id": s.ID, "expires_at": s.ExpiresAt}})
		return
	}
	var req struct {
		SessionID  string  `json:"session_id"`
		Seq        uint64  `json:"seq"`
		PositionMS *uint64 `json:"position_ms"`
	}
	if !commentBody(c, &req) {
		return
	}
	id, e := uuid.Parse(req.SessionID)
	if e != nil || id == uuid.Nil || req.PositionMS == nil {
		watchError(c, repo.ErrWatchInput)
		return
	}
	qualified, e := repo.PulseVideoPlay(c.Request.Context(), actor, video, id.String(), req.Seq, *req.PositionMS)
	if e != nil {
		watchError(c, e)
		return
	}
	c.JSON(200, gin.H{"data": gin.H{"qualified": qualified}})
}
