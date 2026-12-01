package ws

import (
	"errors"
	"live-stream/internal/auth"
	"live-stream/internal/config"
	"live-stream/internal/repo"
	"net/http"
	"strconv"
	"sync"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"gorm.io/gorm"
)

func checkOrigin(r *http.Request) bool {
	if config.GlobalConfig == nil {
		return false
	}

	origin := r.Header.Get("Origin")
	if origin == "" {
		return false
	}

	for _, allowed := range config.GlobalConfig.Server.AllowedOrigins {
		if origin == allowed {
			return true
		}
	}

	return false
}

var wsWriteBufferPool = &sync.Pool{}

var upgrader = websocket.Upgrader{
	ReadBufferSize:  512,
	WriteBufferSize: 256,
	WriteBufferPool: wsWriteBufferPool,
	Subprotocols:    []string{batchProtocol, "vite-live-stream-v1"},

	CheckOrigin: checkOrigin,
}

func ServeWs(hub *Hub, c *gin.Context) {
	roomIDStr := c.Query("room_id")
	rid, err := strconv.ParseUint(roomIDStr, 10, 64)
	if err != nil {
		c.AbortWithStatusJSON(400, gin.H{
			"msg": "room_id 格式错误",
		})
		return
	}
	var uid uint64
	var uname string
	sid, err := c.Cookie("sid")
	if err == nil {
		parseUID, parseErr := auth.GetSessionByToken(c.Request.Context(), sid)
		if parseErr == nil && parseUID > 0 {
			uid = parseUID
			user, err := repo.SelectUserByUserID(c.Request.Context(), uid)
			if err == nil {
				uname = user.UserName
			}
		}

	}

	room, err := repo.SelectHandshakeRoom(c.Request.Context(), rid)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		c.AbortWithStatusJSON(http.StatusNotFound, gin.H{
			"message": "房间不存在",
		})
		return
	}
	if err != nil {
		c.Header("Retry-After", "1")
		c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{"message": "房间查询暂不可用，请稍后重试"})
		return
	}

	if room.Status != 1 {
		c.AbortWithStatusJSON(http.StatusForbidden, gin.H{
			"message": "房间尚未开播",
		})
		return
	}

	// 升级websocket
	options := upgrader
	options.EnableCompression = hub.delivery.Compression
	conn, err := options.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		c.AbortWithStatusJSON(400, gin.H{
			"msg": "websocket upgrade failed",
		})
		return
	}

	client := NewClient(hub, conn, rid, uid, uname, room.LikeCount)
	if options.EnableCompression {
		_ = conn.SetCompressionLevel(1)
		conn.EnableWriteCompression(false)
	}
	client.ClientIP = c.ClientIP()
	select {
	case client.hub.register <- client:
	case <-hub.ctx.Done():
		client.closeConnection()
		return
	}
	if hub.ctx.Err() != nil {
		client.closeConnection()
		return
	}
	if !client.reactorManaged && !hub.sharedWriters {
		go client.writePump()
	}

	// 对端离开前，升级后的连接始终由此处理函数持有。
	// 只有写入端需要单独的协程；readPump 是唯一的读取端，
	// 返回时负责清理连接并注销。
	client.readPump()
}
