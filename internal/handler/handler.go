package handler

import (
	"errors"
	"live-stream/internal/auth"
	"live-stream/internal/config"
	"live-stream/internal/middleware"
	"live-stream/internal/model"
	"live-stream/internal/service"
	"log"
	"net/http"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"
)

func RegisterHandler(c *gin.Context) {
	var req model.RegisterRequest
	err := c.ShouldBind(&req)
	if err != nil {
		log.Printf("capture register params error: %v", err)
		c.JSON(http.StatusBadRequest, gin.H{
			"message": "请求参数错误",
		})
		return
	}
	user, err := service.UserReigister(c.Request.Context(), &req)
	if err != nil {
		if errors.Is(err, service.ErrInvalidEamil) {
			c.JSON(http.StatusConflict, gin.H{
				"message": "邮箱已被注册",
			})
			log.Printf("register failed: %v", err)
			return
		}
		log.Printf("register failed: %v", err)
		c.JSON(http.StatusInternalServerError, gin.H{
			"message": "注册失败",
		})
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"data":    user,
		"message": "注册成功",
	})
}

func LoginHandler(c *gin.Context) {
	var req model.LoginRequest
	err := c.ShouldBind(&req)
	if err != nil {
		log.Printf("capture login params error: %v", err)
		c.JSON(http.StatusBadRequest, gin.H{
			"message": "请求参数错误",
		})
		return
	}
	user, tokenStr, err := service.UserLogin(c.Request.Context(), &req)
	if err != nil {
		if errors.Is(err, service.ErrInvalidCredentials) {
			c.JSON(http.StatusUnauthorized, gin.H{
				"message": "邮箱或密码错误",
			})
			return
		}
		log.Printf("login failed: %v", err)
		c.JSON(http.StatusInternalServerError, gin.H{
			"message": "服务器内部错误",
		})
		return
	}
	c.SetSameSite(sessionSameSite())
	c.SetCookie(
		"sid",
		tokenStr,
		7*24*3600,
		"/",
		"",
		config.GlobalConfig.Server.CookieSecure,
		true,
	)

	c.JSON(http.StatusOK, gin.H{
		"data":    user,
		"message": "登录成功",
	})
}

func LogOut(c *gin.Context) {
	sid, err := c.Cookie("sid")
	if err != nil {
		c.JSON(http.StatusUnauthorized, gin.H{
			"message": "未登录",
		})
		return
	}

	if err := auth.DelSession(c.Request.Context(), sid); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{
			"message": "登出失败",
		})
		return
	}

	c.SetSameSite(sessionSameSite())
	c.SetCookie("sid", "", -1, "/", "", config.GlobalConfig.Server.CookieSecure, true)
	c.JSON(http.StatusOK, gin.H{
		"message": "登出成功",
	})
}

func sessionSameSite() http.SameSite {
	if config.GlobalConfig == nil {
		return http.SameSiteLaxMode
	}
	switch config.GlobalConfig.Server.CookieSameSite {
	case "none":
		return http.SameSiteNoneMode
	case "strict":
		return http.SameSiteStrictMode
	default:
		return http.SameSiteLaxMode
	}
}

func GetMyRoom(c *gin.Context) {
	uid, ok := middleware.GetUserID(c)
	if !ok {
		c.JSON(http.StatusUnauthorized, gin.H{"message": "未登录"})
		return
	}
	room, err := service.GetRoomByOwnerID(c.Request.Context(), uid)
	if err != nil {
		log.Printf("get my room failed: %v", err)
		c.JSON(http.StatusInternalServerError, gin.H{"message": "查询房间失败"})
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"data":    room,
		"message": "查询房间成功",
	})
}

func GetMe(c *gin.Context) {
	uid, ok := middleware.GetUserID(c)
	if !ok {
		c.JSON(http.StatusUnauthorized, gin.H{
			"message": "未登录",
		})
		return
	}
	user, err := service.GetUserByID(c.Request.Context(), uid)
	if err != nil {
		log.Printf("getme failed: %v", err)
		c.JSON(http.StatusInternalServerError, gin.H{
			"message": "查询用户失败",
		})
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"data":    user,
		"message": "查询用户成功",
	})

}

func CreateRoom(c *gin.Context) {
	uid, ok := middleware.GetUserID(c)
	if !ok {
		c.JSON(http.StatusUnauthorized, gin.H{"message": "未登录"})
		return
	}
	var req model.CreateRoomRequest
	err := c.ShouldBind(&req)
	if err != nil {
		log.Printf("capture create room params failed: %v", err)
		c.JSON(http.StatusBadRequest, gin.H{
			"message": "请求参数错误",
		})
		return
	}
	room, err := service.CreateRoom(c.Request.Context(), uid, &req)
	if err != nil {
		if err == service.ErrInvalidOwnerID {
			c.JSON(http.StatusConflict, gin.H{
				"message": "用户已经拥有房间",
			})
			return
		}
		log.Printf("create room failed: %v", err)
		c.JSON(http.StatusInternalServerError, gin.H{
			"message": "房间创建失败",
		})
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"data":    room,
		"message": "房间创建成功",
	})

}

func ListRoom(c *gin.Context) {
	rooms, err := service.ListRooms(c)
	if err != nil {
		log.Printf("list rooms failed: %v", err)
		c.JSON(http.StatusInternalServerError, gin.H{
			"message": "房间列表返回失败",
		})
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"data":    rooms,
		"message": "房间列表返回成功",
	})
}

func GetRoomDetail(c *gin.Context) {
	// 从url路径取字符串
	roomIDStr := c.Param("room_id")
	// 转uint64（和repo里roomID类型保持一致）
	roomID, err := strconv.ParseUint(roomIDStr, 10, 64)
	detail, err := service.RoomDetail(c, roomID)
	if err != nil {
		log.Printf("detail room failed: %v", err)
		c.JSON(http.StatusInternalServerError, gin.H{
			"message": "房间信息返回失败",
		})
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"data":    detail,
		"message": "房间信息返回成功",
	})
}

func UpdateRoom(c *gin.Context) {
	roomID, err := strconv.ParseUint(c.Param("room_id"), 10, 64)
	if err != nil {
		c.JSON(http.StatusUnauthorized, gin.H{
			"message": "未能获取房间",
		})
		return
	}
	uid, ok := middleware.GetUserID(c)
	if !ok {
		c.JSON(http.StatusUnauthorized, gin.H{
			"message": "未登录",
		})
		return
	}
	var updateRoomRequest model.UpdateRoomRequest
	if err = c.ShouldBind(&updateRoomRequest); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{
			"message": "请求参数错误",
		})
		return
	}
	room, err := service.UpdateRoom(c, &updateRoomRequest, uid, roomID)
	if err != nil {
		if errors.Is(err, service.ErrInvalidRoomID) {
			log.Printf("update room failed: %v", err)
			c.JSON(http.StatusInternalServerError, gin.H{
				"message": "房间不存在",
			})
			return
		} else if errors.Is(err, service.ErrNotRoomOwner) {
			log.Printf("update room failed: %v", err)
			c.JSON(http.StatusInternalServerError, gin.H{
				"message": "仅房主可修改房间标题",
			})
			return
		}
		log.Printf("update room failed: %v", err)
		c.JSON(http.StatusInternalServerError, gin.H{
			"message": "房间标题修改失败",
		})
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"data":    room,
		"message": "房间标题修改成功",
	})

}

func StartRoom(c *gin.Context) { PrepareLive(c) }

func StopRoom(c *gin.Context) { StopMediaLive(c) }

func GetDanmaHistory(c *gin.Context) {
	roomIDStr := c.Param("room_id")
	roomID, err := strconv.ParseUint(roomIDStr, 10, 64)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{
			"message": "room id格式错误",
		})
		return
	}
	beforeID, err := strconv.ParseUint(c.DefaultQuery("before_id", "0"), 10, 64)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{
			"message": "cursor格式错误",
		})
		return
	}
	limitStr := c.DefaultQuery("limit", "50")
	limit, err := strconv.Atoi(limitStr)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{
			"message": "limit格式错误",
		})
		return
	}

	data, err := service.GetDanmaHistory(c, roomID, beforeID, limit)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{
			"message": "读取历史弹幕失败",
		})
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"data":    data,
		"message": "读取历史弹幕成功",
	})

}

func ReplayDanmaHistory(c *gin.Context) {
	replayDanmaHistory(c, nil)
}

// ReplayDanmaHistoryWithGate enforces gate limits on cache-miss backend work
// while serving cached replay responses with zero lock or JSON re-encoding cost.
func ReplayDanmaHistoryWithGate(gate *middleware.ReplayGate) gin.HandlerFunc {
	return func(c *gin.Context) {
		replayDanmaHistory(c, gate)
	}
}

func replayDanmaHistory(c *gin.Context, gate *middleware.ReplayGate) {
	roomID, err := strconv.ParseUint(c.Param("room_id"), 10, 64)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"message": "room id格式错误"})
		return
	}
	afterSeq, err := strconv.ParseUint(c.DefaultQuery("after_seq", "0"), 10, 64)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"message": "after_seq格式错误"})
		return
	}
	limit, err := strconv.Atoi(c.DefaultQuery("limit", "100"))
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"message": "limit格式错误"})
		return
	}

	started := time.Now()
	gateUsed := false
	var acquire func(uint64) (func(int), time.Duration, bool)
	if gate != nil {
		acquire = func(id uint64) (func(int), time.Duration, bool) {
			gateUsed = true
			release, ok := gate.TryAcquire(id)
			if !ok {
				return nil, 0, false
			}
			return release, gate.Timeout(), true
		}
	}
	rawJSON, data, err := service.GetOrLoadReplayResponse(c.Request.Context(), roomID, afterSeq, limit, acquire)
	if errors.Is(err, service.ErrReplayRateLimited) {
		c.Header("Retry-After", "1")
		c.AbortWithStatusJSON(429, gin.H{"message": "消息同步繁忙，请稍后重试", "code": "replay_busy"})
		return
	}
	if errors.Is(err, service.ErrReplayBusy) {
		c.Header("Retry-After", "1")
		c.JSON(429, gin.H{"message": "消息同步繁忙，请稍后重试"})
		return
	}
	if err != nil {
		log.Printf("replay danma history failed: %v", err)
		c.JSON(http.StatusInternalServerError, gin.H{"message": "恢复历史弹幕失败"})
		return
	}
	if len(rawJSON) > 0 {
		if gate != nil && !gateUsed {
			middleware.RecordReplayFastHit(len(rawJSON), time.Since(started))
		}
		c.Data(http.StatusOK, "application/json; charset=utf-8", rawJSON)
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"data":    data,
		"message": "恢复历史弹幕成功",
	})
}
