package handler

import (
	"errors"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"gorm.io/gorm"
	"live-stream/internal/middleware"
	"live-stream/internal/service"
)

var (
	avatarUploadSlot   = make(chan struct{}, 2)
	avatarCleanupDelay = 30 * time.Second
)

func avatarDir() string {
	if dir := os.Getenv("AVATAR_STORAGE_DIR"); dir != "" {
		return dir
	}
	return filepath.Join("storage", "avatars")
}

// scheduleLocalAvatarCleanup removes the replaced avatar file after a grace
// period so eventual-consistency readers holding the previous URL do not hit 404.
func scheduleLocalAvatarCleanup(dir, prevURL, nextURL string) {
	if prevURL == "" || prevURL == nextURL {
		return
	}
	oldID, ok := service.LocalAvatarID(prevURL)
	if !ok {
		return
	}
	target := filepath.Join(dir, oldID+".jpg")
	if avatarCleanupDelay <= 0 {
		_ = os.Remove(target)
		return
	}
	time.AfterFunc(avatarCleanupDelay, func() {
		_ = os.Remove(target)
	})
}

func parseExpectedVersionQuery(c *gin.Context) (uint64, bool) {
	raw := strings.TrimSpace(c.Query("expected_version"))
	if raw == "" {
		return 0, true
	}
	v, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return 0, false
	}
	return v, true
}

// UploadAvatar accepts a single JPEG/PNG image, re-encodes it as JPEG, stores it
// under the avatar directory, and updates the authenticated user's avatar_url.
func UploadAvatar(c *gin.Context) {
	c.Header("Cache-Control", "private, no-store")
	uid, ok := middleware.GetUserID(c)
	if !ok || uid == 0 {
		c.JSON(http.StatusUnauthorized, gin.H{"message": "未登录"})
		return
	}
	expectedVersion, ok := parseExpectedVersionQuery(c)
	if !ok {
		c.JSON(http.StatusBadRequest, gin.H{"message": "版本号参数无效"})
		return
	}
	encoded, ok := readAndNormalizeUploadedImage(c, avatarUploadSlot)
	if !ok {
		return
	}

	id := uuid.NewString()
	dir := avatarDir()
	if err := os.MkdirAll(dir, 0700); err != nil {
		log.Printf("create avatar dir failed: %v", err)
		c.JSON(http.StatusInternalServerError, gin.H{"message": "头像保存失败"})
		return
	}
	path := filepath.Join(dir, id+".jpg")
	if err := os.WriteFile(path, encoded, 0600); err != nil {
		log.Printf("write avatar failed: %v", err)
		c.JSON(http.StatusInternalServerError, gin.H{"message": "头像保存失败"})
		return
	}

	avatarURL := service.LocalAvatarURLPrefix + id
	prevURL, user, err := service.UpdateUserAvatar(c.Request.Context(), uid, expectedVersion, avatarURL)
	if err != nil {
		_ = os.Remove(path)
		switch {
		case errors.Is(err, service.ErrProfileConflict):
			c.JSON(http.StatusConflict, gin.H{"message": "个人资料已在其他页面更新，请刷新后重试"})
		case errors.Is(err, gorm.ErrRecordNotFound):
			c.JSON(http.StatusNotFound, gin.H{"message": "用户不存在"})
		default:
			log.Printf("update avatar in db failed: %v", err)
			c.JSON(http.StatusInternalServerError, gin.H{"message": "头像更新失败"})
		}
		return
	}

	scheduleLocalAvatarCleanup(dir, prevURL, avatarURL)
	c.JSON(http.StatusOK, gin.H{
		"data":       user,
		"avatar_url": user.AvatarURL,
		"message":    "头像已更新",
	})
}

type updateMeRequest struct {
	Bio            *string `json:"bio"`
	AvatarURL      *string `json:"avatar_url"`
	ProfileVersion uint64  `json:"profile_version"`
}

// UpdateMe updates the authenticated user's bio and/or resets avatar_url.
func UpdateMe(c *gin.Context) {
	c.Header("Cache-Control", "private, no-store")
	uid, ok := middleware.GetUserID(c)
	if !ok || uid == 0 {
		c.JSON(http.StatusUnauthorized, gin.H{"message": "未登录"})
		return
	}
	var req updateMeRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"message": "请求参数错误"})
		return
	}
	prevURL, user, err := service.UpdateUserProfile(c.Request.Context(), uid, req.ProfileVersion, req.Bio, req.AvatarURL)
	if err != nil {
		switch {
		case errors.Is(err, service.ErrInvalidProfileInput):
			c.JSON(http.StatusBadRequest, gin.H{"message": "个人资料格式有误（简介最多500字，头像地址须合法）"})
		case errors.Is(err, service.ErrProfileConflict):
			c.JSON(http.StatusConflict, gin.H{"message": "个人资料已在其他页面更新，请刷新后重试"})
		case errors.Is(err, gorm.ErrRecordNotFound):
			c.JSON(http.StatusNotFound, gin.H{"message": "用户不存在"})
		default:
			log.Printf("update profile failed: %v", err)
			c.JSON(http.StatusInternalServerError, gin.H{"message": "资料更新失败"})
		}
		return
	}

	if req.AvatarURL != nil {
		scheduleLocalAvatarCleanup(avatarDir(), prevURL, user.AvatarURL)
	}
	c.JSON(http.StatusOK, gin.H{
		"data":    user,
		"message": "资料已更新",
	})
}

// ServeAvatar serves an uploaded JPEG avatar by immutable UUID.
func ServeAvatar(c *gin.Context) {
	id := c.Param("avatar_id")
	parsed, err := uuid.Parse(id)
	if err != nil || parsed.String() != id {
		c.Status(http.StatusNotFound)
		return
	}
	filename := id + ".jpg"
	file, err := os.Open(filepath.Join(avatarDir(), filename))
	if err != nil {
		c.Status(http.StatusNotFound)
		return
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		c.Status(http.StatusInternalServerError)
		return
	}
	c.Header("Content-Type", "image/jpeg")
	c.Header("X-Content-Type-Options", "nosniff")
	c.Header("Cache-Control", "public, max-age=31536000, immutable")
	http.ServeContent(c.Writer, c.Request, filename, info.ModTime(), file)
}
