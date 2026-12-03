package handler

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"live-stream/internal/config"
	"live-stream/internal/middleware"
	"live-stream/internal/model"
	"live-stream/internal/service"
)

const defaultMaxVideoBytes int64 = 100 << 20

var (
	videoUploadOnce sync.Once
	videoUploadSlot chan struct{}
	coverImageSlot  = make(chan struct{}, 2)
)

func configuredMaxVideoBytes() int64 {
	if raw := strings.TrimSpace(os.Getenv("VIDEO_MAX_UPLOAD_MB")); raw != "" {
		if mb, err := strconv.ParseInt(raw, 10, 64); err == nil && mb >= 1 && mb <= 2048 {
			return mb << 20
		}
	}
	return defaultMaxVideoBytes
}

func acquireVideoUploadSlot() (func(), bool) {
	videoUploadOnce.Do(func() {
		capacity := 1
		if raw := strings.TrimSpace(os.Getenv("VIDEO_UPLOAD_CONCURRENCY")); raw != "" {
			if n, err := strconv.Atoi(raw); err == nil && n >= 1 && n <= 64 {
				capacity = n
			}
		}
		videoUploadSlot = make(chan struct{}, capacity)
	})
	select {
	case videoUploadSlot <- struct{}{}:
		return func() { <-videoUploadSlot }, true
	default:
		return nil, false
	}
}

func trustedUploadOrigin(c *gin.Context) bool {
	origin := c.GetHeader("Origin")
	if origin == "" {
		return true
	} // command-line clients still require authentication
	u, err := url.Parse(origin)
	if err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Host == c.Request.Host {
		return true
	}
	if config.GlobalConfig != nil {
		for _, allowed := range config.GlobalConfig.Server.AllowedOrigins {
			if origin == allowed {
				return true
			}
		}
	}
	return false
}

func UploadVideo(c *gin.Context) {
	if !trustedUploadOrigin(c) {
		c.JSON(403, gin.H{"message": "上传来源不允许"})
		return
	}
	uid, ok := middleware.GetUserID(c)
	if !ok {
		c.JSON(401, gin.H{"message": "未登录"})
		return
	}
	id, ok := parseVideoID(c)
	if !ok {
		return
	}
	if _, err := service.VideoUploadDraft(c.Request.Context(), id, uid); err != nil {
		videoError(c, err)
		return
	}
	release, acquired := acquireVideoUploadSlot()
	if !acquired {
		c.Header("Retry-After", "5")
		c.JSON(429, gin.H{"message": "另一个视频正在上传，请稍后重试"})
		return
	}
	defer release()
	limitBytes := configuredMaxVideoBytes()
	controller := http.NewResponseController(c.Writer)
	_ = controller.SetReadDeadline(time.Now().Add(3 * time.Minute))
	defer func() { _ = controller.SetReadDeadline(time.Time{}) }()
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, limitBytes+(1<<20))
	reader, err := c.Request.MultipartReader()
	if err != nil {
		c.JSON(400, gin.H{"message": "请使用 multipart/form-data 上传"})
		return
	}
	dir, err := service.VideoStorageDir()
	if err != nil {
		videoError(c, err)
		return
	}
	if err = os.MkdirAll(dir, 0700); err != nil {
		videoError(c, err)
		return
	}
	temp, err := os.CreateTemp(dir, "upload-*.part")
	if err != nil {
		videoError(c, err)
		return
	}
	tempPath := temp.Name()
	defer func() { _ = temp.Close(); _ = os.Remove(tempPath) }()
	part, err := reader.NextPart()
	if err != nil || part.FormName() != "file" || strings.ToLower(filepath.Ext(part.FileName())) != ".mp4" {
		c.JSON(400, gin.H{"message": "只接受一个名为 file 的 MP4 文件字段"})
		return
	}
	n, err := io.Copy(temp, io.LimitReader(part, limitBytes+1))
	if n > limitBytes {
		c.JSON(413, gin.H{"message": fmt.Sprintf("视频不能超过 %d MiB", limitBytes>>20)})
		return
	}
	if err != nil || n == 0 {
		c.JSON(400, gin.H{"message": "文件为空或上传中断"})
		return
	}
	if _, err = reader.NextPart(); err != io.EOF {
		c.JSON(400, gin.H{"message": "仅允许一个文件字段，或上传数据不完整"})
		return
	}
	if err = temp.Close(); err != nil {
		videoError(c, err)
		return
	}
	// Reject non-MP4 content even when renamed to .mp4.
	f, err := os.Open(tempPath)
	if err != nil {
		videoError(c, err)
		return
	}
	header := make([]byte, 12)
	_, err = io.ReadFull(f, header)
	_ = f.Close()
	if err != nil || string(header[4:8]) != "ftyp" {
		c.JSON(415, gin.H{"message": "文件内容不是支持的 MP4"})
		return
	}
	duration, err := service.ProbeVideo(c.Request.Context(), tempPath)
	if errors.Is(err, service.ErrUnsupportedVideo) {
		c.JSON(415, gin.H{"message": "需要 H.264/yuv420p 视频、可选 AAC 音频的 MP4，最高1080p、最长1小时"})
		return
	}
	if err != nil {
		videoError(c, err)
		return
	}
	filename := uuid.NewString() + ".mp4"
	finalPath := filepath.Join(dir, filename)
	if err = os.Rename(tempPath, finalPath); err != nil {
		videoError(c, err)
		return
	}
	video, err := service.AttachVideoUpload(c.Request.Context(), id, uid, filename, duration)
	if err != nil {
		_ = os.Remove(finalPath)
		videoError(c, err)
		return
	}
	c.JSON(200, gin.H{"data": video, "message": "上传成功"})
}

func ServeVideoMedia(c *gin.Context) {
	id, ok := parseVideoID(c)
	if !ok {
		return
	}
	c.Header("Cache-Control", "private, no-store")
	video, err := service.GetPublicVideo(c.Request.Context(), id)
	if err != nil {
		videoError(c, err)
		return
	}
	serveStoredVideo(c, video)
}

func serveJPEGFile(c *gin.Context, path, cacheControl string) {
	f, err := os.Open(path)
	if err != nil {
		c.Status(404)
		return
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		c.Status(404)
		return
	}
	c.Header("Cache-Control", cacheControl)
	c.Header("Content-Type", "image/jpeg")
	c.Header("X-Content-Type-Options", "nosniff")
	http.ServeContent(c.Writer, c.Request, filepath.Base(path), info.ModTime(), f)
}

func ServeVideoCover(c *gin.Context) {
	id, ok := parseVideoID(c)
	if !ok {
		return
	}
	video, err := service.GetPublicVideo(c.Request.Context(), id)
	if err != nil {
		if uid, authed := middleware.GetUserID(c); authed {
			if owned, ownErr := service.GetOwnerVideo(c.Request.Context(), id, uid); ownErr == nil && owned != nil {
				v := owned.Video
				video = &v
				err = nil
			}
		}
		if err != nil {
			videoError(c, err)
			return
		}
	}
	coverPath, err := service.ResolveVideoCoverPath(c.Request.Context(), video)
	if err != nil {
		c.Status(404)
		return
	}
	serveJPEGFile(c, coverPath, "public, max-age=3600")
}

func UploadVideoCover(c *gin.Context) {
	if !trustedUploadOrigin(c) {
		c.JSON(403, gin.H{"message": "上传来源不允许"})
		return
	}
	uid, ok := middleware.GetUserID(c)
	if !ok {
		c.JSON(401, gin.H{"message": "未登录"})
		return
	}
	id, ok := parseVideoID(c)
	if !ok {
		return
	}
	encoded, ok := readAndNormalizeUploadedImage(c, coverImageSlot)
	if !ok {
		return
	}
	video, err := service.SaveVideoCustomCover(c.Request.Context(), id, uid, encoded)
	if err != nil {
		videoError(c, err)
		return
	}
	c.JSON(200, gin.H{"data": video, "message": "封面已更新"})
}

func DeleteVideoCover(c *gin.Context) {
	if !trustedUploadOrigin(c) {
		c.JSON(403, gin.H{"message": "操作来源不允许"})
		return
	}
	uid, ok := middleware.GetUserID(c)
	if !ok {
		c.JSON(401, gin.H{"message": "未登录"})
		return
	}
	id, ok := parseVideoID(c)
	if !ok {
		return
	}
	video, err := service.ResetVideoCoverToFrame(c.Request.Context(), id, uid)
	if err != nil {
		videoError(c, err)
		return
	}
	c.JSON(200, gin.H{"data": video, "message": "已切换为视频抽帧封面"})
}

func serveStoredVideo(c *gin.Context, video *model.Video) {
	c.Header("Cache-Control", "private, no-store")
	name := video.MediaFile
	if name == "" || filepath.Base(name) != name || filepath.Ext(name) != ".mp4" {
		c.Status(404)
		return
	}
	dir, err := service.VideoStorageDir()
	if err != nil {
		videoError(c, err)
		return
	}
	f, err := os.Open(filepath.Join(dir, name))
	if err != nil {
		c.Status(404)
		return
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		c.Status(404)
		return
	}
	c.Header("Content-Type", "video/mp4")
	c.Header("X-Content-Type-Options", "nosniff")
	http.ServeContent(c.Writer, c.Request, name, info.ModTime(), f)
}
