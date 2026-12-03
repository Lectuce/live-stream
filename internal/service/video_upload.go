package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"gorm.io/gorm"
	"live-stream/internal/config"
	"live-stream/internal/model"
	"live-stream/internal/repo"
)

var ErrUnsupportedVideo = errors.New("unsupported video: use MP4 with H.264/yuv420p and optional AAC audio, up to 1080p and 1 hour")

func VideoStorageDir() (string, error) {
	dir := os.Getenv("VIDEO_STORAGE_DIR")
	if dir == "" {
		dir = "storage/videos"
	}
	return filepath.Abs(dir)
}

func VideoUploadDraft(ctx context.Context, id, ownerID uint64) (*model.Video, error) {
	v, err := repo.SelectVideo(ctx, id)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, ErrVideoNotFound
	}
	if err != nil {
		return nil, err
	}
	if v.OwnerID != ownerID {
		return nil, ErrVideoForbidden
	}
	if v.PublishStatus != "draft" || v.MediaFile != "" {
		return nil, ErrVideoNotReady
	}
	return v, nil
}

type probeResult struct {
	Format struct {
		Name     string `json:"format_name"`
		Duration string `json:"duration"`
	} `json:"format"`
	Streams []struct {
		Type        string `json:"codec_type"`
		Codec       string `json:"codec_name"`
		PixelFormat string `json:"pix_fmt"`
		Width       int    `json:"width"`
		Height      int    `json:"height"`
	} `json:"streams"`
}

func validateProbe(payload []byte) (uint64, error) {
	var result probeResult
	if json.Unmarshal(payload, &result) != nil {
		return 0, ErrUnsupportedVideo
	}
	seconds, err := strconv.ParseFloat(result.Format.Duration, 64)
	if err != nil || math.IsNaN(seconds) || math.IsInf(seconds, 0) || seconds <= 0 || seconds > 3600 {
		return 0, ErrUnsupportedVideo
	}
	if !strings.Contains(","+result.Format.Name+",", ",mp4,") {
		return 0, ErrUnsupportedVideo
	}
	videos, audios := 0, 0
	for _, stream := range result.Streams {
		switch stream.Type {
		case "video":
			videos++
			if stream.Codec != "h264" || stream.PixelFormat != "yuv420p" || stream.Width < 1 || stream.Height < 1 || stream.Width > 1920 || stream.Height > 1920 || int64(stream.Width)*int64(stream.Height) > 1920*1080 {
				return 0, ErrUnsupportedVideo
			}
		case "audio":
			audios++
			if stream.Codec != "aac" {
				return 0, ErrUnsupportedVideo
			}
		default:
			return 0, ErrUnsupportedVideo
		}
	}
	if videos != 1 || audios > 1 {
		return 0, ErrUnsupportedVideo
	}
	return uint64(math.Ceil(seconds * 1000)), nil
}

// Cap subprocess output even for malicious or malformed media.
type cappedProbeOutput struct{ bytes.Buffer }

func (b *cappedProbeOutput) Write(p []byte) (int, error) {
	if b.Len()+len(p) > 64*1024 {
		return 0, fmt.Errorf("ffprobe output exceeds limit")
	}
	return b.Buffer.Write(p)
}

func ProbeVideo(ctx context.Context, path string) (uint64, error) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "ffprobe", "-v", "error", "-protocol_whitelist", "file,pipe", "-show_entries", "format=format_name,duration:stream=codec_type,codec_name,pix_fmt,width,height", "-of", "json", path)
	var output cappedProbeOutput
	cmd.Stdout = &output
	if err := cmd.Run(); err != nil {
		if errors.Is(err, exec.ErrNotFound) {
			return 0, fmt.Errorf("ffprobe is not installed: %w", err)
		}
		if ctx.Err() != nil {
			return 0, fmt.Errorf("media probe timeout: %w", ctx.Err())
		}
		return 0, ErrUnsupportedVideo
	}
	return validateProbe(output.Bytes())
}

func AttachVideoUpload(ctx context.Context, id, ownerID uint64, filename string, duration uint64) (*model.Video, error) {
	audit := "pending"
	if os.Getenv("VIDEO_UPLOAD_AUTO_APPROVE") == "1" {
		audit = "approved"
	}
	playURL := fmt.Sprintf("/api/v1/videos/%d/media", id)
	coverURL := fmt.Sprintf("/api/v1/videos/%d/cover", id)
	var (
		rows int64
		err  error
	)
	if audit == "pending" && config.AIReviewSettings().Enabled {
		rows, err = repo.AttachVideoMediaAndEnqueueAIReview(ctx, id, ownerID, filename, playURL, duration, audit)
	} else {
		rows, err = repo.AttachVideoMedia(ctx, id, ownerID, filename, playURL, duration, audit)
	}
	if err != nil {
		return nil, err
	}
	if rows == 0 {
		return nil, ErrVideoNotReady
	}
	_, _ = EnsureVideoCover(ctx, filename, duration)
	// No fallible follow-up read after commit: callers may delete the file on error.
	return &model.Video{VideoID: id, OwnerID: ownerID, DurationMS: duration, PlayURL: playURL, CoverURL: coverURL, ProcessStatus: "ready", PublishStatus: "draft", AuditStatus: audit}, nil
}

func writeCoverFileAtomically(dir, dstPath, pattern string, data []byte) error {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	tmpFile, err := os.CreateTemp(dir, pattern)
	if err != nil {
		return err
	}
	tmpPath := tmpFile.Name()
	if _, err := tmpFile.Write(data); err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmpFile.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, dstPath); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return nil
}

func VideoCustomCoverPath(videoID uint64) (string, error) {
	dir, err := VideoStorageDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, fmt.Sprintf("custom-%d.jpg", videoID)), nil
}

// SaveVideoCustomCover stores a user-uploaded JPEG cover for an owned video.
func SaveVideoCustomCover(ctx context.Context, videoID, ownerID uint64, jpegBytes []byte) (*model.OwnerVideo, error) {
	v, err := repo.SelectVideo(ctx, videoID)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, ErrVideoNotFound
	}
	if err != nil {
		return nil, err
	}
	if v.OwnerID != ownerID {
		return nil, ErrVideoForbidden
	}
	dir, err := VideoStorageDir()
	if err != nil {
		return nil, err
	}
	customPath, err := VideoCustomCoverPath(videoID)
	if err != nil {
		return nil, err
	}
	if err := writeCoverFileAtomically(dir, customPath, "video-custom-*.jpg", jpegBytes); err != nil {
		return nil, err
	}
	coverURL := fmt.Sprintf("/api/v1/videos/%d/cover?v=%d", videoID, time.Now().Unix())
	updated, err := repo.UpdateVideoCoverURL(ctx, videoID, ownerID, coverURL)
	if err != nil {
		return nil, err
	}
	InvalidatePublicVideoCache(videoID)
	res := model.ToOwnerVideo(*updated)
	return &res, nil
}

// ResetVideoCoverToFrame removes a video's custom cover and reverts to auto frame extraction.
func ResetVideoCoverToFrame(ctx context.Context, videoID, ownerID uint64) (*model.OwnerVideo, error) {
	v, err := repo.SelectVideo(ctx, videoID)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, ErrVideoNotFound
	}
	if err != nil {
		return nil, err
	}
	if v.OwnerID != ownerID {
		return nil, ErrVideoForbidden
	}
	if customPath, pathErr := VideoCustomCoverPath(videoID); pathErr == nil {
		_ = os.Remove(customPath)
	}
	coverURL := ""
	if v.MediaFile != "" {
		_, _ = EnsureVideoCover(ctx, v.MediaFile, v.DurationMS)
		coverURL = fmt.Sprintf("/api/v1/videos/%d/cover?v=%d", videoID, time.Now().Unix())
	}
	updated, err := repo.UpdateVideoCoverURL(ctx, videoID, ownerID, coverURL)
	if err != nil {
		return nil, err
	}
	InvalidatePublicVideoCache(videoID)
	res := model.ToOwnerVideo(*updated)
	return &res, nil
}

// ResolveVideoCoverPath returns custom cover if uploaded, otherwise falls back to ffmpeg frame extraction.
func ResolveVideoCoverPath(ctx context.Context, video *model.Video) (string, error) {
	if video == nil {
		return "", ErrVideoNotFound
	}
	if customPath, err := VideoCustomCoverPath(video.VideoID); err == nil {
		if info, statErr := os.Stat(customPath); statErr == nil && info.Mode().IsRegular() && info.Size() > 0 {
			return customPath, nil
		}
	}
	return EnsureVideoCover(ctx, video.MediaFile, video.DurationMS)
}

// EnsureVideoCover returns a cached JPEG cover path for mediaFile or extracts one frame via ffmpeg.
func EnsureVideoCover(ctx context.Context, mediaFile string, durationMS uint64) (string, error) {
	base := filepath.Base(mediaFile)
	if base == "" || base != mediaFile || filepath.Ext(base) != ".mp4" {
		return "", ErrVideoNotFound
	}
	dir, err := VideoStorageDir()
	if err != nil {
		return "", err
	}
	coverPath := filepath.Join(dir, strings.TrimSuffix(base, ".mp4")+".jpg")
	if info, statErr := os.Stat(coverPath); statErr == nil && info.Mode().IsRegular() && info.Size() > 0 {
		return coverPath, nil
	}
	videoPath := filepath.Join(dir, base)
	if _, statErr := os.Stat(videoPath); statErr != nil {
		return "", statErr
	}
	tmpFile, err := os.CreateTemp(dir, "cover-*.jpg")
	if err != nil {
		return "", err
	}
	tmpPath := tmpFile.Name()
	_ = tmpFile.Close()
	defer os.Remove(tmpPath)

	seekSec := 0.0
	if durationMS > 2000 {
		seekSec = math.Min(1.0, float64(durationMS)/2000.0)
	}
	if err := runCoverExtract(ctx, videoPath, tmpPath, seekSec); err != nil {
		if seekSec > 0 {
			if fallbackErr := runCoverExtract(ctx, videoPath, tmpPath, 0); fallbackErr != nil {
				return "", fallbackErr
			}
		} else {
			return "", err
		}
	}
	if err := os.Rename(tmpPath, coverPath); err != nil {
		if info, statErr := os.Stat(coverPath); statErr == nil && info.Size() > 0 {
			return coverPath, nil
		}
		return "", err
	}
	return coverPath, nil
}

func runCoverExtract(ctx context.Context, videoPath, outPath string, seekSec float64) error {
	runCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	args := []string{"-hide_banner", "-loglevel", "error", "-y"}
	if seekSec > 0 {
		args = append(args, "-ss", fmt.Sprintf("%.2f", seekSec))
	}
	args = append(args, "-i", videoPath, "-vf", "scale=640:-2", "-frames:v", "1", "-q:v", "4", outPath)
	if err := exec.CommandContext(runCtx, "ffmpeg", args...).Run(); err != nil {
		return err
	}
	info, err := os.Stat(outPath)
	if err != nil || info.Size() == 0 {
		return fmt.Errorf("empty cover output")
	}
	return nil
}
