package service

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"live-stream/internal/model"
	"live-stream/internal/repo"
)

const liveAutoCoverTTL = 60 * time.Second

var (
	roomCoverMu    sync.Mutex
	roomCoverLocks = make(map[uint64]*sync.Mutex)
)

func lockForRoomCover(roomID uint64) *sync.Mutex {
	roomCoverMu.Lock()
	defer roomCoverMu.Unlock()
	m, ok := roomCoverLocks[roomID]
	if !ok {
		m = &sync.Mutex{}
		roomCoverLocks[roomID] = m
	}
	return m
}

func LiveCoverDir() (string, error) {
	dir := os.Getenv("LIVE_COVER_STORAGE_DIR")
	if dir == "" {
		dir = filepath.Join("storage", "live-covers")
	}
	return filepath.Abs(dir)
}

func RoomCustomCoverPath(roomID uint64) (string, error) {
	dir, err := LiveCoverDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, fmt.Sprintf("custom-%d.jpg", roomID)), nil
}

func RoomAutoCoverPath(roomID uint64) (string, error) {
	dir, err := LiveCoverDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, fmt.Sprintf("auto-%d.jpg", roomID)), nil
}

// DefaultRoomCoverURL returns the room's stored custom cover URL, or the auto
// stream-snapshot endpoint when the room is actively streaming without a custom cover.
func DefaultRoomCoverURL(roomID uint64, coverURL, playURL string, status int) string {
	if strings.TrimSpace(coverURL) != "" {
		return coverURL
	}
	if status == 1 && playURL != "" && !strings.Contains(playURL, "live.example.com") {
		return fmt.Sprintf("/api/v1/rooms/%d/cover", roomID)
	}
	return ""
}

// SaveRoomCustomCover stores an owner-uploaded JPEG cover for a live room.
func SaveRoomCustomCover(ctx context.Context, roomID, ownerID uint64, jpegBytes []byte) (*model.Room, error) {
	room, err := repo.SelectRoomByRoomID(ctx, roomID)
	if err != nil {
		return nil, err
	}
	if room == nil {
		return nil, ErrInvalidRoomID
	}
	if room.OwnerID != ownerID {
		return nil, ErrNotRoomOwner
	}
	dir, err := LiveCoverDir()
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	customPath, err := RoomCustomCoverPath(roomID)
	if err != nil {
		return nil, err
	}
	if err := writeCoverFileAtomically(dir, customPath, "room-custom-*.jpg", jpegBytes); err != nil {
		return nil, err
	}
	coverURL := fmt.Sprintf("/api/v1/rooms/%d/cover?v=%d", roomID, time.Now().Unix())
	if err := repo.UpdateRoomCoverURL(ctx, roomID, coverURL); err != nil {
		return nil, err
	}
	room.CoverURL = coverURL
	return room, nil
}

// ResetRoomCoverToFrame removes the room's custom cover and reverts to stream frame extraction.
func ResetRoomCoverToFrame(ctx context.Context, roomID, ownerID uint64) (*model.Room, error) {
	room, err := repo.SelectRoomByRoomID(ctx, roomID)
	if err != nil {
		return nil, err
	}
	if room == nil {
		return nil, ErrInvalidRoomID
	}
	if room.OwnerID != ownerID {
		return nil, ErrNotRoomOwner
	}
	if customPath, pathErr := RoomCustomCoverPath(roomID); pathErr == nil {
		_ = os.Remove(customPath)
	}
	if autoPath, pathErr := RoomAutoCoverPath(roomID); pathErr == nil {
		_ = os.Remove(autoPath)
	}
	if err := repo.UpdateRoomCoverURL(ctx, roomID, ""); err != nil {
		return nil, err
	}
	room.CoverURL = ""
	if defaultURL := DefaultRoomCoverURL(roomID, "", room.PlayURL, room.Status); defaultURL != "" {
		room.CoverURL = fmt.Sprintf("%s?v=%d", defaultURL, time.Now().Unix())
	}
	return room, nil
}

// ResolveRoomCoverPath returns a custom cover if present, or extracts/caches a snapshot from the active HLS stream.
func ResolveRoomCoverPath(ctx context.Context, room *model.RoomDetail) (string, error) {
	if room == nil {
		return "", ErrInvalidRoomID
	}
	if customPath, err := RoomCustomCoverPath(room.RoomID); err == nil {
		if info, statErr := os.Stat(customPath); statErr == nil && info.Mode().IsRegular() && info.Size() > 0 {
			return customPath, nil
		}
	}
	autoPath, err := RoomAutoCoverPath(room.RoomID)
	if err != nil {
		return "", err
	}
	if info, statErr := os.Stat(autoPath); statErr == nil && info.Mode().IsRegular() && info.Size() > 0 {
		if room.Status != 1 || time.Since(info.ModTime()) < liveAutoCoverTTL {
			return autoPath, nil
		}
	}
	if room.Status != 1 || room.PlayURL == "" || strings.Contains(room.PlayURL, "live.example.com") {
		return "", ErrVideoNotFound
	}
	mu := lockForRoomCover(room.RoomID)
	mu.Lock()
	defer mu.Unlock()
	if info, statErr := os.Stat(autoPath); statErr == nil && info.Mode().IsRegular() && info.Size() > 0 && time.Since(info.ModTime()) < liveAutoCoverTTL {
		return autoPath, nil
	}
	dir, err := LiveCoverDir()
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return "", err
	}
	tmpFile, err := os.CreateTemp(dir, "room-auto-*.jpg")
	if err != nil {
		return "", err
	}
	tmpPath := tmpFile.Name()
	_ = tmpFile.Close()
	defer os.Remove(tmpPath)

	runCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	args := []string{"-hide_banner", "-loglevel", "error", "-y", "-i", room.PlayURL, "-frames:v", "1", "-vf", "scale=640:-2", "-q:v", "4", tmpPath}
	if err := exec.CommandContext(runCtx, "ffmpeg", args...).Run(); err != nil {
		if info, statErr := os.Stat(autoPath); statErr == nil && info.Mode().IsRegular() && info.Size() > 0 {
			return autoPath, nil
		}
		return "", err
	}
	info, err := os.Stat(tmpPath)
	if err != nil || info.Size() == 0 {
		return "", fmt.Errorf("empty live cover output")
	}
	if err := os.Rename(tmpPath, autoPath); err != nil {
		return "", err
	}
	return autoPath, nil
}
