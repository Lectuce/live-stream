package service

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"live-stream/internal/model"
)

func TestResolveVideoCoverPathPrefersCustomAndFallsBackToFrame(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("VIDEO_STORAGE_DIR", dir)

	mediaFile := "sample.mp4"
	framePath := filepath.Join(dir, "sample.jpg")
	if err := os.WriteFile(framePath, []byte("frame-jpeg"), 0600); err != nil {
		t.Fatal(err)
	}

	video := &model.Video{VideoID: 42, MediaFile: mediaFile}
	got, err := ResolveVideoCoverPath(context.Background(), video)
	if err != nil {
		t.Fatalf("ResolveVideoCoverPath fallback error = %v", err)
	}
	if got != framePath {
		t.Fatalf("got fallback path %q, want %q", got, framePath)
	}

	customPath, err := VideoCustomCoverPath(42)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(customPath, []byte("custom-jpeg"), 0600); err != nil {
		t.Fatal(err)
	}
	got, err = ResolveVideoCoverPath(context.Background(), video)
	if err != nil {
		t.Fatalf("ResolveVideoCoverPath custom error = %v", err)
	}
	if got != customPath {
		t.Fatalf("got custom path %q, want %q", got, customPath)
	}
}

func TestDefaultRoomCoverURLAndResolveRoomCoverPath(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("LIVE_COVER_STORAGE_DIR", dir)

	if got := DefaultRoomCoverURL(7, "", "https://cdn.example/live/7/index.m3u8", 1); got != "/api/v1/rooms/7/cover" {
		t.Fatalf("active room default cover = %q, want /api/v1/rooms/7/cover", got)
	}
	if got := DefaultRoomCoverURL(7, "", "https://cdn.example/live/7/index.m3u8", 0); got != "" {
		t.Fatalf("offline room default cover = %q, want empty", got)
	}
	if got := DefaultRoomCoverURL(7, "", "https://live.example.com/hls/7/index.m3u8", 1); got != "" {
		t.Fatalf("dummy room default cover = %q, want empty", got)
	}
	if got := DefaultRoomCoverURL(7, "/api/v1/rooms/7/cover?v=123", "", 0); got != "/api/v1/rooms/7/cover?v=123" {
		t.Fatalf("custom cover = %q, want custom URL", got)
	}

	autoPath, err := RoomAutoCoverPath(7)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(autoPath, []byte("auto-jpeg"), 0600); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	_ = os.Chtimes(autoPath, now, now)

	room := &model.RoomDetail{RoomID: 7, Status: 1, PlayURL: "https://cdn.example/live/7/index.m3u8"}
	got, err := ResolveRoomCoverPath(context.Background(), room)
	if err != nil {
		t.Fatalf("ResolveRoomCoverPath cached auto error = %v", err)
	}
	if got != autoPath {
		t.Fatalf("got auto path %q, want %q", got, autoPath)
	}

	customPath, err := RoomCustomCoverPath(7)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(customPath, []byte("custom-jpeg"), 0600); err != nil {
		t.Fatal(err)
	}
	got, err = ResolveRoomCoverPath(context.Background(), room)
	if err != nil {
		t.Fatalf("ResolveRoomCoverPath custom error = %v", err)
	}
	if got != customPath {
		t.Fatalf("got custom path %q, want %q", got, customPath)
	}
}
