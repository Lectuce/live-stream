package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

type replayFixture struct {
	RoomID         uint64 `json:"room_id"`
	RedisAfterSeq  uint64 `json:"redis_after_seq"`
	MySQLAfterSeq  uint64 `json:"mysql_after_seq"`
	RecentRedisKey string `json:"recent_redis_key"`
}

type authSession struct {
	UserID   uint64 `json:"user_id"`
	UserName string `json:"user_name"`
	Token    string `json:"token"`
	FolderID uint64 `json:"folder_id,omitempty"`
}

type manifest struct {
	Version          int           `json:"version"`
	Namespace        string        `json:"namespace"`
	CreatedAt        time.Time     `json:"created_at"`
	UserIDs          []uint64      `json:"user_ids"`
	AdminSession     authSession   `json:"admin_session"`
	Sessions         []authSession `json:"sessions,omitempty"`
	SessionRedisKeys []string      `json:"session_redis_keys,omitempty"`
	RoomIDs          []uint64      `json:"room_ids"`
	VideoIDs         []uint64      `json:"video_ids"`
	RootCommentIDs   []uint64      `json:"root_comment_ids,omitempty"`
	CommentIDs       []uint64      `json:"comment_ids"`
	FolderIDs        []uint64      `json:"folder_ids,omitempty"`
	DanmaIDs         []uint64      `json:"danma_ids"`
	FeedEventIDs           []uint64      `json:"feed_event_ids"`
	FollowCount            int           `json:"follow_count,omitempty"`
	FollowerSessionIndices []int         `json:"follower_session_indices,omitempty"`
	RedisKeys              []string      `json:"redis_keys"`
	Replay           replayFixture `json:"replay"`
	Scale            seedScale     `json:"scale,omitempty"`
}

type seedScale struct {
	Users           int `json:"users"`
	Rooms           int `json:"rooms"`
	Videos          int `json:"videos"`
	Follows         int `json:"follows"`
	RootComments    int `json:"root_comments"`
	ReplyComments   int `json:"reply_comments"`
	CommentLikes    int `json:"comment_likes"`
	Danmas          int `json:"danmas"`
	Sessions        int `json:"sessions"`
}

func writeManifest(path string, value *manifest) error {
	if path == "" {
		return fmt.Errorf("manifest path is required")
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(abs, append(data, '\n'), 0o600)
}

func readManifest(path string) (*manifest, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var value manifest
	if err := json.Unmarshal(data, &value); err != nil {
		return nil, err
	}
	if value.Version != 1 || value.Namespace == "" {
		return nil, fmt.Errorf("unsupported or invalid manifest")
	}
	return &value, nil
}

func idsOf[T any](items []T, id func(T) uint64) []uint64 {
	result := make([]uint64, len(items))
	for i, item := range items {
		result[i] = id(item)
	}
	return result
}
