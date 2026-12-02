package main

import (
	"context"
	"fmt"
	"time"

	"gorm.io/gorm"
	"live-stream/internal/model"
)

type cleanupResult struct {
	Namespace string         `json:"namespace"`
	Deleted   map[string]int `json:"deleted_fixture_ids"`
}

func runCleanup(args []string) (any, error) {
	fs := newFlagSet("cleanup")
	manifestPath := fs.String("manifest", "", "seed manifest path")
	namespace := fs.String("namespace", "", "must exactly match manifest namespace")
	confirm := fs.Bool("confirm-cleanup", false, "required cleanup acknowledgement")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if !*confirm || *manifestPath == "" {
		return nil, fmt.Errorf("cleanup requires --manifest and --confirm-cleanup")
	}
	m, err := readManifest(*manifestPath)
	if err != nil {
		return nil, err
	}
	if *namespace == "" || *namespace != m.Namespace {
		return nil, fmt.Errorf("--namespace must exactly match %q", m.Namespace)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	store, err := openStorage(ctx)
	if err != nil {
		return nil, err
	}
	defer store.close()

	// Delete user-authored or bench-added comments referencing manifest videos/users too.
	if len(m.UserIDs) > 0 {
		if err := deleteIDBatches(m.UserIDs, func(ids []uint64) error {
			var extraCommentIDs []uint64
			if err := store.db.WithContext(ctx).Model(&model.Comment{}).Where("user_id IN ?", ids).Pluck("id", &extraCommentIDs).Error; err != nil {
				return err
			}
			if len(extraCommentIDs) > 0 {
				if err := deleteCommentsBatch(ctx, store.db, extraCommentIDs); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return nil, fmt.Errorf("delete bench-created comments: %w", err)
		}
	}

	if err := deleteCommentsBatch(ctx, store.db, m.CommentIDs); err != nil {
		return nil, fmt.Errorf("delete comments: %w", err)
	}
	if err := deleteIDBatches(m.DanmaIDs, func(ids []uint64) error {
		return store.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			return tx.Where("id IN ?", ids).Delete(&model.Danma{}).Error
		})
	}); err != nil {
		return nil, fmt.Errorf("delete danmaku: %w", err)
	}
	if err := deleteIDBatches(m.FeedEventIDs, func(ids []uint64) error {
		return store.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			return tx.Where("id IN ?", ids).Delete(&model.FeedEvent{}).Error
		})
	}); err != nil {
		return nil, fmt.Errorf("delete feed events: %w", err)
	}
	if err := deleteIDBatches(m.FolderIDs, func(ids []uint64) error {
		return store.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			if err := tx.Where("folder_id IN ?", ids).Delete(&model.FavoriteItem{}).Error; err != nil {
				return err
			}
			return tx.Where("id IN ?", ids).Delete(&model.FavoriteFolder{}).Error
		})
	}); err != nil {
		return nil, fmt.Errorf("delete favorite folders: %w", err)
	}
	if err := deleteIDBatches(m.VideoIDs, func(ids []uint64) error {
		return store.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			if err := tx.Where("target_type = ? AND target_id IN ?", "video", ids).Delete(&model.ContentLike{}).Error; err != nil {
				return err
			}
			if err := tx.Where("target_type = ? AND target_id IN ?", "video", ids).Delete(&model.ContentStat{}).Error; err != nil {
				return err
			}
			if err := tx.Where("video_id IN ?", ids).Delete(&model.VideoReview{}).Error; err != nil {
				return err
			}
			if err := tx.Where("target_type = ? AND target_id IN ?", "video", ids).Delete(&model.NotificationOutbox{}).Error; err != nil {
				return err
			}
			if err := tx.Where("target_type = ? AND target_id IN ?", "video", ids).Delete(&model.Notification{}).Error; err != nil {
				return err
			}
			return tx.Unscoped().Where("video_id IN ?", ids).Delete(&model.Video{}).Error
		})
	}); err != nil {
		return nil, fmt.Errorf("delete videos: %w", err)
	}
	if err := deleteIDBatches(m.RoomIDs, func(ids []uint64) error {
		return store.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			if err := tx.Where("room_id IN ?", ids).Delete(&model.Danma{}).Error; err != nil {
				return err
			}
			if err := tx.Where("room_id IN ?", ids).Delete(&model.LikeBatch{}).Error; err != nil {
				return err
			}
			return tx.Where("room_id IN ?", ids).Delete(&model.Room{}).Error
		})
	}); err != nil {
		return nil, fmt.Errorf("delete rooms: %w", err)
	}
	if err := deleteIDBatches(m.UserIDs, func(ids []uint64) error {
		return store.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			if err := tx.Where("owner_id IN ?", ids).Delete(&model.FavoriteFolder{}).Error; err != nil {
				return err
			}
			if err := tx.Where("follower_id IN ? OR followee_id IN ?", ids, ids).Delete(&model.UserFollow{}).Error; err != nil {
				return err
			}
			if err := tx.Where("owner_id IN ?", ids).Delete(&model.Video{}).Error; err != nil {
				return err
			}
			return tx.Where("user_id IN ?", ids).Delete(&model.User{}).Error
		})
	}); err != nil {
		return nil, fmt.Errorf("delete users: %w", err)
	}

	allRedisKeys := append(append([]string(nil), m.RedisKeys...), m.SessionRedisKeys...)
	if len(allRedisKeys) > 0 {
		for start := 0; start < len(allRedisKeys); start += 1000 {
			end := min(start+1000, len(allRedisKeys))
			if err := store.redis.Del(ctx, allRedisKeys[start:end]...).Err(); err != nil {
				return nil, fmt.Errorf("delete redis fixture keys: %w", err)
			}
		}
	}
	if len(m.RoomIDs) > 0 {
		for start := 0; start < len(m.RoomIDs); start += 1000 {
			end := min(start+1000, len(m.RoomIDs))
			members := make([]any, end-start)
			for i, id := range m.RoomIDs[start:end] {
				members[i] = fmt.Sprint(id)
			}
			if err := store.redis.ZRem(ctx, "rooms:hot", members...).Err(); err != nil {
				return nil, fmt.Errorf("remove hot ranking members: %w", err)
			}
		}
	}
	return cleanupResult{Namespace: m.Namespace, Deleted: map[string]int{
		"users": len(m.UserIDs), "rooms": len(m.RoomIDs), "videos": len(m.VideoIDs),
		"comments": len(m.CommentIDs), "danmas": len(m.DanmaIDs), "feed_events": len(m.FeedEventIDs),
		"sessions": len(m.SessionRedisKeys),
	}}, nil
}

func deleteCommentsBatch(ctx context.Context, db *gorm.DB, commentIDs []uint64) error {
	return deleteIDBatches(commentIDs, func(ids []uint64) error {
		return db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			if err := tx.Where("comment_id IN ?", ids).Delete(&model.CommentLike{}).Error; err != nil {
				return err
			}
			if err := tx.Where("comment_id IN ?", ids).Delete(&model.CommentReview{}).Error; err != nil {
				return err
			}
			return tx.Where("id IN ?", ids).Delete(&model.Comment{}).Error
		})
	})
}

func deleteIDBatches(ids []uint64, fn func([]uint64) error) error {
	for start := 0; start < len(ids); start += 1000 {
		end := min(start+1000, len(ids))
		if err := fn(ids[start:end]); err != nil {
			return err
		}
	}
	return nil
}
