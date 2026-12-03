package repo

import (
	"context"
	"fmt"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"live-stream/internal/dao"
	"live-stream/internal/model"
)

func CreateVideo(ctx context.Context, video *model.Video) error {
	return dao.SC.Db.WithContext(ctx).Create(video).Error
}

// Serialize metadata edits with publishing, uploading and deleting the same row.
func MutateOwnerVideo(ctx context.Context, id, ownerID uint64, mutate func(*model.Video) error) (*model.Video, error) {
	return MutateOwnerVideoWithAIReview(ctx, id, ownerID, false, mutate)
}

// MutateOwnerVideoWithAIReview serializes owner edits and optionally enqueues an AI review job in the same transaction.
func MutateOwnerVideoWithAIReview(ctx context.Context, id, ownerID uint64, enqueueAI bool, mutate func(*model.Video) error) (*model.Video, error) {
	var video model.Video
	err := dao.SC.Db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("video_id = ? AND owner_id = ?", id, ownerID).First(&video).Error; err != nil {
			return err
		}
		if err := mutate(&video); err != nil {
			return err
		}
		if err := tx.Model(&video).Updates(map[string]any{
			"category": video.Category,
			"title":    video.Title, "description": video.Description, "audit_status": video.AuditStatus,
			"publish_status": video.PublishStatus, "published_at": video.PublishedAt,
			"content_version": video.ContentVersion, "audit_reason": video.AuditReason, "submitted_at": video.SubmittedAt,
		}).Error; err != nil {
			return err
		}
		if enqueueAI && video.ProcessStatus == "ready" && video.AuditStatus == "pending" && video.PublishStatus == "draft" && video.MediaFile != "" {
			return EnqueueVideoAIReviewTx(tx, video.VideoID, video.ContentVersion, "edit", "", 0)
		}
		return nil
	})
	return &video, err
}

func SoftDeleteOwnerVideo(ctx context.Context, id, ownerID uint64) (int64, error) {
	result := dao.SC.Db.WithContext(ctx).Where("video_id = ? AND owner_id = ?", id, ownerID).Delete(&model.Video{})
	return result.RowsAffected, result.Error
}

func UpdateVideoCoverURL(ctx context.Context, id, ownerID uint64, coverURL string) (*model.Video, error) {
	var video model.Video
	err := dao.SC.Db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("video_id = ? AND owner_id = ?", id, ownerID).First(&video).Error; err != nil {
			return err
		}
		if err := tx.Model(&video).Update("cover_url", coverURL).Error; err != nil {
			return err
		}
		video.CoverURL = coverURL
		return nil
	})
	return &video, err
}

// AttachVideoMedia only updates an author's draft. A concurrent publish wins safely.
func AttachVideoMedia(ctx context.Context, id, ownerID uint64, filename, playURL string, duration uint64, audit string) (int64, error) {
	coverURL := fmt.Sprintf("/api/v1/videos/%d/cover", id)
	result := dao.SC.Db.WithContext(ctx).Model(&model.Video{}).
		Where("video_id = ? AND owner_id = ? AND publish_status = ? AND (media_file = '' OR media_file IS NULL)", id, ownerID, "draft").
		Updates(map[string]any{"media_file": filename, "play_url": playURL, "cover_url": coverURL, "duration_ms": duration, "process_status": "ready", "audit_status": audit,
			"content_version": gorm.Expr("content_version + 1"), "audit_reason": "", "submitted_at": time.Now()})
	return result.RowsAffected, result.Error
}

// AttachVideoMediaAndEnqueueAIReview attaches draft media and enqueues an AI review job in one transaction.
func AttachVideoMediaAndEnqueueAIReview(ctx context.Context, id, ownerID uint64, filename, playURL string, duration uint64, audit string) (int64, error) {
	var rows int64
	err := dao.SC.Db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var video model.Video
		res := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("video_id = ? AND owner_id = ? AND publish_status = ? AND (media_file = '' OR media_file IS NULL)", id, ownerID, "draft").
			Limit(1).Find(&video)
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected == 0 {
			return nil
		}
		nextVer := video.ContentVersion + 1
		coverURL := fmt.Sprintf("/api/v1/videos/%d/cover", id)
		if err := tx.Model(&video).Updates(map[string]any{
			"media_file": filename, "play_url": playURL, "cover_url": coverURL, "duration_ms": duration,
			"process_status": "ready", "audit_status": audit, "content_version": nextVer,
			"audit_reason": "", "submitted_at": time.Now(),
		}).Error; err != nil {
			return err
		}
		if audit == "pending" {
			if err := EnqueueVideoAIReviewTx(tx, id, nextVer, "upload", "", 0); err != nil {
				return err
			}
		}
		rows = 1
		return nil
	})
	return rows, err
}

func SelectVideo(ctx context.Context, videoID uint64) (*model.Video, error) {
	var video model.Video

	err := dao.SC.Db.WithContext(ctx).
		Where("video_id = ?", videoID).
		First(&video).Error

	return &video, err
}

func SelectOwnerVideo(ctx context.Context, videoID, ownerID uint64) (*model.Video, error) {
	var video model.Video
	err := dao.SC.Db.WithContext(ctx).
		Where("video_id = ? AND owner_id = ?", videoID, ownerID).
		First(&video).Error
	return &video, err
}

func SelectOwnerVideos(ctx context.Context, ownerID, beforeID uint64, limit int) ([]model.Video, error) {
	videos := make([]model.Video, 0)
	query := dao.SC.Db.WithContext(ctx).Where("owner_id = ?", ownerID)
	if beforeID > 0 {
		query = query.Where("video_id < ?", beforeID)
	}
	err := query.Order("video_id DESC").Limit(limit).Find(&videos).Error
	return videos, err
}

func SelectPublishedVideos(
	ctx context.Context,
	beforeID uint64,
	limit int,
) ([]model.Video, error) {
	videos := make([]model.Video, 0)

	query := dao.SC.Db.WithContext(ctx).
		Where(
			"publish_status = ? AND process_status = ? AND audit_status = ?",
			"published", "ready", "approved",
		)

	if beforeID > 0 {
		query = query.Where("video_id < ?", beforeID)
	}

	err := query.
		Order("video_id DESC").
		Limit(limit).
		Find(&videos).Error

	return videos, err
}

func PublishVideo(
	ctx context.Context,
	videoID uint64,
	ownerID uint64,
) (int64, error) {
	var rows int64
	err := dao.SC.Db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var video model.Video
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("video_id = ? AND owner_id = ?", videoID, ownerID).First(&video).Error; err != nil {
			return err
		}
		if video.ProcessStatus != "ready" || video.AuditStatus != "approved" || video.PlayURL == "" {
			return nil
		}
		if video.PublishStatus != "draft" && video.PublishStatus != "published" {
			return nil
		}
		published := time.Now().UTC().Truncate(time.Microsecond)
		if video.PublishStatus == "draft" {
			if err := tx.Model(&video).Updates(map[string]any{"publish_status": "published", "published_at": published}).Error; err != nil {
				return err
			}
		} else if video.PublishedAt != nil {
			published = *video.PublishedAt
		}
		if err := QueueContentEvent(tx, "video.published", ownerID, videoID, published); err != nil {
			return err
		}
		rows = 1
		return nil
	})
	return rows, err
}
