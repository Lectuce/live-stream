package repo

import (
	"context"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"live-stream/internal/dao"
	"live-stream/internal/model"
)

const aiReviewJobLease = 2 * time.Minute

// EnqueueVideoAIReviewTx inserts an idempotent AI review job inside the caller's transaction.
func EnqueueVideoAIReviewTx(tx *gorm.DB, videoID, contentVersion uint64) error {
	job := model.AIReviewJob{
		TargetType:     "video",
		TargetID:       videoID,
		ContentVersion: contentVersion,
		Status:         "pending",
		NextRunAt:      time.Now(),
	}
	return tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&job).Error
}

// ClaimAIReviewJob acquires one due or lease-expired AI review job using FOR UPDATE SKIP LOCKED.
func ClaimAIReviewJob(ctx context.Context) (*model.AIReviewJob, error) {
	var job model.AIReviewJob
	err := dao.SC.Db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		now := time.Now()
		result := tx.Clauses(clause.Locking{Strength: "UPDATE", Options: "SKIP LOCKED"}).
			Where("(status = 'pending' AND next_run_at <= ?) OR (status = 'processing' AND locked_until <= ?)", now, now).
			Order("id ASC").Limit(1).Find(&job)
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected == 0 {
			return gorm.ErrRecordNotFound
		}
		job.LockToken = uuid.NewString()
		job.Attempts++
		return tx.Model(&job).Updates(map[string]any{
			"status":       "processing",
			"lock_token":   job.LockToken,
			"locked_until": now.Add(aiReviewJobLease),
			"attempts":     gorm.Expr("attempts + 1"),
		}).Error
	})
	return &job, err
}

// FinishAIReviewJob transitions a claimed AI review job to its next status using its lock token.
func FinishAIReviewJob(ctx context.Context, job *model.AIReviewJob, nextStatus, lastError string, retryAfter time.Duration) error {
	runes := []rune(lastError)
	if len(runes) > 500 {
		runes = runes[:500]
	}
	updates := map[string]any{
		"status":       nextStatus,
		"locked_until": nil,
		"lock_token":   "",
		"last_error":   string(runes),
	}
	if nextStatus == "pending" {
		updates["next_run_at"] = time.Now().Add(retryAfter)
	}
	return dao.SC.Db.WithContext(ctx).Model(&model.AIReviewJob{}).
		Where("id = ? AND status = 'processing' AND lock_token = ?", job.ID, job.LockToken).
		Updates(updates).Error
}

// FindVideoForAIReview loads the current video row for asynchronous AI moderation.
func FindVideoForAIReview(ctx context.Context, videoID uint64) (*model.Video, error) {
	var video model.Video
	if err := dao.SC.Db.WithContext(ctx).Where("video_id = ?", videoID).First(&video).Error; err != nil {
		return nil, err
	}
	return &video, nil
}
