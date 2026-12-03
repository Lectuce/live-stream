package repo

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"live-stream/internal/dao"
	"live-stream/internal/model"
)

const aiReviewJobLease = 2 * time.Minute

// EnqueueVideoAIReviewTx inserts an idempotent AI review job inside the caller's transaction.
func EnqueueVideoAIReviewTx(tx *gorm.DB, videoID, contentVersion uint64, triggerSource, ruleVersion string, reportID uint64) error {
	if triggerSource == "" {
		triggerSource = "upload"
	}
	job := model.AIReviewJob{
		TargetType:     "video",
		TargetID:       videoID,
		ContentVersion: contentVersion,
		TriggerSource:  triggerSource,
		RuleVersion:    ruleVersion,
		ReportID:       reportID,
		Status:         "pending",
		NextRunAt:      time.Now(),
	}
	return tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&job).Error
}

// EnqueueVideoAIReview inserts an idempotent AI review job outside a parent transaction.
func EnqueueVideoAIReview(ctx context.Context, videoID, contentVersion uint64, triggerSource, ruleVersion string, reportID uint64) error {
	return EnqueueVideoAIReviewTx(dao.SC.Db.WithContext(ctx), videoID, contentVersion, triggerSource, ruleVersion, reportID)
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

// CountAuthorPublishedVideos returns the number of published videos owned by ownerID.
func CountAuthorPublishedVideos(ctx context.Context, ownerID uint64) (int64, error) {
	var count int64
	err := dao.SC.Db.WithContext(ctx).Model(&model.Video{}).
		Where("owner_id = ? AND publish_status = ? AND audit_status = ?", ownerID, "published", "approved").
		Count(&count).Error
	return count, err
}

// SweepPendingVideoAIReviews backfills AI review jobs for pending draft videos
// that waited beyond pendingAfter without an active/completed AI job, and recovers
// failed jobs whose cooldown has elapsed.
func SweepPendingVideoAIReviews(ctx context.Context, pendingAfter, failedRetryAfter time.Duration, limit int) (int64, error) {
	if limit <= 0 {
		limit = 50
	}
	db := dao.SC.Db.WithContext(ctx)
	cutoff := time.Now().Add(-pendingAfter)
	var videos []model.Video
	if err := db.Where(`deleted_at IS NULL AND audit_status = ? AND process_status = ? AND publish_status = ? AND media_file <> ''
		AND COALESCE(submitted_at, updated_at, created_at) <= ?
		AND NOT EXISTS (
			SELECT 1 FROM ai_review_jobs j
			WHERE j.target_type = 'video' AND j.target_id = videos.video_id AND j.content_version = videos.content_version
			AND j.trigger_source IN ('upload', 'edit', 'sweep')
		)
		AND NOT EXISTS (
			SELECT 1 FROM video_reviews r
			WHERE r.video_id = videos.video_id AND r.content_version = videos.content_version
			AND r.reviewer_type IN ('ai', 'rule')
		)`, "pending", "ready", "draft", cutoff).
		Order("video_id ASC").Limit(limit).Find(&videos).Error; err != nil {
		return 0, err
	}
	var enqueued int64
	for _, v := range videos {
		if err := EnqueueVideoAIReview(ctx, v.VideoID, v.ContentVersion, "sweep", "", 0); err != nil {
			return enqueued, err
		}
		enqueued++
	}
	if failedRetryAfter >= 0 {
		retryCutoff := time.Now().Add(-failedRetryAfter)
		res := db.Model(&model.AIReviewJob{}).
			Where("target_type = 'video' AND status = 'failed' AND updated_at <= ? AND EXISTS (SELECT 1 FROM videos v WHERE v.deleted_at IS NULL AND v.video_id = ai_review_jobs.target_id AND v.content_version = ai_review_jobs.content_version AND v.audit_status = 'pending')", retryCutoff).
			Updates(map[string]any{
				"status":       "pending",
				"attempts":     0,
				"next_run_at":  time.Now(),
				"locked_until": nil,
				"lock_token":   "",
			})
		if res.Error != nil {
			return enqueued, res.Error
		}
		enqueued += res.RowsAffected
	}
	return enqueued, nil
}

// SweepPublishedVideoRescans schedules post-publish AI rescans for live videos
// that have not yet been scanned under ruleVersion.
func SweepPublishedVideoRescans(ctx context.Context, ruleVersion string, limit int) (int64, error) {
	if limit <= 0 {
		limit = 50
	}
	if ruleVersion == "" {
		ruleVersion = "v1"
	}
	db := dao.SC.Db.WithContext(ctx)
	var videos []model.Video
	if err := db.Where(`deleted_at IS NULL AND publish_status = ? AND audit_status = ? AND process_status = ? AND media_file <> ''
		AND NOT EXISTS (
			SELECT 1 FROM ai_review_jobs j
			WHERE j.target_type = 'video' AND j.target_id = videos.video_id AND j.content_version = videos.content_version
			AND j.trigger_source = 'rescan' AND j.rule_version = ?
		)`, "published", "approved", "ready", ruleVersion).
		Order("video_id DESC").Limit(limit).Find(&videos).Error; err != nil {
		return 0, err
	}
	var enqueued int64
	for _, v := range videos {
		if err := EnqueueVideoAIReview(ctx, v.VideoID, v.ContentVersion, "rescan", ruleVersion, 0); err != nil {
			return enqueued, err
		}
		enqueued++
	}
	return enqueued, nil
}

// LatestPendingVideoReport loads the latest pending report reason for a video.
func LatestPendingVideoReport(ctx context.Context, videoID uint64) (uint64, string, error) {
	var r model.Report
	err := dao.SC.Db.WithContext(ctx).
		Where("target_type = ? AND target_id = ? AND status = ?", "video", strconv.FormatUint(videoID, 10), "pending").
		Order("id DESC").Limit(1).Find(&r).Error
	if err != nil || r.ID == 0 {
		return 0, "", err
	}
	return r.ID, r.Reason, nil
}

// ApplyPublishedAITakedownTransaction takes down a published video after a
// high-confidence AI/rule violation during report re-review or post-publish rescan.
func ApplyPublishedAITakedownTransaction(ctx context.Context, id uint64, reviewerType, triggerSource, riskLevel, reason string, guard func(*model.Video) error) error {
	return dao.SC.Db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var video model.Video
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("video_id = ?", id).First(&video).Error; err != nil {
			return err
		}
		if err := guard(&video); err != nil {
			return err
		}
		reviewedVersion := video.ContentVersion
		if err := tx.Model(&video).Updates(map[string]any{
			"audit_status":    "rejected",
			"publish_status":  "draft",
			"published_at":    nil,
			"audit_reason":    reason,
			"content_version": gorm.Expr("content_version + 1"),
		}).Error; err != nil {
			return err
		}
		if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&model.VideoReview{
			VideoID:        id,
			ContentVersion: reviewedVersion,
			ReviewerID:     0,
			ReviewerType:   reviewerType,
			TriggerSource:  triggerSource,
			RiskLevel:      riskLevel,
			Decision:       "rejected",
			Reason:         reason,
		}).Error; err != nil {
			return err
		}
		ref := strconv.FormatUint(id, 10)
		var pendingReports []model.Report
		if err := tx.Where("target_type = ? AND target_id = ? AND status = ?", "video", ref, "pending").Find(&pendingReports).Error; err != nil {
			return err
		}
		now := time.Now().UTC()
		for _, rpt := range pendingReports {
			if err := tx.Create(&model.ReportAction{
				ReportID: rpt.ID,
				ActorID:  0,
				Action:   "hidden",
				Reason:   reason,
			}).Error; err != nil {
				return err
			}
		}
		if len(pendingReports) > 0 {
			if err := tx.Model(&model.Report{}).
				Where("target_type = ? AND target_id = ? AND status = ?", "video", ref, "pending").
				Updates(map[string]any{
					"status":      "resolved",
					"resolution":  reason,
					"resolved_by": uint64(0),
					"resolved_at": now,
				}).Error; err != nil {
				return err
			}
		}
		return QueueNotification(tx, fmt.Sprintf("video.takedown:%d:%d", id, reviewedVersion), "video.review", "video", id, 0, video.OwnerID)
	})
}

// CreateSystemInspectionReport queues a published video into /admin/reports when
// a post-publish rescan marks it medium-risk / needs_human without immediate takedown.
func CreateSystemInspectionReport(ctx context.Context, videoID uint64, reason string) error {
	return dao.SC.Db.WithContext(ctx).Clauses(clause.OnConflict{
		DoNothing: true,
	}).Create(&model.Report{
		TargetType: "video",
		TargetID:   strconv.FormatUint(videoID, 10),
		UserID:     0,
		Reason:     reason,
		Status:     "pending",
	}).Error
}

// AnnotateVideoReportsByAI appends an AI verification note to pending reports on videoID.
func AnnotateVideoReportsByAI(ctx context.Context, videoID uint64, note string) error {
	db := dao.SC.Db.WithContext(ctx)
	var reports []model.Report
	if err := db.Where("target_type = ? AND target_id = ? AND status = ?", "video", strconv.FormatUint(videoID, 10), "pending").Find(&reports).Error; err != nil {
		return err
	}
	for _, rpt := range reports {
		if err := db.Create(&model.ReportAction{
			ReportID: rpt.ID,
			ActorID:  0,
			Action:   "ai_screen",
			Reason:   note,
		}).Error; err != nil {
			return err
		}
	}
	return nil
}

// UpsertAIReviewSample records AI review risk signals or human overrides for closed-loop dataset iteration.
func UpsertAIReviewSample(ctx context.Context, sample model.AIReviewFeedbackSample) error {
	return dao.SC.Db.WithContext(ctx).Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "video_id"}, {Name: "content_version"}, {Name: "trigger_source"}},
		DoUpdates: clause.AssignmentColumns([]string{"ai_decision", "ai_risk_level", "ai_confidence", "ai_reason", "human_decision", "human_reason", "is_override", "updated_at"}),
	}).Create(&sample).Error
}

// RecordHumanReviewSample links a human review verdict to any prior AI/rule judgment on the same version.
func RecordHumanReviewSample(ctx context.Context, videoID uint64, req model.ReviewVideoRequest) error {
	db := dao.SC.Db.WithContext(ctx)
	var prior model.VideoReview
	err := db.Where("video_id = ? AND content_version = ? AND reviewer_type IN ('ai', 'rule')", videoID, req.ContentVersion).
		Order("review_id DESC").Limit(1).Find(&prior).Error
	if err != nil || prior.ReviewID == 0 {
		return err
	}
	isOverride := prior.Decision != req.Decision
	if !isOverride && prior.Decision == "approved" {
		return nil
	}
	return UpsertAIReviewSample(ctx, model.AIReviewFeedbackSample{
		VideoID:        videoID,
		ContentVersion: req.ContentVersion,
		TriggerSource:  prior.TriggerSource,
		AIDecision:     prior.Decision,
		AIRiskLevel:    prior.RiskLevel,
		AIReason:       prior.Reason,
		HumanDecision:  req.Decision,
		HumanReason:    req.Reason,
		IsOverride:     isOverride,
	})
}

// ListAIReviewSamples returns paginated AI review feedback/override samples for inspection and training export.
func ListAIReviewSamples(ctx context.Context, overridesOnly bool, beforeID uint64, limit int) ([]model.AIReviewFeedbackSample, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	rows := make([]model.AIReviewFeedbackSample, 0)
	q := dao.SC.Db.WithContext(ctx).Order("id DESC").Limit(limit)
	if overridesOnly {
		q = q.Where("is_override = ?", true)
	}
	if beforeID > 0 {
		q = q.Where("id < ?", beforeID)
	}
	err := q.Find(&rows).Error
	return rows, err
}
