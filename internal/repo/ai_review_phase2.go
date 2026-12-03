package repo

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"live-stream/internal/dao"
	"live-stream/internal/model"
)

// EnqueueTargetAIReview inserts an idempotent AI review job for video, post, or comment targets.
func EnqueueTargetAIReview(ctx context.Context, targetType string, targetID, version uint64, triggerSource, ruleVersion string, reportID uint64) error {
	if triggerSource == "" {
		triggerSource = "upload"
	}
	job := model.AIReviewJob{
		TargetType:     targetType,
		TargetID:       targetID,
		ContentVersion: version,
		TriggerSource:  triggerSource,
		RuleVersion:    ruleVersion,
		ReportID:       reportID,
		Status:         "pending",
		NextRunAt:      time.Now(),
	}
	return dao.SC.Db.WithContext(ctx).Clauses(clause.OnConflict{DoNothing: true}).Create(&job).Error
}

// FindPostForAIReview loads a post and its ordered attached images for AI moderation.
func FindPostForAIReview(ctx context.Context, postID uint64) (*model.Post, []model.PostImage, error) {
	db := dao.SC.Db.WithContext(ctx)
	var post model.Post
	if err := db.Where("post_id = ?", postID).First(&post).Error; err != nil {
		return nil, nil, err
	}
	var images []model.PostImage
	if err := db.Where("post_id = ?", postID).Order("position ASC").Find(&images).Error; err != nil {
		return nil, nil, err
	}
	return &post, images, nil
}

// FindCommentForAIReview loads a comment row for asynchronous AI moderation.
func FindCommentForAIReview(ctx context.Context, commentID uint64) (*model.Comment, error) {
	var c model.Comment
	if err := dao.SC.Db.WithContext(ctx).Where("id = ?", commentID).First(&c).Error; err != nil {
		return nil, err
	}
	return &c, nil
}

// SweepPendingCommentAIReviews backfills AI review jobs for pending comments and recovers failed jobs.
func SweepPendingCommentAIReviews(ctx context.Context, pendingAfter, failedRetryAfter time.Duration, limit int) (int64, error) {
	if limit <= 0 {
		limit = 50
	}
	db := dao.SC.Db.WithContext(ctx)
	cutoff := time.Now().Add(-pendingAfter)
	var comments []model.Comment
	if err := db.Where(`deleted_at IS NULL AND audit_status = ? AND created_at <= ?
		AND NOT EXISTS (
			SELECT 1 FROM ai_review_jobs j
			WHERE j.target_type = 'comment' AND j.target_id = comments.id AND j.content_version = comments.version
			AND j.trigger_source IN ('create', 'edit', 'sweep')
		)
		AND NOT EXISTS (
			SELECT 1 FROM comment_reviews r
			WHERE r.comment_id = comments.id AND r.version = comments.version
			AND r.actor_id = 0 AND r.action IN ('needs_human', 'approved', 'rejected', 'hidden')
		)`, "pending", cutoff).
		Order("id ASC").Limit(limit).Find(&comments).Error; err != nil {
		return 0, err
	}
	var enqueued int64
	for _, c := range comments {
		if err := EnqueueTargetAIReview(ctx, "comment", c.ID, c.Version, "sweep", "", 0); err != nil {
			return enqueued, err
		}
		enqueued++
	}
	if failedRetryAfter >= 0 {
		retryCutoff := time.Now().Add(-failedRetryAfter)
		res := db.Model(&model.AIReviewJob{}).
			Where("target_type = 'comment' AND status = 'failed' AND updated_at <= ? AND EXISTS (SELECT 1 FROM comments c WHERE c.deleted_at IS NULL AND c.id = ai_review_jobs.target_id AND c.version = ai_review_jobs.content_version AND c.audit_status = 'pending')", retryCutoff).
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

// SweepPublishedPostRescans schedules post-publish AI rescans for live posts under ruleVersion.
func SweepPublishedPostRescans(ctx context.Context, ruleVersion string, limit int) (int64, error) {
	if limit <= 0 {
		limit = 50
	}
	if ruleVersion == "" {
		ruleVersion = "v1"
	}
	var posts []model.Post
	if err := dao.SC.Db.WithContext(ctx).Where(`deleted_at IS NULL AND status = ?
		AND NOT EXISTS (
			SELECT 1 FROM ai_review_jobs j
			WHERE j.target_type = 'post' AND j.target_id = posts.post_id AND j.content_version = posts.version
			AND j.trigger_source = 'rescan' AND j.rule_version = ?
		)`, "published", ruleVersion).
		Order("post_id DESC").Limit(limit).Find(&posts).Error; err != nil {
		return 0, err
	}
	var enqueued int64
	for _, p := range posts {
		if err := EnqueueTargetAIReview(ctx, "post", p.PostID, p.Version, "rescan", ruleVersion, 0); err != nil {
			return enqueued, err
		}
		enqueued++
	}
	return enqueued, nil
}

// SweepApprovedCommentRescans schedules post-publish AI rescans for approved comments under ruleVersion.
func SweepApprovedCommentRescans(ctx context.Context, ruleVersion string, limit int) (int64, error) {
	if limit <= 0 {
		limit = 50
	}
	if ruleVersion == "" {
		ruleVersion = "v1"
	}
	var comments []model.Comment
	if err := dao.SC.Db.WithContext(ctx).Where(`deleted_at IS NULL AND audit_status = ?
		AND NOT EXISTS (
			SELECT 1 FROM ai_review_jobs j
			WHERE j.target_type = 'comment' AND j.target_id = comments.id AND j.content_version = comments.version
			AND j.trigger_source = 'rescan' AND j.rule_version = ?
		)`, "approved", ruleVersion).
		Order("id DESC").Limit(limit).Find(&comments).Error; err != nil {
		return 0, err
	}
	var enqueued int64
	for _, c := range comments {
		if err := EnqueueTargetAIReview(ctx, "comment", c.ID, c.Version, "rescan", ruleVersion, 0); err != nil {
			return enqueued, err
		}
		enqueued++
	}
	return enqueued, nil
}

// LatestPendingTargetReport loads the latest pending report reason for targetType and targetID.
func LatestPendingTargetReport(ctx context.Context, targetType string, targetID uint64) (uint64, string, error) {
	var r model.Report
	err := dao.SC.Db.WithContext(ctx).
		Where("target_type = ? AND target_id = ? AND status = ?", targetType, strconv.FormatUint(targetID, 10), "pending").
		Order("id DESC").Limit(1).Find(&r).Error
	if err != nil || r.ID == 0 {
		return 0, "", err
	}
	return r.ID, r.Reason, nil
}

// CreateSystemReportForTarget queues a suspicious published item into /admin/reports for human verification.
func CreateSystemReportForTarget(ctx context.Context, targetType string, targetID uint64, reason string) error {
	return dao.SC.Db.WithContext(ctx).Clauses(clause.OnConflict{
		DoNothing: true,
	}).Create(&model.Report{
		TargetType: targetType,
		TargetID:   strconv.FormatUint(targetID, 10),
		UserID:     0,
		Reason:     reason,
		Status:     "pending",
	}).Error
}

// AnnotateTargetReportsByAI appends an AI screening note onto open reports for targetType/targetID.
func AnnotateTargetReportsByAI(ctx context.Context, targetType string, targetID uint64, note string) error {
	db := dao.SC.Db.WithContext(ctx)
	var reports []model.Report
	if err := db.Where("target_type = ? AND target_id = ? AND status = ?", targetType, strconv.FormatUint(targetID, 10), "pending").Find(&reports).Error; err != nil {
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

// ResolvePendingTargetReportsByAI resolves pending reports after AI hides/removes a violating post or comment.
func ResolvePendingTargetReportsByAI(ctx context.Context, targetType string, targetID uint64, reason string) error {
	db := dao.SC.Db.WithContext(ctx)
	ref := strconv.FormatUint(targetID, 10)
	var reports []model.Report
	if err := db.Where("target_type = ? AND target_id = ? AND status = ?", targetType, ref, "pending").Find(&reports).Error; err != nil {
		return err
	}
	if len(reports) == 0 {
		return nil
	}
	now := time.Now().UTC()
	for _, rpt := range reports {
		if err := db.Create(&model.ReportAction{
			ReportID: rpt.ID,
			ActorID:  0,
			Action:   "hidden",
			Reason:   reason,
		}).Error; err != nil {
			return err
		}
	}
	return db.Model(&model.Report{}).
		Where("target_type = ? AND target_id = ? AND status = ?", targetType, ref, "pending").
		Updates(map[string]any{
			"status":      "resolved",
			"resolution":  reason,
			"resolved_by": uint64(0),
			"resolved_at": now,
		}).Error
}

// ApplyPostAITakedownTransaction hides a published post on high-confidence AI/rule violation.
func ApplyPostAITakedownTransaction(ctx context.Context, postID, version uint64, reason string) error {
	return dao.SC.Db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var post model.Post
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("post_id = ?", postID).First(&post).Error; err != nil {
			return err
		}
		if post.DeletedAt.Valid || post.Version != version || post.Status != "published" {
			return ErrPostConflict
		}
		if err := tx.Model(&post).Updates(map[string]any{
			"status":  "hidden",
			"version": gorm.Expr("version + 1"),
		}).Error; err != nil {
			return err
		}
		ref := strconv.FormatUint(postID, 10)
		var reports []model.Report
		if err := tx.Where("target_type = ? AND target_id = ? AND status = ?", "post", ref, "pending").Find(&reports).Error; err != nil {
			return err
		}
		now := time.Now().UTC()
		for _, rpt := range reports {
			if err := tx.Create(&model.ReportAction{
				ReportID: rpt.ID,
				ActorID:  0,
				Action:   "hidden",
				Reason:   reason,
			}).Error; err != nil {
				return err
			}
		}
		if len(reports) > 0 {
			if err := tx.Model(&model.Report{}).
				Where("target_type = ? AND target_id = ? AND status = ?", "post", ref, "pending").
				Updates(map[string]any{
					"status":      "resolved",
					"resolution":  reason,
					"resolved_by": uint64(0),
					"resolved_at": now,
				}).Error; err != nil {
				return err
			}
		}
		return QueueNotification(tx, fmt.Sprintf("post.takedown:%d:%d", postID, version), "post.review", "post", postID, 0, post.OwnerID)
	})
}

// RecordCommentAIEscalation records an AI needs_human review note while leaving comment audit_status pending.
func RecordCommentAIEscalation(ctx context.Context, commentID, version uint64, reason string) error {
	return dao.SC.Db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		c, err := lockComment(tx, commentID, false)
		if err != nil {
			return err
		}
		if c.Version != version || c.AuditStatus != "pending" {
			return ErrCommentConflict
		}
		var existing int64
		if err := tx.Model(&model.CommentReview{}).
			Where("comment_id = ? AND version = ? AND actor_id = 0 AND action = ?", commentID, version, "needs_human").
			Count(&existing).Error; err != nil {
			return err
		}
		if existing > 0 {
			return nil
		}
		return recordCommentReview(tx, c, 0, "needs_human", reason)
	})
}
