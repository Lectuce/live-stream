package service

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"

	"gorm.io/gorm"
	"live-stream/internal/aireview"
	"live-stream/internal/config"
	"live-stream/internal/model"
	"live-stream/internal/repo"
)

type aiCommunityReviewDeps struct {
	loadPost             func(ctx context.Context, postID uint64) (*model.Post, []model.PostImage, error)
	hidePost             func(ctx context.Context, postID, version uint64, reason string) error
	loadComment          func(ctx context.Context, commentID uint64) (*model.Comment, error)
	reviewComment        func(ctx context.Context, commentID uint64, req model.ReviewCommentRequest) error
	escalateComment      func(ctx context.Context, commentID, version uint64, reason string) error
	resolveReports       func(ctx context.Context, targetType string, targetID uint64, reason string) error
	annotateReports      func(ctx context.Context, targetType string, targetID uint64, note string) error
	createInspection     func(ctx context.Context, targetType string, targetID uint64, reason string) error
	latestReportReason   func(ctx context.Context, targetType string, targetID uint64) (uint64, string, error)
	readPostImage        func(filename string) ([]byte, error)
	checkTextRules       func(title, description string) (bool, string)
}

func PostImageStorageDir() string {
	if dir := strings.TrimSpace(os.Getenv("POST_IMAGE_STORAGE_DIR")); dir != "" {
		return dir
	}
	return filepath.Join("storage", "post-images")
}

func defaultAICommunityReviewDeps() aiCommunityReviewDeps {
	return aiCommunityReviewDeps{
		loadPost: repo.FindPostForAIReview,
		hidePost: repo.ApplyPostAITakedownTransaction,
		loadComment: repo.FindCommentForAIReview,
		reviewComment: func(ctx context.Context, commentID uint64, req model.ReviewCommentRequest) error {
			return repo.ReviewComment(ctx, commentID, 0, req)
		},
		escalateComment:    repo.RecordCommentAIEscalation,
		resolveReports:     repo.ResolvePendingTargetReportsByAI,
		annotateReports:    repo.AnnotateTargetReportsByAI,
		createInspection:   repo.CreateSystemReportForTarget,
		latestReportReason: repo.LatestPendingTargetReport,
		readPostImage: func(filename string) ([]byte, error) {
			return os.ReadFile(filepath.Join(PostImageStorageDir(), filepath.Base(filename)))
		},
		checkTextRules: aireview.CheckTextRules,
	}
}

// EnqueuePostAIReview enqueues a post moderation task when AI review is enabled.
func EnqueuePostAIReview(ctx context.Context, postID, version uint64, triggerSource string) error {
	if !config.AIReviewSettings().Enabled || postID == 0 || version == 0 {
		return nil
	}
	return repo.EnqueueTargetAIReview(ctx, "post", postID, version, triggerSource, "", 0)
}

// EnqueueCommentAIReview enqueues a comment moderation task when AI review is enabled.
func EnqueueCommentAIReview(ctx context.Context, commentID, version uint64, triggerSource string) error {
	if !config.AIReviewSettings().Enabled || commentID == 0 || version == 0 {
		return nil
	}
	return repo.EnqueueTargetAIReview(ctx, "comment", commentID, version, triggerSource, "", 0)
}

// EnqueueReportTargetAIReview dispatches an AI re-review job for reported videos, posts, or comments.
func EnqueueReportTargetAIReview(ctx context.Context, targetType string, targetID uint64) error {
	if !config.AIReviewSettings().Enabled || targetID == 0 {
		return nil
	}
	switch targetType {
	case "video":
		return EnqueueReportVideoAIReview(ctx, targetID)
	case "post":
		p, _, err := repo.FindPostForAIReview(ctx, targetID)
		if err != nil || p.DeletedAt.Valid || p.Status != "published" {
			return err
		}
		return repo.EnqueueTargetAIReview(ctx, "post", p.PostID, p.Version, "report", "", 0)
	case "comment":
		c, err := repo.FindCommentForAIReview(ctx, targetID)
		if err != nil || c.DeletedAt != nil || c.AuditStatus != "approved" {
			return err
		}
		return repo.EnqueueTargetAIReview(ctx, "comment", c.ID, c.Version, "report", "", 0)
	default:
		return nil
	}
}

func processPostReviewJobWithDeps(ctx context.Context, job *model.AIReviewJob, reviewer aireview.PostReviewer, cfg model.AIReviewConfig, deps aiCommunityReviewDeps) (string, string, time.Duration) {
	if job == nil || job.TargetType != "post" {
		return "stale", "", 0
	}
	source := strings.TrimSpace(job.TriggerSource)
	if source == "" {
		source = "publish"
	}
	post, images, err := deps.loadPost(ctx, job.TargetID)
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return "stale", "", 0
		}
		return communityRetryOrFail(job, cfg, err)
	}
	if post.DeletedAt.Valid || post.Version != job.ContentVersion || post.Status != "published" {
		return "stale", "", 0
	}

	if blocked, reason := deps.checkTextRules(post.Content, ""); blocked {
		if err := deps.hidePost(ctx, post.PostID, post.Version, truncateRunes(reason, 1000)); err != nil {
			if errors.Is(err, repo.ErrPostConflict) || errors.Is(err, gorm.ErrRecordNotFound) {
				return "stale", "", 0
			}
			return communityRetryOrFail(job, cfg, err)
		}
		return "done", "", 0
	}

	if reviewer == nil {
		if source == "report" && deps.annotateReports != nil {
			_ = deps.annotateReports(ctx, "post", post.PostID, "[AI复审跳过] 未配置模型密钥，保留人工核查")
		}
		return "failed", "missing AI review API key", 0
	}

	var imagePayloads [][]byte
	for i, img := range images {
		if i >= 4 {
			break
		}
		if data, readErr := deps.readPostImage(img.Filename); readErr == nil && len(data) > 0 {
			imagePayloads = append(imagePayloads, data)
		}
	}

	var reportReason string
	if source == "report" && deps.latestReportReason != nil {
		_, reportReason, _ = deps.latestReportReason(ctx, "post", post.PostID)
	}

	res, err := reviewer.ReviewPost(ctx, aireview.PostReviewInput{
		PostID:        post.PostID,
		Content:       post.Content,
		Images:        imagePayloads,
		TriggerSource: source,
		ReportReason:  reportReason,
	})
	if err != nil {
		return communityRetryOrFail(job, cfg, err)
	}

	passThreshold := cfg.PassConfidence
	if passThreshold <= 0 {
		passThreshold = 0.90
	}
	rejectThreshold := cfg.RejectConfidence
	if rejectThreshold <= 0 {
		rejectThreshold = 0.85
	}
	riskLevel := res.RiskLevel
	if riskLevel == "" {
		riskLevel = "low"
	}

	if res.Decision == "rejected" && res.Confidence >= rejectThreshold {
		reason := truncateRunes(nonEmptyReason(res.Reason, "AI 审核检测到动态违规风险"), 1000)
		if err := deps.hidePost(ctx, post.PostID, post.Version, reason); err != nil {
			if errors.Is(err, repo.ErrPostConflict) || errors.Is(err, gorm.ErrRecordNotFound) {
				return "stale", "", 0
			}
			return communityRetryOrFail(job, cfg, err)
		}
		return "done", "", 0
	}
	if res.Decision == "approved" && riskLevel == "low" && res.Confidence >= passThreshold {
		if source == "report" && deps.annotateReports != nil {
			_ = deps.annotateReports(ctx, "post", post.PostID, "[AI复审低风险] "+truncateRunes(nonEmptyReason(res.Reason, "初筛未见明显违规，请人工最终确认"), 300))
		}
		return "done", "", 0
	}

	reason := truncateRunes(nonEmptyReason(res.Reason, "AI 发现动态疑似风险，请人工核查"), 400)
	if source == "report" && deps.annotateReports != nil {
		_ = deps.annotateReports(ctx, "post", post.PostID, "[AI复审标红] "+reason)
	} else if deps.createInspection != nil {
		_ = deps.createInspection(ctx, "post", post.PostID, "[AI机审标红] "+reason)
	}
	return "done", "", 0
}

func processCommentReviewJobWithDeps(ctx context.Context, job *model.AIReviewJob, reviewer aireview.CommentReviewer, cfg model.AIReviewConfig, deps aiCommunityReviewDeps) (string, string, time.Duration) {
	if job == nil || job.TargetType != "comment" {
		return "stale", "", 0
	}
	source := strings.TrimSpace(job.TriggerSource)
	if source == "" {
		source = "create"
	}
	c, err := deps.loadComment(ctx, job.TargetID)
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return "stale", "", 0
		}
		return communityRetryOrFail(job, cfg, err)
	}
	if c.DeletedAt != nil || c.Version != job.ContentVersion {
		return "stale", "", 0
	}
	isLiveFlow := (source == "report" || source == "rescan") && c.AuditStatus == "approved"
	if !isLiveFlow && c.AuditStatus != "pending" {
		return "stale", "", 0
	}

	if blocked, reason := deps.checkTextRules(c.Content, ""); blocked {
		decision := "rejected"
		if isLiveFlow {
			decision = "hidden"
		}
		err := deps.reviewComment(ctx, c.ID, model.ReviewCommentRequest{
			Version:  c.Version,
			Decision: decision,
			Reason:   truncateRunes(reason, 1000),
		})
		if err != nil {
			if isCommentConflictErr(err) {
				return "stale", "", 0
			}
			return communityRetryOrFail(job, cfg, err)
		}
		if isLiveFlow && deps.resolveReports != nil {
			_ = deps.resolveReports(ctx, "comment", c.ID, truncateRunes(reason, 1000))
		}
		return "done", "", 0
	}

	if reviewer == nil {
		if isLiveFlow {
			if source == "report" && deps.annotateReports != nil {
				_ = deps.annotateReports(ctx, "comment", c.ID, "[AI复审跳过] 未配置模型密钥，保留人工核查")
			}
			return "failed", "missing AI review API key", 0
		}
		_ = deps.escalateComment(ctx, c.ID, c.Version, "AI 审核未配置可用模型密钥，已转交人工审核")
		return "failed", "missing AI review API key", 0
	}

	var reportReason string
	if source == "report" && deps.latestReportReason != nil {
		_, reportReason, _ = deps.latestReportReason(ctx, "comment", c.ID)
	}

	res, err := reviewer.ReviewComment(ctx, aireview.CommentReviewInput{
		CommentID:     c.ID,
		TargetType:    c.TargetType,
		TargetID:      c.TargetID,
		Content:       c.Content,
		TriggerSource: source,
		ReportReason:  reportReason,
	})
	if err != nil {
		maxAttempts := max(1, cfg.MaxRetries+1)
		if job.Attempts < maxAttempts {
			return communityRetryOrFail(job, cfg, err)
		}
		if !isLiveFlow && deps.escalateComment != nil {
			_ = deps.escalateComment(ctx, c.ID, c.Version, "AI 审核服务暂不可用，已转交人工审核")
		}
		return "failed", err.Error(), 0
	}

	passThreshold := cfg.PassConfidence
	if passThreshold <= 0 {
		passThreshold = 0.90
	}
	rejectThreshold := cfg.RejectConfidence
	if rejectThreshold <= 0 {
		rejectThreshold = 0.85
	}
	riskLevel := res.RiskLevel
	if riskLevel == "" {
		riskLevel = "low"
	}

	if isLiveFlow {
		if res.Decision == "rejected" && res.Confidence >= rejectThreshold {
			reason := truncateRunes(nonEmptyReason(res.Reason, "AI 复审检测到评论违规风险"), 1000)
			if err := deps.reviewComment(ctx, c.ID, model.ReviewCommentRequest{
				Version:  c.Version,
				Decision: "hidden",
				Reason:   reason,
			}); err != nil {
				if isCommentConflictErr(err) {
					return "stale", "", 0
				}
				return communityRetryOrFail(job, cfg, err)
			}
			if deps.resolveReports != nil {
				_ = deps.resolveReports(ctx, "comment", c.ID, reason)
			}
			return "done", "", 0
		}
		if res.Decision == "approved" && riskLevel == "low" && res.Confidence >= passThreshold {
			if source == "report" && deps.annotateReports != nil {
				_ = deps.annotateReports(ctx, "comment", c.ID, "[AI复审低风险] "+truncateRunes(nonEmptyReason(res.Reason, "初筛未见明显违规，请人工最终确认"), 300))
			}
			return "done", "", 0
		}
		reason := truncateRunes(nonEmptyReason(res.Reason, "AI 发现评论疑似风险，请人工核查"), 400)
		if source == "report" && deps.annotateReports != nil {
			_ = deps.annotateReports(ctx, "comment", c.ID, "[AI复审标红] "+reason)
		} else if source == "rescan" && deps.createInspection != nil {
			_ = deps.createInspection(ctx, "comment", c.ID, "[AI历史回扫标红] "+reason)
		}
		return "done", "", 0
	}

	switch {
	case res.Decision == "approved" && riskLevel == "low" && res.Confidence >= passThreshold:
		if err := deps.reviewComment(ctx, c.ID, model.ReviewCommentRequest{
			Version:  c.Version,
			Decision: "approved",
			Reason:   "",
		}); err != nil {
			if isCommentConflictErr(err) {
				return "stale", "", 0
			}
			return communityRetryOrFail(job, cfg, err)
		}
		return "done", "", 0
	case res.Decision == "rejected" && res.Confidence >= rejectThreshold:
		reason := truncateRunes(nonEmptyReason(res.Reason, "AI 审核检测到评论违规风险"), 1000)
		if err := deps.reviewComment(ctx, c.ID, model.ReviewCommentRequest{
			Version:  c.Version,
			Decision: "rejected",
			Reason:   reason,
		}); err != nil {
			if isCommentConflictErr(err) {
				return "stale", "", 0
			}
			return communityRetryOrFail(job, cfg, err)
		}
		return "done", "", 0
	default:
		reason := truncateRunes(nonEmptyReason(res.Reason, "AI 置信度不足，已转交人工审核"), 1000)
		if err := deps.escalateComment(ctx, c.ID, c.Version, reason); err != nil && isCommentConflictErr(err) {
			return "stale", "", 0
		}
		return "done", "", 0
	}
}

func communityRetryOrFail(job *model.AIReviewJob, cfg model.AIReviewConfig, cause error) (string, string, time.Duration) {
	maxAttempts := max(1, cfg.MaxRetries+1)
	if job.Attempts < maxAttempts {
		delay := time.Duration(1<<min(max(job.Attempts, 1), 5)) * 2 * time.Second
		return "pending", cause.Error(), delay
	}
	return "failed", cause.Error(), 0
}

func isCommentConflictErr(err error) bool {
	return errors.Is(err, repo.ErrCommentConflict) || errors.Is(err, repo.ErrCommentClosed) || errors.Is(err, gorm.ErrRecordNotFound)
}
