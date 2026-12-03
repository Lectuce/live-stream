package service

import (
	"context"
	"errors"
	"log"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"gorm.io/gorm"
	"live-stream/internal/aireview"
	"live-stream/internal/config"
	"live-stream/internal/model"
	"live-stream/internal/repo"
)

type aiReviewDeps struct {
	loadVideo              func(ctx context.Context, videoID uint64) (*model.Video, error)
	applyDecision          func(ctx context.Context, id uint64, reviewerType, triggerSource, riskLevel string, req model.ReviewVideoRequest, guard func(*model.Video) error) error
	escalateHuman          func(ctx context.Context, id uint64, triggerSource, riskLevel, reason string, guard func(*model.Video) error) error
	takedownPublished      func(ctx context.Context, id uint64, reviewerType, triggerSource, riskLevel, reason string, guard func(*model.Video) error) error
	recordPublishedReview  func(ctx context.Context, id uint64, reviewerType, triggerSource, riskLevel, decision, reason string) error
	createInspectionReport func(ctx context.Context, videoID uint64, reason string) error
	annotateReports        func(ctx context.Context, videoID uint64, note string) error
	latestReportReason     func(ctx context.Context, videoID uint64) (uint64, string, error)
	countPublished         func(ctx context.Context, ownerID uint64) (int64, error)
	recordSample           func(ctx context.Context, sample model.AIReviewFeedbackSample) error
	invalidatePublicCache  func(videoID uint64)
	extractFrames          func(ctx context.Context, videoPath string, durationMS uint64, maxFrames int) ([][]byte, error)
	checkTextRules         func(title, description string) (bool, string)
	videoPath              func(mediaFile string) string
}

func defaultAIReviewDeps() aiReviewDeps {
	return aiReviewDeps{
		loadVideo: repo.FindVideoForAIReview,
		applyDecision: func(ctx context.Context, id uint64, reviewerType, triggerSource, riskLevel string, req model.ReviewVideoRequest, guard func(*model.Video) error) error {
			return repo.ApplyVideoReviewTransaction(ctx, id, 0, reviewerType, triggerSource, riskLevel, req, guard)
		},
		escalateHuman:          repo.RecordAIHumanEscalation,
		takedownPublished:      repo.ApplyPublishedAITakedownTransaction,
		recordPublishedReview:  repo.RecordPublishedAIReview,
		createInspectionReport: repo.CreateSystemInspectionReport,
		annotateReports:        repo.AnnotateVideoReportsByAI,
		latestReportReason:     repo.LatestPendingVideoReport,
		countPublished:         repo.CountAuthorPublishedVideos,
		recordSample:           repo.UpsertAIReviewSample,
		invalidatePublicCache:  InvalidatePublicVideoCache,
		extractFrames:          aireview.ExtractVideoFrames,
		checkTextRules:         aireview.CheckTextRules,
		videoPath: func(mediaFile string) string {
			dir, err := VideoStorageDir()
			if err != nil {
				dir = "storage/videos"
			}
			return filepath.Join(dir, filepath.Base(mediaFile))
		},
	}
}

// StartVideoAIReviewWorkers starts the worker pool and periodic backlog/rescan sweeper until ctx is canceled.
func StartVideoAIReviewWorkers(ctx context.Context) {
	cfg := config.AIReviewSettings()
	if !cfg.Enabled {
		return
	}
	var (
		videoReviewer   aireview.VideoReviewer
		postReviewer    aireview.PostReviewer
		commentReviewer aireview.CommentReviewer
	)
	if strings.TrimSpace(cfg.APIKey) != "" {
		r, err := aireview.NewAnthropicReviewer(cfg)
		if err != nil {
			log.Printf("ai review client disabled (escalating non-rule items to human): %v", err)
		} else {
			videoReviewer = r
			postReviewer = r
			commentReviewer = r
		}
	} else {
		log.Printf("ai review enabled without API key: only local text rules will auto-reject; remaining items escalate to human review")
	}

	workers := max(1, cfg.Workers)
	pollInterval := time.Duration(max(200, cfg.PollMilliseconds)) * time.Millisecond
	log.Printf("ai review workers started: workers=%d model=%s fallback=%s base_url=%q has_key=%t rule_ver=%s sweep_sec=%d pending_after=%ds rescan_published=%t",
		workers, cfg.Model, cfg.FallbackModel, cfg.BaseURL, videoReviewer != nil, cfg.RuleVersion, cfg.SweepIntervalSeconds, cfg.PendingAfterSeconds, cfg.RescanPublishedEnabled)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			runAIReviewWorker(ctx, videoReviewer, postReviewer, commentReviewer, cfg, pollInterval)
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		runVideoAIReviewSweeper(ctx, cfg)
	}()
	wg.Wait()
}

func runVideoAIReviewSweeper(ctx context.Context, cfg model.AIReviewConfig) {
	interval := time.Duration(max(5, cfg.SweepIntervalSeconds)) * time.Second
	pendingAfter := time.Duration(max(0, cfg.PendingAfterSeconds)) * time.Second
	failedCooldown := time.Duration(max(30, cfg.FailedRetrySeconds)) * time.Second

	sleepWithContext(ctx, 3*time.Second)
	for ctx.Err() == nil {
		if pendingCount, err := repo.SweepPendingVideoAIReviews(ctx, pendingAfter, failedCooldown, 50); err != nil && ctx.Err() == nil {
			log.Printf("sweep pending video ai reviews error: %v", err)
		} else if pendingCount > 0 {
			log.Printf("sweep pending video ai reviews enqueued=%d", pendingCount)
		}
		if commentCount, err := repo.SweepPendingCommentAIReviews(ctx, pendingAfter, failedCooldown, 50); err != nil && ctx.Err() == nil {
			log.Printf("sweep pending comment ai reviews error: %v", err)
		} else if commentCount > 0 {
			log.Printf("sweep pending comment ai reviews enqueued=%d", commentCount)
		}
		if cfg.RescanPublishedEnabled {
			if pubCount, err := repo.SweepPublishedVideoRescans(ctx, cfg.RuleVersion, 20); err != nil && ctx.Err() == nil {
				log.Printf("sweep published video rescans error: %v", err)
			} else if pubCount > 0 {
				log.Printf("sweep published video rescans enqueued=%d rule_ver=%s", pubCount, cfg.RuleVersion)
			}
			if postCount, err := repo.SweepPublishedPostRescans(ctx, cfg.RuleVersion, 20); err != nil && ctx.Err() == nil {
				log.Printf("sweep published post rescans error: %v", err)
			} else if postCount > 0 {
				log.Printf("sweep published post rescans enqueued=%d rule_ver=%s", postCount, cfg.RuleVersion)
			}
			if commentRescanCount, err := repo.SweepApprovedCommentRescans(ctx, cfg.RuleVersion, 30); err != nil && ctx.Err() == nil {
				log.Printf("sweep approved comment rescans error: %v", err)
			} else if commentRescanCount > 0 {
				log.Printf("sweep approved comment rescans enqueued=%d rule_ver=%s", commentRescanCount, cfg.RuleVersion)
			}
		}
		sleepWithContext(ctx, interval)
	}
}

func runAIReviewWorker(ctx context.Context, videoReviewer aireview.VideoReviewer, postReviewer aireview.PostReviewer, commentReviewer aireview.CommentReviewer, cfg model.AIReviewConfig, pollInterval time.Duration) {
	deps := defaultAIReviewDeps()
	communityDeps := defaultAICommunityReviewDeps()
	for ctx.Err() == nil {
		job, err := repo.ClaimAIReviewJob(ctx)
		if err != nil {
			if !errors.Is(err, gorm.ErrRecordNotFound) && ctx.Err() == nil {
				log.Printf("claim ai review job error: %v", err)
			}
			sleepWithContext(ctx, pollInterval)
			continue
		}

		var (
			nextStatus string
			lastErr    string
			retryAfter time.Duration
		)
		switch job.TargetType {
		case "post":
			nextStatus, lastErr, retryAfter = processPostReviewJobWithDeps(ctx, job, postReviewer, cfg, communityDeps)
		case "comment":
			nextStatus, lastErr, retryAfter = processCommentReviewJobWithDeps(ctx, job, commentReviewer, cfg, communityDeps)
		default:
			nextStatus, lastErr, retryAfter = processVideoReviewJobWithDeps(ctx, job, videoReviewer, cfg, deps)
		}
		if lastErr != "" {
			log.Printf("ai review job id=%d type=%s target=%d ver=%d source=%s attempt=%d status=%s err=%s",
				job.ID, job.TargetType, job.TargetID, job.ContentVersion, job.TriggerSource, job.Attempts, nextStatus, lastErr)
		} else {
			log.Printf("ai review job id=%d type=%s target=%d ver=%d source=%s status=%s",
				job.ID, job.TargetType, job.TargetID, job.ContentVersion, job.TriggerSource, nextStatus)
		}
		finishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		if err := repo.FinishAIReviewJob(finishCtx, job, nextStatus, lastErr, retryAfter); err != nil {
			log.Printf("finish ai review job %d error: %v", job.ID, err)
		}
		cancel()
	}
}

// EnqueueReportVideoAIReview triggers an asynchronous AI re-review when a user reports a video.
func EnqueueReportVideoAIReview(ctx context.Context, videoID uint64) error {
	if !config.AIReviewSettings().Enabled {
		return nil
	}
	v, err := repo.FindVideoForAIReview(ctx, videoID)
	if err != nil || v.DeletedAt.Valid || v.ProcessStatus != "ready" || v.MediaFile == "" {
		return err
	}
	return repo.EnqueueVideoAIReview(ctx, v.VideoID, v.ContentVersion, "report", "", 0)
}

// TriggerVideoAIRescan immediately backfills unreviewed drafts/comments and scans published content under the current rule version.
func TriggerVideoAIRescan(ctx context.Context) (int64, int64, error) {
	cfg := config.AIReviewSettings()
	pendingCount, err := repo.SweepPendingVideoAIReviews(ctx, 0, 0, 100)
	if err != nil {
		return pendingCount, 0, err
	}
	commentPending, err := repo.SweepPendingCommentAIReviews(ctx, 0, 0, 100)
	pendingCount += commentPending
	if err != nil {
		return pendingCount, 0, err
	}
	pubCount, err := repo.SweepPublishedVideoRescans(ctx, cfg.RuleVersion, 100)
	if err != nil {
		return pendingCount, pubCount, err
	}
	postCount, err := repo.SweepPublishedPostRescans(ctx, cfg.RuleVersion, 100)
	pubCount += postCount
	if err != nil {
		return pendingCount, pubCount, err
	}
	commentPub, err := repo.SweepApprovedCommentRescans(ctx, cfg.RuleVersion, 100)
	pubCount += commentPub
	return pendingCount, pubCount, err
}

func sleepWithContext(ctx context.Context, d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

// ProcessVideoReviewJob runs one claimed video AI review job using configured dependencies.
func ProcessVideoReviewJob(ctx context.Context, job *model.AIReviewJob, reviewer aireview.VideoReviewer, cfg model.AIReviewConfig) (string, string, time.Duration) {
	return processVideoReviewJobWithDeps(ctx, job, reviewer, cfg, defaultAIReviewDeps())
}

func checkPublishedReviewVersion(v *model.Video, version uint64) error {
	if v.DeletedAt.Valid || v.ContentVersion != version || v.PublishStatus != "published" || v.AuditStatus != "approved" || v.ProcessStatus != "ready" || v.MediaFile == "" {
		return ErrReviewConflict
	}
	return nil
}

func processVideoReviewJobWithDeps(ctx context.Context, job *model.AIReviewJob, reviewer aireview.VideoReviewer, cfg model.AIReviewConfig, deps aiReviewDeps) (string, string, time.Duration) {
	if job == nil || job.TargetType != "video" {
		return "stale", "", 0
	}
	source := strings.TrimSpace(job.TriggerSource)
	if source == "" {
		source = "upload"
	}

	video, err := deps.loadVideo(ctx, job.TargetID)
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return "stale", "", 0
		}
		return retryOrFailJob(ctx, job, cfg, deps, source, err, "", nil)
	}

	isPublishedFlow := (source == "report" || source == "rescan") && video.PublishStatus == "published"
	var guard func(*model.Video) error
	if isPublishedFlow {
		guard = func(v *model.Video) error { return checkPublishedReviewVersion(v, job.ContentVersion) }
	} else {
		guard = func(v *model.Video) error { return checkReviewVersion(v, job.ContentVersion) }
	}
	if err := guard(video); err != nil {
		return "stale", "", 0
	}

	if blocked, reason := deps.checkTextRules(video.Title, video.Description); blocked {
		reason = truncateRunes(reason, 1000)
		if isPublishedFlow {
			return commitPublishedTakedown(ctx, job, cfg, deps, "rule", source, "high", reason, 1.0, guard)
		}
		req := model.ReviewVideoRequest{ContentVersion: job.ContentVersion, Decision: "rejected", Reason: reason}
		return commitDraftDecisionOrRetry(ctx, job, cfg, deps, "rule", source, "high", 1.0, req, guard)
	}

	if reviewer == nil {
		if isPublishedFlow {
			if source == "report" && deps.annotateReports != nil {
				_ = deps.annotateReports(ctx, video.VideoID, "[AI复审跳过] 未配置模型密钥，保留人工核查")
			}
			return "failed", "missing AI review API key", 0
		}
		return escalateToHuman(ctx, job.TargetID, source, "medium", "AI 审核未配置可用模型密钥，已转交人工审核", guard, deps, "failed", "missing AI review API key")
	}

	maxFrames := cfg.MaxFrames
	if maxFrames <= 0 {
		maxFrames = 6
	}
	frames, err := deps.extractFrames(ctx, deps.videoPath(video.MediaFile), video.DurationMS, maxFrames)
	if err != nil {
		return retryOrFailJob(ctx, job, cfg, deps, source, err, "AI 视频抽帧失败，已转交人工审核", guard)
	}

	var publishedCount int64
	if deps.countPublished != nil {
		publishedCount, _ = deps.countPublished(ctx, video.OwnerID)
	}
	var reportReason string
	if source == "report" && deps.latestReportReason != nil {
		_, reportReason, _ = deps.latestReportReason(ctx, video.VideoID)
	}

	res, err := reviewer.ReviewVideo(ctx, aireview.ReviewInput{
		VideoID:         video.VideoID,
		Title:           video.Title,
		Description:     video.Description,
		Category:        video.Category,
		DurationMS:      video.DurationMS,
		Frames:          frames,
		TriggerSource:   source,
		ReportReason:    reportReason,
		AuthorPublished: publishedCount,
	})
	if err != nil {
		return retryOrFailJob(ctx, job, cfg, deps, source, err, "AI 审核服务暂不可用，已转交人工审核", guard)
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

	if isPublishedFlow {
		return handlePublishedAIResult(ctx, job, cfg, deps, source, res, riskLevel, rejectThreshold, passThreshold, guard)
	}

	switch {
	case res.Decision == "rejected" && res.Confidence >= rejectThreshold:
		reason := nonEmptyReason(res.Reason, "AI 审核检测到违规风险")
		req := model.ReviewVideoRequest{ContentVersion: job.ContentVersion, Decision: "rejected", Reason: truncateRunes(reason, 1000)}
		return commitDraftDecisionOrRetry(ctx, job, cfg, deps, "ai", source, "high", res.Confidence, req, guard)
	case res.Decision == "approved" && riskLevel == "low" && res.Confidence >= passThreshold && !isSensitiveCategory(cfg, video.Category) && !isNewAuthor(cfg, publishedCount):
		req := model.ReviewVideoRequest{ContentVersion: job.ContentVersion, Decision: "approved", Reason: ""}
		return commitDraftDecisionOrRetry(ctx, job, cfg, deps, "ai", source, "low", res.Confidence, req, guard)
	default:
		reason := buildEscalationReason(cfg, video.Category, publishedCount, res)
		escalateRisk := riskLevel
		if escalateRisk == "low" {
			escalateRisk = "medium"
		}
		recordSampleBestEffort(ctx, deps, model.AIReviewFeedbackSample{
			VideoID:        job.TargetID,
			ContentVersion: job.ContentVersion,
			TriggerSource:  source,
			AIDecision:     "needs_human",
			AIRiskLevel:    escalateRisk,
			AIConfidence:   res.Confidence,
			AIReason:       truncateRunes(reason, 1000),
		})
		return escalateToHuman(ctx, job.TargetID, source, escalateRisk, truncateRunes(reason, 1000), guard, deps, "done", "")
	}
}

func handlePublishedAIResult(ctx context.Context, job *model.AIReviewJob, cfg model.AIReviewConfig, deps aiReviewDeps, source string, res aireview.ReviewResult, riskLevel string, rejectThreshold, passThreshold float64, guard func(*model.Video) error) (string, string, time.Duration) {
	if res.Decision == "rejected" && res.Confidence >= rejectThreshold {
		reason := truncateRunes(nonEmptyReason(res.Reason, "AI 巡查/举报复审检测到违规风险"), 1000)
		return commitPublishedTakedown(ctx, job, cfg, deps, "ai", source, "high", reason, res.Confidence, guard)
	}
	if res.Decision == "approved" && riskLevel == "low" && res.Confidence >= passThreshold {
		if deps.recordPublishedReview != nil {
			_ = deps.recordPublishedReview(ctx, job.TargetID, "ai", source, "low", "approved", truncateRunes(res.Reason, 1000))
		}
		if source == "report" && deps.annotateReports != nil {
			_ = deps.annotateReports(ctx, job.TargetID, "[AI复审低风险] "+truncateRunes(nonEmptyReason(res.Reason, "初筛未见明显违规，请人工最终确认"), 300))
		}
		return "done", "", 0
	}
	reason := truncateRunes(nonEmptyReason(res.Reason, "AI 复审发现疑似风险，请人工核查"), 1000)
	if riskLevel == "low" {
		riskLevel = "medium"
	}
	if deps.recordPublishedReview != nil {
		_ = deps.recordPublishedReview(ctx, job.TargetID, "ai", source, riskLevel, "needs_human", reason)
	}
	if source == "report" && deps.annotateReports != nil {
		_ = deps.annotateReports(ctx, job.TargetID, "[AI复审标红] "+truncateRunes(reason, 300))
	} else if source == "rescan" && deps.createInspectionReport != nil {
		_ = deps.createInspectionReport(ctx, job.TargetID, "[AI历史回扫标红] "+truncateRunes(reason, 400))
	}
	recordSampleBestEffort(ctx, deps, model.AIReviewFeedbackSample{
		VideoID:        job.TargetID,
		ContentVersion: job.ContentVersion,
		TriggerSource:  source,
		AIDecision:     "needs_human",
		AIRiskLevel:    riskLevel,
		AIConfidence:   res.Confidence,
		AIReason:       reason,
	})
	return "done", "", 0
}

func commitPublishedTakedown(ctx context.Context, job *model.AIReviewJob, cfg model.AIReviewConfig, deps aiReviewDeps, reviewerType, source, riskLevel, reason string, confidence float64, guard func(*model.Video) error) (string, string, time.Duration) {
	if deps.takedownPublished == nil {
		return "failed", "takedown handler not configured", 0
	}
	if err := deps.takedownPublished(ctx, job.TargetID, reviewerType, source, riskLevel, reason, guard); err != nil {
		if isStaleReviewErr(err) {
			return "stale", "", 0
		}
		return retryOrFailJob(ctx, job, cfg, deps, source, err, "", nil)
	}
	if deps.invalidatePublicCache != nil {
		deps.invalidatePublicCache(job.TargetID)
	}
	recordSampleBestEffort(ctx, deps, model.AIReviewFeedbackSample{
		VideoID:        job.TargetID,
		ContentVersion: job.ContentVersion,
		TriggerSource:  source,
		AIDecision:     "rejected",
		AIRiskLevel:    riskLevel,
		AIConfidence:   confidence,
		AIReason:       reason,
	})
	return "done", "", 0
}

func commitDraftDecisionOrRetry(ctx context.Context, job *model.AIReviewJob, cfg model.AIReviewConfig, deps aiReviewDeps, reviewerType, source, riskLevel string, confidence float64, req model.ReviewVideoRequest, guard func(*model.Video) error) (string, string, time.Duration) {
	if err := deps.applyDecision(ctx, job.TargetID, reviewerType, source, riskLevel, req, guard); err != nil {
		if isStaleReviewErr(err) {
			return "stale", "", 0
		}
		return retryOrFailJob(ctx, job, cfg, deps, source, err, "", nil)
	}
	if req.Decision == "rejected" {
		recordSampleBestEffort(ctx, deps, model.AIReviewFeedbackSample{
			VideoID:        job.TargetID,
			ContentVersion: job.ContentVersion,
			TriggerSource:  source,
			AIDecision:     "rejected",
			AIRiskLevel:    riskLevel,
			AIConfidence:   confidence,
			AIReason:       req.Reason,
		})
	}
	return "done", "", 0
}

func escalateToHuman(ctx context.Context, videoID uint64, source, riskLevel, reason string, guard func(*model.Video) error, deps aiReviewDeps, terminalStatus, terminalErr string) (string, string, time.Duration) {
	if err := deps.escalateHuman(ctx, videoID, source, riskLevel, reason, guard); err != nil && isStaleReviewErr(err) {
		return "stale", "", 0
	}
	return terminalStatus, terminalErr, 0
}

func retryOrFailJob(ctx context.Context, job *model.AIReviewJob, cfg model.AIReviewConfig, deps aiReviewDeps, source string, cause error, escalateReason string, guard func(*model.Video) error) (string, string, time.Duration) {
	maxAttempts := max(1, cfg.MaxRetries+1)
	if job.Attempts < maxAttempts {
		delay := time.Duration(1<<min(max(job.Attempts, 1), 5)) * 2 * time.Second
		return "pending", cause.Error(), delay
	}
	if escalateReason != "" && guard != nil && source != "rescan" && source != "report" {
		return escalateToHuman(ctx, job.TargetID, source, "medium", escalateReason, guard, deps, "failed", cause.Error())
	}
	return "failed", cause.Error(), 0
}

func isSensitiveCategory(cfg model.AIReviewConfig, category string) bool {
	cat := strings.ToLower(strings.TrimSpace(category))
	for _, sc := range cfg.SensitiveCategories {
		if strings.ToLower(strings.TrimSpace(sc)) == cat && cat != "" {
			return true
		}
	}
	return false
}

func isNewAuthor(cfg model.AIReviewConfig, publishedCount int64) bool {
	return cfg.NewAuthorReviewCount > 0 && publishedCount < int64(cfg.NewAuthorReviewCount)
}

func buildEscalationReason(cfg model.AIReviewConfig, category string, publishedCount int64, res aireview.ReviewResult) string {
	base := nonEmptyReason(res.Reason, "AI 置信度不足，已转交人工复审")
	var prefixes []string
	if isSensitiveCategory(cfg, category) {
		prefixes = append(prefixes, "专审分区复核")
	}
	if isNewAuthor(cfg, publishedCount) {
		prefixes = append(prefixes, "新号首投复核")
	}
	if res.RiskLevel == "medium" || res.RiskLevel == "high" {
		prefixes = append(prefixes, "风险分级标红")
	}
	if len(prefixes) == 0 {
		return base
	}
	return "[" + strings.Join(prefixes, "·") + "] " + base
}

func nonEmptyReason(s, fallback string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return fallback
	}
	return s
}

func recordSampleBestEffort(ctx context.Context, deps aiReviewDeps, sample model.AIReviewFeedbackSample) {
	if deps.recordSample == nil {
		return
	}
	_ = deps.recordSample(ctx, sample)
}

func isStaleReviewErr(err error) bool {
	return errors.Is(err, ErrReviewConflict) || errors.Is(err, gorm.ErrRecordNotFound)
}

func truncateRunes(s string, maxLen int) string {
	s = strings.TrimSpace(s)
	if maxLen <= 0 || utf8.RuneCountInString(s) <= maxLen {
		return s
	}
	runes := []rune(s)
	return string(runes[:maxLen])
}
