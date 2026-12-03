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
	loadVideo      func(ctx context.Context, videoID uint64) (*model.Video, error)
	applyDecision  func(ctx context.Context, id uint64, reviewerType string, req model.ReviewVideoRequest, guard func(*model.Video) error) error
	escalateHuman  func(ctx context.Context, id uint64, reason string, guard func(*model.Video) error) error
	extractFrames  func(ctx context.Context, videoPath string, durationMS uint64, maxFrames int) ([][]byte, error)
	checkTextRules func(title, description string) (bool, string)
	videoPath      func(mediaFile string) string
}

func defaultAIReviewDeps() aiReviewDeps {
	return aiReviewDeps{
		loadVideo: repo.FindVideoForAIReview,
		applyDecision: func(ctx context.Context, id uint64, reviewerType string, req model.ReviewVideoRequest, guard func(*model.Video) error) error {
			return repo.ApplyVideoReviewTransaction(ctx, id, 0, reviewerType, req, guard)
		},
		escalateHuman:  repo.RecordAIHumanEscalation,
		extractFrames:  aireview.ExtractVideoFrames,
		checkTextRules: aireview.CheckTextRules,
		videoPath: func(mediaFile string) string {
			dir, err := VideoStorageDir()
			if err != nil {
				dir = "storage/videos"
			}
			return filepath.Join(dir, filepath.Base(mediaFile))
		},
	}
}

// StartVideoAIReviewWorkers polls ai_review_jobs and runs Phase 1 video moderation until ctx is canceled.
func StartVideoAIReviewWorkers(ctx context.Context) {
	cfg := config.AIReviewSettings()
	if !cfg.Enabled {
		return
	}
	var reviewer aireview.VideoReviewer
	if strings.TrimSpace(cfg.APIKey) != "" {
		r, err := aireview.NewAnthropicReviewer(cfg)
		if err != nil {
			log.Printf("ai video review client disabled (escalating non-rule items to human): %v", err)
		} else {
			reviewer = r
		}
	} else {
		log.Printf("ai video review enabled without API key: only local text rules will auto-reject; remaining videos escalate to human review")
	}

	workers := max(1, cfg.Workers)
	pollInterval := time.Duration(max(200, cfg.PollMilliseconds)) * time.Millisecond
	log.Printf("ai video review workers started: workers=%d model=%s fallback=%s base_url=%q has_key=%t max_frames=%d",
		workers, cfg.Model, cfg.FallbackModel, cfg.BaseURL, reviewer != nil, cfg.MaxFrames)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			runVideoAIReviewWorker(ctx, reviewer, cfg, pollInterval)
		}()
	}
	wg.Wait()
}

func runVideoAIReviewWorker(ctx context.Context, reviewer aireview.VideoReviewer, cfg model.AIReviewConfig, pollInterval time.Duration) {
	deps := defaultAIReviewDeps()
	for ctx.Err() == nil {
		job, err := repo.ClaimAIReviewJob(ctx)
		if err != nil {
			if !errors.Is(err, gorm.ErrRecordNotFound) && ctx.Err() == nil {
				log.Printf("claim ai review job error: %v", err)
			}
			sleepWithContext(ctx, pollInterval)
			continue
		}

		nextStatus, lastErr, retryAfter := processVideoReviewJobWithDeps(ctx, job, reviewer, cfg, deps)
		if lastErr != "" {
			log.Printf("ai video review job id=%d video=%d ver=%d attempt=%d status=%s err=%s",
				job.ID, job.TargetID, job.ContentVersion, job.Attempts, nextStatus, lastErr)
		} else {
			log.Printf("ai video review job id=%d video=%d ver=%d status=%s",
				job.ID, job.TargetID, job.ContentVersion, nextStatus)
		}
		finishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		if err := repo.FinishAIReviewJob(finishCtx, job, nextStatus, lastErr, retryAfter); err != nil {
			log.Printf("finish ai review job %d error: %v", job.ID, err)
		}
		cancel()
	}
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

func processVideoReviewJobWithDeps(ctx context.Context, job *model.AIReviewJob, reviewer aireview.VideoReviewer, cfg model.AIReviewConfig, deps aiReviewDeps) (string, string, time.Duration) {
	if job == nil || job.TargetType != "video" {
		return "stale", "", 0
	}
	guard := func(v *model.Video) error { return checkReviewVersion(v, job.ContentVersion) }

	video, err := deps.loadVideo(ctx, job.TargetID)
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return "stale", "", 0
		}
		return retryOrFailJob(ctx, job, cfg, deps, err, "", nil)
	}
	if err := guard(video); err != nil {
		return "stale", "", 0
	}

	if blocked, reason := deps.checkTextRules(video.Title, video.Description); blocked {
		req := model.ReviewVideoRequest{ContentVersion: job.ContentVersion, Decision: "rejected", Reason: truncateRunes(reason, 1000)}
		return commitDecisionOrRetry(ctx, job, cfg, deps, "rule", req, guard)
	}

	if reviewer == nil {
		return escalateToHuman(ctx, job.TargetID, "AI 审核未配置可用模型密钥，已转交人工审核", guard, deps, "failed", "missing AI review API key")
	}

	maxFrames := cfg.MaxFrames
	if maxFrames <= 0 {
		maxFrames = 6
	}
	frames, err := deps.extractFrames(ctx, deps.videoPath(video.MediaFile), video.DurationMS, maxFrames)
	if err != nil {
		return retryOrFailJob(ctx, job, cfg, deps, err, "AI 视频抽帧失败，已转交人工审核", guard)
	}

	res, err := reviewer.ReviewVideo(ctx, aireview.ReviewInput{
		VideoID:     video.VideoID,
		Title:       video.Title,
		Description: video.Description,
		Category:    video.Category,
		DurationMS:  video.DurationMS,
		Frames:      frames,
	})
	if err != nil {
		return retryOrFailJob(ctx, job, cfg, deps, err, "AI 审核服务暂不可用，已转交人工审核", guard)
	}

	passThreshold := cfg.PassConfidence
	if passThreshold <= 0 {
		passThreshold = 0.90
	}
	rejectThreshold := cfg.RejectConfidence
	if rejectThreshold <= 0 {
		rejectThreshold = 0.85
	}

	switch {
	case res.Decision == "approved" && res.Confidence >= passThreshold:
		req := model.ReviewVideoRequest{ContentVersion: job.ContentVersion, Decision: "approved", Reason: ""}
		return commitDecisionOrRetry(ctx, job, cfg, deps, "ai", req, guard)
	case res.Decision == "rejected" && res.Confidence >= rejectThreshold:
		reason := strings.TrimSpace(res.Reason)
		if reason == "" {
			reason = "AI 审核检测到违规风险"
		}
		req := model.ReviewVideoRequest{ContentVersion: job.ContentVersion, Decision: "rejected", Reason: truncateRunes(reason, 1000)}
		return commitDecisionOrRetry(ctx, job, cfg, deps, "ai", req, guard)
	default:
		reason := strings.TrimSpace(res.Reason)
		if reason == "" {
			reason = "AI 置信度不足，已转交人工复审"
		}
		return escalateToHuman(ctx, job.TargetID, truncateRunes(reason, 1000), guard, deps, "done", "")
	}
}

func commitDecisionOrRetry(ctx context.Context, job *model.AIReviewJob, cfg model.AIReviewConfig, deps aiReviewDeps, reviewerType string, req model.ReviewVideoRequest, guard func(*model.Video) error) (string, string, time.Duration) {
	if err := deps.applyDecision(ctx, job.TargetID, reviewerType, req, guard); err != nil {
		if isStaleReviewErr(err) {
			return "stale", "", 0
		}
		return retryOrFailJob(ctx, job, cfg, deps, err, "", nil)
	}
	return "done", "", 0
}

func escalateToHuman(ctx context.Context, videoID uint64, reason string, guard func(*model.Video) error, deps aiReviewDeps, terminalStatus, terminalErr string) (string, string, time.Duration) {
	if err := deps.escalateHuman(ctx, videoID, reason, guard); err != nil && isStaleReviewErr(err) {
		return "stale", "", 0
	}
	return terminalStatus, terminalErr, 0
}

func retryOrFailJob(ctx context.Context, job *model.AIReviewJob, cfg model.AIReviewConfig, deps aiReviewDeps, cause error, escalateReason string, guard func(*model.Video) error) (string, string, time.Duration) {
	maxAttempts := max(1, cfg.MaxRetries+1)
	if job.Attempts < maxAttempts {
		delay := time.Duration(1<<min(max(job.Attempts, 1), 5)) * 2 * time.Second
		return "pending", cause.Error(), delay
	}
	if escalateReason != "" && guard != nil {
		return escalateToHuman(ctx, job.TargetID, escalateReason, guard, deps, "failed", cause.Error())
	}
	return "failed", cause.Error(), 0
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
