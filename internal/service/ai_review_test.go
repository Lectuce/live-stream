package service

import (
	"context"
	"errors"
	"testing"

	"live-stream/internal/aireview"
	"live-stream/internal/model"
)

type stubVideoReviewer struct {
	called    bool
	lastInput aireview.ReviewInput
	result    aireview.ReviewResult
	err       error
}

func (s *stubVideoReviewer) ReviewVideo(_ context.Context, input aireview.ReviewInput) (aireview.ReviewResult, error) {
	s.called = true
	s.lastInput = input
	return s.result, s.err
}

func basePendingDraftVideo() *model.Video {
	return &model.Video{
		VideoID:        101,
		OwnerID:        7,
		Title:          "Normal test video",
		Description:    "Everyday vlog",
		Category:       "life",
		MediaFile:      "101.mp4",
		DurationMS:     12000,
		ProcessStatus:  "ready",
		PublishStatus:  "draft",
		AuditStatus:    "pending",
		ContentVersion: 2,
	}
}

func defaultTestReviewConfig() model.AIReviewConfig {
	return model.AIReviewConfig{
		Enabled:          true,
		RuleVersion:      "v1",
		MaxFrames:        4,
		MaxRetries:       2,
		PassConfidence:   0.90,
		RejectConfidence: 0.85,
	}
}

func TestProcessVideoReviewJobDecisions(t *testing.T) {
	ctx := context.Background()
	cfg := defaultTestReviewConfig()

	t.Run("low-risk approved auto-passes", func(t *testing.T) {
		reviewer := &stubVideoReviewer{result: aireview.ReviewResult{Decision: "approved", RiskLevel: "low", Confidence: 0.96, Reason: "合规内容"}}
		var gotType, gotSource, gotRisk string
		var gotReq model.ReviewVideoRequest
		deps := aiReviewDeps{
			loadVideo: func(context.Context, uint64) (*model.Video, error) { return basePendingDraftVideo(), nil },
			applyDecision: func(_ context.Context, _ uint64, reviewerType, source, risk string, req model.ReviewVideoRequest, guard func(*model.Video) error) error {
				if err := guard(basePendingDraftVideo()); err != nil {
					return err
				}
				gotType, gotSource, gotRisk, gotReq = reviewerType, source, risk, req
				return nil
			},
			escalateHuman: func(context.Context, uint64, string, string, string, func(*model.Video) error) error {
				t.Fatal("unexpected escalation")
				return nil
			},
			extractFrames:  func(context.Context, string, uint64, int) ([][]byte, error) { return [][]byte{{1, 2}}, nil },
			checkTextRules: aireview.CheckTextRules,
			videoPath:      func(m string) string { return m },
		}
		status, lastErr, _ := processVideoReviewJobWithDeps(ctx, &model.AIReviewJob{TargetType: "video", TargetID: 101, ContentVersion: 2, TriggerSource: "upload", Attempts: 1}, reviewer, cfg, deps)
		if status != "done" || lastErr != "" || !reviewer.called || gotType != "ai" || gotSource != "upload" || gotRisk != "low" || gotReq.Decision != "approved" {
			t.Fatalf("unexpected result: status=%q err=%q called=%v type=%q source=%q risk=%q req=%+v", status, lastErr, reviewer.called, gotType, gotSource, gotRisk, gotReq)
		}
	})

	t.Run("rejected above threshold records sample", func(t *testing.T) {
		reviewer := &stubVideoReviewer{result: aireview.ReviewResult{Decision: "rejected", RiskLevel: "high", Confidence: 0.91, Reason: "包含违规引流画面"}}
		var gotReq model.ReviewVideoRequest
		var gotSample model.AIReviewFeedbackSample
		deps := aiReviewDeps{
			loadVideo: func(context.Context, uint64) (*model.Video, error) { return basePendingDraftVideo(), nil },
			applyDecision: func(_ context.Context, _ uint64, _, _, _ string, req model.ReviewVideoRequest, _ func(*model.Video) error) error {
				gotReq = req
				return nil
			},
			recordSample:   func(_ context.Context, s model.AIReviewFeedbackSample) error { gotSample = s; return nil },
			escalateHuman:  func(context.Context, uint64, string, string, string, func(*model.Video) error) error { return nil },
			extractFrames:  func(context.Context, string, uint64, int) ([][]byte, error) { return [][]byte{{1}}, nil },
			checkTextRules: aireview.CheckTextRules,
			videoPath:      func(m string) string { return m },
		}
		status, _, _ := processVideoReviewJobWithDeps(ctx, &model.AIReviewJob{TargetType: "video", TargetID: 101, ContentVersion: 2, TriggerSource: "sweep", Attempts: 1}, reviewer, cfg, deps)
		if status != "done" || gotReq.Decision != "rejected" || gotSample.AIDecision != "rejected" || gotSample.AIRiskLevel != "high" {
			t.Fatalf("unexpected result: status=%q req=%+v sample=%+v", status, gotReq, gotSample)
		}
	})

	t.Run("rule blocked skips multimodal model", func(t *testing.T) {
		v := basePendingDraftVideo()
		v.Title = "最新博彩代理返水"
		reviewer := &stubVideoReviewer{}
		var gotType string
		deps := aiReviewDeps{
			loadVideo: func(context.Context, uint64) (*model.Video, error) { return v, nil },
			applyDecision: func(_ context.Context, _ uint64, reviewerType, _, _ string, req model.ReviewVideoRequest, _ func(*model.Video) error) error {
				gotType = reviewerType
				if req.Decision != "rejected" {
					t.Fatalf("expected rejected, got %s", req.Decision)
				}
				return nil
			},
			escalateHuman:  func(context.Context, uint64, string, string, string, func(*model.Video) error) error { return nil },
			extractFrames:  func(context.Context, string, uint64, int) ([][]byte, error) { t.Fatal("should not extract frames"); return nil, nil },
			checkTextRules: aireview.CheckTextRules,
			videoPath:      func(m string) string { return m },
		}
		status, _, _ := processVideoReviewJobWithDeps(ctx, &model.AIReviewJob{TargetType: "video", TargetID: 101, ContentVersion: 2, Attempts: 1}, reviewer, cfg, deps)
		if status != "done" || gotType != "rule" || reviewer.called {
			t.Fatalf("unexpected result: status=%q type=%q called=%v", status, gotType, reviewer.called)
		}
	})

	t.Run("sensitive category and new author escalate even if approved", func(t *testing.T) {
		strictCfg := cfg
		strictCfg.SensitiveCategories = []string{"life"}
		strictCfg.NewAuthorReviewCount = 1
		reviewer := &stubVideoReviewer{result: aireview.ReviewResult{Decision: "approved", RiskLevel: "low", Confidence: 0.99, Reason: "画面正常"}}
		var escalatedReason string
		deps := aiReviewDeps{
			loadVideo:      func(context.Context, uint64) (*model.Video, error) { return basePendingDraftVideo(), nil },
			countPublished: func(context.Context, uint64) (int64, error) { return 0, nil },
			applyDecision:  func(context.Context, uint64, string, string, string, model.ReviewVideoRequest, func(*model.Video) error) error { t.Fatal("should escalate"); return nil },
			escalateHuman:  func(_ context.Context, _ uint64, _, _, reason string, _ func(*model.Video) error) error { escalatedReason = reason; return nil },
			extractFrames:  func(context.Context, string, uint64, int) ([][]byte, error) { return [][]byte{{1}}, nil },
			checkTextRules: aireview.CheckTextRules,
			videoPath:      func(m string) string { return m },
		}
		status, _, _ := processVideoReviewJobWithDeps(ctx, &model.AIReviewJob{TargetType: "video", TargetID: 101, ContentVersion: 2, TriggerSource: "upload", Attempts: 1}, reviewer, strictCfg, deps)
		if status != "done" || escalatedReason == "" {
			t.Fatalf("expected escalation for sensitive category/new author, got status=%q reason=%q", status, escalatedReason)
		}
	})

	t.Run("published report rescan triggers takedown on violation", func(t *testing.T) {
		pub := basePendingDraftVideo()
		pub.AuditStatus = "approved"
		pub.PublishStatus = "published"
		reviewer := &stubVideoReviewer{result: aireview.ReviewResult{Decision: "rejected", RiskLevel: "high", Confidence: 0.94, Reason: "举报核实存在违规画面"}}
		var takedownCalled, cacheCleared bool
		deps := aiReviewDeps{
			loadVideo: func(context.Context, uint64) (*model.Video, error) { return pub, nil },
			latestReportReason: func(context.Context, uint64) (uint64, string, error) {
				return 88, "恶意推广", nil
			},
			takedownPublished: func(_ context.Context, _ uint64, reviewerType, source, _, _ string, guard func(*model.Video) error) error {
				if err := guard(pub); err != nil {
					return err
				}
				if reviewerType != "ai" || source != "report" {
					t.Fatalf("unexpected takedown metadata: %s %s", reviewerType, source)
				}
				takedownCalled = true
				return nil
			},
			invalidatePublicCache: func(uint64) { cacheCleared = true },
			extractFrames:         func(context.Context, string, uint64, int) ([][]byte, error) { return [][]byte{{1}}, nil },
			checkTextRules:        aireview.CheckTextRules,
			videoPath:             func(m string) string { return m },
		}
		status, _, _ := processVideoReviewJobWithDeps(ctx, &model.AIReviewJob{TargetType: "video", TargetID: 101, ContentVersion: 2, TriggerSource: "report", Attempts: 1}, reviewer, cfg, deps)
		if status != "done" || !takedownCalled || !cacheCleared || reviewer.lastInput.ReportReason != "恶意推广" {
			t.Fatalf("expected published takedown, got status=%q takedown=%v cache=%v reportReason=%q", status, takedownCalled, cacheCleared, reviewer.lastInput.ReportReason)
		}
	})

	t.Run("stale version short-circuits cleanly", func(t *testing.T) {
		v := basePendingDraftVideo()
		v.ContentVersion = 3
		reviewer := &stubVideoReviewer{}
		deps := aiReviewDeps{
			loadVideo:      func(context.Context, uint64) (*model.Video, error) { return v, nil },
			checkTextRules: aireview.CheckTextRules,
		}
		status, _, _ := processVideoReviewJobWithDeps(ctx, &model.AIReviewJob{TargetType: "video", TargetID: 101, ContentVersion: 2, Attempts: 1}, reviewer, cfg, deps)
		if status != "stale" || reviewer.called {
			t.Fatalf("expected stale without calling reviewer, got status=%q called=%v", status, reviewer.called)
		}
	})

	t.Run("api error retries then escalates to human", func(t *testing.T) {
		reviewer := &stubVideoReviewer{err: errors.New("upstream 503")}
		var escalated bool
		deps := aiReviewDeps{
			loadVideo:      func(context.Context, uint64) (*model.Video, error) { return basePendingDraftVideo(), nil },
			escalateHuman:  func(context.Context, uint64, string, string, string, func(*model.Video) error) error { escalated = true; return nil },
			extractFrames:  func(context.Context, string, uint64, int) ([][]byte, error) { return [][]byte{{1}}, nil },
			checkTextRules: aireview.CheckTextRules,
			videoPath:      func(m string) string { return m },
		}

		status, _, retryAfter := processVideoReviewJobWithDeps(ctx, &model.AIReviewJob{TargetType: "video", TargetID: 101, ContentVersion: 2, TriggerSource: "upload", Attempts: 1}, reviewer, cfg, deps)
		if status != "pending" || retryAfter <= 0 || escalated {
			t.Fatalf("expected retry on attempt 1, got status=%q retry=%v escalated=%v", status, retryAfter, escalated)
		}

		status, _, _ = processVideoReviewJobWithDeps(ctx, &model.AIReviewJob{TargetType: "video", TargetID: 101, ContentVersion: 2, TriggerSource: "upload", Attempts: 3}, reviewer, cfg, deps)
		if status != "failed" || !escalated {
			t.Fatalf("expected human escalation on final failure, got status=%q escalated=%v", status, escalated)
		}
	})
}
