package service

import (
	"context"
	"testing"

	"live-stream/internal/aireview"
	"live-stream/internal/model"
)

type stubCommunityReviewer struct {
	postCalled    bool
	commentCalled bool
	result        aireview.ReviewResult
	err           error
}

func (s *stubCommunityReviewer) ReviewPost(_ context.Context, _ aireview.PostReviewInput) (aireview.ReviewResult, error) {
	s.postCalled = true
	return s.result, s.err
}

func (s *stubCommunityReviewer) ReviewComment(_ context.Context, _ aireview.CommentReviewInput) (aireview.ReviewResult, error) {
	s.commentCalled = true
	return s.result, s.err
}

func TestCommunityPostAndCommentReview(t *testing.T) {
	ctx := context.Background()
	cfg := defaultTestReviewConfig()

	t.Run("post violation triggers takedown", func(t *testing.T) {
		reviewer := &stubCommunityReviewer{result: aireview.ReviewResult{Decision: "rejected", RiskLevel: "high", Confidence: 0.94, Reason: "违规广告图片"}}
		var hiddenPost bool
		deps := aiCommunityReviewDeps{
			loadPost: func(context.Context, uint64) (*model.Post, []model.PostImage, error) {
				return &model.Post{PostID: 15, OwnerID: 3, Content: "看图加群", Status: "published", Version: 2},
					[]model.PostImage{{ID: "img1", Filename: "a.jpg"}}, nil
			},
			readPostImage:  func(string) ([]byte, error) { return []byte("jpeg"), nil },
			hidePost:       func(context.Context, uint64, uint64, string) error { hiddenPost = true; return nil },
			checkTextRules: aireview.CheckTextRules,
		}
		status, _, _ := processPostReviewJobWithDeps(ctx, &model.AIReviewJob{TargetType: "post", TargetID: 15, ContentVersion: 2, TriggerSource: "publish", Attempts: 1}, reviewer, cfg, deps)
		if status != "done" || !reviewer.postCalled || !hiddenPost {
			t.Fatalf("expected post takedown, got status=%q called=%v hidden=%v", status, reviewer.postCalled, hiddenPost)
		}
	})

	t.Run("post uncertain creates inspection report", func(t *testing.T) {
		reviewer := &stubCommunityReviewer{result: aireview.ReviewResult{Decision: "uncertain", RiskLevel: "medium", Confidence: 0.62, Reason: "画面疑点"}}
		var reportCreated bool
		deps := aiCommunityReviewDeps{
			loadPost: func(context.Context, uint64) (*model.Post, []model.PostImage, error) {
				return &model.Post{PostID: 16, OwnerID: 3, Content: "普通动态", Status: "published", Version: 1}, nil, nil
			},
			createInspection: func(context.Context, string, uint64, string) error { reportCreated = true; return nil },
			checkTextRules:   aireview.CheckTextRules,
		}
		status, _, _ := processPostReviewJobWithDeps(ctx, &model.AIReviewJob{TargetType: "post", TargetID: 16, ContentVersion: 1, TriggerSource: "publish", Attempts: 1}, reviewer, cfg, deps)
		if status != "done" || !reportCreated {
			t.Fatalf("expected inspection report, got status=%q reportCreated=%v", status, reportCreated)
		}
	})

	t.Run("pending comment low risk auto-approves", func(t *testing.T) {
		reviewer := &stubCommunityReviewer{result: aireview.ReviewResult{Decision: "approved", RiskLevel: "low", Confidence: 0.96, Reason: "正常评论"}}
		var decision string
		deps := aiCommunityReviewDeps{
			loadComment: func(context.Context, uint64) (*model.Comment, error) {
				return &model.Comment{ID: 44, TargetType: "video", TargetID: 9, Content: "很有帮助", AuditStatus: "pending", Version: 1}, nil
			},
			reviewComment: func(_ context.Context, _ uint64, req model.ReviewCommentRequest) error {
				decision = req.Decision
				return nil
			},
			checkTextRules: aireview.CheckTextRules,
		}
		status, _, _ := processCommentReviewJobWithDeps(ctx, &model.AIReviewJob{TargetType: "comment", TargetID: 44, ContentVersion: 1, TriggerSource: "create", Attempts: 1}, reviewer, cfg, deps)
		if status != "done" || !reviewer.commentCalled || decision != "approved" {
			t.Fatalf("expected approved comment, got status=%q called=%v decision=%q", status, reviewer.commentCalled, decision)
		}
	})

	t.Run("pending comment uncertain escalates to human", func(t *testing.T) {
		reviewer := &stubCommunityReviewer{result: aireview.ReviewResult{Decision: "uncertain", RiskLevel: "medium", Confidence: 0.55, Reason: "谐音疑似引战"}}
		var escalated bool
		deps := aiCommunityReviewDeps{
			loadComment: func(context.Context, uint64) (*model.Comment, error) {
				return &model.Comment{ID: 45, TargetType: "post", TargetID: 8, Content: "疑似争议内容", AuditStatus: "pending", Version: 1}, nil
			},
			escalateComment: func(context.Context, uint64, uint64, string) error { escalated = true; return nil },
			checkTextRules:  aireview.CheckTextRules,
		}
		status, _, _ := processCommentReviewJobWithDeps(ctx, &model.AIReviewJob{TargetType: "comment", TargetID: 45, ContentVersion: 1, TriggerSource: "create", Attempts: 1}, reviewer, cfg, deps)
		if status != "done" || !escalated {
			t.Fatalf("expected escalation, got status=%q escalated=%v", status, escalated)
		}
	})

	t.Run("reported approved comment rule hit hides and resolves report", func(t *testing.T) {
		reviewer := &stubCommunityReviewer{}
		var decision string
		var resolved bool
		deps := aiCommunityReviewDeps{
			loadComment: func(context.Context, uint64) (*model.Comment, error) {
				return &model.Comment{ID: 46, TargetType: "video", TargetID: 9, Content: "最新赌博网站入口", AuditStatus: "approved", Version: 2}, nil
			},
			reviewComment: func(_ context.Context, _ uint64, req model.ReviewCommentRequest) error {
				decision = req.Decision
				return nil
			},
			resolveReports: func(context.Context, string, uint64, string) error { resolved = true; return nil },
			checkTextRules: aireview.CheckTextRules,
		}
		status, _, _ := processCommentReviewJobWithDeps(ctx, &model.AIReviewJob{TargetType: "comment", TargetID: 46, ContentVersion: 2, TriggerSource: "report", Attempts: 1}, reviewer, cfg, deps)
		if status != "done" || decision != "hidden" || !resolved || reviewer.commentCalled {
			t.Fatalf("expected immediate rule hide + report resolve, got status=%q decision=%q resolved=%v called=%v", status, decision, resolved, reviewer.commentCalled)
		}
	})
}
