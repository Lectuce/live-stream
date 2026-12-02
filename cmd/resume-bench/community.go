package main

import (
	"context"
	"fmt"
	"math/rand"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"
	"live-stream/internal/model"
)

type consistencyMismatch struct {
	ID      uint64 `json:"id"`
	Stored  int64  `json:"stored"`
	Actual  int64  `json:"actual"`
	Problem string `json:"problem"`
}

type communityIdempotencySummary struct {
	CommentRounds           int     `json:"comment_rounds"`
	CommentConcurrentPerReq int     `json:"comment_concurrent_per_request"`
	CommentPassedRounds     int     `json:"comment_passed_rounds"`
	CommentIdempotencyRate  float64 `json:"comment_idempotency_rate"`
	MismatchContentRejected int     `json:"mismatch_content_rejected"`
	LikeConcurrentRequests  int     `json:"like_concurrent_requests"`
	LikeRelationRows        int64   `json:"like_relation_rows"`
	LikeCountDelta          int64   `json:"like_count_delta"`
	ChaosRequests           int     `json:"chaos_requests"`
	ChaosCheckedComments    int     `json:"chaos_checked_comments"`
	ChaosInconsistentRows   int     `json:"chaos_inconsistent_rows"`
	ChaosInconsistencyRate  float64 `json:"chaos_inconsistency_rate"`
}

type communityResult struct {
	Namespace               string                       `json:"namespace"`
	CheckedComments         int                          `json:"checked_comments"`
	CheckedVideos           int                          `json:"checked_videos"`
	MissingCommentRows      int                          `json:"missing_comment_rows"`
	MissingVideoRows        int                          `json:"missing_video_rows"`
	CommentLikeMismatches   int                          `json:"comment_like_mismatches"`
	ContentLikeMismatches   int                          `json:"content_like_mismatches"`
	ReplyRelationMismatches int                          `json:"reply_relation_mismatches"`
	DuplicateRequestGroups  int64                        `json:"duplicate_request_groups"`
	MismatchSample          []consistencyMismatch        `json:"mismatch_sample,omitempty"`
	HTTPTests               *communityIdempotencySummary `json:"http_idempotency,omitempty"`
	ReadWriteLatency        map[string]httpBenchResult   `json:"read_write_latency,omitempty"`
	DurationMS              float64                      `json:"duration_ms"`
	Passed                  bool                         `json:"passed"`
}

type countRow struct {
	ID     uint64 `gorm:"column:id"`
	Stored int64  `gorm:"column:stored_count"`
	Actual int64  `gorm:"column:actual_count"`
}

func runCommunity(args []string) (any, error) {
	fs := newFlagSet("community")
	baseURL := fs.String("base-url", defaultBaseURL, "backend base URL")
	manifestPath := fs.String("manifest", "", "seed manifest path")
	runHTTP := fs.Bool("http", false, "also run 100x idempotency, chaos like/unlike, and separated read/write load tests")
	idempotencyRounds := fs.Int("idempotency-rounds", 5, "100x concurrent comment request_id test rounds")
	chaosRequests := fs.Int("chaos-requests", 400, "randomized concurrent like/unlike/retry chaos requests")
	rwRequests := fs.Int("rw-requests", 500, "requests per read/write endpoint benchmark")
	concurrency := fs.Int("concurrency", 100, "concurrent HTTP workers for community benchmarks (100..500)")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if *manifestPath == "" {
		return nil, fmt.Errorf("community verification requires --manifest")
	}
	m, err := readManifest(*manifestPath)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	store, err := openStorage(ctx)
	if err != nil {
		return nil, err
	}
	defer store.close()

	started := time.Now()
	result := communityResult{Namespace: m.Namespace}

	var extraComments []uint64
	if *runHTTP {
		if len(m.Sessions) == 0 || len(m.VideoIDs) == 0 || len(m.RootCommentIDs) == 0 {
			return nil, fmt.Errorf("manifest missing sessions/videos/root_comments required for --http")
		}
		base := strings.TrimRight(*baseURL, "/")
		client := newBenchHTTPClient(10*time.Second, max(128, *concurrency))

		var httpSummary communityIdempotencySummary
		var rw map[string]httpBenchResult
		httpSummary, rw, extraComments, err = executeCommunityHTTP(ctx, store.db, client, base, m, *idempotencyRounds, *chaosRequests, *rwRequests, *concurrency)
		if len(extraComments) > 0 {
			defer func() {
				_ = deleteCommentsBatch(context.Background(), store.db, extraComments)
			}()
		}
		if err != nil {
			return nil, err
		}
		result.HTTPTests = &httpSummary
		result.ReadWriteLatency = rw
	}

	if err := verifyCommunityDBState(ctx, store.db, m, &result); err != nil {
		return nil, err
	}
	result.DurationMS = milliseconds(time.Since(started))

	httpPassed := true
	if result.HTTPTests != nil {
		httpPassed = result.HTTPTests.CommentPassedRounds == result.HTTPTests.CommentRounds &&
			result.HTTPTests.MismatchContentRejected == result.HTTPTests.CommentRounds &&
			result.HTTPTests.LikeRelationRows == 1 &&
			result.HTTPTests.LikeCountDelta == 1 &&
			result.HTTPTests.ChaosInconsistentRows == 0
		for _, bench := range result.ReadWriteLatency {
			if bench.ErrorCount > 0 {
				httpPassed = false
			}
		}
	}

	result.Passed = httpPassed &&
		result.MissingCommentRows == 0 &&
		result.MissingVideoRows == 0 &&
		result.CommentLikeMismatches == 0 &&
		result.ContentLikeMismatches == 0 &&
		result.ReplyRelationMismatches == 0 &&
		result.DuplicateRequestGroups == 0
	if !result.Passed {
		return result, &verificationError{message: "community verification failed"}
	}
	return result, nil
}

func executeCommunityHTTP(
	ctx context.Context,
	db *gorm.DB,
	client *http.Client,
	base string,
	m *manifest,
	idempotencyRounds, chaosReqs, rwReqs, concurrency int,
) (communityIdempotencySummary, map[string]httpBenchResult, []uint64, error) {
	summary := communityIdempotencySummary{
		CommentRounds:           idempotencyRounds,
		CommentConcurrentPerReq: 100,
		LikeConcurrentRequests:  100,
		ChaosRequests:           chaosReqs,
	}
	createdCommentIDs := make([]uint64, 0, idempotencyRounds+rwReqs+8)
	videoID := m.VideoIDs[0]
	targetCommentURL := fmt.Sprintf("%s/api/v1/videos/%d/comments", base, videoID)

	// 1. 100x concurrent comment creation with identical request_id + mismatch content rejection.
	for r := 0; r < idempotencyRounds; r++ {
		session := m.Sessions[r%len(m.Sessions)]
		reqID := uuid.NewString()
		content := fmt.Sprintf("%s idemp round %d", m.Namespace, r)
		var mu sync.Mutex
		returnedIDs := map[string]bool{}
		var nonOK atomic.Int64
		var wg sync.WaitGroup
		for i := 0; i < 100; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				var env struct {
					Data struct {
						CommentID string `json:"comment_id"`
					} `json:"data"`
				}
				st, _, _, err := doJSONRequest(ctx, client, http.MethodPost, targetCommentURL, session.Token, syntheticClientIP(idx), map[string]any{
					"content": content, "request_id": reqID,
				}, &env)
				if err != nil || st != http.StatusOK {
					nonOK.Add(1)
					return
				}
				mu.Lock()
				returnedIDs[env.Data.CommentID] = true
				mu.Unlock()
			}(i)
		}
		wg.Wait()
		waitCommentCreateDrain(ctx, client)

		var rows []model.Comment
		if err := db.WithContext(ctx).Where("user_id = ? AND request_id = ?", session.UserID, reqID).Find(&rows).Error; err != nil {
			return summary, nil, createdCommentIDs, err
		}
		for _, row := range rows {
			createdCommentIDs = append(createdCommentIDs, row.ID)
		}
		if nonOK.Load() == 0 && len(returnedIDs) == 1 && len(rows) == 1 {
			summary.CommentPassedRounds++
		}

		// Same request_id with DIFFERENT content must be rejected (409).
		mismatchSt, _, _, mismatchErr := doJSONRequest(ctx, client, http.MethodPost, targetCommentURL, session.Token, syntheticClientIP(999), map[string]any{
			"content": content + "-tampered", "request_id": reqID,
		}, nil)
		if mismatchErr == nil && mismatchSt == http.StatusConflict {
			summary.MismatchContentRejected++
		}
	}
	if summary.CommentRounds > 0 {
		summary.CommentIdempotencyRate = float64(summary.CommentPassedRounds) / float64(summary.CommentRounds)
	}

	// 2. 100x concurrent comment like from same user on fresh approved root comment.
	likeTestComment := model.Comment{
		VideoID: videoID, TargetType: model.CommentTargetVideo, TargetID: videoID,
		UserID: m.Sessions[0].UserID, RequestID: uuid.NewString(), Content: m.Namespace + " 100x like target",
		CreatedAt: time.Now().UTC(), Version: 1, AuditStatus: "approved", LikeCount: 0,
	}
	if err := db.WithContext(ctx).Create(&likeTestComment).Error; err != nil {
		return summary, nil, createdCommentIDs, err
	}
	createdCommentIDs = append(createdCommentIDs, likeTestComment.ID)

	liker := m.Sessions[min(1, len(m.Sessions)-1)]
	likeEndpoint := fmt.Sprintf("%s/api/v1/comments/%d/like", base, likeTestComment.ID)
	var likeWg sync.WaitGroup
	for i := 0; i < 100; i++ {
		likeWg.Add(1)
		go func(idx int) {
			defer likeWg.Done()
			_, _, _, _ = doJSONRequest(ctx, client, http.MethodPut, likeEndpoint, liker.Token, syntheticClientIP(idx), nil, nil)
		}(i)
	}
	likeWg.Wait()
	waitCommentLikeDrain(ctx, client)

	_ = db.WithContext(ctx).Model(&model.CommentLike{}).
		Where("comment_id = ? AND user_id = ?", likeTestComment.ID, liker.UserID).
		Count(&summary.LikeRelationRows).Error
	var updatedTarget model.Comment
	_ = db.WithContext(ctx).First(&updatedTarget, likeTestComment.ID).Error
	summary.LikeCountDelta = updatedTarget.LikeCount

	// 3. Chaos concurrent like/unlike/timeout-retry + DB reconciliation audit.
	chaosTargets := m.RootCommentIDs[:min(20, len(m.RootCommentIDs))]
	summary.ChaosCheckedComments = len(chaosTargets)
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	var rngMu sync.Mutex
	_ = runConcurrentHTTPLoad("chaos_like_unlike", client, chaosReqs, min(concurrency, chaosReqs), func(seq int) (int, time.Duration, error) {
		rngMu.Lock()
		cid := chaosTargets[rng.Intn(len(chaosTargets))]
		sess := m.Sessions[rng.Intn(len(m.Sessions))]
		op := rng.Intn(4) // 0=PUT, 1=DELETE, 2=retry PUT, 3=timeout-canceled PUT then retry
		rngMu.Unlock()

		u := fmt.Sprintf("%s/api/v1/comments/%d/like", base, cid)
		if op == 1 {
			return callDiscardStatus(ctx, client, http.MethodDelete, u, sess.Token, syntheticClientIP(seq))
		}
		if op == 3 {
			shortCtx, cancel := context.WithTimeout(ctx, 2*time.Millisecond)
			_, _, _, _ = doJSONRequest(shortCtx, client, http.MethodPut, u, sess.Token, syntheticClientIP(seq), nil, nil)
			cancel()
		}
		return callDiscardStatus(ctx, client, http.MethodPut, u, sess.Token, syntheticClientIP(seq))
	})
	waitCommentLikeDrain(ctx, client)

	var chaosCheck []countRow
	if err := db.WithContext(ctx).Table("comments AS c").
		Select("c.id AS id,c.like_count AS stored_count,COUNT(cl.user_id) AS actual_count").
		Joins("LEFT JOIN comment_likes AS cl ON cl.comment_id=c.id").
		Where("c.id IN ?", chaosTargets).Group("c.id,c.like_count").Scan(&chaosCheck).Error; err != nil {
		return summary, nil, createdCommentIDs, err
	}
	for _, row := range chaosCheck {
		if row.Stored != row.Actual {
			summary.ChaosInconsistentRows++
		}
	}
	if summary.ChaosCheckedComments > 0 {
		summary.ChaosInconsistencyRate = float64(summary.ChaosInconsistentRows) / float64(summary.ChaosCheckedComments)
	}

	// 4. Separated Read & Write P95 benchmarks at target concurrency (100~500).
	rootID := m.RootCommentIDs[0]
	var rootVideoID uint64
	_ = db.WithContext(ctx).Table("comments").Select("target_id").Where("id = ?", rootID).Scan(&rootVideoID).Error
	if rootVideoID == 0 {
		rootVideoID = videoID
	}

	rw := make(map[string]httpBenchResult, 5)
	rw["root_comment_list"] = runConcurrentHTTPLoad("root_comment_list", client, rwReqs, concurrency, func(seq int) (int, time.Duration, error) {
		return callDiscardStatus(ctx, client, http.MethodGet, fmt.Sprintf("%s/api/v1/videos/%d/comments?limit=20", base, rootVideoID), "", syntheticClientIP(seq))
	})
	rw["reply_list"] = runConcurrentHTTPLoad("reply_list", client, rwReqs, concurrency, func(seq int) (int, time.Duration, error) {
		return callDiscardStatus(ctx, client, http.MethodGet, fmt.Sprintf("%s/api/v1/videos/%d/comments/%d/replies?limit=20", base, rootVideoID, rootID), "", syntheticClientIP(seq))
	})

	var createdMu sync.Mutex
	rw["create_comment"] = runConcurrentHTTPLoad("create_comment", client, rwReqs, concurrency, func(seq int) (int, time.Duration, error) {
		sess := m.Sessions[seq%len(m.Sessions)]
		var env struct {
			Data struct {
				CommentID uint64 `json:"comment_id,string"`
			} `json:"data"`
		}
		st, _, elapsed, err := doJSONRequest(ctx, client, http.MethodPost, targetCommentURL, sess.Token, syntheticClientIP(seq), map[string]any{
			"content": fmt.Sprintf("%s rw bench %d", m.Namespace, seq), "request_id": uuid.NewString(),
		}, &env)
		if err == nil && st == http.StatusOK && env.Data.CommentID > 0 {
			createdMu.Lock()
			createdCommentIDs = append(createdCommentIDs, env.Data.CommentID)
			createdMu.Unlock()
		}
		return st, elapsed, err
	})
	waitCommentCreateDrain(ctx, client)
	rw["comment_like_unlike"] = runConcurrentHTTPLoad("comment_like_unlike", client, rwReqs, concurrency, func(seq int) (int, time.Duration, error) {
		sess := m.Sessions[seq%len(m.Sessions)]
		cid := m.RootCommentIDs[(seq/len(m.Sessions))%min(50, len(m.RootCommentIDs))]
		method := http.MethodPut
		if seq%2 == 1 {
			method = http.MethodDelete
		}
		return callDiscardStatus(ctx, client, method, fmt.Sprintf("%s/api/v1/comments/%d/like", base, cid), sess.Token, syntheticClientIP(seq))
	})
	waitCommentLikeDrain(ctx, client)
	rw["favorite_unfavorite"] = runConcurrentHTTPLoad("favorite_unfavorite", client, rwReqs, concurrency, func(seq int) (int, time.Duration, error) {
		sess := m.Sessions[seq%len(m.Sessions)]
		if sess.FolderID == 0 {
			return callDiscardStatus(ctx, client, http.MethodGet, fmt.Sprintf("%s/api/v1/videos/%d", base, videoID), "", syntheticClientIP(seq))
		}
		vid := m.VideoIDs[(seq/len(m.Sessions))%min(20, len(m.VideoIDs))]
		method := http.MethodPut
		if seq%2 == 1 {
			method = http.MethodDelete
		}
		return callDiscardStatus(ctx, client, method, fmt.Sprintf("%s/api/v1/me/favorite-folders/%d/items/%d", base, sess.FolderID, vid), sess.Token, syntheticClientIP(seq))
	})

	return summary, rw, createdCommentIDs, nil
}

func waitCommentLikeDrain(ctx context.Context, client *http.Client) {
	waitMetricsDrain(ctx, client, "http://127.0.0.1:6060/debug/comment-likes/metrics")
}

func waitCommentCreateDrain(ctx context.Context, client *http.Client) {
	waitMetricsDrain(ctx, client, "http://127.0.0.1:6060/debug/comments/metrics")
}

func waitMetricsDrain(ctx context.Context, client *http.Client, endpoint string) {
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		var env struct {
			Pending int64 `json:"pending"`
		}
		st, _, _, err := doJSONRequest(ctx, client, http.MethodGet, endpoint, "", "", nil, &env)
		if err != nil || st != http.StatusOK {
			time.Sleep(300 * time.Millisecond)
			return
		}
		if env.Pending <= 0 {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func callDiscardStatus(ctx context.Context, client *http.Client, method, endpoint, sid, xff string) (int, time.Duration, error) {
	st, _, elapsed, err := doJSONRequest(ctx, client, method, endpoint, sid, xff, nil, nil)
	return st, elapsed, err
}

func verifyCommunityDBState(ctx context.Context, db *gorm.DB, m *manifest, result *communityResult) error {
	result.CheckedComments = len(m.CommentIDs)
	result.CheckedVideos = len(m.VideoIDs)
	seenComments := 0
	requestKeys := make(map[string]bool, len(m.CommentIDs))
	if err := deleteIDBatches(m.CommentIDs, func(ids []uint64) error {
		var rows []countRow
		if err := db.WithContext(ctx).Table("comments AS c").
			Select("c.id AS id,c.like_count AS stored_count,COUNT(cl.user_id) AS actual_count").
			Joins("LEFT JOIN comment_likes AS cl ON cl.comment_id=c.id").Where("c.id IN ?", ids).
			Group("c.id,c.like_count").Scan(&rows).Error; err != nil {
			return err
		}
		seenComments += len(rows)
		for _, row := range rows {
			if row.Stored != row.Actual {
				result.CommentLikeMismatches++
				appendMismatch(result, consistencyMismatch{ID: row.ID, Stored: row.Stored, Actual: row.Actual, Problem: "comment.like_count != comment_likes count"})
			}
		}
		var keys []struct {
			UserID    uint64
			RequestID string
		}
		if err := db.WithContext(ctx).Table("comments").Select("user_id,request_id").Where("id IN ?", ids).Scan(&keys).Error; err != nil {
			return err
		}
		for _, key := range keys {
			compound := fmt.Sprintf("%d:%s", key.UserID, key.RequestID)
			if requestKeys[compound] {
				result.DuplicateRequestGroups++
			} else {
				requestKeys[compound] = true
			}
		}
		var broken []uint64
		if err := db.WithContext(ctx).Table("comments AS c").Select("c.id").
			Joins("LEFT JOIN comments AS r ON r.id=c.root_id").Joins("LEFT JOIN comments AS p ON p.id=c.parent_id").
			Where("c.id IN ? AND c.root_id <> 0", ids).
			Where("r.id IS NULL OR p.id IS NULL OR r.root_id <> 0 OR r.target_type <> c.target_type OR r.target_id <> c.target_id OR p.target_type <> c.target_type OR p.target_id <> c.target_id OR (p.id <> c.root_id AND p.root_id <> c.root_id)").
			Pluck("c.id", &broken).Error; err != nil {
			return err
		}
		result.ReplyRelationMismatches += len(broken)
		for _, id := range broken {
			appendMismatch(result, consistencyMismatch{ID: id, Problem: "reply/root/parent target relationship is inconsistent"})
		}
		return nil
	}); err != nil {
		return fmt.Errorf("check comments: %w", err)
	}
	result.MissingCommentRows = len(m.CommentIDs) - seenComments
	if result.MissingCommentRows > 0 {
		appendMismatch(result, consistencyMismatch{Problem: "manifest comments are missing from database", Stored: int64(len(m.CommentIDs)), Actual: int64(seenComments)})
	}

	seenVideos := 0
	if err := deleteIDBatches(m.VideoIDs, func(ids []uint64) error {
		var rows []countRow
		query := `SELECT v.video_id AS id,COALESCE(s.like_count,0) AS stored_count,COUNT(l.user_id) AS actual_count
			FROM videos v
			LEFT JOIN content_stats s ON s.target_type='video' AND s.target_id=v.video_id
			LEFT JOIN content_likes l ON l.target_type='video' AND l.target_id=v.video_id
			WHERE v.video_id IN ?
			GROUP BY v.video_id,s.like_count`
		if err := db.WithContext(ctx).Raw(query, ids).Scan(&rows).Error; err != nil {
			return err
		}
		seenVideos += len(rows)
		for _, row := range rows {
			if row.Stored != row.Actual {
				result.ContentLikeMismatches++
				appendMismatch(result, consistencyMismatch{ID: row.ID, Stored: row.Stored, Actual: row.Actual, Problem: "content_stats.like_count != content_likes count"})
			}
		}
		return nil
	}); err != nil {
		return fmt.Errorf("check content likes: %w", err)
	}
	result.MissingVideoRows = len(m.VideoIDs) - seenVideos
	if result.MissingVideoRows > 0 {
		appendMismatch(result, consistencyMismatch{Problem: "manifest videos are missing from database", Stored: int64(len(m.VideoIDs)), Actual: int64(seenVideos)})
	}
	return nil
}

func appendMismatch(result *communityResult, mismatch consistencyMismatch) {
	if len(result.MismatchSample) < 20 {
		result.MismatchSample = append(result.MismatchSample, mismatch)
	}
}
