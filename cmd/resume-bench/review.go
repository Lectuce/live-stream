package main

import (
	"context"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"
	"live-stream/internal/model"
	"live-stream/internal/service"
)

type uploadCaseReport struct {
	Case            string  `json:"case"`
	StatusCounts    map[string]int `json:"status_counts"`
	MediaProcessP95 float64 `json:"media_process_p95_ms"`
	ErrorSamples    []string `json:"error_samples,omitempty"`
}

type reviewResult struct {
	StaleRounds             int                `json:"stale_rounds"`
	StaleRejected           int                `json:"stale_rejected"`
	StaleRejectionRate      float64            `json:"stale_rejection_rate"`
	StaleStateUntouched     int                `json:"stale_state_untouched"`
	ConcurrentRounds        int                `json:"concurrent_rounds"`
	ConcurrentWorkers       int                `json:"concurrent_workers"`
	ConcurrentConsistent    int                `json:"concurrent_consistent"`
	ConcurrentAccuracyRate  float64            `json:"concurrent_accuracy_rate"`
	ReviewTxLatency         latencySummary     `json:"review_tx_latency"`
	PublishLatency          latencySummary     `json:"publish_latency"`
	MediaUploadCases        []uploadCaseReport `json:"media_upload_cases,omitempty"`
	Passed                  bool               `json:"passed"`
}

func runReview(args []string) (any, error) {
	fs := newFlagSet("review")
	baseURL := fs.String("base-url", defaultBaseURL, "backend base URL")
	manifestPath := fs.String("manifest", "", "seed manifest path")
	staleRounds := fs.Int("stale-rounds", 1000, "stale version edit-vs-review rounds")
	concurrentRounds := fs.Int("concurrent-rounds", 1000, "same-version concurrent review rounds")
	concurrentWorkers := fs.Int("review-concurrency", 20, "concurrent reviewers per round (10..100)")
	publishSamples := fs.Int("publish-samples", 20, "approved videos to publish and probe for public access")
	uploadSizesMB := fs.String("upload-sizes-mb", "", "optional comma-separated MP4 sizes in MB to test via ffmpeg, e.g. 50,200")
	concurrentUploads := fs.Int("concurrent-uploads", 10, "number of simultaneous uploads to test")
	skipUploads := fs.Bool("skip-uploads", false, "skip ffmpeg upload matrix checks")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if *manifestPath == "" {
		return nil, fmt.Errorf("review requires --manifest")
	}
	m, err := readManifest(*manifestPath)
	if err != nil {
		return nil, err
	}
	if m.AdminSession.Token == "" || len(m.Sessions) == 0 {
		return nil, fmt.Errorf("manifest missing admin or user session")
	}
	author := m.Sessions[0]
	admin := m.AdminSession
	if author.UserID == admin.UserID {
		return nil, fmt.Errorf("author and admin must be distinct users so NotificationOutbox is populated")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	store, err := openStorage(ctx)
	if err != nil {
		return nil, err
	}
	defer store.close()

	base := strings.TrimRight(*baseURL, "/")
	client := newBenchHTTPClient(3*time.Minute, max(64, *concurrentWorkers+16))

	createdVideos := make([]uint64, 0, *staleRounds+*concurrentRounds+32)
	defer func() {
		cleanupBenchVideos(context.Background(), store.db, createdVideos)
	}()

	res := reviewResult{
		StaleRounds:       *staleRounds,
		ConcurrentRounds:  *concurrentRounds,
		ConcurrentWorkers: *concurrentWorkers,
	}

	// 1. Create draft videos for stale-version rounds in batches, then run edit -> old-version review.
	if *staleRounds > 0 {
		drafts, err := seedReadyDraftVideos(ctx, store.db, author.UserID, m.Namespace, *staleRounds)
		if err != nil {
			return nil, fmt.Errorf("seed stale drafts: %w", err)
		}
		createdVideos = append(createdVideos, drafts...)

		var staleLatencies []time.Duration
		for i, vid := range drafts {
			_, _, _, err := doJSONRequest(ctx, client, http.MethodPatch, fmt.Sprintf("%s/api/v1/videos/%d", base, vid), author.Token, syntheticClientIP(i), map[string]any{
				"title": fmt.Sprintf("%s stale edit %d", m.Namespace, i),
			}, nil)
			if err != nil {
				return nil, fmt.Errorf("edit stale video %d: %w", vid, err)
			}
			// Attempt review with stale version "1" after edit pushed content_version to 2.
			status, _, elapsed, err := doJSONRequest(ctx, client, http.MethodPost, fmt.Sprintf("%s/api/v1/admin/videos/%d/review", base, vid), admin.Token, syntheticClientIP(i), map[string]any{
				"content_version": "1",
				"decision":        "approved",
				"reason":          "",
			}, nil)
			if err != nil {
				return nil, fmt.Errorf("stale review video %d: %w", vid, err)
			}
			staleLatencies = append(staleLatencies, elapsed)
			if status == http.StatusConflict {
				res.StaleRejected++
			}
		}

		// Verify DB state and zero review rows for stale version 1.
		var untouched int64
		if err := store.db.WithContext(ctx).Model(&model.Video{}).
			Where("video_id IN ? AND publish_status = 'draft' AND audit_status = 'pending' AND content_version = 2", drafts).
			Count(&untouched).Error; err != nil {
			return nil, err
		}
		var staleReviewRows int64
		if err := store.db.WithContext(ctx).Model(&model.VideoReview{}).
			Where("video_id IN ? AND content_version = 1", drafts).Count(&staleReviewRows).Error; err != nil {
			return nil, err
		}
		if staleReviewRows == 0 {
			res.StaleStateUntouched = int(untouched)
		}
		res.StaleRejectionRate = float64(res.StaleRejected) / float64(*staleRounds)
	}

	// 2. Concurrent review rounds on identical version V -> <=1 winner + DB/audit/Outbox consistency.
	var reviewTxLatencies []time.Duration
	var publishLatencies []time.Duration
	if *concurrentRounds > 0 {
		drafts, err := seedReadyDraftVideos(ctx, store.db, author.UserID, m.Namespace, *concurrentRounds)
		if err != nil {
			return nil, fmt.Errorf("seed concurrent review drafts: %w", err)
		}
		createdVideos = append(createdVideos, drafts...)

		for r, vid := range drafts {
			decision := "approved"
			reason := ""
			if r%2 == 1 {
				decision = "rejected"
				reason = "concurrent rejection check"
			}
			var winners atomic.Int64
			var unexpectedErr atomic.Int64
			latencies := make([]time.Duration, *concurrentWorkers)
			var wg sync.WaitGroup
			for w := 0; w < *concurrentWorkers; w++ {
				wg.Add(1)
				go func(worker int) {
					defer wg.Done()
					status, _, elapsed, err := doJSONRequest(ctx, client, http.MethodPost, fmt.Sprintf("%s/api/v1/admin/videos/%d/review", base, vid), admin.Token, syntheticClientIP(worker), map[string]any{
						"content_version": "1",
						"decision":        decision,
						"reason":          reason,
					}, nil)
					latencies[worker] = elapsed
					if err != nil {
						unexpectedErr.Add(1)
						return
					}
					if status == http.StatusOK {
						winners.Add(1)
					} else if status != http.StatusConflict {
						unexpectedErr.Add(1)
					}
				}(w)
			}
			wg.Wait()
			reviewTxLatencies = append(reviewTxLatencies, latencies...)

			var v model.Video
			var revCount, outboxCount int64
			_ = store.db.WithContext(ctx).First(&v, vid).Error
			_ = store.db.WithContext(ctx).Model(&model.VideoReview{}).Where("video_id = ? AND content_version = 1", vid).Count(&revCount).Error
			expectedKey := fmt.Sprintf("video.review:%d:1:%s", vid, decision)
			_ = store.db.WithContext(ctx).Model(&model.NotificationOutbox{}).Where("event_key = ?", expectedKey).Count(&outboxCount).Error

			if unexpectedErr.Load() == 0 && winners.Load() == 1 && v.AuditStatus == decision && revCount == 1 && outboxCount == 1 {
				res.ConcurrentConsistent++
			}
		}
		res.ConcurrentAccuracyRate = float64(res.ConcurrentConsistent) / float64(*concurrentRounds)
		res.ReviewTxLatency = summarizeLatencies(reviewTxLatencies)

		// Publish sample of approved videos and measure public visibility latency.
		approvedCount := 0
		for i := 0; i < len(drafts) && approvedCount < *publishSamples; i += 2 {
			vid := drafts[i]
			start := time.Now()
			st, _, _, err := doJSONRequest(ctx, client, http.MethodPost, fmt.Sprintf("%s/api/v1/videos/%d/publish", base, vid), author.Token, syntheticClientIP(i), nil, nil)
			if err != nil || st != http.StatusOK {
				continue
			}
			getSt, _, _, getErr := doJSONRequest(ctx, client, http.MethodGet, fmt.Sprintf("%s/api/v1/videos/%d", base, vid), "", "", nil, nil)
			if getErr == nil && getSt == http.StatusOK {
				publishLatencies = append(publishLatencies, time.Since(start))
				approvedCount++
			}
		}
		res.PublishLatency = summarizeLatencies(publishLatencies)
	}

	// 3. Optional media upload matrix (invalid, corrupt, concurrent, and size fixtures if ffmpeg exists).
	if !*skipUploads {
		if _, err := exec.LookPath("ffmpeg"); err == nil {
			reports, upVideos := runUploadMatrix(ctx, store.db, client, base, author, m.Namespace, *uploadSizesMB, *concurrentUploads)
			res.MediaUploadCases = reports
			createdVideos = append(createdVideos, upVideos...)
		} else {
			res.MediaUploadCases = []uploadCaseReport{{Case: "skipped", ErrorSamples: []string{"ffmpeg not installed in PATH"}}}
		}
	}

	res.Passed = (*staleRounds == 0 || (res.StaleRejected == *staleRounds && res.StaleStateUntouched == *staleRounds)) &&
		(*concurrentRounds == 0 || res.ConcurrentConsistent == *concurrentRounds)
	if !res.Passed {
		return res, &verificationError{message: "video review verification failed"}
	}
	return res, nil
}

func seedReadyDraftVideos(ctx context.Context, db *gorm.DB, ownerID uint64, namespace string, count int) ([]uint64, error) {
	now := time.Now().UTC()
	videos := make([]model.Video, count)
	for i := 0; i < count; i++ {
		videos[i] = model.Video{
			OwnerID:        ownerID,
			Category:       "general",
			Title:          fmt.Sprintf("%s review %06d", namespace, i),
			Description:    "review bench fixture",
			MediaFile:      "bench-ready.mp4",
			PlayURL:        "/bench/ready.mp4",
			DurationMS:     10000,
			ProcessStatus:  "ready",
			PublishStatus:  "draft",
			AuditStatus:    "pending",
			ContentVersion: 1,
			SubmittedAt:    &now,
		}
	}
	ids := make([]uint64, 0, count)
	if err := insertBatchedTX(ctx, db, videos, 500, func(chunk []model.Video) {
		for _, v := range chunk {
			ids = append(ids, v.VideoID)
		}
	}); err != nil {
		return nil, err
	}
	return ids, nil
}

func runUploadMatrix(ctx context.Context, db *gorm.DB, client *http.Client, base string, author authSession, namespace, sizesCSV string, conc int) ([]uploadCaseReport, []uint64) {
	tmpDir, err := os.MkdirTemp("", "resume-upload-*")
	if err != nil {
		return []uploadCaseReport{{Case: "setup", ErrorSamples: []string{err.Error()}}}, nil
	}
	defer os.RemoveAll(tmpDir)

	var created []uint64
	reports := make([]uploadCaseReport, 0, 6)

	newDraft := func(label string) (uint64, error) {
		var env struct {
			Data struct {
				VideoID uint64 `json:"video_id,string"`
			} `json:"data"`
		}
		st, _, _, err := doJSONRequest(ctx, client, http.MethodPost, base+"/api/v1/videos", author.Token, "", map[string]any{
			"category": "general", "title": fmt.Sprintf("%s-%s-%s", namespace, label, uuid.NewString()[:6]),
		}, &env)
		if err != nil || st != http.StatusCreated {
			return 0, fmt.Errorf("create video draft status=%d err=%v", st, err)
		}
		created = append(created, env.Data.VideoID)
		return env.Data.VideoID, nil
	}

	tinyPath := filepath.Join(tmpDir, "valid-2s.mp4")
	if err := generateMP4(tinyPath, 2); err != nil {
		return []uploadCaseReport{{Case: "ffmpeg-generate", ErrorSamples: []string{err.Error()}}}, created
	}

	// Valid baseline upload.
	if vid, err := newDraft("valid-2s"); err == nil {
		st, elapsed, upErr := uploadMP4File(ctx, client, fmt.Sprintf("%s/api/v1/videos/%d/upload", base, vid), author.Token, tinyPath)
		reports = append(reports, summarizeSingleUpload("valid_2s_mp4", st, elapsed, upErr))
	}

	// Invalid format renamed to .mp4.
	invalidPath := filepath.Join(tmpDir, "not-video.mp4")
	_ = os.WriteFile(invalidPath, []byte("this is plain text pretending to be mp4"), 0o600)
	if vid, err := newDraft("invalid"); err == nil {
		st, elapsed, upErr := uploadMP4File(ctx, client, fmt.Sprintf("%s/api/v1/videos/%d/upload", base, vid), author.Token, invalidPath)
		reports = append(reports, summarizeSingleUpload("invalid_format", st, elapsed, upErr))
	}

	// Corrupt truncated MP4 keeping ftyp header.
	raw, _ := os.ReadFile(tinyPath)
	corruptPath := filepath.Join(tmpDir, "corrupt.mp4")
	if len(raw) > 64 {
		_ = os.WriteFile(corruptPath, raw[:64], 0o600)
		if vid, err := newDraft("corrupt"); err == nil {
			st, elapsed, upErr := uploadMP4File(ctx, client, fmt.Sprintf("%s/api/v1/videos/%d/upload", base, vid), author.Token, corruptPath)
			reports = append(reports, summarizeSingleUpload("corrupt_mp4", st, elapsed, upErr))
		}
	}

	// Optional sized uploads (e.g., 50,200 MB).
	if strings.TrimSpace(sizesCSV) != "" {
		for _, tok := range strings.Split(sizesCSV, ",") {
			mb, err := strconv.Atoi(strings.TrimSpace(tok))
			if err != nil || mb < 1 {
				continue
			}
			sizedPath := filepath.Join(tmpDir, fmt.Sprintf("sized-%dmb.mp4", mb))
			if genErr := generatePaddedMP4(tinyPath, sizedPath, int64(mb)<<20); genErr != nil {
				reports = append(reports, uploadCaseReport{Case: fmt.Sprintf("%dMB_mp4", mb), ErrorSamples: []string{genErr.Error()}})
				continue
			}
			if vid, err := newDraft(fmt.Sprintf("%dmb", mb)); err == nil {
				st, elapsed, upErr := uploadMP4File(ctx, client, fmt.Sprintf("%s/api/v1/videos/%d/upload", base, vid), author.Token, sizedPath)
				reports = append(reports, summarizeSingleUpload(fmt.Sprintf("%dMB_mp4", mb), st, elapsed, upErr))
			}
		}
	}

	// N concurrent uploads.
	if conc > 1 {
		drafts := make([]uint64, 0, conc)
		for i := 0; i < conc; i++ {
			if vid, err := newDraft(fmt.Sprintf("conc-%d", i)); err == nil {
				drafts = append(drafts, vid)
			}
		}
		if len(drafts) > 0 {
			rep := uploadCaseReport{Case: fmt.Sprintf("%d_concurrent_uploads", len(drafts)), StatusCounts: map[string]int{}}
			var okLatencies []time.Duration
			var mu sync.Mutex
			var wg sync.WaitGroup
			for _, vid := range drafts {
				wg.Add(1)
				go func(videoID uint64) {
					defer wg.Done()
					st, elapsed, upErr := uploadMP4File(ctx, client, fmt.Sprintf("%s/api/v1/videos/%d/upload", base, videoID), author.Token, tinyPath)
					mu.Lock()
					defer mu.Unlock()
					if upErr != nil {
						if len(rep.ErrorSamples) < 5 {
							rep.ErrorSamples = append(rep.ErrorSamples, upErr.Error())
						}
						return
					}
					rep.StatusCounts[strconv.Itoa(st)]++
					if st == http.StatusOK {
						okLatencies = append(okLatencies, elapsed)
					}
				}(vid)
			}
			wg.Wait()
			if len(okLatencies) > 0 {
				rep.MediaProcessP95 = summarizeLatencies(okLatencies).P95MS
			}
			reports = append(reports, rep)
		}
	}
	return reports, created
}

func summarizeSingleUpload(name string, status int, elapsed time.Duration, err error) uploadCaseReport {
	r := uploadCaseReport{Case: name, StatusCounts: map[string]int{}}
	if err != nil {
		r.ErrorSamples = []string{err.Error()}
		return r
	}
	r.StatusCounts[strconv.Itoa(status)] = 1
	r.MediaProcessP95 = milliseconds(elapsed)
	return r
}

func generateMP4(outPath string, seconds int) error {
	cmd := exec.Command("ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
		"-f", "lavfi", "-i", "color=c=black:s=640x360:r=25",
		"-f", "lavfi", "-i", "anullsrc=r=44100:cl=stereo",
		"-t", strconv.Itoa(seconds),
		"-c:v", "libx264", "-preset", "ultrafast", "-pix_fmt", "yuv420p", "-c:a", "aac", "-movflags", "+faststart", outPath)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("ffmpeg %v: %s", err, strings.TrimSpace(string(out)))
	}
	return nil
}

// generatePaddedMP4 appends an MP4 free-space atom ('free') so ffprobe still parses valid H.264/AAC MP4 at target size.
func generatePaddedMP4(srcPath, dstPath string, targetBytes int64) error {
	base, err := os.ReadFile(srcPath)
	if err != nil {
		return err
	}
	f, err := os.Create(dstPath)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err := f.Write(base); err != nil {
		return err
	}
	rem := targetBytes - int64(len(base))
	if rem >= 8 {
		boxSize := uint32(rem)
		hdr := []byte{byte(boxSize >> 24), byte(boxSize >> 16), byte(boxSize >> 8), byte(boxSize), 'f', 'r', 'e', 'e'}
		if _, err := f.Write(hdr); err != nil {
			return err
		}
		if _, err := f.Write(make([]byte, rem-8)); err != nil {
			return err
		}
	}
	return nil
}

func uploadMP4File(ctx context.Context, client *http.Client, endpoint, sid, filePath string) (int, time.Duration, error) {
	pr, pw := io.Pipe()
	mw := multipart.NewWriter(pw)
	go func() {
		f, err := os.Open(filePath)
		if err != nil {
			_ = pw.CloseWithError(err)
			return
		}
		defer f.Close()
		part, err := mw.CreateFormFile("file", filepath.Base(filePath))
		if err != nil {
			_ = pw.CloseWithError(err)
			return
		}
		if _, err := io.Copy(part, f); err != nil {
			_ = pw.CloseWithError(err)
			return
		}
		_ = mw.Close()
		_ = pw.Close()
	}()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, pr)
	if err != nil {
		return 0, 0, err
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())
	if sid != "" {
		req.Header.Set("Cookie", "sid="+sid)
	}
	started := time.Now()
	resp, err := client.Do(req)
	elapsed := time.Since(started)
	if err != nil {
		return 0, elapsed, err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
	return resp.StatusCode, elapsed, nil
}

func cleanupBenchVideos(ctx context.Context, db *gorm.DB, videoIDs []uint64) {
	if len(videoIDs) == 0 {
		return
	}
	dir, dirErr := service.VideoStorageDir()
	_ = deleteIDBatches(videoIDs, func(ids []uint64) error {
		if dirErr == nil {
			var files []string
			if err := db.WithContext(ctx).Unscoped().Model(&model.Video{}).Where("video_id IN ? AND media_file <> '' AND media_file <> 'bench-ready.mp4'", ids).Pluck("media_file", &files).Error; err == nil {
				for _, f := range files {
					if filepath.Base(f) == f {
						_ = os.Remove(filepath.Join(dir, f))
					}
				}
			}
		}
		return db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			_ = tx.Where("video_id IN ?", ids).Delete(&model.VideoReview{}).Error
			_ = tx.Where("target_type = ? AND target_id IN ?", "video", ids).Delete(&model.NotificationOutbox{}).Error
			_ = tx.Where("target_type = ? AND target_id IN ?", "video", ids).Delete(&model.Notification{}).Error
			return tx.Unscoped().Where("video_id IN ?", ids).Delete(&model.Video{}).Error
		})
	})
}
