package service

import (
	"context"
	"errors"
	"gorm.io/gorm"
	"live-stream/internal/config"
	"live-stream/internal/model"
	"live-stream/internal/repo"
	"os"
	"strings"
	"time"
	"unicode/utf8"
)

var ErrVideoPublished = errors.New("unpublish the video before editing")
var ErrVideoParams = errors.New("invalid video metadata")

func editVideoMetadata(video *model.Video, req model.UpdateVideoRequest, autoApprove bool) error {
	if video.PublishStatus != "draft" {
		return ErrVideoPublished
	}
	if req.Title == nil && req.Description == nil && req.Category == nil {
		return ErrVideoParams
	}
	title, description := video.Title, video.Description
	category := video.Category
	if req.Category != nil {
		category = *req.Category
		if !model.ValidVideoCategory(category) {
			return ErrVideoParams
		}
	}
	if req.Title != nil {
		title = strings.TrimSpace(*req.Title)
	}
	if req.Description != nil {
		description = strings.TrimSpace(*req.Description)
	}
	if title == "" || utf8.RuneCountInString(title) > 100 || utf8.RuneCountInString(description) > 5000 {
		return ErrVideoParams
	}
	if title == video.Title && description == video.Description && category == video.Category {
		return nil
	}
	video.Title, video.Description = title, description
	video.Category = category
	video.ContentVersion++
	video.AuditReason = ""
	if video.ProcessStatus == "ready" && video.MediaFile != "" {
		now := time.Now()
		video.SubmittedAt = &now
	}
	video.AuditStatus = "pending"
	if autoApprove && video.ProcessStatus == "ready" && video.PlayURL != "" {
		video.AuditStatus = "approved"
	}
	return nil
}

func EditVideo(ctx context.Context, id, ownerID uint64, req model.UpdateVideoRequest) (*model.OwnerVideo, error) {
	autoApprove := os.Getenv("VIDEO_UPLOAD_AUTO_APPROVE") == "1"
	enqueueAI := config.AIReviewSettings().Enabled && !autoApprove
	video, err := repo.MutateOwnerVideoWithAIReview(ctx, id, ownerID, enqueueAI, func(v *model.Video) error {
		return editVideoMetadata(v, req, autoApprove)
	})
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, ErrVideoNotFound
	}
	if err != nil {
		return nil, err
	}
	result := model.ToOwnerVideo(*video)
	return &result, nil
}

func UnpublishVideo(ctx context.Context, id, ownerID uint64) (*model.OwnerVideo, error) {
	video, err := repo.MutateOwnerVideo(ctx, id, ownerID, func(v *model.Video) error {
		if v.PublishStatus != "published" && v.PublishStatus != "draft" {
			return ErrVideoNotReady
		}
		v.PublishStatus = "draft"
		v.PublishedAt = nil
		return nil
	})
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, ErrVideoNotFound
	}
	if err != nil {
		return nil, err
	}
	InvalidatePublicVideoCache(id)
	result := model.ToOwnerVideo(*video)
	return &result, nil
}

func DeleteVideo(ctx context.Context, id, ownerID uint64) error {
	rows, err := repo.SoftDeleteOwnerVideo(ctx, id, ownerID)
	if err != nil {
		return err
	}
	if rows == 0 {
		return ErrVideoNotFound
	}
	InvalidatePublicVideoCache(id)
	return nil
}
