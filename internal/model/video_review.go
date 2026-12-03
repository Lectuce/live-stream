package model

import "time"

type VideoReview struct {
	ReviewID       uint64    `json:"review_id,string" gorm:"primaryKey;autoIncrement"`
	VideoID        uint64    `json:"video_id,string" gorm:"not null;uniqueIndex:idx_video_review_version,priority:1"`
	ContentVersion uint64    `json:"content_version,string" gorm:"not null;uniqueIndex:idx_video_review_version,priority:2"`
	ReviewerID     uint64    `json:"reviewer_id,string" gorm:"not null;index"`
	ReviewerType   string    `json:"reviewer_type" gorm:"size:20;not null;uniqueIndex:idx_video_review_version,priority:3"`
	TriggerSource  string    `json:"trigger_source" gorm:"size:20;not null;default:upload;uniqueIndex:idx_video_review_version,priority:4"`
	RiskLevel      string    `json:"risk_level" gorm:"size:20;not null;default:low"`
	Decision       string    `json:"decision" gorm:"size:20;not null"`
	Reason         string    `json:"reason" gorm:"size:1000"`
	CreatedAt      time.Time `json:"created_at"`
}

type ReviewVideoRequest struct {
	ContentVersion uint64 `json:"content_version,string"`
	Decision       string `json:"decision"`
	Reason         string `json:"reason"`
}

type ReviewVideo struct {
	OwnerVideo
	OwnerUsername string `json:"owner_username"`
}
type ReviewVideoPage struct {
	Items      []ReviewVideo `json:"items"`
	NextCursor string        `json:"next_cursor"`
	HasMore    bool          `json:"has_more"`
}
type ReviewVideoDetail struct {
	ReviewVideo
	Reviews []VideoReview `json:"reviews"`
}
